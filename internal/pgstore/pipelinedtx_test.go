package pgstore_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/orka-agents/orka-storage-postgres/internal/pgstore"
)

// sendLog records what a pool's connections send to the server, one entry
// per send: a statement on its own, or the statements of one pipeline.
type sendLog struct {
	mu    sync.Mutex
	sends [][]string
}

// trace sets log as a pool's tracer.
func (l *sendLog) trace(config *pgxpool.Config) { config.ConnConfig.Tracer = l }

func (l *sendLog) add(statements []string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.sends = append(l.sends, statements)
}

func (l *sendLog) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	l.add([]string{data.SQL})
	return ctx
}

func (l *sendLog) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func (l *sendLog) TraceBatchStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceBatchStartData) context.Context {
	statements := make([]string, 0, data.Batch.Len())
	for _, query := range data.Batch.QueuedQueries {
		statements = append(statements, query.SQL)
	}
	l.add(statements)
	return ctx
}

func (l *sendLog) TraceBatchQuery(context.Context, *pgx.Conn, pgx.TraceBatchQueryData) {}

func (l *sendLog) TraceBatchEnd(context.Context, *pgx.Conn, pgx.TraceBatchEndData) {}

// take returns the sends logged since the last call and clears the log.
func (l *sendLog) take() [][]string {
	l.mu.Lock()
	defer l.mu.Unlock()
	sends := l.sends
	l.sends = nil
	return sends
}

const (
	beginReadOnly  = "begin isolation level serializable read only"
	beginReadWrite = "begin isolation level serializable read write"
)

// requirePipelinedBegin checks that sends are one transaction whose BEGIN
// went out with its first statement, and that ended with a COMMIT.
func requirePipelinedBegin(t *testing.T, sends [][]string, begin string) {
	t.Helper()
	require.NotEmpty(t, sends)
	require.Equal(t, begin, sends[0][0], "the transaction starts with its BEGIN")
	require.Greater(t, len(sends[0]), 1, "the BEGIN goes out with the first statement")
	for _, send := range sends[1:] {
		require.False(t, strings.HasPrefix(send[0], "begin"), "no BEGIN goes out on its own: %q", send)
	}
	require.Equal(t, []string{"commit"}, sends[len(sends)-1])
}

func TestTransactionsSendTheirBeginWithTheirFirstStatement(t *testing.T) {
	log := &sendLog{}
	store := newDataset(t, log.trace)
	epoch := advance(t, store)

	t.Run("read", func(t *testing.T) {
		log.take()
		_, err := store.GetWriteWatermark(t.Context())
		require.NoError(t, err)
		sends := log.take()
		requirePipelinedBegin(t, sends, beginReadOnly)
		require.Len(t, sends, 3, "the BEGIN and the dataset row, the read, and the COMMIT")
	})

	t.Run("Describe", func(t *testing.T) {
		log.take()
		_, err := store.Describe(t.Context())
		require.NoError(t, err)
		sends := log.take()
		requirePipelinedBegin(t, sends, beginReadOnly)
		require.Len(t, sends[0], 4, "the dataset row, the server and the table list go out with the BEGIN")
		require.Len(t, sends, 3, "then the record check and the COMMIT")
	})

	t.Run("write", func(t *testing.T) {
		ctx := writeContext(t, store, epoch, "AppendExecutionEvent")
		log.take()
		_, err := store.AppendExecutionEvent(ctx, executionEvent("stream-a", ""))
		require.NoError(t, err)
		requirePipelinedBegin(t, log.take(), beginReadWrite)
	})
}

func TestATransactionWithoutStatementsSendsNothing(t *testing.T) {
	log := &sendLog{}
	store := newDataset(t, log.trace)
	log.take()
	require.NoError(t, pgstore.InTxForTest(t.Context(), store, func(context.Context, pgx.Tx) error { return nil }))
	require.Empty(t, log.take())
	refused := errors.New("refused")
	require.ErrorIs(t, pgstore.InTxForTest(t.Context(), store, func(context.Context, pgx.Tx) error { return refused }), refused)
	require.Empty(t, log.take())
}

func TestTheFirstStatementRunsInTheTransaction(t *testing.T) {
	store := newDataset(t)
	ctx := t.Context()
	require.NoError(t, pgstore.InTxForTest(ctx, store, func(ctx context.Context, tx pgx.Tx) error {
		_, err := tx.Exec(ctx, "CREATE TABLE pipelined (v int)")
		return err
	}))
	count := func() int {
		var n int
		require.NoError(t, pgstore.InTxForTest(ctx, store, func(ctx context.Context, tx pgx.Tx) error {
			return tx.QueryRow(ctx, "SELECT count(*) FROM pipelined").Scan(&n)
		}))
		return n
	}
	refused := errors.New("refused")
	first := map[string]func(context.Context, pgx.Tx) error{
		"Exec": func(ctx context.Context, tx pgx.Tx) error {
			_, err := tx.Exec(ctx, "INSERT INTO pipelined VALUES (1)")
			return err
		},
		"Query": func(ctx context.Context, tx pgx.Tx) error {
			rows, err := tx.Query(ctx, "INSERT INTO pipelined VALUES (1) RETURNING v")
			if err != nil {
				return err
			}
			values, err := pgx.CollectRows(rows, pgx.RowTo[int])
			if err != nil {
				return err
			}
			require.Equal(t, []int{1}, values)
			return nil
		},
		"QueryRow": func(ctx context.Context, tx pgx.Tx) error {
			var v int
			return tx.QueryRow(ctx, "INSERT INTO pipelined VALUES (1) RETURNING v").Scan(&v)
		},
		"SendBatch": func(ctx context.Context, tx pgx.Tx) error {
			batch := &pgx.Batch{}
			batch.Queue("INSERT INTO pipelined VALUES (1)")
			return tx.SendBatch(ctx, batch).Close()
		},
	}
	for name, insert := range first {
		t.Run(name, func(t *testing.T) {
			before := count()
			// A rolled-back transaction keeps nothing of its first statement,
			// so the statement ran inside it.
			err := pgstore.InTxForTest(ctx, store, func(ctx context.Context, tx pgx.Tx) error {
				if err := insert(ctx, tx); err != nil {
					return err
				}
				return refused
			})
			require.ErrorIs(t, err, refused)
			require.Equal(t, before, count())
			// A committed one keeps it, and the connection serves the
			// statements after it.
			require.NoError(t, pgstore.InTxForTest(ctx, store, func(ctx context.Context, tx pgx.Tx) error {
				if err := insert(ctx, tx); err != nil {
					return err
				}
				var one int
				return tx.QueryRow(ctx, "SELECT 1").Scan(&one)
			}))
			require.Equal(t, before+1, count())
		})
	}
}

func TestAFailedFirstStatementEndsItsTransactionAndKeepsItsConnection(t *testing.T) {
	store := newDataset(t, func(config *pgxpool.Config) { config.MaxConns = 1 })
	ctx := t.Context()
	backend := func() int32 {
		var pid int32
		require.NoError(t, pgstore.InTxForTest(ctx, store, func(ctx context.Context, tx pgx.Tx) error {
			return tx.QueryRow(ctx, "SELECT pg_backend_pid()").Scan(&pid)
		}))
		return pid
	}
	pid := backend()
	failures := map[string]struct {
		run    func(context.Context, pgx.Tx) error
		reason string
	}{
		// The server parses the statement before the BEGIN runs, so the
		// transaction never starts.
		"refused before the BEGIN": {
			run: func(ctx context.Context, tx pgx.Tx) error {
				_, err := tx.Exec(ctx, "SELECT * FROM no_such_table")
				return err
			},
			reason: "no_such_table",
		},
		// The statement fails as it runs, inside the transaction.
		"failed inside the transaction, Exec": {
			run: func(ctx context.Context, tx pgx.Tx) error {
				_, err := tx.Exec(ctx, "SELECT 1 / (0 * random())::int")
				return err
			},
			reason: "division by zero",
		},
		"failed inside the transaction, Query": {
			run: func(ctx context.Context, tx pgx.Tx) error {
				rows, err := tx.Query(ctx, "SELECT 1 / (0 * random())::int")
				if err != nil {
					return err
				}
				_, err = pgx.CollectRows(rows, pgx.RowTo[int])
				return err
			},
			reason: "division by zero",
		},
		"failed inside the transaction, QueryRow": {
			run: func(ctx context.Context, tx pgx.Tx) error {
				var v int
				return tx.QueryRow(ctx, "SELECT 1 / (0 * random())::int").Scan(&v)
			},
			reason: "division by zero",
		},
	}
	for name, failure := range failures {
		t.Run(name, func(t *testing.T) {
			err := pgstore.InTxForTest(ctx, store, failure.run)
			require.ErrorContains(t, err, failure.reason)
			// The pool's one connection came back out of the transaction, so
			// the next transaction runs on it.
			require.Equal(t, pid, backend())
		})
	}
}

func TestASerializationFailureOnTheFirstStatementIsRetried(t *testing.T) {
	store := newDataset(t)
	ctx := t.Context()
	attempts := 0
	require.NoError(t, pgstore.InTxForTest(ctx, store, func(ctx context.Context, tx pgx.Tx) error {
		attempts++
		if attempts == 1 {
			_, err := tx.Exec(ctx, `DO $$ BEGIN RAISE EXCEPTION 'conflict' USING ERRCODE = 'serialization_failure'; END $$`)
			return err
		}
		return nil
	}))
	require.Equal(t, 2, attempts)
}
