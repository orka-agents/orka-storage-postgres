package pgstore

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// beginSQL is the BEGIN statement of a transaction with options.
func beginSQL(options pgx.TxOptions) string {
	sql := "begin isolation level " + string(options.IsoLevel)
	if options.AccessMode != "" {
		sql += " " + string(options.AccessMode)
	}
	return sql
}

// pipelinedTx is a transaction on conn whose BEGIN is sent in one pipeline
// with its first statement, so the BEGIN adds no round trip to the database.
// A transaction that runs no statement sends nothing.
//
// It serves the statements the Store's transactions run: Exec, Query,
// QueryRow and SendBatch. CopyFrom and Prepare send the BEGIN on its own
// first; nested transactions are not supported.
type pipelinedTx struct {
	conn   *pgx.Conn
	begin  string
	begun  bool
	closed bool
}

var _ pgx.Tx = (*pipelinedTx)(nil)

// errTxClosed is returned by a statement after the transaction ended.
var errTxClosed = pgx.ErrTxClosed

// start sends the BEGIN and then the queued queries of batch, in one
// pipeline, and returns the results of the queued queries.
func (tx *pipelinedTx) start(ctx context.Context, batch *pgx.Batch) pgx.BatchResults {
	pipelined := &pgx.Batch{QueuedQueries: make([]*pgx.QueuedQuery, 0, len(batch.QueuedQueries)+1)}
	pipelined.Queue(tx.begin)
	pipelined.QueuedQueries = append(pipelined.QueuedQueries, batch.QueuedQueries...)
	// The BEGIN may have run even if its result is lost, so the transaction
	// counts as begun and ends with a ROLLBACK or COMMIT.
	tx.begun = true
	results := tx.conn.SendBatch(ctx, pipelined)
	// An error here is the batch's error: every later result returns it too.
	_, _ = results.Exec()
	return results
}

// startOne sends the BEGIN with one statement.
func (tx *pipelinedTx) startOne(ctx context.Context, sql string, args []any) pgx.BatchResults {
	batch := &pgx.Batch{}
	batch.Queue(sql, args...)
	return tx.start(ctx, batch)
}

// ensureBegun sends the BEGIN on its own, for the statements that cannot
// carry it.
func (tx *pipelinedTx) ensureBegun(ctx context.Context) error {
	if tx.closed {
		return errTxClosed
	}
	if tx.begun {
		return nil
	}
	tx.begun = true
	_, err := tx.conn.Exec(ctx, tx.begin)
	return err
}

func (tx *pipelinedTx) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	if tx.closed {
		return pgconn.CommandTag{}, errTxClosed
	}
	if tx.begun {
		return tx.conn.Exec(ctx, sql, args...)
	}
	results := tx.startOne(ctx, sql, args)
	tag, err := results.Exec()
	if closeErr := results.Close(); err == nil {
		err = closeErr
	}
	return tag, err
}

func (tx *pipelinedTx) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	if tx.closed {
		return nil, errTxClosed
	}
	if tx.begun {
		return tx.conn.Query(ctx, sql, args...)
	}
	results := tx.startOne(ctx, sql, args)
	rows, err := results.Query()
	if err != nil {
		_ = results.Close()
		return nil, err
	}
	return &pipelinedRows{Rows: rows, results: results}, nil
}

func (tx *pipelinedTx) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	if tx.closed {
		return errRow{err: errTxClosed}
	}
	if tx.begun {
		return tx.conn.QueryRow(ctx, sql, args...)
	}
	results := tx.startOne(ctx, sql, args)
	return pipelinedRow{row: results.QueryRow(), results: results}
}

func (tx *pipelinedTx) SendBatch(ctx context.Context, batch *pgx.Batch) pgx.BatchResults {
	if tx.closed {
		return errBatchResults{err: errTxClosed}
	}
	if tx.begun {
		return tx.conn.SendBatch(ctx, batch)
	}
	return tx.start(ctx, batch)
}

func (tx *pipelinedTx) CopyFrom(
	ctx context.Context, table pgx.Identifier, columns []string, source pgx.CopyFromSource,
) (int64, error) {
	if err := tx.ensureBegun(ctx); err != nil {
		return 0, err
	}
	return tx.conn.CopyFrom(ctx, table, columns, source)
}

func (tx *pipelinedTx) Prepare(ctx context.Context, name, sql string) (*pgconn.StatementDescription, error) {
	if err := tx.ensureBegun(ctx); err != nil {
		return nil, err
	}
	return tx.conn.Prepare(ctx, name, sql)
}

// Begin would start a nested transaction, which no Store transaction uses.
func (tx *pipelinedTx) Begin(context.Context) (pgx.Tx, error) {
	return nil, errors.New("pgstore: nested transactions are not supported")
}

// LargeObjects is not supported: no Store transaction uses large objects.
func (tx *pipelinedTx) LargeObjects() pgx.LargeObjects { return pgx.LargeObjects{} }

func (tx *pipelinedTx) Conn() *pgx.Conn { return tx.conn }

// Commit commits the transaction, as pgx's own transactions do: a COMMIT
// that the server answers with ROLLBACK is pgx.ErrTxCommitRollback, and a
// failed COMMIT that leaves the connection in a transaction closes it.
func (tx *pipelinedTx) Commit(ctx context.Context) error {
	if tx.closed {
		return errTxClosed
	}
	tx.closed = true
	if !tx.begun {
		return nil
	}
	tag, err := tx.conn.Exec(ctx, "commit")
	if err != nil {
		if tx.conn.PgConn().TxStatus() != 'I' {
			_ = tx.conn.Close(ctx)
		}
		return err
	}
	if tag.String() == "ROLLBACK" {
		return pgx.ErrTxCommitRollback
	}
	return nil
}

// Rollback rolls the transaction back. A failed ROLLBACK leaves the
// connection in an unknown state, so it closes the connection.
func (tx *pipelinedTx) Rollback(ctx context.Context) error {
	if tx.closed {
		return errTxClosed
	}
	tx.closed = true
	if !tx.begun {
		return nil
	}
	if _, err := tx.conn.Exec(ctx, "rollback"); err != nil {
		_ = tx.conn.Close(ctx)
		return err
	}
	return nil
}

// pipelinedRows are the rows of a transaction's first statement. They end
// its pipeline when they are read to the end or closed.
type pipelinedRows struct {
	pgx.Rows
	results pgx.BatchResults
	ended   bool
	err     error
}

func (r *pipelinedRows) Next() bool {
	if r.Rows.Next() {
		return true
	}
	r.Close()
	return false
}

func (r *pipelinedRows) Close() {
	if r.ended {
		return
	}
	r.ended = true
	r.Rows.Close()
	r.err = r.results.Close()
}

func (r *pipelinedRows) Err() error {
	if err := r.Rows.Err(); err != nil {
		return err
	}
	return r.err
}

// pipelinedRow is the row of a transaction's first statement. Scan ends
// its pipeline.
type pipelinedRow struct {
	row     pgx.Row
	results pgx.BatchResults
}

func (r pipelinedRow) Scan(dest ...any) error {
	err := r.row.Scan(dest...)
	if closeErr := r.results.Close(); err == nil {
		err = closeErr
	}
	return err
}

// errRow is a row that failed before it was read.
type errRow struct{ err error }

func (r errRow) Scan(...any) error { return r.err }

// errBatchResults are the results of a batch that was not sent.
type errBatchResults struct{ err error }

func (r errBatchResults) Exec() (pgconn.CommandTag, error) { return pgconn.CommandTag{}, r.err }
func (r errBatchResults) Query() (pgx.Rows, error)         { return nil, r.err }
func (r errBatchResults) QueryRow() pgx.Row                { return errRow(r) }
func (r errBatchResults) Close() error                     { return r.err }
func (r errBatchResults) Tx() pgx.Tx                       { return nil }
