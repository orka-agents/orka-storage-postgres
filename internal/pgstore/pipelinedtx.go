package pgstore

import (
	"context"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// pipelinedTx is a transaction on conn that begins with its first
// statement. pgx sends the BEGIN in one pipeline with that statement
// (pgx.Batch.BeginTx), so the BEGIN adds no round trip to the database. From
// then on every call goes to pgx's own transaction. A transaction that runs
// no statement sends nothing.
//
// Exec, Query, QueryRow and SendBatch carry the BEGIN. CopyFrom, Prepare and
// Begin send it on its own first. LargeObjects needs a statement before it.
type pipelinedTx struct {
	conn    *pgx.Conn
	options pgx.TxOptions
	// tx is pgx's transaction, once the BEGIN has been sent.
	tx pgx.Tx
	// ended is set by a Commit or Rollback before any statement.
	ended bool
}

var _ pgx.Tx = (*pipelinedTx)(nil)

// start sends the BEGIN and then the queued queries of batch, in one
// pipeline, and returns the results of the queued queries.
func (t *pipelinedTx) start(ctx context.Context, batch *pgx.Batch) pgx.BatchResults {
	pipelined := &pgx.Batch{}
	pipelined.BeginTx(t.options)
	pipelined.QueuedQueries = append(pipelined.QueuedQueries, batch.QueuedQueries...)
	results := t.conn.SendBatch(ctx, pipelined)
	t.tx = results.Tx()
	// The BEGIN's result is the batch's first. An error there is the batch's
	// error, which every later result returns too.
	_, _ = results.Exec()
	return results
}

// startWith sends the BEGIN with one statement.
func (t *pipelinedTx) startWith(ctx context.Context, sql string, args []any) pgx.BatchResults {
	batch := &pgx.Batch{}
	batch.Queue(sql, args...)
	return t.start(ctx, batch)
}

// begun returns pgx's transaction, sending the BEGIN on its own if no
// statement has carried it yet.
func (t *pipelinedTx) begun(ctx context.Context) (pgx.Tx, error) {
	if t.tx != nil {
		return t.tx, nil
	}
	if t.ended {
		return nil, pgx.ErrTxClosed
	}
	tx, err := t.conn.BeginTx(ctx, t.options)
	if err != nil {
		return nil, err
	}
	t.tx = tx
	return tx, nil
}

func (t *pipelinedTx) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	if t.tx != nil {
		return t.tx.Exec(ctx, sql, args...)
	}
	if t.ended {
		return pgconn.CommandTag{}, pgx.ErrTxClosed
	}
	results := t.startWith(ctx, sql, args)
	tag, err := results.Exec()
	if closeErr := results.Close(); err == nil {
		err = closeErr
	}
	return tag, err
}

func (t *pipelinedTx) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	if t.tx != nil {
		return t.tx.Query(ctx, sql, args...)
	}
	if t.ended {
		return nil, pgx.ErrTxClosed
	}
	results := t.startWith(ctx, sql, args)
	rows, err := results.Query()
	if err != nil {
		_ = results.Close()
		return nil, err
	}
	return &pipelinedRows{Rows: rows, results: results}, nil
}

func (t *pipelinedTx) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	if t.tx != nil {
		return t.tx.QueryRow(ctx, sql, args...)
	}
	if t.ended {
		return errRow{err: pgx.ErrTxClosed}
	}
	results := t.startWith(ctx, sql, args)
	return pipelinedRow{row: results.QueryRow(), results: results}
}

func (t *pipelinedTx) SendBatch(ctx context.Context, batch *pgx.Batch) pgx.BatchResults {
	if t.tx != nil {
		return t.tx.SendBatch(ctx, batch)
	}
	if t.ended {
		return pgx.FailedBatchResults(batch, pgx.ErrTxClosed)
	}
	return t.start(ctx, batch)
}

func (t *pipelinedTx) CopyFrom(
	ctx context.Context, table pgx.Identifier, columns []string, source pgx.CopyFromSource,
) (int64, error) {
	tx, err := t.begun(ctx)
	if err != nil {
		return 0, err
	}
	return tx.CopyFrom(ctx, table, columns, source)
}

func (t *pipelinedTx) Prepare(ctx context.Context, name, sql string) (*pgconn.StatementDescription, error) {
	tx, err := t.begun(ctx)
	if err != nil {
		return nil, err
	}
	return tx.Prepare(ctx, name, sql)
}

func (t *pipelinedTx) Begin(ctx context.Context) (pgx.Tx, error) {
	tx, err := t.begun(ctx)
	if err != nil {
		return nil, err
	}
	return tx.Begin(ctx)
}

// LargeObjects returns the transaction's large objects. It has no context
// to send the BEGIN with, so a statement must run before it.
func (t *pipelinedTx) LargeObjects() pgx.LargeObjects {
	if t.tx == nil {
		return pgx.LargeObjects{}
	}
	return t.tx.LargeObjects()
}

func (t *pipelinedTx) Conn() *pgx.Conn { return t.conn }

func (t *pipelinedTx) Commit(ctx context.Context) error {
	if t.tx != nil {
		return t.tx.Commit(ctx)
	}
	return t.end()
}

func (t *pipelinedTx) Rollback(ctx context.Context) error {
	if t.tx != nil {
		return t.tx.Rollback(ctx)
	}
	return t.end()
}

// end ends a transaction that sent no statement, so nothing reaches the
// server.
func (t *pipelinedTx) end() error {
	if t.ended {
		return pgx.ErrTxClosed
	}
	t.ended = true
	return nil
}

// pipelinedRows are the rows of a transaction's first statement. They close
// its pipeline when they are read to the end or closed, so the transaction
// can run its next statement.
type pipelinedRows struct {
	pgx.Rows
	results pgx.BatchResults
	closed  bool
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
	if r.closed {
		return
	}
	r.closed = true
	r.Rows.Close()
	r.err = r.results.Close()
}

func (r *pipelinedRows) Err() error {
	if err := r.Rows.Err(); err != nil {
		return err
	}
	return r.err
}

// pipelinedRow is the row of a transaction's first statement. Scan closes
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
