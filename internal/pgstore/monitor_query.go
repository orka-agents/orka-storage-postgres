package pgstore

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
)

// Repository monitor lists page with an offset cursor, as the SQLite engine
// does: the cursor is the number of rows the earlier pages returned.
const (
	defaultMonitorPage = 20
	maxMonitorPage     = 200
)

func monitorPageLimit(limit int) int {
	if limit <= 0 {
		return defaultMonitorPage
	}
	return min(limit, maxMonitorPage)
}

func parseOffsetCursor(cursor string) (int64, error) {
	if cursor == "" {
		return 0, nil
	}
	offset, err := strconv.ParseInt(cursor, 10, 64)
	if err != nil || offset < 0 {
		return 0, storagev1.ValidationErrorf("invalid cursor")
	}
	return offset, nil
}

// monitorQuery builds one SELECT over a monitor table and its arguments.
type monitorQuery struct {
	sql  strings.Builder
	args []any
}

// newMonitorQuery starts a query of the rows of one namespace.
func newMonitorQuery(selectSQL, namespace string) *monitorQuery {
	q := &monitorQuery{}
	q.sql.WriteString(selectSQL)
	q.sql.WriteString(" WHERE monitor_namespace = " + q.arg(namespace))
	return q
}

// arg adds an argument and returns its placeholder.
func (q *monitorQuery) arg(value any) string {
	q.args = append(q.args, value)
	return "$" + strconv.Itoa(len(q.args))
}

// monitorFilter adds an equality condition unless value is its zero value.
func monitorFilter[T comparable](q *monitorQuery, column string, value T) {
	var zero T
	if value == zero {
		return
	}
	q.sql.WriteString(" AND " + column + " = " + q.arg(value))
}

// rowScanner is a pgx.Row or pgx.Rows.
type rowScanner interface {
	Scan(dest ...any) error
}

// readMonitorRecord reads the one row q selects, or ErrNotFound.
func readMonitorRecord[T any](ctx context.Context, s *Store, method string, scan func(rowScanner) (T, error),
	query string, args ...any,
) (*T, error) {
	var value T
	err := s.read(ctx, method, func(ctx context.Context, tx pgx.Tx) error {
		var err error
		value, err = scan(tx.QueryRow(ctx, query, args...))
		if errors.Is(err, pgx.ErrNoRows) {
			return storagev1.ErrNotFound
		}
		return err
	})
	if err != nil {
		return nil, err
	}
	return &value, nil
}

// readMonitorPage reads one page of q in orderBy order and returns the
// cursor of the next page, or "" after a short page.
func readMonitorPage[T any](ctx context.Context, s *Store, method string, q *monitorQuery, orderBy, cursor string,
	limit int, scan func(rowScanner) (T, error),
) ([]T, string, error) {
	offset, err := parseOffsetCursor(cursor)
	if err != nil {
		return nil, "", err
	}
	limit = monitorPageLimit(limit)
	q.sql.WriteString(" ORDER BY " + orderBy + " LIMIT " + q.arg(int64(limit)) + " OFFSET " + q.arg(offset))
	var values []T
	err = s.read(ctx, method, func(ctx context.Context, tx pgx.Tx) error {
		values = nil
		rows, err := tx.Query(ctx, q.sql.String(), q.args...)
		if err != nil {
			return fmt.Errorf("%s: %w", method, err)
		}
		defer rows.Close()
		for rows.Next() {
			value, err := scan(rows)
			if err != nil {
				return fmt.Errorf("%s: %w", method, err)
			}
			values = append(values, value)
		}
		return rows.Err()
	})
	if err != nil {
		return nil, "", err
	}
	next := ""
	if len(values) == limit {
		next = strconv.FormatInt(offset+int64(len(values)), 10)
	}
	return values, next, nil
}

// timeColumn scans an orka_time into a time.Time.
type timeColumn struct{ t *time.Time }

func (c timeColumn) Scan(src any) error {
	text, err := columnText(src)
	if err != nil {
		return err
	}
	*c.t, err = decodeTime(text)
	return err
}

// optionalTimeColumn scans a nullable orka_time into a *time.Time.
type optionalTimeColumn struct{ t **time.Time }

func (c optionalTimeColumn) Scan(src any) error {
	if src == nil {
		*c.t = nil
		return nil
	}
	text, err := columnText(src)
	if err != nil {
		return err
	}
	t, err := decodeTime(text)
	if err != nil {
		return err
	}
	*c.t = &t
	return nil
}

func columnText(src any) (string, error) {
	switch value := src.(type) {
	case string:
		return value, nil
	case []byte:
		return string(value), nil
	default:
		return "", fmt.Errorf("an orka_time column holds %T", src)
	}
}

// timeArgs encodes the times of one statement, keeping the first error.
type timeArgs struct{ err error }

func (a *timeArgs) at(t time.Time) string {
	encoded, err := encodeTime(t)
	if err != nil && a.err == nil {
		a.err = err
	}
	return encoded
}

func (a *timeArgs) optional(t *time.Time) *string {
	encoded, err := encodeOptionalTime(t)
	if err != nil && a.err == nil {
		a.err = err
	}
	return encoded
}

// conflictOnUnique reports a unique violation of a record's own keys as
// ErrConflict. Every other error passes through unchanged, so a
// serialization failure is still retried.
func conflictOnUnique(err error, what string) error {
	if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok && pgErr.Code == codeUniqueViolation &&
		pgErr.ConstraintName != "operation_receipts_pkey" {
		return storagev1.ConflictErrorf("%s: %s", what, pgErr.ConstraintName)
	}
	return err
}

// insertRecord runs an INSERT ... ON CONFLICT DO NOTHING and refuses with
// ErrConflict a record that one of its table's keys already holds.
func insertRecord(ctx context.Context, tx pgx.Tx, what, statement string, args ...any) error {
	tag, err := tx.Exec(ctx, statement+` ON CONFLICT DO NOTHING`, args...)
	if err != nil {
		return fmt.Errorf("create %s: %w", what, err)
	}
	if tag.RowsAffected() != 1 {
		return storagev1.ConflictErrorf("%s conflicts with a stored one", what)
	}
	return nil
}

// updateRecord runs an UPDATE of one record and returns ErrNotFound when it
// matched none, if mustExist.
func updateRecord(ctx context.Context, tx pgx.Tx, what string, mustExist bool, statement string, args ...any) error {
	tag, err := tx.Exec(ctx, statement, args...)
	if err != nil {
		if conflict := conflictOnUnique(err, what); conflict != err {
			return conflict
		}
		return fmt.Errorf("update %s: %w", what, err)
	}
	if mustExist && tag.RowsAffected() == 0 {
		return storagev1.ErrNotFound
	}
	return nil
}

// writeRecord runs a write of one record that fills defaults and times into
// the record its caller passed. prepare validates a copy of the record and
// fills what follows from the request alone; fill sets what follows from the
// write's database time. The receipt keeps only that time, so a replay
// writes back what the original write did without keeping the record's
// content. body stores the prepared record; it may run more than once.
func writeRecord[T any](ctx context.Context, s *Store, method string, record *T, prepare func(*T) error,
	fill func(*T, time.Time), body func(context.Context, pgx.Tx, *T) error,
) error {
	if record == nil {
		return storagev1.ValidationErrorf("%s requires a record", method)
	}
	request := *record
	now, err := writeOperation(ctx, s, method, nil, func(ctx context.Context, tx pgx.Tx, now time.Time) (time.Time, error) {
		prepared := request
		if err := prepare(&prepared); err != nil {
			return time.Time{}, err
		}
		fill(&prepared, now)
		return now, body(ctx, tx, &prepared)
	})
	if err != nil {
		return err
	}
	if err := prepare(record); err != nil {
		return err
	}
	fill(record, now)
	return nil
}

// noPreparation is the prepare step of a record that needs none.
func noPreparation[T any](*T) error { return nil }
