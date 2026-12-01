package pgstore

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
)

// datasetRecord is the dataset row.
type datasetRecord struct {
	id       string
	origin   storagev1.DatasetOrigin
	state    storagev1.DatasetState
	complete bool
	binding  datasetBinding
	// schemaVersion is the highest migration applied to the dataset.
	schemaVersion int
	// applied lists the migrations applied to the dataset, in the form of
	// appliedMigrations.
	applied string
	// now is the database server's clock when the row was read.
	now time.Time
	// encoding is the database's server encoding.
	encoding string
}

// lockMode says how a transaction locks the dataset row.
type lockMode string

const (
	lockNone lockMode = ""
	// lockShare is taken by every contract write and by ResolveOperation.
	lockShare lockMode = " FOR SHARE"
	// lockUpdate is taken by a change to the dataset row: an epoch advance,
	// a binding change or a state change.
	lockUpdate lockMode = " FOR UPDATE"
)

const datasetColumns = `dataset_id, origin, state, bootstrap_complete, installation_id, record_uid, switch_generation,
	key_fingerprint, binding_state, bound_at, (SELECT coalesce(max(version), 0) FROM schema_migrations),
	(SELECT coalesce(string_agg(format('%s %s %s', version, name, digest), ',' ORDER BY version), '') FROM schema_migrations),
	clock_timestamp(), current_setting('server_encoding')`

// readDataset reads the dataset row without locking it.
func readDataset(ctx context.Context, tx pgx.Tx) (datasetRecord, error) {
	return queryDataset(ctx, tx, lockNone)
}

// lockDatasetForUpdate reads the dataset row and locks it for a change. It is
// the first statement of the transactions that take it, so a change
// committed while the lock waited fails the transaction with a serialization
// failure, and the next attempt reads the changed row.
func lockDatasetForUpdate(ctx context.Context, tx pgx.Tx) (datasetRecord, error) {
	return queryDataset(ctx, tx, lockUpdate)
}

// lockDatasetForShare reads the dataset row and locks it against changes
// until the transaction ends. It is the first statement of every contract
// write, so the write's checks and its commit are linearized with every
// change to the dataset's fences: a change waits for the write, and a write
// that read the row before a change committed fails with a serialization
// failure and runs again.
func lockDatasetForShare(ctx context.Context, tx pgx.Tx) (datasetRecord, error) {
	return queryDataset(ctx, tx, lockShare)
}

func queryDataset(ctx context.Context, tx pgx.Tx, mode lockMode) (datasetRecord, error) {
	return scanDataset(tx.QueryRow(ctx, datasetQuery(mode)))
}

// datasetQuery reads the dataset row, locked as mode says.
func datasetQuery(mode lockMode) string {
	return `SELECT ` + datasetColumns + ` FROM dataset` + string(mode)
}

// scanDataset scans the row of datasetQuery.
func scanDataset(row pgx.Row) (datasetRecord, error) {
	var (
		record           datasetRecord
		origin, state    string
		binding          datasetBinding
		boundAt          *string
		bindingStateText string
	)
	err := row.Scan(
		&record.id, &origin, &state, &record.complete, &binding.installation, &binding.recordUID,
		&binding.generation, &binding.keyFingerprint, &bindingStateText, &boundAt, &record.schemaVersion, &record.applied,
		&record.now, &record.encoding)
	if errors.Is(err, pgx.ErrNoRows) {
		return datasetRecord{}, fmt.Errorf("%w: the dataset row is missing", storagev1.ErrIncompatible)
	}
	if err != nil {
		return datasetRecord{}, fmt.Errorf("read the dataset row: %w", err)
	}
	record.origin = storagev1.DatasetOrigin(origin)
	record.state = storagev1.DatasetState(state)
	binding.state = bindingStateText
	if binding.boundAt, err = decodeOptionalTime(boundAt); err != nil {
		return datasetRecord{}, err
	}
	if err := binding.validate(); err != nil {
		return datasetRecord{}, fmt.Errorf("invalid dataset binding: %w", err)
	}
	record.binding = binding
	record.now = record.now.UTC()
	return record, nil
}

// requireDataset checks that a request names this dataset.
func (r datasetRecord) requireDataset(datasetID string) error {
	if r.id != datasetID {
		return fmt.Errorf("%w: the request names dataset %q, this adapter serves %q",
			storagev1.ErrDatasetMismatch, datasetID, r.id)
	}
	return nil
}

// compatible reports whether the adapter can serve the dataset: its state
// is not incompatible, and the migrations applied to it are the ones the
// adapter embeds.
func (r datasetRecord) compatible() bool {
	return r.requireCompatible() == nil
}

// requireEncoding refuses a database whose server encoding is not UTF8.
// Orka's strings are UTF-8, and the adapter counts their bytes in SQL and in
// Go alike; another encoding would refuse or change some strings and count
// others differently.
func requireEncoding(encoding string) error {
	if encoding != "UTF8" {
		return fmt.Errorf("%w: the database encoding is %s; the adapter serves only a UTF8 database",
			storagev1.ErrIncompatible, encoding)
	}
	return nil
}

// requireCompatible refuses every call on a dataset the adapter cannot serve.
func (r datasetRecord) requireCompatible() error {
	if err := requireEncoding(r.encoding); err != nil {
		return err
	}
	if r.state == storagev1.DatasetIncompatible {
		return fmt.Errorf("%w: the dataset is incompatible with this adapter", storagev1.ErrIncompatible)
	}
	if r.schemaVersion != SchemaVersion() {
		return fmt.Errorf("%w: the dataset has schema version %d, this adapter serves %d",
			storagev1.ErrIncompatible, r.schemaVersion, SchemaVersion())
	}
	if r.applied != appliedMigrations {
		return fmt.Errorf("%w: the migrations applied to the dataset differ from the ones this adapter embeds",
			storagev1.ErrIncompatible)
	}
	return nil
}

// requireReady refuses a new change while the dataset is migrating or
// importing.
func (r datasetRecord) requireReady() error {
	if r.state != storagev1.DatasetReady {
		return storagev1.NotReadyErrorf("the dataset is %s", r.state)
	}
	return nil
}

// bumpGuard records a change to the dataset row's fences, so every
// transaction that read the row before the change and has not committed
// fails and runs again.
func bumpGuard(ctx context.Context, tx pgx.Tx) error {
	if _, err := tx.Exec(ctx, `UPDATE dataset SET guard_generation = guard_generation + 1`); err != nil {
		return fmt.Errorf("update the dataset guard: %w", err)
	}
	return nil
}
