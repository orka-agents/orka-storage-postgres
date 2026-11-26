package pgstore

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"embed"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/fnv"
	"io/fs"
	"path"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
)

//go:embed schema/*.sql
var schemaFiles embed.FS

// migration is one schema file. Once a file has been released it never
// changes; its digest is recorded with the version, and Migrate refuses a
// dataset whose recorded digest differs.
type migration struct {
	version int
	name    string
	sql     string
	digest  string
}

// migrations are the schema files in version order.
var migrations = mustLoadMigrations(schemaFiles, "schema")

// appliedMigrations is what a dataset the adapter can serve records in
// schema_migrations: "version name digest" for each migration, in version
// order, joined by commas. The dataset query builds the same string.
var appliedMigrations = func() string {
	applied := make([]string, len(migrations))
	for i, m := range migrations {
		applied[i] = fmt.Sprintf("%d %s %s", m.version, m.name, m.digest)
	}
	return strings.Join(applied, ",")
}()

// migrationLockTimeout bounds how long one migration statement waits for a
// lock, so a migration cannot stall behind a long reader.
const migrationLockTimeout = "10s"

func mustLoadMigrations(fsys fs.FS, dir string) []migration {
	loaded, err := loadMigrations(fsys, dir)
	if err != nil {
		panic(err)
	}
	return loaded
}

// loadMigrations reads files named NNNN_name.sql, numbered from 1 without
// gaps.
func loadMigrations(fsys fs.FS, dir string) ([]migration, error) {
	entries, err := fs.ReadDir(fsys, dir)
	if err != nil {
		return nil, err
	}
	var loaded []migration
	for _, entry := range entries {
		file := entry.Name()
		base, ok := strings.CutSuffix(file, ".sql")
		number, name, found := strings.Cut(base, "_")
		version, convErr := strconv.Atoi(number)
		if !ok || !found || convErr != nil || len(number) != 4 || name == "" {
			return nil, fmt.Errorf("schema file %q is not named NNNN_name.sql", file)
		}
		if version != len(loaded)+1 {
			return nil, fmt.Errorf("schema file %q is version %d, want %d", file, version, len(loaded)+1)
		}
		body, err := fs.ReadFile(fsys, path.Join(dir, file))
		if err != nil {
			return nil, err
		}
		sum := sha256.Sum256(body)
		loaded = append(loaded, migration{version: version, name: name, sql: string(body), digest: hex.EncodeToString(sum[:])})
	}
	if len(loaded) == 0 {
		return nil, errors.New("no schema files")
	}
	return loaded, nil
}

// SchemaVersion is the schema version this adapter creates and serves.
func SchemaVersion() int {
	return len(migrations)
}

// Migrate creates the dataset in schema, or upgrades it to SchemaVersion, on
// conn: one dedicated session, never a connection a transaction-pooling proxy
// shares. It holds a session advisory lock for the whole run, so migrators
// serialize; PostgreSQL releases the lock if the session ends. An upgrade
// puts the dataset in the migrating state first, under the lock epoch
// advances take, so writes in progress finish and new writes are refused
// with ErrNotReady until it is ready again. A crash leaves the dataset
// migrating until Migrate runs again. Migrate leaves conn's search_path set
// to schema and its synchronous_commit on. It refuses a database whose
// encoding is not UTF8 with ErrIncompatible.
func Migrate(ctx context.Context, conn *pgx.Conn, schema string) error {
	var encoding string
	if err := conn.QueryRow(ctx, `SELECT current_setting('server_encoding')`).Scan(&encoding); err != nil {
		return fmt.Errorf("read the database encoding: %w", err)
	}
	if err := requireEncoding(encoding); err != nil {
		return err
	}
	return migrateWith(ctx, conn, schema, migrations)
}

// migrateWith is Migrate with the schema files in set, the first of
// migrations. Tests pass fewer to create a dataset at an earlier version.
func migrateWith(ctx context.Context, conn *pgx.Conn, schema string, set []migration) (err error) {
	if schema == "" {
		return errors.New("pgstore: a dataset schema is required")
	}
	// The dataset's identity and migration ledger are acknowledged only once
	// they are flushed, as the serving pools' writes are, whatever the
	// database or role default.
	if _, err := conn.Exec(ctx, `SET synchronous_commit TO on`); err != nil {
		return fmt.Errorf("wait for the commit flush: %w", err)
	}
	key := migrationLockKey(schema)
	if _, err := conn.Exec(ctx, `SELECT pg_advisory_lock($1)`, key); err != nil {
		return fmt.Errorf("take the migration lock: %w", err)
	}
	defer func() {
		unlockCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), rollbackDeadline)
		defer cancel()
		if _, unlockErr := conn.Exec(unlockCtx, `SELECT pg_advisory_unlock($1)`, key); unlockErr != nil && err == nil {
			err = fmt.Errorf("release the migration lock: %w", unlockErr)
		}
	}()
	identifier := pgx.Identifier{schema}.Sanitize()
	if _, err := conn.Exec(ctx, `CREATE SCHEMA IF NOT EXISTS `+identifier); err != nil {
		return fmt.Errorf("create schema %s: %w", identifier, err)
	}
	if _, err := conn.Exec(ctx, `SET search_path TO `+identifier); err != nil {
		return fmt.Errorf("use schema %s: %w", identifier, err)
	}
	var exists bool
	if err := conn.QueryRow(ctx, `SELECT to_regclass('schema_migrations') IS NOT NULL`).Scan(&exists); err != nil {
		return fmt.Errorf("look for an existing dataset: %w", err)
	}
	if !exists {
		return createDataset(ctx, conn, set)
	}
	return upgradeDataset(ctx, conn, set)
}

// migrationLockKey derives the advisory lock key of a schema's migrations.
func migrationLockKey(schema string) int64 {
	hash := fnv.New64a()
	_, _ = hash.Write([]byte("orka-storage-postgres migrate\x00" + schema))
	return int64(hash.Sum64())
}

// createDataset applies every schema file of set and creates the dataset row
// in one transaction, so no one sees a half-created dataset.
func createDataset(ctx context.Context, conn *pgx.Conn, set []migration) error {
	return pgx.BeginFunc(ctx, conn, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `CREATE TABLE schema_migrations (
			version integer PRIMARY KEY,
			name text COLLATE "C" NOT NULL,
			digest text COLLATE "C" NOT NULL,
			applied_at timestamptz NOT NULL DEFAULT clock_timestamp()
		)`); err != nil {
			return fmt.Errorf("create schema_migrations: %w", err)
		}
		for _, m := range set {
			if err := applyMigration(ctx, tx, m); err != nil {
				return err
			}
		}
		var now time.Time
		if err := tx.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&now); err != nil {
			return fmt.Errorf("read the database clock: %w", err)
		}
		createdAt, err := encodeTime(now)
		if err != nil {
			return err
		}
		id, err := newDatasetID()
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `INSERT INTO dataset (dataset_id, origin, state, created_at) VALUES ($1, $2, $3, $4)`,
			id, string(storagev1.DatasetOriginNew), string(storagev1.DatasetReady), createdAt); err != nil {
			return fmt.Errorf("create the dataset row: %w", err)
		}
		return nil
	})
}

// upgradeDataset applies the schema files of set a dataset lacks.
func upgradeDataset(ctx context.Context, conn *pgx.Conn, set []migration) error {
	rows, err := conn.Query(ctx, `SELECT version, name, digest FROM schema_migrations ORDER BY version`)
	if err != nil {
		return fmt.Errorf("read applied migrations: %w", err)
	}
	applied, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (migration, error) {
		var m migration
		err := row.Scan(&m.version, &m.name, &m.digest)
		return m, err
	})
	if err != nil {
		return fmt.Errorf("read applied migrations: %w", err)
	}
	for i, m := range applied {
		if m.version != i+1 {
			return fmt.Errorf("%w: applied migrations are not contiguous at version %d", storagev1.ErrIncompatible, m.version)
		}
		if m.version > len(set) {
			return fmt.Errorf("%w: the dataset has schema version %d, newer than this adapter's %d",
				storagev1.ErrIncompatible, len(applied), len(set))
		}
		if known := set[i]; m.name != known.name || m.digest != known.digest {
			return fmt.Errorf("%w: applied migration %d (%s) differs from this adapter's %s",
				storagev1.ErrIncompatible, m.version, m.name, known.name)
		}
	}
	var state string
	if err := conn.QueryRow(ctx, `SELECT state FROM dataset`).Scan(&state); err != nil {
		return fmt.Errorf("read the dataset state: %w", err)
	}
	switch storagev1.DatasetState(state) {
	case storagev1.DatasetReady, storagev1.DatasetMigrating:
	default:
		return fmt.Errorf("%w: the dataset is %s and cannot be migrated", storagev1.ErrNotReady, state)
	}
	pending := set[len(applied):]
	if len(pending) > 0 {
		if err := pgx.BeginFunc(ctx, conn, func(tx pgx.Tx) error {
			return setDatasetState(ctx, tx, storagev1.DatasetMigrating)
		}); err != nil {
			return err
		}
	}
	for _, m := range pending {
		if err := pgx.BeginFunc(ctx, conn, func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, `SET LOCAL lock_timeout = '`+migrationLockTimeout+`'`); err != nil {
				return err
			}
			return applyMigration(ctx, tx, m)
		}); err != nil {
			return err
		}
	}
	if len(pending) == 0 && storagev1.DatasetState(state) == storagev1.DatasetReady {
		return nil
	}
	return pgx.BeginFunc(ctx, conn, func(tx pgx.Tx) error {
		return setDatasetState(ctx, tx, storagev1.DatasetReady)
	})
}

func applyMigration(ctx context.Context, tx pgx.Tx, m migration) error {
	if _, err := tx.Exec(ctx, m.sql); err != nil {
		return fmt.Errorf("apply migration %04d_%s: %w", m.version, m.name, err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO schema_migrations (version, name, digest) VALUES ($1, $2, $3)`,
		m.version, m.name, m.digest); err != nil {
		return fmt.Errorf("record migration %04d_%s: %w", m.version, m.name, err)
	}
	return nil
}

// setDatasetState moves the dataset to state under the lock epoch advances
// take, so writes holding the dataset row finish first and later writes see
// the new state.
func setDatasetState(ctx context.Context, tx pgx.Tx, state storagev1.DatasetState) error {
	if _, err := tx.Exec(ctx, `SELECT 1 FROM dataset FOR UPDATE`); err != nil {
		return fmt.Errorf("lock the dataset row: %w", err)
	}
	if _, err := tx.Exec(ctx, `UPDATE dataset SET state = $1, guard_generation = guard_generation + 1`,
		string(state)); err != nil {
		return fmt.Errorf("set the dataset state to %s: %w", state, err)
	}
	return nil
}

// newDatasetID returns a random UUID.
func newDatasetID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	h := hex.EncodeToString(b[:])
	return h[0:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:32], nil
}
