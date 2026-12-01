package pgstore

import (
	"context"

	"github.com/jackc/pgx/v5"
	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
)

// SetDatasetStateForTest moves the dataset to state as a migration does.
func SetDatasetStateForTest(ctx context.Context, s *Store, state storagev1.DatasetState) error {
	return s.inTx(ctx, s.control, readWrite, func(ctx context.Context, tx pgx.Tx) error {
		return setDatasetState(ctx, tx, state)
	})
}

// MigrateToVersionForTest creates or upgrades the dataset in schema to
// version, an earlier version than this adapter serves.
func MigrateToVersionForTest(ctx context.Context, conn *pgx.Conn, schema string, version int) error {
	return migrateWith(ctx, conn, schema, migrations[:version])
}

// MigrateAnyEncodingForTest is Migrate without its check of the database
// encoding, so a test can place a dataset in a database Migrate refuses.
func MigrateAnyEncodingForTest(ctx context.Context, conn *pgx.Conn, schema string) error {
	return migrateWith(ctx, conn, schema, migrations)
}

// GatewaySessionCleanupOperationForTest returns the operation ID and digest
// of a Gateway Session's retention cleanup.
var GatewaySessionCleanupOperationForTest = gatewaySessionCleanupOperation
