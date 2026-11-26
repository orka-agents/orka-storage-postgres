package pgstore_test

import (
	"testing"

	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
	"github.com/stretchr/testify/require"

	"github.com/orka-agents/orka-storage-postgres/internal/pgstore"
	"github.com/orka-agents/orka-storage-postgres/internal/pgtest"
)

// Migrate refuses a database whose encoding is not UTF8, before it creates
// anything there.
func TestMigrateRefusesANonUTF8Database(t *testing.T) {
	dsn := pgtest.NewDatabase(t, pgtest.DSN(t), "SQL_ASCII")
	schema := pgtest.NewSchema(t, dsn)
	conn := pgtest.Conn(t, dsn)
	err := pgstore.Migrate(t.Context(), conn, schema)
	require.ErrorIs(t, err, storagev1.ErrIncompatible)
	require.ErrorContains(t, err, "SQL_ASCII")
	var created bool
	require.NoError(t, conn.QueryRow(t.Context(),
		`SELECT EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = $1)`, schema).Scan(&created))
	require.False(t, created, "Migrate created the dataset schema")
}

// A dataset in a database whose encoding is not UTF8 is not served: it
// describes itself as incompatible, its health check fails, and every call
// is refused.
func TestADatasetInANonUTF8DatabaseIsNotServed(t *testing.T) {
	dsn := pgtest.NewDatabase(t, pgtest.DSN(t), "SQL_ASCII")
	schema := pgtest.NewSchema(t, dsn)
	require.NoError(t, pgstore.MigrateAnyEncodingForTest(t.Context(), pgtest.Conn(t, dsn), schema))
	store := openStore(t, datasetLocation{dsn: dsn, schema: schema})

	info, err := store.Describe(t.Context())
	require.NoError(t, err)
	require.Equal(t, storagev1.DatasetIncompatible, info.State)
	require.ErrorIs(t, store.HealthCheck(t.Context()), storagev1.ErrIncompatible)
	_, err = store.GetResult(t.Context(), "tenant-a", "task-1")
	require.ErrorIs(t, err, storagev1.ErrIncompatible)
	fence := storagev1.ControllerEpochFence{Name: storagev1.DefaultControllerEpochName, Epoch: 1, HolderID: "holder-a"}
	require.ErrorIs(t, store.SaveResult(writeContext(t, store, fence, "SaveResult"), "tenant-a", "task-1", []byte("result")),
		storagev1.ErrIncompatible)
}
