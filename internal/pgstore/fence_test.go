package pgstore_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
	"github.com/orka-agents/orka/pkg/storage/v1/storagetest"
	"github.com/stretchr/testify/require"

	"github.com/orka-agents/orka-storage-postgres/internal/pgstore"
	"github.com/orka-agents/orka-storage-postgres/internal/pgtest"
)

// advance moves the dataset's controller epoch to 1, held by holder-a, and
// returns its fence.
func advance(t *testing.T, store *pgstore.Store) storagev1.ControllerEpochFence {
	t.Helper()
	const epoch, holder = 1, "holder-a"
	_, err := store.AdvanceControllerEpoch(t.Context(), advanceRequest(t, store, epoch, holder))
	require.NoError(t, err)
	return storagev1.ControllerEpochFence{Name: storagev1.DefaultControllerEpochName, Epoch: epoch, HolderID: holder}
}

// watermarkWrite returns a context carrying a new envelope for one
// AdvanceWriteWatermark call under fence.
func watermarkWrite(t *testing.T, store *pgstore.Store, fence storagev1.ControllerEpochFence) context.Context {
	t.Helper()
	info, err := store.Describe(t.Context())
	require.NoError(t, err)
	envelope := storagetest.NewWriteEnvelope(t, info.DatasetID, fence, "AdvanceWriteWatermark")
	return storagev1.WithWriteEnvelope(t.Context(), envelope)
}

// datasetConn opens a connection of its own whose search path is store's
// dataset schema.
func datasetConn(t *testing.T, store *pgstore.Store) *pgx.Conn {
	t.Helper()
	location, ok := locations.Load(store)
	require.True(t, ok)
	conn := pgtest.Conn(t, location.(datasetLocation).dsn)
	_, err := conn.Exec(t.Context(), `SET search_path TO `+pgx.Identifier{location.(datasetLocation).schema}.Sanitize())
	require.NoError(t, err)
	return conn
}

// holdLock opens a transaction on its own connection that runs statement to
// take a lock, and returns a function that ends the transaction.
func holdLock(t *testing.T, store *pgstore.Store, statement string) (release func()) {
	t.Helper()
	tx, err := datasetConn(t, store).Begin(t.Context())
	require.NoError(t, err)
	_, err = tx.Exec(t.Context(), statement)
	require.NoError(t, err)
	return func() { require.NoError(t, tx.Rollback(context.Background())) }
}

// waitForLockWaiter waits until a session waits for a lock while running a
// statement that contains fragment.
func waitForLockWaiter(t *testing.T, store *pgstore.Store, fragment string) {
	t.Helper()
	location, _ := locations.Load(store)
	conn := pgtest.Conn(t, location.(datasetLocation).dsn)
	require.Eventually(t, func() bool {
		var waiting int
		err := conn.QueryRow(t.Context(), `SELECT count(*) FROM pg_stat_activity
			WHERE wait_event_type = 'Lock' AND datname = current_database() AND position($1 in query) > 0`,
			fragment).Scan(&waiting)
		return err == nil && waiting > 0
	}, 10*time.Second, 10*time.Millisecond, "a session waiting on %q", fragment)
}

// An advance waits for a write in progress under the previous fence, and
// the write commits: its checks came before the advance.
func TestAdvanceWaitsForWritesInProgress(t *testing.T) {
	store := newDataset(t)
	fence := advance(t, store)

	// The write takes the dataset row for share, then waits on the
	// watermark row.
	write := watermarkWrite(t, store, fence)
	next := advanceRequest(t, store, 2, "holder-b")
	release := holdLock(t, store, `LOCK TABLE write_watermark IN EXCLUSIVE MODE`)
	written := make(chan error, 1)
	go func() {
		_, err := store.AdvanceWriteWatermark(write)
		written <- err
	}()
	waitForLockWaiter(t, store, "write_watermark")

	advanced := make(chan error, 1)
	go func() {
		_, err := store.AdvanceControllerEpoch(t.Context(), next)
		advanced <- err
	}()
	waitForLockWaiter(t, store, "FOR UPDATE")
	select {
	case <-advanced:
		t.Fatal("the advance returned while a write under the previous fence was in progress")
	default:
	}

	release()
	require.NoError(t, <-written, "the write checked its fence before the advance")
	require.NoError(t, <-advanced)
	watermark, err := store.GetWriteWatermark(t.Context())
	require.NoError(t, err)
	require.EqualValues(t, 1, watermark.Value)
}

// A write that starts while an advance holds the dataset row reads the row
// after the advance commits, and is refused under the old fence.
func TestWriteBehindAnAdvanceIsFenced(t *testing.T) {
	store := newDataset(t)
	fence := advance(t, store)

	// The advance takes the dataset row for update, then waits on the epoch
	// row.
	write := watermarkWrite(t, store, fence)
	next := advanceRequest(t, store, 2, "holder-b")
	release := holdLock(t, store, `LOCK TABLE controller_epochs IN EXCLUSIVE MODE`)
	advanced := make(chan error, 1)
	go func() {
		_, err := store.AdvanceControllerEpoch(t.Context(), next)
		advanced <- err
	}()
	waitForLockWaiter(t, store, "UPDATE controller_epochs")

	retriesBefore := store.Retries()
	written := make(chan error, 1)
	go func() {
		_, err := store.AdvanceWriteWatermark(write)
		written <- err
	}()
	waitForLockWaiter(t, store, "FOR SHARE")

	release()
	require.NoError(t, <-advanced)
	err := <-written
	require.ErrorIs(t, err, storagev1.ErrFenced, "a write under the old fence must not commit after the advance")
	require.Greater(t, store.Retries(), retriesBefore, "the write read the dataset row before the advance committed and ran again")
	watermark, err := store.GetWriteWatermark(t.Context())
	require.NoError(t, err)
	require.Zero(t, watermark.Value)
}

// A write while the dataset is migrating is refused as not ready, not as
// fenced, and goes through once the dataset is ready again.
func TestWriteBehindAMigrationIsNotReady(t *testing.T) {
	store := newDataset(t)
	fence := advance(t, store)
	require.NoError(t, pgstore.SetDatasetStateForTest(t.Context(), store, storagev1.DatasetMigrating))
	_, err := store.AdvanceWriteWatermark(watermarkWrite(t, store, fence))
	require.ErrorIs(t, err, storagev1.ErrNotReady)
	require.False(t, errors.Is(err, storagev1.ErrFenced))
	require.NoError(t, pgstore.SetDatasetStateForTest(t.Context(), store, storagev1.DatasetReady))
	_, err = store.AdvanceWriteWatermark(watermarkWrite(t, store, fence))
	require.NoError(t, err)
}
