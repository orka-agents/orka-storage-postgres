package pgstore_test

import (
	"context"
	"testing"
	"time"

	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
	"github.com/orka-agents/orka/pkg/storage/v1/storagetest"
	"github.com/stretchr/testify/require"

	"github.com/orka-agents/orka-storage-postgres/internal/pgstore"
	"github.com/orka-agents/orka-storage-postgres/internal/pgtest"
)

const (
	namespace = "tenant-a"
	taskName  = "task-1"
)

// writeContext returns a context carrying a new envelope for one call of the
// write method under fence.
func writeContext(
	t *testing.T, store *pgstore.Store, fence storagev1.ControllerEpochFence, method string,
) context.Context {
	t.Helper()
	info, err := store.Describe(t.Context())
	require.NoError(t, err)
	return storagev1.WithWriteEnvelope(t.Context(), storagetest.NewWriteEnvelope(t, info.DatasetID, fence, method))
}

// registeredTask registers taskName and returns its Task data fence.
func registeredTask(t *testing.T, store *pgstore.Store, epoch storagev1.ControllerEpochFence) storagev1.TaskDataFence {
	t.Helper()
	fence, created, err := store.RegisterTaskDataFence(writeContext(t, store, epoch, "RegisterTaskDataFence"),
		namespace, taskName)
	require.NoError(t, err)
	require.True(t, created)
	return fence
}

// waitUntilBlockedOrDone waits until a session waits for a lock while
// running a statement that contains fragment, or done reports that the
// operation the test watches has finished without waiting.
func waitUntilBlockedOrDone(t *testing.T, store *pgstore.Store, fragment string, done func() bool) {
	t.Helper()
	location, _ := locations.Load(store)
	conn := pgtest.Conn(t, location.(datasetLocation).dsn)
	require.Eventually(t, func() bool {
		if done() {
			return true
		}
		var waiting int
		err := conn.QueryRow(t.Context(), `SELECT count(*) FROM pg_stat_activity
			WHERE wait_event_type = 'Lock' AND datname = current_database() AND position($1 in query) > 0`,
			fragment).Scan(&waiting)
		return err == nil && waiting > 0
	}, 10*time.Second, 10*time.Millisecond, "a session waiting on %q", fragment)
}

// fencedPlanSave saves a plan under taskData in the background and returns
// its outcome.
func fencedPlanSave(
	t *testing.T, store *pgstore.Store, epoch storagev1.ControllerEpochFence, taskData storagev1.TaskDataFence,
) <-chan error {
	t.Helper()
	ctx := storagev1.WithTaskDataFence(writeContext(t, store, epoch, "SavePlan"), taskData)
	saved := make(chan error, 1)
	go func() {
		saved <- store.SavePlan(ctx, namespace, taskName, &storagev1.PlanState{Iteration: 1, Summary: "plan"})
	}()
	return saved
}

// A cleanup waits for a fenced write in progress, and the write commits: it
// checked its fence before the cleanup.
func TestCleanupWaitsForFencedWritesInProgress(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store, 1, "holder-a")
	taskData := registeredTask(t, store, epoch)

	// The write holds the namespace guard, then waits on the plan table.
	release := holdLock(t, store, `LOCK TABLE plan_states IN EXCLUSIVE MODE`)
	saved := fencedPlanSave(t, store, epoch, taskData)
	waitForLockWaiter(t, store, "plan_states")

	deleteCtx := writeContext(t, store, epoch, "DeleteResult")
	deleted := make(chan error, 1)
	go func() { deleted <- store.DeleteResult(deleteCtx, namespace, taskName) }()
	waitUntilBlockedOrDone(t, store, "task_data_namespaces", func() bool { return len(deleted) > 0 })
	finished := len(deleted) > 0

	release()
	require.False(t, finished, "the cleanup returned while a write under the previous generation was in progress")
	require.NoError(t, <-saved, "the write checked its fence before the cleanup")
	require.NoError(t, <-deleted)
	_, err := store.GetPlan(storagev1.WithTaskDataFence(t.Context(), taskData), namespace, taskName)
	require.ErrorIs(t, err, storagev1.ErrTaskDataCleanupChanged)
}

// A fenced write that starts while a cleanup holds the namespace guard is
// refused once the cleanup commits. Serializable isolation alone would let
// it commit: it reads the old generation, and the cleanup reads nothing it
// writes.
func TestWriteBehindACleanupIsRefused(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store, 1, "holder-a")
	taskData := registeredTask(t, store, epoch)

	// The cleanup advances the generation, then waits on the result table.
	release := holdLock(t, store, `LOCK TABLE results IN EXCLUSIVE MODE`)
	deleteCtx := writeContext(t, store, epoch, "DeleteResult")
	deleted := make(chan error, 1)
	go func() { deleted <- store.DeleteResult(deleteCtx, namespace, taskName) }()
	waitForLockWaiter(t, store, "DELETE FROM results")

	retriesBefore := store.Retries()
	saved := fencedPlanSave(t, store, epoch, taskData)
	waitUntilBlockedOrDone(t, store, "task_data_namespaces", func() bool { return len(saved) > 0 })

	release()
	require.NoError(t, <-deleted)
	require.ErrorIs(t, <-saved, storagev1.ErrTaskDataCleanupChanged,
		"a write under the old generation must not commit after the cleanup")
	require.Greater(t, store.Retries(), retriesBefore)
	_, err := store.GetPlan(t.Context(), namespace, taskName)
	require.ErrorIs(t, err, storagev1.ErrNotFound)
}

// A fenced write that starts while a Job revocation holds the namespace
// guard is refused once the revocation commits.
func TestWriteBehindAJobRevocationIsRefused(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store, 1, "holder-a")
	taskData := registeredTask(t, store, epoch)
	job := storagev1.TaskJobIdentity{Namespace: namespace, TaskUID: "task-uid", JobUID: "job-uid"}
	taskData.Jobs = []storagev1.TaskJobIdentity{job}

	// The revocation updates the namespace guard, then waits on the
	// revocation table.
	release := holdLock(t, store, `LOCK TABLE task_job_revocations IN EXCLUSIVE MODE`)
	revokeCtx := writeContext(t, store, epoch, "RevokeTaskJob")
	revoked := make(chan error, 1)
	go func() { revoked <- store.RevokeTaskJob(revokeCtx, job) }()
	waitForLockWaiter(t, store, "task_job_revocations")

	saved := fencedPlanSave(t, store, epoch, taskData)
	waitUntilBlockedOrDone(t, store, "task_data_namespaces", func() bool { return len(saved) > 0 })

	release()
	require.NoError(t, <-revoked)
	require.ErrorIs(t, <-saved, storagev1.ErrTaskJobRevoked,
		"a write under a revoked Job must not commit after the revocation")
	_, err := store.GetPlan(t.Context(), namespace, taskName)
	require.ErrorIs(t, err, storagev1.ErrNotFound)
}
