package pgstore_test

import (
	"fmt"
	"testing"
	"time"

	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
	"github.com/stretchr/testify/require"
)

const monitorName = "monitor-a"

func runningRun(id string) *storagev1.MonitorRun {
	return &storagev1.MonitorRun{ID: id, MonitorNamespace: namespace, MonitorName: monitorName, Trigger: "manual",
		Phase: "running", StartedAt: requestTime}
}

func monitorWorkAction(id, status, dedupeKey string) *storagev1.WorkAction {
	return &storagev1.WorkAction{ID: id, MonitorNamespace: namespace, MonitorName: monitorName, TargetKind: "pull_request",
		TargetNumber: 7, DesiredAction: "review", DedupeKey: dedupeKey, Status: status}
}

// requireOneWinner checks that exactly one of results succeeded and every
// other one was refused with ErrConflict.
func requireOneWinner(t *testing.T, results []<-chan error) {
	t.Helper()
	won := 0
	for _, result := range results {
		err := <-result
		if err == nil {
			won++
			continue
		}
		require.ErrorIs(t, err, storagev1.ErrConflict)
	}
	require.Equal(t, 1, won)
}

// Of runs started together for one monitor, exactly one starts; the others
// are refused, whichever order they commit in.
func TestConcurrentRunsOneStarts(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	for round := range 4 {
		const claimants = 8
		results := make([]<-chan error, claimants)
		for i := range claimants {
			ctx := writeContext(t, store, epoch, "CreateMonitorRun")
			run := runningRun(fmt.Sprintf("run-%d-%d", round, i))
			results[i] = inBackground(func() error { return store.CreateMonitorRun(ctx, run) })
		}
		requireOneWinner(t, results)
		running, _, err := store.ListMonitorRuns(t.Context(), storagev1.MonitorRunFilter{Namespace: namespace, Phase: "running"})
		require.NoError(t, err)
		require.Len(t, running, 1)
		completed := running[0]
		completed.Phase = "succeeded"
		require.NoError(t, store.UpdateMonitorRun(writeContext(t, store, epoch, "UpdateMonitorRun"), &completed))
	}
}

// A run that reaches the running-run index behind the completion of the
// monitor's running run waits for it, and starts once it commits.
func TestRunBehindACompletionStarts(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	first := runningRun("run-1")
	require.NoError(t, store.CreateMonitorRun(writeContext(t, store, epoch, "CreateMonitorRun"), first))

	completeCtx := writeContext(t, store, epoch, "UpdateMonitorRun")
	createCtx := writeContext(t, store, epoch, "CreateMonitorRun")
	completed := *first
	completed.Phase = "succeeded"
	release := holdReceipts(t, store)
	completion := inBackground(func() error { return store.UpdateMonitorRun(completeCtx, &completed) })
	waitForLockWaiter(t, store, "INSERT INTO operation_receipts")
	second := inBackground(func() error { return store.CreateMonitorRun(createCtx, runningRun("run-2")) })
	waitUntilBlockedOrDone(t, store, "INSERT INTO monitor_runs", func() bool { return len(second) > 0 })
	release()

	require.NoError(t, <-completion)
	require.NoError(t, <-second)
	running, _, err := store.ListMonitorRuns(t.Context(), storagev1.MonitorRunFilter{Namespace: namespace, Phase: "running"})
	require.NoError(t, err)
	require.Len(t, running, 1)
	require.Equal(t, "run-2", running[0].ID)
}

// A run claimed behind a running run that stays running is refused once
// that run commits.
func TestRunBehindARunningRunIsRefused(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	firstCtx := writeContext(t, store, epoch, "CreateMonitorRun")
	secondCtx := writeContext(t, store, epoch, "CreateMonitorRun")
	release := holdReceipts(t, store)
	first := inBackground(func() error { return store.CreateMonitorRun(firstCtx, runningRun("run-1")) })
	waitForLockWaiter(t, store, "INSERT INTO operation_receipts")
	second := inBackground(func() error { return store.CreateMonitorRun(secondCtx, runningRun("run-2")) })
	waitUntilBlockedOrDone(t, store, "INSERT INTO monitor_runs", func() bool { return len(second) > 0 })
	release()

	require.NoError(t, <-first)
	require.ErrorIs(t, <-second, storagev1.ErrConflict)
}

// Of work actions created together under one dedupe key, exactly one holds
// it.
func TestConcurrentWorkActionsOneHoldsTheDedupeKey(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	const claimants = 8
	results := make([]<-chan error, claimants)
	for i := range claimants {
		ctx := writeContext(t, store, epoch, "CreateWorkAction")
		action := monitorWorkAction(fmt.Sprintf("action-%d", i), storagev1.WorkActionStatusQueued, "review-7")
		results[i] = inBackground(func() error { return store.CreateWorkAction(ctx, action) })
	}
	requireOneWinner(t, results)
	held, _, err := store.ListWorkActions(t.Context(), storagev1.WorkActionFilter{Namespace: namespace, DedupeKey: "review-7"})
	require.NoError(t, err)
	require.Len(t, held, 1)
}

// A park that reaches a work action behind its completion waits on the
// action's row, then finds it finished and leaves it completed.
func TestParkBehindACompletionLeavesItCompleted(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	action := monitorWorkAction("action-1", storagev1.WorkActionStatusRunning, "review-7")
	require.NoError(t, store.CreateWorkAction(writeContext(t, store, epoch, "CreateWorkAction"), action))

	completeCtx := writeContext(t, store, epoch, "UpdateWorkAction")
	parkCtx := writeContext(t, store, epoch, "MarkWorkActionRetryPending")
	completed := *action
	completedAt := requestTime.Add(time.Minute)
	completed.Status, completed.CompletedAt = storagev1.WorkActionStatusSucceeded, &completedAt
	release := holdReceipts(t, store)
	completion := inBackground(func() error { return store.UpdateWorkAction(completeCtx, &completed) })
	waitForLockWaiter(t, store, "INSERT INTO operation_receipts")
	parked := make(chan bool, 1)
	park := inBackground(func() error {
		ok, err := store.MarkWorkActionRetryPending(parkCtx, storagev1.MarkWorkActionRetryPendingRequest{
			Namespace: namespace, ID: "action-1", RunID: "run-late", BlockedReason: "run_signal_failed", Error: "late"})
		parked <- ok
		return err
	})
	// The park waits at the row lock that decides it, not at its update.
	waitForLockWaiter(t, store, "FOR NO KEY UPDATE")
	release()

	require.NoError(t, <-completion)
	require.NoError(t, <-park)
	require.False(t, <-parked)
	got, err := store.GetWorkAction(t.Context(), namespace, "action-1")
	require.NoError(t, err)
	require.Equal(t, storagev1.WorkActionStatusSucceeded, got.Status)
	require.Equal(t, "", got.RunID)
	require.NotNil(t, got.CompletedAt)
}

// A change of a monitor's identity waits on the stored monitor for another
// one, so each removes the records of the identity it replaced.
func TestIdentityChangesWaitForEachOther(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	monitor := func(uid string) *storagev1.RepositoryMonitorRecord {
		return &storagev1.RepositoryMonitorRecord{Namespace: namespace, Name: monitorName, UID: uid,
			RepoURL: "https://example.test/org/repo", Owner: "org", Repository: "repo", Branch: "main"}
	}
	require.NoError(t, store.UpsertRepositoryMonitor(writeContext(t, store, epoch, "UpsertRepositoryMonitor"), monitor("uid-1")))
	require.NoError(t, store.CreateMonitorRun(writeContext(t, store, epoch, "CreateMonitorRun"), runningRun("run-1")))

	firstCtx := writeContext(t, store, epoch, "UpsertRepositoryMonitor")
	secondCtx := writeContext(t, store, epoch, "UpsertRepositoryMonitor")
	release := holdReceipts(t, store)
	first := inBackground(func() error { return store.UpsertRepositoryMonitor(firstCtx, monitor("uid-2")) })
	waitForLockWaiter(t, store, "INSERT INTO operation_receipts")
	second := inBackground(func() error { return store.UpsertRepositoryMonitor(secondCtx, monitor("uid-3")) })
	waitForLockWaiter(t, store, "FOR UPDATE")
	release()

	require.NoError(t, <-first)
	require.NoError(t, <-second)
	got, err := store.GetRepositoryMonitor(t.Context(), namespace, monitorName)
	require.NoError(t, err)
	require.Equal(t, "uid-3", got.UID)
	_, err = store.GetMonitorRun(t.Context(), namespace, "run-1")
	require.ErrorIs(t, err, storagev1.ErrNotFound)
}

// A write that runs again writes back the times of the attempt that
// committed, not those of the attempt that failed.
func TestRerunWritesBackTheCommittedTimes(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	other, err := datasetConn(t, store).Begin(t.Context())
	require.NoError(t, err)
	_, err = other.Exec(t.Context(), `LOCK TABLE operation_receipts IN EXCLUSIVE MODE`)
	require.NoError(t, err)
	ctx := writeContext(t, store, epoch, "CreateMonitorRun")
	run := &storagev1.MonitorRun{ID: "run-1", MonitorNamespace: namespace, MonitorName: monitorName, Trigger: "manual"}
	created := inBackground(func() error { return store.CreateMonitorRun(ctx, run) })
	waitForLockWaiter(t, store, "INSERT INTO operation_receipts")
	retriesBefore := store.Retries()
	// The first attempt holds the dataset row for share and waits for the
	// receipts; this update waits for the first attempt. The first attempt,
	// waiting longest, is the deadlock victim and runs again later.
	_, err = other.Exec(t.Context(), `UPDATE dataset SET guard_generation = guard_generation + 1`)
	require.NoError(t, err)
	require.NoError(t, other.Commit(t.Context()))

	require.NoError(t, <-created)
	require.Greater(t, store.Retries(), retriesBefore, "the first attempt ran again")
	stored, err := store.GetMonitorRun(t.Context(), namespace, "run-1")
	require.NoError(t, err)
	require.Equal(t, stored.StartedAt, run.StartedAt)
	require.Equal(t, "queued", run.Phase)
}

// Pages of runs that started at one time follow ID order and together hold
// every run once.
func TestRunPagesWithOneStartTime(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	for i := range 7 {
		run := runningRun(fmt.Sprintf("run-%d", i))
		run.Phase = "succeeded"
		require.NoError(t, store.CreateMonitorRun(writeContext(t, store, epoch, "CreateMonitorRun"), run))
	}
	var ids []string
	cursor := ""
	for {
		runs, next, err := store.ListMonitorRuns(t.Context(), storagev1.MonitorRunFilter{Namespace: namespace, Limit: 3,
			Cursor: cursor})
		require.NoError(t, err)
		for _, run := range runs {
			ids = append(ids, run.ID)
		}
		if next == "" {
			break
		}
		cursor = next
	}
	require.Equal(t, []string{"run-6", "run-5", "run-4", "run-3", "run-2", "run-1", "run-0"}, ids)
	_, _, err := store.ListMonitorRuns(t.Context(), storagev1.MonitorRunFilter{Namespace: namespace, Limit: 1000})
	require.NoError(t, err)
}

// Items that share an update time page by key, then by monitor and kind, so
// offset pages over ties return every item exactly once and in one order.
func TestItemPagesWithOneUpdateTime(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	for _, item := range []struct{ monitor, kind, key string }{
		{"monitor-b", "pull_request", "7"}, {"monitor-b", "issue", "7"}, {"monitor-a", "issue", "8"},
		{"monitor-a", "pull_request", "7"}, {"monitor-a", "issue", "7"},
	} {
		require.NoError(t, store.UpsertMonitorItem(writeContext(t, store, epoch, "UpsertMonitorItem"),
			&storagev1.MonitorItem{MonitorNamespace: namespace, MonitorName: item.monitor, Kind: item.kind, ItemKey: item.key}))
	}
	_, err := datasetConn(t, store).Exec(t.Context(),
		`UPDATE monitor_items SET updated_at = (SELECT min(updated_at) FROM monitor_items)`)
	require.NoError(t, err)
	var order []string
	cursor := ""
	for {
		items, next, err := store.ListMonitorItems(t.Context(), storagev1.MonitorItemFilter{Namespace: namespace, Limit: 1,
			Cursor: cursor})
		require.NoError(t, err)
		for _, item := range items {
			order = append(order, item.ItemKey+" "+item.MonitorName+" "+item.Kind)
		}
		if next == "" {
			break
		}
		cursor = next
	}
	require.Equal(t, []string{
		"7 monitor-a issue", "7 monitor-a pull_request", "7 monitor-b issue", "7 monitor-b pull_request", "8 monitor-a issue",
	}, order)
}

// Reopening a finished work action whose dedupe key an active action now
// holds is ErrConflict, and leaves both actions as they were.
func TestReopeningBehindAnActiveDedupeKeyConflicts(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	for _, action := range []*storagev1.WorkAction{
		monitorWorkAction("finished", "completed", "key-1"), monitorWorkAction("active", "queued", "key-1"),
	} {
		require.NoError(t, store.CreateWorkAction(writeContext(t, store, epoch, "CreateWorkAction"), action))
	}
	before := map[string]*storagev1.WorkAction{}
	for _, id := range []string{"finished", "active"} {
		stored, err := store.GetWorkAction(t.Context(), namespace, id)
		require.NoError(t, err)
		before[id] = stored
	}
	reopened := *before["finished"]
	reopened.Status = "queued"
	err := store.UpdateWorkAction(writeContext(t, store, epoch, "UpdateWorkAction"), &reopened)
	require.ErrorIs(t, err, storagev1.ErrConflict)
	for id, want := range before {
		stored, err := store.GetWorkAction(t.Context(), namespace, id)
		require.NoError(t, err)
		require.Equal(t, want, stored, id)
	}
}
