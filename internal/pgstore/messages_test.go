package pgstore_test

import (
	"context"
	"strings"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
	"github.com/stretchr/testify/require"

	"github.com/orka-agents/orka-storage-postgres/internal/pgstore"
)

// inboxMessage is a message to task-1 from task-2 of parent-1.
func inboxMessage(content string) *storagev1.Message {
	return &storagev1.Message{Namespace: namespace, FromTask: "task-2", ToTask: taskName, ParentTask: "parent-1", Content: content}
}

// sendInBackground sends msg and returns its outcome.
func sendInBackground(t *testing.T, store *pgstore.Store, epoch storagev1.ControllerEpochFence, msg *storagev1.Message) <-chan error {
	t.Helper()
	ctx := writeContext(t, store, epoch, "SendMessage")
	sent := make(chan error, 1)
	go func() { sent <- store.SendMessage(ctx, msg) }()
	return sent
}

// Concurrent sends queue on the counter row, and the runner retries the
// serialization failures that follow, so a burst of sends all commit with
// distinct IDs.
func TestConcurrentSendsAllCommit(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	const senders = 16
	messages := make([]*storagev1.Message, senders)
	results := make([]<-chan error, senders)
	for i := range senders {
		messages[i] = inboxMessage("burst")
		results[i] = sendInBackground(t, store, epoch, messages[i])
	}
	ids := make(map[int64]bool, senders)
	for i := range senders {
		require.NoError(t, <-results[i])
		ids[messages[i].ID] = true
	}
	require.Len(t, ids, senders)
}

// A send waits for an earlier send that holds its ID, so IDs follow the
// order messages commit and a reader never sees a message whose ID is lower
// than one it has already read. A database sequence would let the later send
// commit first.
func TestMessageIDsFollowCommitOrder(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	probe := inboxMessage("probe")
	require.NoError(t, store.SendMessage(writeContext(t, store, epoch, "SendMessage"), probe))

	// Another session holds an uncommitted row with the next ID, so the
	// first send stops at its insert after it has taken that ID.
	tx, err := datasetConn(t, store).Begin(t.Context())
	require.NoError(t, err)
	_, err = tx.Exec(t.Context(), `INSERT INTO messages (id, namespace, from_task, to_task, parent_task, content, created_at)
		VALUES ($1, 'other', 'a', 'b', 'c', 'held', '2026-01-01T00:00:00.000000000Z')`, probe.ID+1)
	require.NoError(t, err)

	first, second := inboxMessage("first"), inboxMessage("second")
	firstSent := sendInBackground(t, store, epoch, first)
	waitForLockWaiter(t, store, "INSERT INTO messages")
	secondSent := sendInBackground(t, store, epoch, second)
	waitUntilBlockedOrDone(t, store, "UPDATE message_ids", func() bool { return len(secondSent) > 0 })
	overtook := len(secondSent) > 0

	require.NoError(t, tx.Rollback(t.Context()))
	require.NoError(t, <-firstSent)
	require.NoError(t, <-secondSent)
	require.False(t, overtook, "a send committed before an earlier send that holds a lower ID")
	require.Equal(t, probe.ID+1, first.ID)
	require.Greater(t, second.ID, first.ID)
}

// DeleteParentMessages finds a parent's messages, read or not, through an
// index on the parent rather than by scanning the namespace's history while
// it holds the namespace's guard row.
func TestDeleteParentMessagesUsesAnIndexOnTheParent(t *testing.T) {
	store := newDataset(t)
	conn := datasetConn(t, store)
	_, err := conn.Exec(t.Context(), `SET enable_seqscan TO off`)
	require.NoError(t, err)
	rows, err := conn.Query(t.Context(),
		`EXPLAIN DELETE FROM messages WHERE namespace = 'tenant-a' AND parent_task = 'parent-1'`)
	require.NoError(t, err)
	var plan []string
	for rows.Next() {
		var line string
		require.NoError(t, rows.Scan(&line))
		plan = append(plan, line)
	}
	require.NoError(t, rows.Err())
	indexed := false
	for _, line := range plan {
		indexed = indexed || strings.Contains(line, "Index Cond") && strings.Contains(line, "parent_task")
	}
	require.True(t, indexed, "plan:\n%s", strings.Join(plan, "\n"))
}

// inboxRows records how many rows the server sent for each inbox read.
type inboxRows struct {
	mu   sync.Mutex
	sent []int64
}

type inboxReadKey struct{}

func (r *inboxRows) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	if strings.Contains(data.SQL, "NOT read") {
		return context.WithValue(ctx, inboxReadKey{}, true)
	}
	return ctx
}

func (r *inboxRows) TraceQueryEnd(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryEndData) {
	if ctx.Value(inboxReadKey{}) == nil || data.Err != nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.sent = append(r.sent, data.CommandTag.RowsAffected())
}

// take returns the counts recorded since the last call.
func (r *inboxRows) take() []int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	sent := r.sent
	r.sent = nil
	return sent
}

// An inbox read applies the batch's byte limit in the database, so the
// server does not send the messages past it only for the provider to drop
// them.
func TestInboxReadsStopAtTheByteLimitInTheDatabase(t *testing.T) {
	rows := &inboxRows{}
	store := newDataset(t, func(config *pgxpool.Config) { config.ConnConfig.Tracer = rows })
	epoch := advance(t, store)
	const batch = storagev1.MaxMessageBatchBytes / storagev1.MaxMessageContentBytes
	for range batch + 2 {
		msg := inboxMessage(strings.Repeat("x", storagev1.MaxMessageContentBytes))
		require.NoError(t, store.SendMessage(writeContext(t, store, epoch, "SendMessage"), msg))
	}

	listed, err := store.ListUnreadMessages(t.Context(), namespace, taskName, "parent-1", 0)
	require.NoError(t, err)
	require.Len(t, listed, batch)
	require.Equal(t, []int64{batch}, rows.take(), "rows the server sent for the listing")

	consumed, err := store.ConsumeMessages(writeContext(t, store, epoch, "ConsumeMessages"),
		storagev1.ConsumeMessagesRequest{Namespace: namespace, TaskName: taskName, ParentTask: "parent-1"})
	require.NoError(t, err)
	require.Len(t, consumed, batch)
	require.Equal(t, []int64{batch}, rows.take(), "rows the server sent for the consuming read")
}
