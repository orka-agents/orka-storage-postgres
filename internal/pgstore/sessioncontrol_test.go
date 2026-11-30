package pgstore_test

import (
	"testing"
	"time"

	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
	"github.com/stretchr/testify/require"

	"github.com/orka-agents/orka-storage-postgres/internal/pgstore"
)

// cleanupIntent is a cleanup plan for the Session name, prepared at
// requestTime, for the Session UID uid, or transcript-only without one.
func cleanupIntent(name, uid string) storagev1.SessionCleanupIntent {
	return storagev1.SessionCleanupIntent{
		Namespace: namespace, SessionName: name, SessionUID: uid, OperationID: "delete-" + name,
		OperationDigest: storagev1.CanonicalBytesDigest([]byte("delete-" + name)), PreparedAt: requestTime,
	}
}

// prepareCleanup records the cleanup plan of the Session name.
func prepareCleanup(t *testing.T, store *pgstore.Store, epoch storagev1.ControllerEpochFence, intent storagev1.SessionCleanupIntent) {
	t.Helper()
	_, err := store.PrepareSessionCleanup(writeContext(t, store, epoch, "PrepareSessionCleanup"), intent)
	require.NoError(t, err)
}

// completeCleanup completes the cleanup intent plans.
func completeCleanup(
	t *testing.T, store *pgstore.Store, epoch storagev1.ControllerEpochFence, intent storagev1.SessionCleanupIntent,
) error {
	t.Helper()
	return store.CompleteSessionCleanup(writeContext(t, store, epoch, "CompleteSessionCleanup"), storagev1.CompleteSessionCleanupRequest{
		Namespace: intent.Namespace, SessionName: intent.SessionName,
		OperationID: intent.OperationID, OperationDigest: intent.OperationDigest,
	})
}

// execSQL runs statement on the dataset of store, as a test fixture.
func execSQL(t *testing.T, store *pgstore.Store, statement string, args ...any) {
	t.Helper()
	_, err := datasetConn(t, store).Exec(t.Context(), statement, args...)
	require.NoError(t, err)
}

// While a Session's cleanup is pending, its lock owner can no longer write
// under the lock, and other writes to it are refused; a release with token
// usage releases the lock without counting the usage.
func TestAPendingCleanupFencesTheSessionsWrites(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	createSession(t, store, epoch, "doomed")
	prepareCleanup(t, store, epoch, cleanupIntent("doomed", ""))
	// The lock a Task took before the plan, as a racing write could leave it.
	execSQL(t, store, `UPDATE sessions SET active_task = 'task-a', active_task_uid = 'uid-a' WHERE name = 'doomed'`)
	owner := storagev1.SessionOwnerWrite{Namespace: namespace, Name: "doomed", OwnerName: "task-a", OwnerUID: "uid-a", Now: requestTime}
	messages := []storagev1.SessionMessage{{ID: "late", Role: "user", Content: "late"}}

	require.ErrorIs(t, store.AppendMessagesWithLock(writeContext(t, store, epoch, "AppendMessagesWithLock"), owner, messages),
		storagev1.ErrFenced)
	require.ErrorIs(t, store.UpdateTokenCountsWithLock(writeContext(t, store, epoch, "UpdateTokenCountsWithLock"), owner, 1, 1),
		storagev1.ErrFenced)
	require.ErrorIs(t, store.EnsureSessionSoulWithLock(writeContext(t, store, epoch, "EnsureSessionSoulWithLock"), owner, ""),
		storagev1.ErrFenced)
	err := store.AppendMessages(writeContext(t, store, epoch, "AppendMessages"), namespace, "doomed", messages)
	require.ErrorIs(t, err, storagev1.ErrConflict)
	require.NotErrorIs(t, err, storagev1.ErrFenced)
	require.ErrorIs(t, store.AcquireLock(writeContext(t, store, epoch, "AcquireLock"), namespace, "doomed", "task-a", "uid-a", requestTime),
		storagev1.ErrConflict, "even the lock's owner cannot take it again")
	require.NoError(t, store.ReleaseLockWithTokenUsage(writeContext(t, store, epoch, "ReleaseLockWithTokenUsage"), owner, 5, 7))
	require.ErrorIs(t, store.DeleteSession(writeContext(t, store, epoch, "DeleteSession"), namespace, "doomed", requestTime),
		storagev1.ErrConflict)

	session, err := store.GetSession(t.Context(), namespace, "doomed")
	require.NoError(t, err)
	require.Empty(t, session.Messages)
	require.Zero(t, session.InputTokens)
	require.Zero(t, session.OutputTokens)
	require.Empty(t, session.ActiveTask, "the release still releases the lock")
	var anchors int
	require.NoError(t, datasetConn(t, store).QueryRow(t.Context(), `SELECT count(*) FROM session_messages`).Scan(&anchors))
	require.Zero(t, anchors)
}

// A cleanup planned for a Session with a Kubernetes identity may find the
// transcript gone. The pending plan still refuses every write that would
// create the Session again or act on it.
func TestAPendingCleanupReservesAMissingSession(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	prepareCleanup(t, store, epoch, cleanupIntent("ghost", "uid-ghost"))
	chat := &storagev1.SessionRecord{Namespace: namespace, Name: "ghost", SessionType: storagev1.SessionTypeChat}

	require.ErrorIs(t, store.CreateSession(writeContext(t, store, epoch, "CreateSession"), &storagev1.SessionRecord{
		Namespace: namespace, Name: "ghost", SessionType: "task", CreatedAt: requestTime, UpdatedAt: requestTime,
	}), storagev1.ErrConflict)
	_, err := store.AcquireChatTurn(writeContext(t, store, epoch, "AcquireChatTurn"), storagev1.AcquireChatTurnRequest{
		Session: chat, TurnID: "turn-1", Now: requestTime, ExpiresAt: requestTime.Add(time.Minute),
	})
	require.ErrorIs(t, err, storagev1.ErrConflict)
	require.ErrorIs(t, store.CommitSessionTurn(writeContext(t, store, epoch, "CommitSessionTurn"), storagev1.CommitSessionTurnRequest{
		Session: chat, TurnID: "turn-1", Now: requestTime,
		Messages: []storagev1.SessionMessage{{ID: "m1", Role: "user", Content: "late"}},
	}), storagev1.ErrConflict)
	require.ErrorIs(t, store.DeleteSession(writeContext(t, store, epoch, "DeleteSession"), namespace, "ghost", requestTime),
		storagev1.ErrConflict)
	_, err = store.GetSession(t.Context(), namespace, "ghost")
	require.ErrorIs(t, err, storagev1.ErrNotFound)
}

// A completed cleanup of a Session with a Kubernetes identity, or a Gateway
// retention cleanup, reserves the Session's name; another transcript-only
// completion gives the name back to the next Session that takes it.
func TestCompletedCleanupsReserveNames(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	completed := func(name, uid, operationID string) {
		t.Helper()
		execSQL(t, store, `INSERT INTO session_cleanup_completions
			(namespace, session_name, session_uid, operation_id, operation_digest, completed_at)
			VALUES ($1, $2, $3, $4, $5, '2030-01-02T03:04:05.000000000Z')`,
			namespace, name, uid, operationID, storagev1.CanonicalBytesDigest([]byte(operationID)))
	}
	completed("identity", "uid-1", "delete-identity")
	completed("gateway", "", "gateway-retention-v1-0123")
	completed("transcript", "", "delete-transcript")
	create := func(name string) error {
		return store.CreateSession(writeContext(t, store, epoch, "CreateSession"), &storagev1.SessionRecord{
			Namespace: namespace, Name: name, SessionType: "task", CreatedAt: requestTime, UpdatedAt: requestTime,
		})
	}
	acquire := func(name string) error {
		_, err := store.AcquireChatTurn(writeContext(t, store, epoch, "AcquireChatTurn"), storagev1.AcquireChatTurnRequest{
			Session: &storagev1.SessionRecord{Namespace: namespace, Name: name, SessionType: storagev1.SessionTypeChat},
			TurnID:  "turn-1", Now: requestTime, ExpiresAt: requestTime.Add(time.Minute),
		})
		return err
	}

	for _, name := range []string{"identity", "gateway"} {
		require.ErrorIs(t, create(name), storagev1.ErrConflict, name)
		require.ErrorIs(t, acquire(name), storagev1.ErrConflict, name)
		_, err := store.GetSessionCleanupCompletion(t.Context(), namespace, name)
		require.NoError(t, err, name)
	}
	require.NoError(t, acquire("transcript"))
	_, err := store.GetSessionCleanupCompletion(t.Context(), namespace, "transcript")
	require.ErrorIs(t, err, storagev1.ErrNotFound)

	// A Session that outlived a completion of its name, such as one a
	// Gateway recreated, cannot be bound to a Kubernetes identity.
	execSQL(t, store, `INSERT INTO sessions (namespace, name, session_type, created_at, updated_at)
		VALUES ($1, 'gateway', 'task', '2030-01-02T03:04:05.000000000Z', '2030-01-02T03:04:05.000000000Z')`, namespace)
	require.ErrorIs(t, store.BindSessionCleanupIdentity(writeContext(t, store, epoch, "BindSessionCleanupIdentity"),
		namespace, "gateway", "uid-2"), storagev1.ErrConflict)
}

// A chat turn that created its Session leaves it in place when its cleanup
// is pending or a Kubernetes identity is bound to it: the coordinated
// cleanup removes it.
func TestReleasingAChatTurnKeepsAControlledSession(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	reserve := func(name string) {
		t.Helper()
		_, err := store.AcquireChatTurn(writeContext(t, store, epoch, "AcquireChatTurn"), storagev1.AcquireChatTurnRequest{
			Session: &storagev1.SessionRecord{Namespace: namespace, Name: name, SessionType: storagev1.SessionTypeChat},
			TurnID:  "turn-1", Now: requestTime, ExpiresAt: requestTime.Add(time.Minute),
		})
		require.NoError(t, err)
	}
	reserve("pending")
	intent := cleanupIntent("pending", "")
	intent.PreparedAt = requestTime.Add(2 * time.Minute)
	prepareCleanup(t, store, epoch, intent)
	reserve("bound")
	require.NoError(t, store.BindSessionCleanupIdentity(writeContext(t, store, epoch, "BindSessionCleanupIdentity"),
		namespace, "bound", "uid-bound"))

	for _, name := range []string{"pending", "bound"} {
		require.NoError(t, store.ReleaseChatTurn(writeContext(t, store, epoch, "ReleaseChatTurn"), namespace, name, "turn-1", true))
		_, err := store.GetSession(t.Context(), namespace, name)
		require.NoError(t, err, name)
	}
}

// A write that waits for a Session's row behind its cleanup preparation,
// and so has not seen the plan, does not commit after it, even when it
// would change nothing: an empty batch, or one stored already.
func TestAnAppendBehindACleanupPreparationIsRefused(t *testing.T) {
	stored := storagev1.SessionMessage{ID: "stored", Role: "user", Content: "stored"}
	for name, batch := range map[string][]storagev1.SessionMessage{
		"new":       {{ID: "late", Role: "user", Content: "late"}},
		"empty":     nil,
		"duplicate": {stored},
	} {
		t.Run(name, func(t *testing.T) {
			store := newDataset(t)
			epoch := advance(t, store)
			createSession(t, store, epoch, "doomed")
			require.NoError(t, store.AppendMessages(writeContext(t, store, epoch, "AppendMessages"), namespace, "doomed",
				[]storagev1.SessionMessage{stored}))
			// Spread operation receipts over many index pages, so the two
			// writes' receipts do not conflict by sharing a page and only
			// the Session row orders them.
			execSQL(t, store, `INSERT INTO operation_receipts (operation_id, method, request_digest, state, issued_at, recorded_at)
				SELECT 'op-' || md5(i::text), 'AppendMessages', '', 'committed', '2030-01-02T03:04:05.000000000Z', '2030-01-02T03:04:05.000000000Z'
				FROM generate_series(1, 20000) AS i`)
			prepareCtx := writeContext(t, store, epoch, "PrepareSessionCleanup")
			appendCtx := writeContext(t, store, epoch, "AppendMessages")
			release := holdReceipts(t, store)
			prepared := inBackground(func() error {
				_, err := store.PrepareSessionCleanup(prepareCtx, cleanupIntent("doomed", ""))
				return err
			})
			waitForLockWaiter(t, store, "INSERT INTO operation_receipts")
			appended := inBackground(func() error { return store.AppendMessages(appendCtx, namespace, "doomed", batch) })
			waitUntilBlockedOrDone(t, store, "session", func() bool { return len(appended) > 0 })
			release()

			require.NoError(t, <-prepared)
			require.ErrorIs(t, <-appended, storagev1.ErrConflict)
			session, err := store.GetSession(t.Context(), namespace, "doomed")
			require.NoError(t, err)
			require.Len(t, session.Messages, 1)
		})
	}
}

// A cleanup is prepared at the time its plan carries: a transient lock
// expired then is reclaimed, a durable lock refuses it.
func TestCleanupPreparationJudgesLocksAtThePlanTime(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	createSession(t, store, epoch, "expired")
	createSession(t, store, epoch, "durable")
	execSQL(t, store, `UPDATE sessions SET active_task = 'task-a', active_task_uid = 'uid-a',
		active_task_expires_at = '2030-01-02T03:04:04.000000000Z' WHERE name = 'expired'`)
	execSQL(t, store, `UPDATE sessions SET active_task = 'task-a', active_task_uid = 'uid-a' WHERE name = 'durable'`)

	prepareCleanup(t, store, epoch, cleanupIntent("expired", ""))
	session, err := store.GetSession(t.Context(), namespace, "expired")
	require.NoError(t, err)
	require.Empty(t, session.ActiveTask)
	_, err = store.PrepareSessionCleanup(writeContext(t, store, epoch, "PrepareSessionCleanup"), cleanupIntent("durable", ""))
	require.ErrorIs(t, err, storagev1.ErrConflict)
	pending, err := store.HasSessionCleanupIntent(t.Context(), namespace, "durable")
	require.NoError(t, err)
	require.False(t, pending)
}

// A Session UID is deleted with one Session only: completing the cleanup of
// another Session bound to the same UID is a conflict.
func TestASessionUIDIsDeletedOnce(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	bind := func(name string) {
		t.Helper()
		createSession(t, store, epoch, name)
		require.NoError(t, store.BindSessionCleanupIdentity(writeContext(t, store, epoch, "BindSessionCleanupIdentity"),
			namespace, name, "uid-shared"))
		prepareCleanup(t, store, epoch, cleanupIntent(name, "uid-shared"))
	}
	bind("first")
	require.NoError(t, completeCleanup(t, store, epoch, cleanupIntent("first", "uid-shared")))
	bind("second")
	require.ErrorIs(t, completeCleanup(t, store, epoch, cleanupIntent("second", "uid-shared")), storagev1.ErrConflict)
	_, err := store.GetSession(t.Context(), namespace, "second")
	require.NoError(t, err)
}

// Completing a cleanup deletes Task data, so it advances the namespace's
// cleanup generation.
func TestCompletingACleanupAdvancesTheCleanupGeneration(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	createSession(t, store, epoch, "doomed")
	prepareCleanup(t, store, epoch, cleanupIntent("doomed", ""))
	fence, _, err := store.ResolveTaskDataFence(t.Context(), namespace, "")
	require.NoError(t, err)
	require.NoError(t, completeCleanup(t, store, epoch, cleanupIntent("doomed", "")))
	require.ErrorIs(t, store.CheckTaskDataFence(t.Context(), fence), storagev1.ErrTaskDataCleanupChanged)
}

// The soul anchor takes order 0, before the transcript, and stays hidden
// from transcript readers; the first message the soul reports is the first
// visible one.
func TestTheSoulAnchorPrecedesTheTranscript(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	createSession(t, store, epoch, "pinned")
	require.NoError(t, store.AcquireLock(writeContext(t, store, epoch, "AcquireLock"), namespace, "pinned", "task-a", "uid-a", requestTime))
	owner := storagev1.SessionOwnerWrite{Namespace: namespace, Name: "pinned", OwnerName: "task-a", OwnerUID: "uid-a", Now: requestTime}
	require.NoError(t, store.EnsureSessionSoulWithLock(writeContext(t, store, epoch, "EnsureSessionSoulWithLock"), owner, ""))
	require.NoError(t, store.AppendMessagesWithLock(writeContext(t, store, epoch, "AppendMessagesWithLock"), owner,
		[]storagev1.SessionMessage{{ID: "m1", Role: "user", Content: "hello"}}))
	require.NoError(t, store.EnsureSessionSoulWithLock(writeContext(t, store, epoch, "EnsureSessionSoulWithLock"), owner, ""),
		"an empty pin stays empty")
	require.ErrorIs(t, store.EnsureSessionSoulWithLock(writeContext(t, store, epoch, "EnsureSessionSoulWithLock"), owner,
		storagev1.CanonicalBytesDigest([]byte("late"))), storagev1.ErrSessionConfigurationMismatch,
		"a Session pinned without a soul cannot opt in later")

	transcript, err := store.LoadTranscript(t.Context(), namespace, "pinned", 0)
	require.NoError(t, err)
	require.Len(t, transcript, 1)
	require.EqualValues(t, 2, transcript[0].Order)
	soul, err := store.ReadSessionSoul(t.Context(), namespace, "pinned", "task-a", "uid-a")
	require.NoError(t, err)
	require.True(t, soul.Established)
	require.Empty(t, soul.Digest)
	require.Equal(t, "m1", soul.FirstMessageID)
	require.Equal(t, 1, soul.MessageCount)
}

// A Gateway Session's identity skips each canonical error attested as
// unbound, and the ingress message it answers.
func TestAGatewaySoulSkipsUnboundTurns(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	require.NoError(t, store.CreateSession(writeContext(t, store, epoch, "CreateSession"), &storagev1.SessionRecord{
		Namespace: namespace, Name: "gateway", SessionType: storagev1.SessionTypeGateway, CreatedAt: requestTime, UpdatedAt: requestTime,
	}))
	digest := storagev1.CanonicalBytesDigest([]byte("soul"))
	require.NoError(t, store.AppendMessages(writeContext(t, store, epoch, "AppendMessages"), namespace, "gateway", []storagev1.SessionMessage{
		{ID: "gateway:e1:user", Order: 2, Role: "user", Content: "hi", SourceType: "gateway-event", SourceRef: "e1"},
		{ID: "gateway:e1:error", Order: 3, Role: "assistant", Content: "failed", SourceType: "gateway-task", SourceRef: "task-1",
			Metadata: map[string]string{"eventId": "e1", "taskName": "task-1", storagev1.SessionSoulUnboundMetadata: "true"}},
		{ID: "gateway:e2:user", Order: 4, Role: "user", Content: "again", SourceType: "gateway-event", SourceRef: "e2"},
		{ID: "gateway:e2:assistant", Order: 6, Role: "assistant", Content: "answer", SourceType: "gateway-task", SourceRef: "task-2",
			Metadata: map[string]string{"eventId": "e2", storagev1.SessionSoulDigestMetadata: digest}},
	}))
	require.NoError(t, store.AcquireLock(writeContext(t, store, epoch, "AcquireLock"), namespace, "gateway", "task-2", "uid-2", requestTime))

	soul, err := store.ReadSessionSoul(t.Context(), namespace, "gateway", "task-2", "uid-2")
	require.NoError(t, err)
	require.True(t, soul.Established)
	require.Equal(t, digest, soul.Digest)
	require.Equal(t, "gateway:e2:user", soul.FirstMessageID)
	require.Equal(t, 4, soul.MessageCount)
}

// A Session UID has one lineage: projecting it for another Session is a
// conflict.
func TestASessionUIDHasOneLineage(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	lineage := func(name string) storagev1.SessionLineage {
		return storagev1.SessionLineage{
			Namespace: namespace, SessionName: name, NamespaceUID: "ns-uid", SessionUID: "uid-1",
			ContractVersion: "orka.harness.v2", LineageGeneration: 1, RuntimeIdentity: "codex",
			ConfigDigest: storagev1.CanonicalBytesDigest([]byte("config")), Version: 1,
			CreatedAt: requestTime, UpdatedAt: requestTime,
		}
	}
	_, err := store.ProjectSessionLineage(writeContext(t, store, epoch, "ProjectSessionLineage"), lineage("first"))
	require.NoError(t, err)
	_, err = store.ProjectSessionLineage(writeContext(t, store, epoch, "ProjectSessionLineage"), lineage("second"))
	require.ErrorIs(t, err, storagev1.ErrConflict)
}

// The hidden identity anchor is no transcript message, so it is no cutoff:
// loading through it finds no message rather than the whole transcript.
func TestTheSoulAnchorIsNoTranscriptCutoff(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	createSession(t, store, epoch, "pinned")
	require.NoError(t, store.AcquireLock(writeContext(t, store, epoch, "AcquireLock"), namespace, "pinned", "task-a", "uid-a", requestTime))
	owner := storagev1.SessionOwnerWrite{Namespace: namespace, Name: "pinned", OwnerName: "task-a", OwnerUID: "uid-a", Now: requestTime}
	require.NoError(t, store.EnsureSessionSoulWithLock(writeContext(t, store, epoch, "EnsureSessionSoulWithLock"), owner, ""))
	require.NoError(t, store.AppendMessagesWithLock(writeContext(t, store, epoch, "AppendMessagesWithLock"), owner,
		[]storagev1.SessionMessage{{ID: "m1", Role: "user", Content: "hello"}, {ID: "m2", Role: "assistant", Content: "hi"}}))

	_, err := store.LoadTranscriptThrough(t.Context(), namespace, "pinned", "orka:soul-context", 0)
	require.ErrorIs(t, err, storagev1.ErrNotFound)
	through, err := store.LoadTranscriptThrough(t.Context(), namespace, "pinned", "m1", 0)
	require.NoError(t, err)
	require.Len(t, through, 1)
}

// A completed cleanup is not prepared again, so a second completion cannot
// repeat its effects: the tombstone and the cleanup generation stay as the
// first completion left them.
func TestACompletedCleanupIsNotPreparedAgain(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	createSession(t, store, epoch, "bound")
	require.NoError(t, store.BindSessionCleanupIdentity(writeContext(t, store, epoch, "BindSessionCleanupIdentity"),
		namespace, "bound", "uid-bound"))
	intent := cleanupIntent("bound", "uid-bound")
	prepareCleanup(t, store, epoch, intent)
	require.NoError(t, completeCleanup(t, store, epoch, intent))
	completed, err := store.GetSessionCleanupCompletion(t.Context(), namespace, "bound")
	require.NoError(t, err)
	fence, _, err := store.ResolveTaskDataFence(t.Context(), namespace, "")
	require.NoError(t, err)

	_, err = store.PrepareSessionCleanup(writeContext(t, store, epoch, "PrepareSessionCleanup"), intent)
	require.ErrorIs(t, err, storagev1.ErrConflict)
	pending, err := store.HasSessionCleanupIntent(t.Context(), namespace, "bound")
	require.NoError(t, err)
	require.False(t, pending)
	require.NoError(t, completeCleanup(t, store, epoch, intent), "the completion is still answered as done")
	again, err := store.GetSessionCleanupCompletion(t.Context(), namespace, "bound")
	require.NoError(t, err)
	require.True(t, completed.CompletedAt.Equal(again.CompletedAt))
	require.NoError(t, store.CheckTaskDataFence(t.Context(), fence))
}

// A transcript-only Session whose name was reused after its cleanup is
// cleaned up again under a new operation.
func TestAReusedNameIsCleanedUpAgain(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	createSession(t, store, epoch, "reused")
	first := cleanupIntent("reused", "")
	prepareCleanup(t, store, epoch, first)
	require.NoError(t, completeCleanup(t, store, epoch, first))
	createSession(t, store, epoch, "reused")
	second := cleanupIntent("reused", "")
	second.OperationID, second.OperationDigest = "delete-reused-again", storagev1.CanonicalBytesDigest([]byte("delete-reused-again"))
	prepareCleanup(t, store, epoch, second)
	require.NoError(t, completeCleanup(t, store, epoch, second))
	completion, err := store.GetSessionCleanupCompletion(t.Context(), namespace, "reused")
	require.NoError(t, err)
	require.Equal(t, second.OperationID, completion.OperationID)
}

// Completing a cleanup takes the Session's execution events out of its
// timeline, keeping them in their streams, and resets its sequence, as
// DeleteSession does.
func TestCompletingACleanupDetachesExecutionEvents(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	createSession(t, store, epoch, "session-1")
	appendEvent(t, store, epoch, executionEvent("stream-a", "session-1"))
	appendEvent(t, store, epoch, executionEvent("stream-a", "session-2"))
	intent := cleanupIntent("session-1", "")
	prepareCleanup(t, store, epoch, intent)
	require.NoError(t, completeCleanup(t, store, epoch, intent))

	listed, latest, err := store.ListSessionExecutionEvents(t.Context(),
		storagev1.SessionExecutionEventFilter{Namespace: namespace, SessionName: "session-1"})
	require.NoError(t, err)
	require.Zero(t, latest)
	require.Empty(t, listed)
	stream, err := store.ListExecutionEvents(t.Context(),
		storagev1.ExecutionEventFilter{Namespace: namespace, StreamID: "stream-a"})
	require.NoError(t, err)
	require.Len(t, stream, 2, "the Session's events stay in their stream")
	require.Empty(t, stream[0].SessionName)
	require.Equal(t, "session-2", stream[1].SessionName)
}
