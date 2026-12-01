package pgstore_test

import (
	"crypto/rand"
	"encoding/base64"
	"strings"
	"testing"
	"time"

	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
	"github.com/stretchr/testify/require"

	"github.com/orka-agents/orka-storage-postgres/internal/pgstore"
)

// turnKey is the key of the test turn of Session name.
func turnKey(name string) storagev1.SessionTurnKey {
	return storagev1.SessionTurnKey{SessionUID: name + "-uid", LeaseGeneration: 1, TaskUID: name + "-task", Attempt: 1, PromptID: "prompt"}
}

// createTurn creates the open test turn of Session name.
func createTurn(t *testing.T, store *pgstore.Store, epoch storagev1.ControllerEpochFence, name string) *storagev1.SessionTurn {
	t.Helper()
	turn, err := store.CreateSessionTurnRecord(writeContext(t, store, epoch, "CreateSessionTurnRecord"), turnRequest(epoch, name))
	require.NoError(t, err)
	return turn
}

func turnRequest(epoch storagev1.ControllerEpochFence, name string) storagev1.CreateSessionTurnRecordRequest {
	return storagev1.CreateSessionTurnRecordRequest{
		Namespace: namespace, SessionName: name, Fence: epoch,
		Turn: storagev1.SessionTurn{
			Key: turnKey(name), PromptAttemptID: name + "-attempt", RequestDigest: testDigest(name + " turn"),
			UserPrompt: "the question", CreatedAt: requestTime, UpdatedAt: requestTime,
		},
	}
}

// finalization finalizes the test turn of Session name at version 1.
func finalization(epoch storagev1.ControllerEpochFence, name, label string) storagev1.SealedSessionTurnFinalization {
	key := turnKey(name)
	id, _ := key.CanonicalID()
	payload := []byte(`{"phase":"Succeeded"}`)
	return storagev1.SealedSessionTurnFinalization{
		Key: key, Namespace: namespace, SessionName: name, Fence: epoch,
		ExpectedTurnVersion: 1, FinalizationDigest: testDigest("finalization " + label),
		TerminalKind: storagev1.SessionTurnAssistantResult, TerminalContent: "the answer",
		Projection: storagev1.OutboxProjection{
			ID: storagev1.CanonicalControlID("outbox", id, "TaskTerminalStatus"), AggregateKind: "SessionTurn", AggregateID: id,
			ProjectionKind: "TaskTerminalStatus", Payload: payload, PayloadDigest: storagev1.CanonicalBytesDigest(payload),
		},
		FinalizedAt: requestTime.Add(time.Minute), UserMessageID: "user-" + label, TerminalMessageID: "terminal-" + label,
		InputTokens: 3, OutputTokens: 5,
	}
}

func finalize(
	t *testing.T, store *pgstore.Store, epoch storagev1.ControllerEpochFence, request storagev1.SealedSessionTurnFinalization,
) (*storagev1.SessionTurn, error) {
	t.Helper()
	return store.CommitSealedSessionTurnFinalization(writeContext(t, store, epoch, "CommitSealedSessionTurnFinalization"), request)
}

// A turn is created once; a repeat returns it, and other input under its key
// is refused. Its finalization appends the turn's messages with Orka's IDs,
// counts its usage once, releases its Task's lock and records the terminal
// data; a repeat returns the finalized turn.
func TestSessionTurnLifecycle(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	createSession(t, store, epoch, "turned")
	require.NoError(t, store.AcquireLock(writeContext(t, store, epoch, "AcquireLock"),
		namespace, "turned", "turned-task", "turned-task", requestTime))
	turn := createTurn(t, store, epoch, "turned")
	require.Equal(t, storagev1.SessionTurnOpen, turn.State)
	require.Equal(t, int64(1), turn.Version)
	require.Equal(t, createTurn(t, store, epoch, "turned").ID, turn.ID, "a repeated create returns the stored turn")
	changed := turnRequest(epoch, "turned")
	changed.Turn.UserPrompt = "another question"
	_, err := store.CreateSessionTurnRecord(writeContext(t, store, epoch, "CreateSessionTurnRecord"), changed)
	require.ErrorIs(t, err, storagev1.ErrConflict)

	request := finalization(epoch, "turned", "first")
	finalized, err := finalize(t, store, epoch, request)
	require.NoError(t, err)
	require.Equal(t, storagev1.SessionTurnFinalized, finalized.State)
	require.Equal(t, int64(2), finalized.Version)
	stored, err := store.GetSessionTurn(t.Context(), turn.ID)
	require.NoError(t, err)
	require.Equal(t, finalized, stored)

	replay, err := finalize(t, store, epoch, request)
	require.NoError(t, err, "a repeated finalization returns the finalized turn")
	require.Equal(t, finalized.Version, replay.Version)
	other := request
	other.TerminalContent = "another answer"
	_, err = finalize(t, store, epoch, other)
	require.ErrorIs(t, err, storagev1.ErrConflict)

	session, err := store.GetSession(t.Context(), namespace, "turned")
	require.NoError(t, err)
	require.Len(t, session.Messages, 2)
	require.Equal(t, "user-first", session.Messages[0].ID)
	require.Equal(t, "user", session.Messages[0].Role)
	require.Equal(t, "the question", session.Messages[0].Content)
	require.Equal(t, "terminal-first", session.Messages[1].ID)
	require.Equal(t, "assistant", session.Messages[1].Role)
	require.Equal(t, 2, session.MessageCount)
	require.Equal(t, 3, session.InputTokens, "usage is counted once")
	require.Equal(t, 5, session.OutputTokens)
	require.Empty(t, session.ActiveTask, "finalization releases the turn's Task lock")

	basis, err := store.ReadSessionTurnFinalizationBasis(t.Context(), turn.ID, namespace, "turned")
	require.NoError(t, err)
	require.Equal(t, 2, basis.MessageCount)
	require.Equal(t, "terminal-first", basis.LastMessageID)
	require.Nil(t, basis.NativeSession)
}

// A finalization refuses a stale version, a turn of another Session, a
// message ID already in the transcript and native state that does not match
// the transcript, and then changes nothing.
func TestSessionTurnFinalizationRefusals(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	createSession(t, store, epoch, "turned")
	createSession(t, store, epoch, "elsewhere")
	turn := createTurn(t, store, epoch, "turned")
	require.NoError(t, store.AppendMessages(writeContext(t, store, epoch, "AppendMessages"), namespace, "turned",
		[]storagev1.SessionMessage{{ID: "taken", Role: "user", Content: "earlier"}}))

	stale := finalization(epoch, "turned", "stale")
	stale.ExpectedTurnVersion = 2
	_, err := finalize(t, store, epoch, stale)
	require.ErrorIs(t, err, storagev1.ErrConflict)
	misplaced := finalization(epoch, "turned", "misplaced")
	misplaced.SessionName = "elsewhere"
	_, err = finalize(t, store, epoch, misplaced)
	require.ErrorIs(t, err, storagev1.ErrConflict)
	duplicate := finalization(epoch, "turned", "duplicate")
	duplicate.TerminalMessageID = "taken"
	_, err = finalize(t, store, epoch, duplicate)
	require.ErrorIs(t, err, storagev1.ErrConflict)
	missingNative := finalization(epoch, "turned", "native")
	missingNative.NativeSessionDigest = testDigest("native")
	_, err = finalize(t, store, epoch, missingNative)
	require.ErrorIs(t, err, storagev1.ErrValidation)
	moved := finalization(epoch, "turned", "moved")
	moved.NativeSessionDigest = testDigest("moved native")
	record := storagev1.SealedNativeSession{
		Namespace: namespace, SessionName: "turned", SessionUID: turn.Key.SessionUID, RecordDigest: testDigest("record"),
		DataDigest: testDigest("data"), SourceOperationID: "capture", RuntimeSessionGeneration: 1,
		MessageCount: 3, ThroughMessageID: moved.TerminalMessageID, Nonce: opaqueBytes("n"), Ciphertext: opaqueBytes("c"),
	}
	moved.NativeSession = &storagev1.SealedNativeSessionFinalization{
		Record: record, RequestDigest: testDigest("capture"), ExpectedMessageCount: 0,
	}
	_, err = finalize(t, store, epoch, moved)
	require.ErrorIs(t, err, storagev1.ErrConflict, "the transcript has a message the native state was not sealed against")
	require.ErrorContains(t, err, "transcript changed after its native state was sealed")

	stored, err := store.GetSessionTurn(t.Context(), turn.ID)
	require.NoError(t, err)
	require.Equal(t, storagev1.SessionTurnOpen, stored.State)
	session, err := store.GetSession(t.Context(), namespace, "turned")
	require.NoError(t, err)
	require.Equal(t, 1, session.MessageCount)
	require.Zero(t, session.InputTokens)
}

// A Session UID binds turns to one Session, and a turn needs its Session.
func TestSessionTurnBindings(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	_, err := store.CreateSessionTurnRecord(writeContext(t, store, epoch, "CreateSessionTurnRecord"), turnRequest(epoch, "absent"))
	require.ErrorIs(t, err, storagev1.ErrNotFound)
	createSession(t, store, epoch, "first")
	createSession(t, store, epoch, "second")
	createTurn(t, store, epoch, "first")
	request := turnRequest(epoch, "first")
	request.SessionName = "second"
	_, err = store.CreateSessionTurnRecord(writeContext(t, store, epoch, "CreateSessionTurnRecord"), request)
	require.ErrorIs(t, err, storagev1.ErrConflict, "the turn belongs to the first Session")
	request.Turn.Key.PromptID = "another-prompt"
	_, err = store.CreateSessionTurnRecord(writeContext(t, store, epoch, "CreateSessionTurnRecord"), request)
	require.ErrorIs(t, err, storagev1.ErrConflict, "the Session UID belongs to the first Session")
	_, err = store.GetSessionTurn(t.Context(), "no-such-turn")
	require.ErrorIs(t, err, storagev1.ErrNotFound)
}

// A Session with an open or publication-backed turn, or with a turn whose
// terminal projection has not settled, is not deleted; a Session whose
// turns are finalized and settled is deleted with them and their
// projections.
func TestDeleteSessionGatesOnTurns(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	createSession(t, store, epoch, "turned")
	turn := createTurn(t, store, epoch, "turned")
	err := store.DeleteSession(writeContext(t, store, epoch, "DeleteSession"), namespace, "turned", requestTime)
	require.ErrorIs(t, err, storagev1.ErrConflict, "an open turn keeps the Session")

	request := finalization(epoch, "turned", "done")
	_, err = finalize(t, store, epoch, request)
	require.NoError(t, err)
	err = store.DeleteSession(writeContext(t, store, epoch, "DeleteSession"), namespace, "turned", requestTime)
	require.ErrorIs(t, err, storagev1.ErrConflict, "an unsettled terminal projection keeps the Session")
	require.ErrorContains(t, err, "terminal projections have not settled")
	settleTurnProjection(t, store, epoch, request, storagev1.OutboxProjectionDelivered)
	require.NoError(t, store.DeleteSession(writeContext(t, store, epoch, "DeleteSession"), namespace, "turned", requestTime))
	_, err = store.GetSessionTurn(t.Context(), turn.ID)
	require.ErrorIs(t, err, storagev1.ErrNotFound, "the finalized turn went with the Session")
	_, err = store.GetOutboxProjection(t.Context(), request.Projection.ID)
	require.ErrorIs(t, err, storagev1.ErrNotFound, "the settled projection went with its turn")

	createSession(t, store, epoch, "published")
	createTurn(t, store, epoch, "published")
	published := finalization(epoch, "published", "published")
	published.PublicationID = "publication-1"
	published.PublicationReceipt = &storagev1.PublicationReceipt{PublicationID: "publication-1", Generation: 1}
	_, err = finalize(t, store, epoch, published)
	require.NoError(t, err)
	settleTurnProjection(t, store, epoch, published, storagev1.OutboxProjectionDelivered)
	err = store.DeleteSession(writeContext(t, store, epoch, "DeleteSession"), namespace, "published", requestTime)
	require.ErrorIs(t, err, storagev1.ErrConflict, "a publication-backed turn keeps the Session")
	require.ErrorContains(t, err, "publication-backed")
}

// Releasing a chat turn keeps an empty chat Session that has a SessionTurn.
func TestReleaseChatTurnKeepsASessionWithTurns(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	chat := &storagev1.SessionRecord{Namespace: namespace, Name: "chat", SessionType: storagev1.SessionTypeChat}
	_, err := store.AcquireChatTurn(writeContext(t, store, epoch, "AcquireChatTurn"), storagev1.AcquireChatTurnRequest{
		Session: chat, TurnID: "turn-1", Now: requestTime, ExpiresAt: requestTime.Add(time.Minute),
	})
	require.NoError(t, err)
	createTurn(t, store, epoch, "chat")
	require.NoError(t, store.ReleaseChatTurn(writeContext(t, store, epoch, "ReleaseChatTurn"), namespace, "chat", "turn-1", true))
	_, err = store.GetSessionType(t.Context(), namespace, "chat")
	require.NoError(t, err)
}

// A turn's Task UID retains its execution snapshots.
func TestSessionTurnsRetainSnapshots(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	createSession(t, store, epoch, "turned")
	createTurn(t, store, epoch, "turned")
	counts, err := store.CountAgentExecutionSnapshotReferences(t.Context(),
		storagev1.AgentExecutionSnapshotKey{TaskUID: "turned-task", Digest: testDigest("snapshot")})
	require.NoError(t, err)
	require.Equal(t, int64(1), counts.SessionTurns)
	counts, err = store.CountAgentExecutionSnapshotReferences(t.Context(),
		storagev1.AgentExecutionSnapshotKey{TaskUID: "other-task", Digest: testDigest("snapshot")})
	require.NoError(t, err)
	require.Zero(t, counts.Total())
}

// A turn that reaches its Session behind the Session's deletion finds it
// gone, and a deletion behind a turn's creation finds the open turn.
func TestSessionTurnAndDeletionAreOrdered(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	createSession(t, store, epoch, "doomed")
	deleteCtx := writeContext(t, store, epoch, "DeleteSession")
	createCtx := writeContext(t, store, epoch, "CreateSessionTurnRecord")
	release := holdReceipts(t, store)
	deleted := inBackground(func() error { return store.DeleteSession(deleteCtx, namespace, "doomed", requestTime) })
	waitForLockWaiter(t, store, "INSERT INTO operation_receipts")
	created := inBackground(func() error {
		_, err := store.CreateSessionTurnRecord(createCtx, turnRequest(epoch, "doomed"))
		return err
	})
	waitUntilBlockedOrDone(t, store, "sessions", func() bool { return len(created) > 0 })
	release()
	require.NoError(t, <-deleted)
	require.ErrorIs(t, <-created, storagev1.ErrNotFound)

	createSession(t, store, epoch, "kept")
	createCtx = writeContext(t, store, epoch, "CreateSessionTurnRecord")
	deleteCtx = writeContext(t, store, epoch, "DeleteSession")
	release = holdReceipts(t, store)
	created = inBackground(func() error {
		_, err := store.CreateSessionTurnRecord(createCtx, turnRequest(epoch, "kept"))
		return err
	})
	waitForLockWaiter(t, store, "INSERT INTO operation_receipts")
	deleted = inBackground(func() error { return store.DeleteSession(deleteCtx, namespace, "kept", requestTime) })
	waitUntilBlockedOrDone(t, store, "sessions", func() bool { return len(deleted) > 0 })
	release()
	require.NoError(t, <-created)
	require.ErrorIs(t, <-deleted, storagev1.ErrConflict)
}

// longIdentifier returns a random identifier of the longest length the
// contract allows, which PostgreSQL cannot compress.
func longIdentifier(t *testing.T) string {
	t.Helper()
	random := make([]byte, storagev1.MaxControlIdentifierBytes*3/4)
	_, err := rand.Read(random)
	require.NoError(t, err)
	return base64.RawURLEncoding.EncodeToString(random)
}

// A turn takes the longest key the contract allows: a Session UID, Task UID
// and prompt ID of 1,024 bytes each, more together than a B-tree entry
// holds. Its canonical ID alone keys it.
func TestASessionTurnTakesTheLongestKey(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	createSession(t, store, epoch, "long")
	request := turnRequest(epoch, "long")
	request.Turn.Key = storagev1.SessionTurnKey{
		SessionUID: longIdentifier(t), LeaseGeneration: 1, TaskUID: longIdentifier(t), Attempt: 1, PromptID: longIdentifier(t),
	}
	require.NoError(t, store.AcquireLock(writeContext(t, store, epoch, "AcquireLock"),
		namespace, "long", "long-task", request.Turn.Key.TaskUID, requestTime))
	for range 2 {
		turn, err := store.CreateSessionTurnRecord(writeContext(t, store, epoch, "CreateSessionTurnRecord"), request)
		require.NoError(t, err)
		require.Equal(t, request.Turn.Key, turn.Key)
	}
}

// A turn is not created behind a pending cleanup plan, which it would leave
// unable to complete.
func TestATurnIsNotCreatedBehindACleanupPlan(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	createSession(t, store, epoch, "doomed")
	bindSession(t, store, epoch, "doomed")
	prepareCleanup(t, store, epoch, cleanupIntent("doomed", turnKey("doomed").SessionUID))
	_, err := store.CreateSessionTurnRecord(writeContext(t, store, epoch, "CreateSessionTurnRecord"), turnRequest(epoch, "doomed"))
	require.ErrorIs(t, err, storagev1.ErrConflict)
}

// A new turn carries no projection, which only its finalization records.
func TestANewTurnCarriesNoProjection(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	createSession(t, store, epoch, "projected")
	for _, change := range []func(*storagev1.SessionTurn){
		func(turn *storagev1.SessionTurn) { turn.ProjectionID = "projection-1" },
		func(turn *storagev1.SessionTurn) { turn.ProjectionKind = "TaskTerminalStatus" },
		func(turn *storagev1.SessionTurn) { turn.ProjectionDigest = testDigest("projection") },
		func(turn *storagev1.SessionTurn) { turn.ProjectionAvailableAt = requestTime },
	} {
		request := turnRequest(epoch, "projected")
		change(&request.Turn)
		_, err := store.CreateSessionTurnRecord(writeContext(t, store, epoch, "CreateSessionTurnRecord"), request)
		require.ErrorIs(t, err, storagev1.ErrValidation)
	}
}

// A finalization cannot append a message with the Session identity anchor's
// reserved ID.
func TestAFinalizationRefusesTheIdentityAnchorID(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	createSession(t, store, epoch, "anchored")
	createTurn(t, store, epoch, "anchored")
	for _, change := range []func(*storagev1.SealedSessionTurnFinalization){
		func(request *storagev1.SealedSessionTurnFinalization) { request.UserMessageID = "orka:soul-context" },
		func(request *storagev1.SealedSessionTurnFinalization) {
			request.TerminalMessageID = "orka:soul-context"
		},
	} {
		request := finalization(epoch, "anchored", "anchor")
		change(&request)
		_, err := finalize(t, store, epoch, request)
		require.ErrorIs(t, err, storagev1.ErrValidation)
	}
}

// A repeated finalization returns the turn when it leaves its times to the
// database clock, and when its publication receipt carries times that a
// stored receipt no longer has in the same form.
func TestARepeatedFinalizationMatchesItsStoredForm(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	for name, change := range map[string]func(*storagev1.SealedSessionTurnFinalization){
		"database clock": func(request *storagev1.SealedSessionTurnFinalization) {
			request.FinalizedAt, request.Projection.AvailableAt = time.Time{}, time.Time{}
		},
		"receipt times": func(request *storagev1.SealedSessionTurnFinalization) {
			request.PublicationID = "publication-1"
			request.PublicationReceipt = &storagev1.PublicationReceipt{PublicationID: "publication-1", Generation: 1,
				Prepared: &storagev1.PreparedPublicationReceipt{PreparedAt: time.Now()}}
		},
	} {
		t.Run(name, func(t *testing.T) {
			session := strings.ReplaceAll(name, " ", "-")
			createSession(t, store, epoch, session)
			createTurn(t, store, epoch, session)
			request := finalization(epoch, session, session)
			change(&request)
			first, err := finalize(t, store, epoch, request)
			require.NoError(t, err)
			again, err := finalize(t, store, epoch, request)
			require.NoError(t, err)
			require.Equal(t, first.ID, again.ID)
		})
	}
}
