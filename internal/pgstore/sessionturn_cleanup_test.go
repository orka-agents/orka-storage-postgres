package pgstore_test

import (
	"encoding/json"
	"testing"
	"time"

	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
	"github.com/stretchr/testify/require"

	"github.com/orka-agents/orka-storage-postgres/internal/pgstore"
)

// bindSession binds the Session name to the Session UID of its test turns.
func bindSession(t *testing.T, store *pgstore.Store, epoch storagev1.ControllerEpochFence, name string) {
	t.Helper()
	require.NoError(t, store.BindSessionCleanupIdentity(writeContext(t, store, epoch, "BindSessionCleanupIdentity"),
		namespace, name, turnKey(name).SessionUID))
}

func prepareError(t *testing.T, store *pgstore.Store, epoch storagev1.ControllerEpochFence, intent storagev1.SessionCleanupIntent) error {
	t.Helper()
	_, err := store.PrepareSessionCleanup(writeContext(t, store, epoch, "PrepareSessionCleanup"), intent)
	return err
}

// A cleanup refuses a Session whose turn is open, and a Session with turns
// whose terminal projections have not settled. A dead-lettered projection
// has settled: the cleanup completes and archives the turn with it.
func TestCleanupJudgesTheSessionsTurns(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	createSession(t, store, epoch, "turned")
	bindSession(t, store, epoch, "turned")
	turn := createTurn(t, store, epoch, "turned")
	intent := cleanupIntent("turned", turnKey("turned").SessionUID)
	err := prepareError(t, store, epoch, intent)
	require.ErrorIs(t, err, storagev1.ErrConflict)
	require.ErrorContains(t, err, "open or not under")

	request := finalization(epoch, "turned", "done")
	_, err = finalize(t, store, epoch, request)
	require.NoError(t, err)
	err = prepareError(t, store, epoch, intent)
	require.ErrorIs(t, err, storagev1.ErrConflict)
	require.ErrorContains(t, err, "terminal projections have not settled")
	_, err = store.GetSessionCleanupIntent(t.Context(), namespace, "turned")
	require.ErrorIs(t, err, storagev1.ErrNotFound)

	settleTurnProjection(t, store, epoch, request, storagev1.OutboxProjectionDeadLetter)
	prepareCleanup(t, store, epoch, intent)
	require.NoError(t, completeCleanup(t, store, epoch, intent))
	receipt, err := store.GetSessionTurnCleanupReceipt(t.Context(), namespace, "turned", turn.PromptAttemptID)
	require.NoError(t, err)
	require.Equal(t, storagev1.OutboxProjectionDeadLetter, receipt.ProjectionState)
	require.Empty(t, receipt.DeliveryDigest)
	require.Nil(t, receipt.DeliveredAt)
}

// A transcript-only cleanup refuses a Session with turns, and a turn with a
// malformed outcome marker refuses any cleanup.
func TestCleanupRefusesUnprovenTurns(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	createSession(t, store, epoch, "plain")
	createTurn(t, store, epoch, "plain")
	_, err := finalize(t, store, epoch, finalization(epoch, "plain", "done"))
	require.NoError(t, err)
	err = prepareError(t, store, epoch, cleanupIntent("plain", ""))
	require.ErrorIs(t, err, storagev1.ErrConflict)
	require.ErrorContains(t, err, "open or not under")

	createSession(t, store, epoch, "marked")
	createTurn(t, store, epoch, "marked")
	marked := finalization(epoch, "marked", "marked")
	marked.TerminalKind, marked.TerminalContent = storagev1.SessionTurnOutcomeMarker, "not a JSON marker"
	_, err = finalize(t, store, epoch, marked)
	require.NoError(t, err)
	err = prepareError(t, store, epoch, cleanupIntent("marked", turnKey("marked").SessionUID))
	require.ErrorIs(t, err, storagev1.ErrConflict)
	require.ErrorContains(t, err, "malformed outcome marker")
}

// A turn under the plan's Session UID proves the identity of a Session that
// was never bound; without one the plan is refused for want of proof.
func TestATurnProvesAnUnboundSessionIdentity(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	createSession(t, store, epoch, "legacy")
	intent := cleanupIntent("legacy", turnKey("legacy").SessionUID)
	err := prepareError(t, store, epoch, intent)
	require.ErrorContains(t, err, "no SessionTurn proof")

	createTurn(t, store, epoch, "legacy")
	_, err = finalize(t, store, epoch, finalization(epoch, "legacy", "done"))
	require.NoError(t, err)
	err = prepareError(t, store, epoch, intent)
	require.ErrorIs(t, err, storagev1.ErrConflict)
	require.NotContains(t, err.Error(), "no SessionTurn proof", "the turn proves the identity")
}

// The cleanup turn listing returns the finalized turns under the plan
// without their prompts or terminal content. Completion refuses while the
// turns' projections have not settled; once they have, it archives each
// turn with its delivered projection and deletes both.
func TestCleanupListsTheSessionsTurns(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	createSession(t, store, epoch, "turned")
	bindSession(t, store, epoch, "turned")
	intent := cleanupIntent("turned", turnKey("turned").SessionUID)
	prepareCleanup(t, store, epoch, intent)
	// A turn finalized after the plan, as a racing turn could leave it. A new
	// turn is refused behind a pending plan, so the plan is set aside while
	// the turn is created and finalized.
	execSQL(t, store, `CREATE TABLE parked_intents AS SELECT * FROM session_cleanup_intents`)
	execSQL(t, store, `DELETE FROM session_cleanup_intents`)
	turn := createTurn(t, store, epoch, "turned")
	request := finalization(epoch, "turned", "done")
	_, err := finalize(t, store, epoch, request)
	require.NoError(t, err)
	execSQL(t, store, `INSERT INTO session_cleanup_intents SELECT * FROM parked_intents`)

	turns, err := store.ListSessionCleanupTurns(t.Context(), intent)
	require.NoError(t, err)
	require.Len(t, turns, 1)
	require.Equal(t, turn.ID, turns[0].ID)
	require.Equal(t, storagev1.SessionTurnFinalized, turns[0].State)
	require.Empty(t, turns[0].UserPrompt)
	require.Empty(t, turns[0].TerminalContent)

	require.ErrorIs(t, completeCleanup(t, store, epoch, intent), storagev1.ErrConflict)
	_, err = store.GetSessionTurn(t.Context(), turn.ID)
	require.NoError(t, err, "a refused completion keeps the turn")
	_, err = store.GetSessionTurnCleanupReceipt(t.Context(), namespace, "turned", turn.PromptAttemptID)
	require.ErrorIs(t, err, storagev1.ErrNotFound, "a refused completion archives nothing")

	delivered := settleTurnProjection(t, store, epoch, request, storagev1.OutboxProjectionDelivered)
	require.NoError(t, completeCleanup(t, store, epoch, intent))
	_, err = store.GetSessionTurn(t.Context(), turn.ID)
	require.ErrorIs(t, err, storagev1.ErrNotFound)
	_, err = store.GetOutboxProjection(t.Context(), request.Projection.ID)
	require.ErrorIs(t, err, storagev1.ErrNotFound, "the projection went with its turn")
	receipt, err := store.GetSessionTurnCleanupReceipt(t.Context(), namespace, "turned", turn.PromptAttemptID)
	require.NoError(t, err)
	require.Equal(t, turn.ID, receipt.TurnID)
	require.Equal(t, intent.OperationID, receipt.OperationID)
	require.Equal(t, request.Projection.ID, receipt.ProjectionID)
	require.Equal(t, request.Projection.ProjectionKind, receipt.ProjectionKind)
	require.Equal(t, turn.ID, receipt.AggregateID)
	require.Equal(t, []byte(request.Projection.Payload), receipt.Payload)
	require.Equal(t, storagev1.OutboxProjectionDelivered, receipt.ProjectionState)
	require.Equal(t, delivered.DeliveryDigest, receipt.DeliveryDigest)
	require.NotNil(t, receipt.DeliveredAt)
	require.True(t, delivered.DeliveredAt.Equal(*receipt.DeliveredAt))
	require.True(t, request.FinalizedAt.Equal(receipt.FinalizedAt))
}

// A turn cleanup receipt is served only once no turn of its ID, and no
// projection of that turn, remains.
func TestATurnCleanupReceiptWaitsForTheTurn(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	createSession(t, store, epoch, "other")
	turn := createTurn(t, store, epoch, "other")
	operationID := "delete-gone"
	operationDigest := testDigest(operationID)
	payload := []byte(`{"phase":"Succeeded"}`)
	deliveredAt := requestTime.Add(time.Hour)
	receipt := storagev1.SessionTurnCleanupReceipt{
		Namespace: namespace, SessionName: "gone", OperationID: operationID, OperationDigest: operationDigest,
		TurnID: turn.ID, Key: turn.Key, PromptAttemptID: turn.PromptAttemptID,
		TerminalKind: storagev1.SessionTurnAssistantResult, FinalizedAt: requestTime,
		ProjectionID:   storagev1.CanonicalControlID("outbox", turn.ID, "TaskTerminalStatus"),
		ProjectionKind: "TaskTerminalStatus", ProjectionDigest: storagev1.CanonicalBytesDigest(payload),
		AggregateKind: "SessionTurn", AggregateID: turn.ID, Payload: payload,
		PayloadDigest: storagev1.CanonicalBytesDigest(payload), ProjectionState: storagev1.OutboxProjectionDelivered,
		DeliveryDigest: testDigest("delivery"), DeliveredAt: &deliveredAt,
	}
	require.NoError(t, receipt.Validate(namespace, "gone", turn.ID))
	encoded, err := json.Marshal(receipt)
	require.NoError(t, err)
	execSQL(t, store, `INSERT INTO session_cleanup_completions
		(namespace, session_name, session_uid, operation_id, operation_digest, completed_at)
		VALUES ($1, 'gone', $2, $3, $4, '2030-01-02T03:04:05.000000000Z')`,
		namespace, turn.Key.SessionUID, operationID, operationDigest)
	execSQL(t, store, `INSERT INTO session_turn_cleanup_receipts
		(turn_id, prompt_attempt_id, namespace, session_name, session_uid, receipt_digest, receipt)
		VALUES ($1, $2, $3, 'gone', $4, $5, $6)`,
		turn.ID, turn.PromptAttemptID, namespace, turn.Key.SessionUID, storagev1.CanonicalBytesDigest(encoded), encoded)

	_, err = store.GetSessionTurnCleanupReceipt(t.Context(), namespace, "gone", turn.PromptAttemptID)
	require.ErrorIs(t, err, storagev1.ErrNotFound, "the turn still exists")
	execSQL(t, store, `DELETE FROM session_turns WHERE id = $1`, turn.ID)
	_, err = enqueue(t, store, epoch, &storagev1.OutboxProjection{
		ID: receipt.ProjectionID, AggregateKind: "SessionTurn", AggregateID: turn.ID, ProjectionKind: receipt.ProjectionKind,
		Payload: payload, PayloadDigest: receipt.PayloadDigest,
	})
	require.NoError(t, err)
	_, err = store.GetSessionTurnCleanupReceipt(t.Context(), namespace, "gone", turn.PromptAttemptID)
	require.ErrorIs(t, err, storagev1.ErrNotFound, "a projection of the turn still exists")
	execSQL(t, store, `DELETE FROM outbox_projections WHERE id = $1`, receipt.ProjectionID)
	got, err := store.GetSessionTurnCleanupReceipt(t.Context(), namespace, "gone", turn.PromptAttemptID)
	require.NoError(t, err)
	require.Equal(t, turn.ID, got.TurnID)
}

// A finalized turn without its terminal projection, as a turn finalized
// before this adapter stored outbox projections is left, keeps its Session
// from deletion and cleanup. Repeating its finalization restores the
// projection, deferred, without moving a projection that exists.
func TestATurnWithoutItsProjectionIsRestoredByItsFinalization(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	createSession(t, store, epoch, "turned")
	bindSession(t, store, epoch, "turned")
	createTurn(t, store, epoch, "turned")
	request := finalization(epoch, "turned", "done")
	turn, err := finalize(t, store, epoch, request)
	require.NoError(t, err)
	execSQL(t, store, `DELETE FROM outbox_projections`)

	// Another projection under the turn's recorded ID is not the turn's.
	_, err = enqueue(t, store, epoch, testProjection(request.Projection.ID, `{"other":true}`, time.Time{}))
	require.NoError(t, err)
	err = store.DeleteSession(writeContext(t, store, epoch, "DeleteSession"), namespace, "turned", requestTime)
	require.ErrorIs(t, err, storagev1.ErrConflict)
	require.ErrorContains(t, err, "without its terminal projection")
	_, err = finalize(t, store, epoch, request)
	require.ErrorIs(t, err, storagev1.ErrConflict, "a repeat does not take another projection for the turn's")
	execSQL(t, store, `DELETE FROM outbox_projections`)

	intent := cleanupIntent("turned", turnKey("turned").SessionUID)
	err = prepareError(t, store, epoch, intent)
	require.ErrorIs(t, err, storagev1.ErrConflict)
	require.ErrorContains(t, err, "without its terminal projection")
	err = store.DeleteSession(writeContext(t, store, epoch, "DeleteSession"), namespace, "turned", requestTime)
	require.ErrorIs(t, err, storagev1.ErrConflict)
	require.ErrorContains(t, err, "without its terminal projection")

	_, err = finalize(t, store, epoch, request)
	require.NoError(t, err)
	restored, err := store.GetOutboxProjection(t.Context(), request.Projection.ID)
	require.NoError(t, err)
	require.Equal(t, storagev1.OutboxProjectionPending, restored.State)
	require.True(t, restored.CreatedAt.Equal(*turn.FinalizedAt))
	require.True(t, restored.InitialAvailableAt.Equal(turn.ProjectionAvailableAt))
	require.Equal(t, 9999, restored.AvailableAt.Year(), "the restored projection waits for its activation")

	activated := settleTurnProjection(t, store, epoch, request, storagev1.OutboxProjectionDelivered)
	_, err = finalize(t, store, epoch, request)
	require.NoError(t, err)
	unchanged, err := store.GetOutboxProjection(t.Context(), request.Projection.ID)
	require.NoError(t, err)
	require.Equal(t, activated.Version, unchanged.Version, "a repeat leaves an existing projection as it is")
	prepareCleanup(t, store, epoch, intent)
	require.NoError(t, completeCleanup(t, store, epoch, intent))
}

// A cleanup is refused, before its plan is recorded, when its completion
// could not archive one of the Session's turns: a turn finalized with a
// terminal projection other than the canonical TaskTerminalStatus one, or
// one whose prompt attempt already has a receipt. The Session can still be
// deleted.
func TestCleanupRefusesATurnItCouldNotArchive(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	createSession(t, store, epoch, "named")
	bindSession(t, store, epoch, "named")
	createTurn(t, store, epoch, "named")
	request := finalization(epoch, "named", "done")
	request.Projection.ID = "projection-of-named"
	_, err := finalize(t, store, epoch, request)
	require.NoError(t, err)
	settleTurnProjection(t, store, epoch, request, storagev1.OutboxProjectionDelivered)

	intent := cleanupIntent("named", turnKey("named").SessionUID)
	err = prepareError(t, store, epoch, intent)
	require.ErrorIs(t, err, storagev1.ErrConflict)
	require.ErrorContains(t, err, "cannot be archived")
	_, err = store.GetSessionCleanupIntent(t.Context(), namespace, "named")
	require.ErrorIs(t, err, storagev1.ErrNotFound, "no plan is recorded")
	require.NoError(t, store.DeleteSession(writeContext(t, store, epoch, "DeleteSession"), namespace, "named", requestTime))

	createSession(t, store, epoch, "archived")
	bindSession(t, store, epoch, "archived")
	turn := createTurn(t, store, epoch, "archived")
	archived := finalization(epoch, "archived", "done")
	_, err = finalize(t, store, epoch, archived)
	require.NoError(t, err)
	settleTurnProjection(t, store, epoch, archived, storagev1.OutboxProjectionDelivered)
	execSQL(t, store, `INSERT INTO session_turn_cleanup_receipts
		(turn_id, prompt_attempt_id, namespace, session_name, session_uid, receipt_digest, receipt)
		VALUES ('another-turn', $1, 'elsewhere', 'other', 'other-uid', 'sha256:0', '{}')`, turn.PromptAttemptID)
	err = prepareError(t, store, epoch, cleanupIntent("archived", turnKey("archived").SessionUID))
	require.ErrorIs(t, err, storagev1.ErrConflict)
	require.ErrorContains(t, err, "already has a cleanup receipt")
}
