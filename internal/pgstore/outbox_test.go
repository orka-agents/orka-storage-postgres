package pgstore_test

import (
	"context"
	"encoding/json"
	"sync"
	"testing"
	"time"

	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
	"github.com/stretchr/testify/require"

	"github.com/orka-agents/orka-storage-postgres/internal/pgstore"
)

// testProjection is a new projection id with payload, available at
// availableAt, or at its creation when that is zero.
func testProjection(id, payload string, availableAt time.Time) *storagev1.OutboxProjection {
	body := json.RawMessage(payload)
	return &storagev1.OutboxProjection{
		ID: id, AggregateKind: "TestAggregate", AggregateID: "aggregate-" + id, ProjectionKind: "TestDelivery",
		Payload: body, PayloadDigest: storagev1.CanonicalBytesDigest(body), AvailableAt: availableAt,
	}
}

func enqueue(
	t *testing.T, store *pgstore.Store, epoch storagev1.ControllerEpochFence, projection *storagev1.OutboxProjection,
) (*storagev1.OutboxProjection, error) {
	t.Helper()
	return store.EnqueueOutboxProjectionRecord(writeContext(t, store, epoch, "EnqueueOutboxProjectionRecord"), projection, epoch)
}

// claim claims, as the worker "worker", up to limit projections at now, or
// at the database clock when now is zero.
func claim(
	t *testing.T, store *pgstore.Store, epoch storagev1.ControllerEpochFence, limit int, now time.Time,
) []storagev1.OutboxProjection {
	t.Helper()
	claimed, err := store.ClaimOutboxProjectionRecords(writeContext(t, store, epoch, "ClaimOutboxProjectionRecords"),
		storagev1.ClaimOutboxProjectionsRequest{Fence: epoch, WorkerID: "worker", Limit: limit, LeaseDuration: time.Minute, Now: now})
	require.NoError(t, err)
	return claimed
}

func complete(
	t *testing.T, store *pgstore.Store, epoch storagev1.ControllerEpochFence, request storagev1.CompleteOutboxProjectionRequest,
) (*storagev1.OutboxProjection, error) {
	t.Helper()
	request.Fence = epoch
	return store.CompleteOutboxProjectionRecord(writeContext(t, store, epoch, "CompleteOutboxProjectionRecord"), request)
}

// activation activates the terminal projection of the turn the
// finalization request finalized, available at availableAt.
func activation(
	epoch storagev1.ControllerEpochFence, request storagev1.SealedSessionTurnFinalization, availableAt time.Time,
) storagev1.ActivateSessionTurnProjectionRequest {
	turnID, _ := request.Key.CanonicalID()
	return storagev1.ActivateSessionTurnProjectionRequest{
		TurnID: turnID, ProjectionID: request.Projection.ID, Fence: epoch, FinalizationDigest: request.FinalizationDigest,
		ExpectedAggregateKind: request.Projection.AggregateKind, ExpectedProjectionKind: request.Projection.ProjectionKind,
		ExpectedPayloadDigest: request.Projection.PayloadDigest, AvailableAt: availableAt, UpdatedAt: availableAt,
	}
}

func activate(
	t *testing.T, store *pgstore.Store, epoch storagev1.ControllerEpochFence, request storagev1.ActivateSessionTurnProjectionRequest,
) (*storagev1.OutboxProjection, error) {
	t.Helper()
	return store.ActivateSessionTurnProjection(writeContext(t, store, epoch, "ActivateSessionTurnProjection"), request)
}

// settleTurnProjection activates, claims and completes in state the
// terminal projection of the turn the finalization request finalized.
func settleTurnProjection(
	t *testing.T, store *pgstore.Store, epoch storagev1.ControllerEpochFence, request storagev1.SealedSessionTurnFinalization,
	state storagev1.OutboxProjectionState,
) *storagev1.OutboxProjection {
	t.Helper()
	_, err := activate(t, store, epoch, activation(epoch, request, request.FinalizedAt))
	require.NoError(t, err)
	claimed := claim(t, store, epoch, 1, request.FinalizedAt)
	require.Len(t, claimed, 1)
	require.Equal(t, request.Projection.ID, claimed[0].ID)
	completion := storagev1.CompleteOutboxProjectionRequest{
		ID: claimed[0].ID, ExpectedVersion: claimed[0].Version, LeaseOwner: "worker",
		OperationID: "settle-" + claimed[0].ID, OperationDigest: testDigest("settle " + claimed[0].ID),
		NewState: state, UpdatedAt: request.FinalizedAt.Add(time.Second),
	}
	if state == storagev1.OutboxProjectionDelivered {
		completion.DeliveryDigest = testDigest("delivery")
	} else {
		completion.LastError = "permanent failure"
	}
	settled, err := complete(t, store, epoch, completion)
	require.NoError(t, err)
	return settled
}

func backlog(t *testing.T, store *pgstore.Store) int64 {
	t.Helper()
	count, err := store.CountUnsettledOutboxProjections(t.Context())
	require.NoError(t, err)
	return count
}

// A finalization enqueues the turn's terminal projection at a deferred
// availability, so no claim takes it until its activation sets the
// availability it was finalized with or a later one. A repeated
// activation returns the activated projection; one for a different
// finalization is refused.
func TestAFinalizedTurnsProjectionWaitsForActivation(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	createSession(t, store, epoch, "turned")
	createTurn(t, store, epoch, "turned")
	request := finalization(epoch, "turned", "done")
	_, err := finalize(t, store, epoch, request)
	require.NoError(t, err)

	deferred, err := store.GetOutboxProjection(t.Context(), request.Projection.ID)
	require.NoError(t, err)
	require.Equal(t, storagev1.OutboxProjectionPending, deferred.State)
	require.True(t, deferred.CreatedAt.Equal(request.FinalizedAt), "the projection is created at the finalization time")
	require.True(t, deferred.InitialAvailableAt.Equal(request.FinalizedAt), "the projection keeps its real availability")
	require.True(t, deferred.AvailableAt.Equal(time.Date(9999, time.December, 31, 23, 59, 59, 0, time.UTC)))
	require.EqualValues(t, 1, backlog(t, store))
	require.Empty(t, claim(t, store, epoch, 10, request.FinalizedAt.AddDate(100, 0, 0)),
		"a deferred projection is not claimed")

	other := activation(epoch, request, request.FinalizedAt)
	other.FinalizationDigest = testDigest("another finalization")
	_, err = activate(t, store, epoch, other)
	require.ErrorIs(t, err, storagev1.ErrConflict)

	availableAt := request.FinalizedAt.Add(time.Hour)
	activated, err := activate(t, store, epoch, activation(epoch, request, availableAt))
	require.NoError(t, err)
	require.True(t, activated.AvailableAt.Equal(availableAt))
	require.EqualValues(t, 2, activated.Version)
	again, err := activate(t, store, epoch, activation(epoch, request, availableAt))
	require.NoError(t, err)
	require.EqualValues(t, 2, again.Version, "a repeated activation changes nothing")

	require.Empty(t, claim(t, store, epoch, 10, availableAt.Add(-time.Second)))
	claimed := claim(t, store, epoch, 10, availableAt)
	require.Len(t, claimed, 1)
	require.Equal(t, request.Projection.ID, claimed[0].ID)
}

// A projection claimed before its turn's activation is not moved by it.
func TestActivationRefusesAClaimedProjection(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	createSession(t, store, epoch, "turned")
	createTurn(t, store, epoch, "turned")
	request := finalization(epoch, "turned", "done")
	_, err := finalize(t, store, epoch, request)
	require.NoError(t, err)
	execSQL(t, store, `UPDATE outbox_projections SET available_at = initial_available_at`)
	require.Len(t, claim(t, store, epoch, 1, request.FinalizedAt), 1)

	_, err = activate(t, store, epoch, activation(epoch, request, request.FinalizedAt.Add(time.Hour)))
	require.ErrorIs(t, err, storagev1.ErrConflict)
	require.ErrorContains(t, err, "claimed before SessionTurn activation")
}

// A finalization whose projection ID holds another projection is refused
// whole: the turn stays open and its transcript unchanged.
func TestAFinalizationRefusesATakenProjectionID(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	createSession(t, store, epoch, "turned")
	turn := createTurn(t, store, epoch, "turned")
	request := finalization(epoch, "turned", "done")
	taken := testProjection(request.Projection.ID, `{"other":true}`, time.Time{})
	_, err := enqueue(t, store, epoch, taken)
	require.NoError(t, err)

	_, err = finalize(t, store, epoch, request)
	require.ErrorIs(t, err, storagev1.ErrConflict)
	stored, err := store.GetSessionTurn(t.Context(), turn.ID)
	require.NoError(t, err)
	require.Equal(t, storagev1.SessionTurnOpen, stored.State)
	transcript, err := store.LoadTranscript(t.Context(), namespace, "turned", 0)
	require.NoError(t, err)
	require.Empty(t, transcript)
}

// An enqueue that leaves its availability to the store matches a stored
// projection whatever availability that has; one that sets it matches only
// the same availability.
func TestAnEnqueueComparesOnlyTheScheduleItSets(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	first, err := enqueue(t, store, epoch, testProjection("unscheduled", `{"n":1}`, time.Time{}))
	require.NoError(t, err)
	replayed, err := enqueue(t, store, epoch, testProjection("unscheduled", `{"n":1}`, time.Time{}))
	require.NoError(t, err)
	require.True(t, replayed.InitialAvailableAt.Equal(first.InitialAvailableAt), "the replay returns the stored projection")

	_, err = enqueue(t, store, epoch, testProjection("scheduled", `{"n":1}`, requestTime))
	require.NoError(t, err)
	_, err = enqueue(t, store, epoch, testProjection("scheduled", `{"n":1}`, time.Time{}))
	require.NoError(t, err)
	_, err = enqueue(t, store, epoch, testProjection("scheduled", `{"n":1}`, requestTime))
	require.NoError(t, err)
	_, err = enqueue(t, store, epoch, testProjection("scheduled", `{"n":1}`, requestTime.Add(time.Second)))
	require.ErrorIs(t, err, storagev1.ErrConflict)
}

// A claim without a time claims at the database clock.
func TestAClaimDefaultsToTheDatabaseClock(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	past := time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)
	_, err := enqueue(t, store, epoch, testProjection("past", `{"n":1}`, past))
	require.NoError(t, err)
	_, err = enqueue(t, store, epoch, testProjection("future", `{"n":2}`, time.Now().AddDate(10, 0, 0)))
	require.NoError(t, err)

	claimed := claim(t, store, epoch, 10, time.Time{})
	require.Len(t, claimed, 1)
	require.Equal(t, "past", claimed[0].ID)
	require.WithinDuration(t, time.Now().Add(time.Minute), *claimed[0].LeaseExpiresAt, time.Minute)
}

// Concurrent claims lease each due projection once.
func TestConcurrentClaimsLeaseEachProjectionOnce(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	const projections, workers = 6, 4
	for i := range projections {
		_, err := enqueue(t, store, epoch, testProjection(string(rune('a'+i)), `{"n":1}`, requestTime))
		require.NoError(t, err)
	}

	var mu sync.Mutex
	leased := map[string]string{}
	var wg sync.WaitGroup
	for w := range workers {
		worker := string(rune('p' + w))
		// Each claim carries its own envelope, made here: a goroutine
		// other than the test's must not stop the test.
		contexts := make([]context.Context, projections+1)
		for i := range contexts {
			contexts[i] = writeContext(t, store, epoch, "ClaimOutboxProjectionRecords")
		}
		wg.Go(func() {
			for _, ctx := range contexts {
				claimed, err := store.ClaimOutboxProjectionRecords(ctx, storagev1.ClaimOutboxProjectionsRequest{
					Fence: epoch, WorkerID: worker, Limit: 1, LeaseDuration: time.Minute, Now: requestTime,
				})
				if err != nil {
					t.Errorf("claim: %v", err)
					return
				}
				if len(claimed) == 0 {
					return
				}
				mu.Lock()
				_, twice := leased[claimed[0].ID]
				leased[claimed[0].ID] = worker
				mu.Unlock()
				if twice {
					t.Errorf("projection %s was leased twice", claimed[0].ID)
					return
				}
			}
		})
	}
	wg.Wait()
	require.Len(t, leased, projections)
}

// A last error PostgreSQL text cannot hold is refused as invalid, and the
// projection stays leased.
func TestACompletionRefusesALastErrorWithNUL(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	_, err := enqueue(t, store, epoch, testProjection("due", `{"n":1}`, requestTime))
	require.NoError(t, err)
	claimed := claim(t, store, epoch, 1, requestTime)
	require.Len(t, claimed, 1)

	_, err = complete(t, store, epoch, storagev1.CompleteOutboxProjectionRequest{
		ID: "due", ExpectedVersion: claimed[0].Version, LeaseOwner: "worker",
		OperationID: "retry-due", OperationDigest: testDigest("retry-due"),
		NewState: storagev1.OutboxProjectionPending, LastError: "broken\x00pipe", UpdatedAt: requestTime,
	})
	require.ErrorIs(t, err, storagev1.ErrValidation)
	stored, err := store.GetOutboxProjection(t.Context(), "due")
	require.NoError(t, err)
	require.Equal(t, storagev1.OutboxProjectionDelivering, stored.State)
}
