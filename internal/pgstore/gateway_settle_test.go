package pgstore_test

import (
	"fmt"
	"testing"
	"time"

	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
	"github.com/stretchr/testify/require"

	"github.com/orka-agents/orka-storage-postgres/internal/pgstore"
)

const (
	settleSender      = "sender-a"
	settleOtherSender = "sender-b"
	settleTimeLayout  = "2006-01-02T15:04:05.000000000Z"
)

type settleSeed struct {
	event       *storagev1.GatewayEvent
	id          string
	kind        string
	createdAt   time.Time
	expiresAt   time.Time
	maxAttempts int
}

type settleRow struct {
	State         string
	LastError     string
	ClaimOwner    string
	Provider      string
	Attempts      int
	ManualRetries int
	NextAttemptAt string
	ExpiresAt     string
	UpdatedAt     string
	ClaimUntil    *string
	DeliveredAt   *string
}

func seedSettleDelivery(t *testing.T, store *pgstore.Store, seed settleSeed) {
	t.Helper()
	if seed.maxAttempts == 0 {
		seed.maxAttempts = 10
	}
	if seed.expiresAt.IsZero() {
		seed.expiresAt = requestTime.Add(24 * time.Hour)
	}
	execSQL(t, store, `INSERT INTO gateway_deliveries (namespace, id, idempotency_id, gateway_uid, gateway_name, event_id,
			task_name, session_name, kind, state, account_id, context_id, reply_target, text, max_attempts,
			next_attempt_at, expires_at, created_at, updated_at)
		VALUES ($1, $2, $2, $3, 'chat', $4, $5, $6, $7, 'Pending', 'acct', 'context', 'context', 'working', $8,
			$9, $10, $11, $11)`,
		namespace, seed.id, gatewayUID, seed.event.ID, seed.event.TaskName, seed.event.SessionName, seed.kind,
		seed.maxAttempts, requestTime.Format(settleTimeLayout), seed.expiresAt.Format(settleTimeLayout),
		seed.createdAt.Format(settleTimeLayout))
}

func readSettleRow(t *testing.T, store *pgstore.Store, id string) settleRow {
	t.Helper()
	var row settleRow
	require.NoError(t, datasetConn(t, store).QueryRow(t.Context(), `SELECT state, last_error, claim_owner,
			provider_message_id, attempt_count, manual_retry_count, next_attempt_at, expires_at, updated_at, claim_until,
			delivered_at
		FROM gateway_deliveries WHERE namespace = $1 AND id = $2`, namespace, id).Scan(
		&row.State, &row.LastError, &row.ClaimOwner, &row.Provider, &row.Attempts, &row.ManualRetries,
		&row.NextAttemptAt, &row.ExpiresAt, &row.UpdatedAt, &row.ClaimUntil, &row.DeliveredAt))
	return row
}

func claimSettleDelivery(
	t *testing.T, store *pgstore.Store, epoch storagev1.ControllerEpochFence, owner string, now time.Time,
) (*storagev1.GatewayDelivery, error) {
	t.Helper()
	return store.ClaimNextGatewayDelivery(writeContext(t, store, epoch, "ClaimNextGatewayDelivery"), namespace, owner,
		now, time.Minute)
}

func requireSettleClaim(
	t *testing.T, store *pgstore.Store, epoch storagev1.ControllerEpochFence, owner string, now time.Time, id string,
) *storagev1.GatewayDelivery {
	t.Helper()
	claimed, err := claimSettleDelivery(t, store, epoch, owner, now)
	require.NoError(t, err)
	require.Equal(t, id, claimed.ID)
	return claimed
}

func deliverSettle(
	t *testing.T, store *pgstore.Store, epoch storagev1.ControllerEpochFence, id, owner, provider string, at time.Time,
) error {
	t.Helper()
	return store.MarkGatewayDeliveryDelivered(writeContext(t, store, epoch, "MarkGatewayDeliveryDelivered"), namespace,
		id, owner, provider, at)
}

func scheduleSettle(
	t *testing.T, store *pgstore.Store, epoch storagev1.ControllerEpochFence, id, owner string, next time.Time,
) error {
	t.Helper()
	return store.ScheduleGatewayDeliveryRetry(writeContext(t, store, epoch, "ScheduleGatewayDeliveryRetry"), namespace,
		id, owner, "temporary", next)
}

func terminateSettle(
	t *testing.T, store *pgstore.Store, epoch storagev1.ControllerEpochFence, id, owner string,
	state storagev1.GatewayDeliveryState,
) error {
	t.Helper()
	return store.MarkGatewayDeliveryTerminal(writeContext(t, store, epoch, "MarkGatewayDeliveryTerminal"), namespace,
		id, owner, state, "permanent", requestTime)
}

func retrySettle(
	t *testing.T, store *pgstore.Store, epoch storagev1.ControllerEpochFence, id string,
) (*storagev1.GatewayDelivery, error) {
	t.Helper()
	return store.RetryGatewayDelivery(writeContext(t, store, epoch, "RetryGatewayDelivery"), namespace, id, requestTime,
		requestTime.Add(time.Hour))
}

func TestGatewayDeliveryClaimsFollowTheTranscript(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	first := accept(t, store, epoch, gatewayEvent("first", "gw-order", requestTime))
	second := accept(t, store, epoch, gatewayEvent("second", "gw-order", requestTime))
	seedSettleDelivery(t, store, settleSeed{event: second, id: "gdl-second", kind: "final", createdAt: requestTime})
	seedSettleDelivery(t, store, settleSeed{event: first, id: "gdl-first", kind: "final",
		createdAt: requestTime.Add(time.Second)})

	_, err := claimSettleDelivery(t, store, epoch, " ", requestTime)
	require.ErrorIs(t, err, storagev1.ErrValidation)
	_, err = store.ClaimNextGatewayDelivery(writeContext(t, store, epoch, "ClaimNextGatewayDelivery"), namespace,
		settleSender, requestTime, 0)
	require.ErrorIs(t, err, storagev1.ErrValidation)
	_, err = store.ClaimNextGatewayDelivery(writeContext(t, store, epoch, "ClaimNextGatewayDelivery"), "tenant-b",
		settleSender, requestTime, time.Minute)
	require.ErrorIs(t, err, storagev1.ErrNotFound)

	claimed := requireSettleClaim(t, store, epoch, settleSender, requestTime, "gdl-first")
	require.Equal(t, storagev1.GatewayDeliverySending, claimed.State)
	require.Equal(t, settleSender, claimed.ClaimOwner)
	require.Equal(t, 1, claimed.AttemptCount)
	require.True(t, claimed.ClaimUntil.Equal(requestTime.Add(time.Minute)))
	_, err = claimSettleDelivery(t, store, epoch, settleOtherSender, requestTime.Add(time.Minute-time.Nanosecond))
	require.ErrorIs(t, err, storagev1.ErrNotFound)

	reclaimed := requireSettleClaim(t, store, epoch, settleOtherSender, requestTime.Add(time.Minute), "gdl-first")
	require.Equal(t, 2, reclaimed.AttemptCount)
	require.ErrorIs(t, deliverSettle(t, store, epoch, "gdl-first", settleSender, "stale", requestTime), storagev1.ErrConflict)
	require.ErrorIs(t, scheduleSettle(t, store, epoch, "gdl-first", settleSender, requestTime), storagev1.ErrConflict)
	require.ErrorIs(t, terminateSettle(t, store, epoch, "gdl-first", settleSender, storagev1.GatewayDeliveryFailed),
		storagev1.ErrNotFound)

	next := requestTime.Add(time.Hour)
	require.NoError(t, scheduleSettle(t, store, epoch, "gdl-first", settleOtherSender, next))
	row := readSettleRow(t, store, "gdl-first")
	require.Equal(t, string(storagev1.GatewayDeliveryRetryScheduled), row.State)
	require.Equal(t, "temporary", row.LastError)
	require.Equal(t, next.Format(settleTimeLayout), row.NextAttemptAt)
	require.Empty(t, row.ClaimOwner)
	require.Nil(t, row.ClaimUntil)
	_, err = claimSettleDelivery(t, store, epoch, settleSender, next.Add(-time.Nanosecond))
	require.ErrorIs(t, err, storagev1.ErrNotFound)

	requireSettleClaim(t, store, epoch, settleSender, next, "gdl-first")
	require.NoError(t, deliverSettle(t, store, epoch, "gdl-first", settleSender, "provider-1", next))
	requireSettleClaim(t, store, epoch, settleSender, next, "gdl-second")
}

func TestAGatewayDeliveryClaimWaitsForAMissingExpiryReply(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	first := accept(t, store, epoch, gatewayEvent("first", "gw-missing", requestTime))
	second := accept(t, store, epoch, gatewayEvent("second", "gw-missing", requestTime))
	require.NoError(t, expireGateway(t, store, epoch, first.ID, "", requestTime))
	seedSettleDelivery(t, store, settleSeed{event: second, id: "gdl-second", kind: "final", createdAt: requestTime})
	_, err := claimSettleDelivery(t, store, epoch, settleSender, requestTime)
	require.ErrorIs(t, err, storagev1.ErrNotFound)

	_, _, err = expireWithDelivery(t, store, epoch, storagev1.GatewayExpiryProjection{
		EventID: first.ID, Reason: "too late", CompletedAt: requestTime,
		Delivery: gatewayReply(first, "gdl-first", "error", requestTime),
	})
	require.NoError(t, err)
	requireSettleClaim(t, store, epoch, settleSender, requestTime, "gdl-first")
}

func TestAGatewayDeliveryClaimSettlesAbandonedPredecessors(t *testing.T) {
	for name, test := range map[string]struct {
		seed      settleSeed
		state     storagev1.GatewayDeliveryState
		lastError string
	}{
		"exhausted reply": {
			seed:      settleSeed{kind: "final", maxAttempts: 1},
			state:     storagev1.GatewayDeliveryDeadLettered,
			lastError: "delivery attempts exhausted",
		},
		"expired message": {
			seed:      settleSeed{kind: "message", expiresAt: requestTime.Add(time.Second)},
			state:     storagev1.GatewayDeliveryExpired,
			lastError: "delivery expired",
		},
		"exhausted and expired message": {
			seed:      settleSeed{kind: "message", maxAttempts: 1, expiresAt: requestTime.Add(time.Second)},
			state:     storagev1.GatewayDeliveryDeadLettered,
			lastError: "delivery attempts exhausted",
		},
	} {
		t.Run(name, func(t *testing.T) {
			store := newDataset(t)
			epoch := advance(t, store)
			event := accept(t, store, epoch, gatewayEvent("abandoned", "gw-abandoned", requestTime))
			test.seed.event, test.seed.id, test.seed.createdAt = event, "gdl-abandoned", requestTime
			seedSettleDelivery(t, store, test.seed)
			requireSettleClaim(t, store, epoch, settleSender, requestTime, "gdl-abandoned")

			_, err := claimSettleDelivery(t, store, epoch, settleOtherSender, requestTime.Add(time.Minute))
			require.ErrorIs(t, err, storagev1.ErrNotFound)
			require.Equal(t, string(storagev1.GatewayDeliverySending), readSettleRow(t, store, "gdl-abandoned").State)

			seedSettleDelivery(t, store, settleSeed{event: event, id: "gdl-next", kind: "final",
				createdAt: requestTime.Add(time.Second)})
			_, err = claimSettleDelivery(t, store, epoch, settleOtherSender, requestTime.Add(2*time.Second))
			require.ErrorIs(t, err, storagev1.ErrNotFound)
			require.Equal(t, string(storagev1.GatewayDeliverySending), readSettleRow(t, store, "gdl-abandoned").State)

			requireSettleClaim(t, store, epoch, settleOtherSender, requestTime.Add(time.Minute), "gdl-next")
			row := readSettleRow(t, store, "gdl-abandoned")
			require.Equal(t, string(test.state), row.State)
			require.Equal(t, test.lastError, row.LastError)
			require.Equal(t, 1, row.Attempts)
			require.Empty(t, row.ClaimOwner)
			require.Nil(t, row.ClaimUntil)
		})
	}
}

func TestDeliveringAGatewayReplyRecordsItsReceiptOnce(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	request := gatewayEvent("receipt", "gw-receipt", requestTime)
	request.AgentName = "agent-a"
	event := accept(t, store, epoch, request)
	linkGatewayTask(t, store, epoch, event, "uid-1")
	_, created, err := project(t, store, epoch, terminalProjection(event, "gdl-receipt", requestTime))
	require.NoError(t, err)
	require.True(t, created)
	require.ErrorIs(t, deliverSettle(t, store, epoch, "gdl-receipt", settleSender, "provider-1", requestTime),
		storagev1.ErrConflict)
	require.ErrorIs(t, deliverSettle(t, store, epoch, "missing", settleSender, "provider-1", requestTime),
		storagev1.ErrNotFound)
	requireSettleClaim(t, store, epoch, settleSender, requestTime, "gdl-receipt")

	at := requestTime.Add(2 * time.Minute)
	require.NoError(t, deliverSettle(t, store, epoch, "gdl-receipt", settleSender, "provider-1", at))
	require.NoError(t, deliverSettle(t, store, epoch, "gdl-receipt", settleOtherSender, "provider-1", at.Add(time.Hour)))
	require.ErrorIs(t, deliverSettle(t, store, epoch, "gdl-receipt", settleSender, "provider-2", at), storagev1.ErrConflict)

	row := readSettleRow(t, store, "gdl-receipt")
	require.Equal(t, string(storagev1.GatewayDeliveryDelivered), row.State)
	require.Equal(t, "provider-1", row.Provider)
	require.Empty(t, row.ClaimOwner)
	require.NotNil(t, row.DeliveredAt)
	require.Equal(t, at.Format(settleTimeLayout), *row.DeliveredAt)
	stored := storedGatewayEvent(t, store, event.ID)
	require.Equal(t, "gdl-receipt", stored.DeliveryID)
	require.Equal(t, "provider-1", stored.ProviderMessageID)
	session, err := store.GetSession(t.Context(), namespace, event.SessionName)
	require.NoError(t, err)
	require.Len(t, session.Messages, 2)
	require.Equal(t, map[string]string{"deliveryId": "gdl-receipt", "providerMessageId": "provider-1"},
		session.Messages[1].Metadata)
	events, err := store.ListExecutionEvents(t.Context(), storagev1.ExecutionEventFilter{
		Namespace: namespace, StreamID: event.TaskName,
	})
	require.NoError(t, err)
	require.Len(t, events, 1)
	require.Equal(t, storagev1.ExecutionEventTypeGatewayDeliveryCompleted, events[0].Type)
	require.Equal(t, event.SessionName, events[0].SessionName)
	require.Equal(t, "agent-a", events[0].AgentName)
	require.True(t, events[0].CreatedAt.Equal(at))
	require.JSONEq(t, `{"gatewayEventId":"gev-receipt","deliveryId":"gdl-receipt","providerMessageId":"provider-1"}`,
		string(events[0].Content))
}

func TestDeliveringAGatewayMessageLeavesItsTurnAlone(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	event := accept(t, store, epoch, gatewayEvent("message", "gw-message", requestTime))
	linkGatewayTask(t, store, epoch, event, "uid-1")
	seedSettleDelivery(t, store, settleSeed{event: event, id: "gdl-message", kind: "message", createdAt: requestTime})
	eventBefore := storedGatewayEvent(t, store, event.ID)
	sessionBefore, err := store.GetSession(t.Context(), namespace, event.SessionName)
	require.NoError(t, err)

	requireSettleClaim(t, store, epoch, settleSender, requestTime, "gdl-message")
	require.NoError(t, deliverSettle(t, store, epoch, "gdl-message", settleSender, "provider-1", requestTime))
	require.Equal(t, string(storagev1.GatewayDeliveryDelivered), readSettleRow(t, store, "gdl-message").State)
	require.Equal(t, eventBefore, storedGatewayEvent(t, store, event.ID))
	sessionAfter, err := store.GetSession(t.Context(), namespace, event.SessionName)
	require.NoError(t, err)
	require.Equal(t, sessionBefore, sessionAfter)
	events, err := store.ListExecutionEvents(t.Context(), storagev1.ExecutionEventFilter{
		Namespace: namespace, StreamID: event.TaskName,
	})
	require.NoError(t, err)
	require.Empty(t, events)
}

func TestAGatewayDeliverySettlesOnlyInATerminalState(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	event := accept(t, store, epoch, gatewayEvent("terminal", "gw-terminal", requestTime))
	seedSettleDelivery(t, store, settleSeed{event: event, id: "gdl-terminal", kind: "final", createdAt: requestTime})
	requireSettleClaim(t, store, epoch, settleSender, requestTime, "gdl-terminal")
	for _, state := range []storagev1.GatewayDeliveryState{
		"", "Bogus", storagev1.GatewayDeliveryPending, storagev1.GatewayDeliverySending,
		storagev1.GatewayDeliveryRetryScheduled, storagev1.GatewayDeliveryDelivered,
	} {
		require.ErrorIs(t, terminateSettle(t, store, epoch, "gdl-terminal", settleSender, state), storagev1.ErrValidation)
	}
	require.NoError(t, terminateSettle(t, store, epoch, "gdl-terminal", settleSender, storagev1.GatewayDeliveryExpired))
	row := readSettleRow(t, store, "gdl-terminal")
	require.Equal(t, string(storagev1.GatewayDeliveryExpired), row.State)
	require.Equal(t, "permanent", row.LastError)
	require.Equal(t, requestTime.Format(settleTimeLayout), row.UpdatedAt)
	require.Empty(t, row.ClaimOwner)
	require.ErrorIs(t, terminateSettle(t, store, epoch, "gdl-terminal", settleSender, storagev1.GatewayDeliveryExpired),
		storagev1.ErrNotFound)
	_, err := retrySettle(t, store, epoch, "gdl-terminal")
	require.ErrorIs(t, err, storagev1.ErrConflict)
}

func TestAGatewayDeliveryRetryStartsItsAttemptsAgain(t *testing.T) {
	for _, state := range []storagev1.GatewayDeliveryState{
		storagev1.GatewayDeliveryFailed, storagev1.GatewayDeliveryDeadLettered,
	} {
		t.Run(string(state), func(t *testing.T) {
			store := newDataset(t)
			epoch := advance(t, store)
			event := accept(t, store, epoch, gatewayEvent("retry", "gw-retry", requestTime))
			seedSettleDelivery(t, store, settleSeed{event: event, id: "gdl-retry", kind: "final", createdAt: requestTime})
			_, err := retrySettle(t, store, epoch, "missing")
			require.ErrorIs(t, err, storagev1.ErrNotFound)
			_, err = retrySettle(t, store, epoch, "gdl-retry")
			require.ErrorIs(t, err, storagev1.ErrConflict)
			requireSettleClaim(t, store, epoch, settleSender, requestTime, "gdl-retry")
			require.NoError(t, terminateSettle(t, store, epoch, "gdl-retry", settleSender, state))

			ctx := writeContext(t, store, epoch, "RetryGatewayDelivery")
			at, expires := requestTime.Add(time.Minute), requestTime.Add(time.Hour)
			retried, err := store.RetryGatewayDelivery(ctx, namespace, "gdl-retry", at, expires)
			require.NoError(t, err)
			require.Equal(t, storagev1.GatewayDeliveryPending, retried.State)
			require.Zero(t, retried.AttemptCount)
			require.Equal(t, 1, retried.ManualRetryCount)
			require.True(t, retried.NextAttemptAt.Equal(at))
			require.True(t, retried.ExpiresAt.Equal(expires))
			require.True(t, retried.UpdatedAt.Equal(at))
			require.Empty(t, retried.LastError)

			requireSettleClaim(t, store, epoch, settleSender, at, "gdl-retry")
			replayed, err := store.RetryGatewayDelivery(ctx, namespace, "gdl-retry", at, expires)
			require.NoError(t, err)
			require.Equal(t, retried, replayed)
			require.Equal(t, string(storagev1.GatewayDeliverySending), readSettleRow(t, store, "gdl-retry").State)
			_, err = retrySettle(t, store, epoch, "gdl-retry")
			require.ErrorIs(t, err, storagev1.ErrConflict)
		})
	}
}

func TestAGatewayMessageIsNotRetriedBehindAStartedDelivery(t *testing.T) {
	for name, settle := range map[string]func(*testing.T, *pgstore.Store, storagev1.ControllerEpochFence){
		"sending": func(*testing.T, *pgstore.Store, storagev1.ControllerEpochFence) {},
		"scheduled": func(t *testing.T, store *pgstore.Store, epoch storagev1.ControllerEpochFence) {
			require.NoError(t, scheduleSettle(t, store, epoch, "gdl-later", settleSender, requestTime.Add(time.Minute)))
		},
		"delivered": func(t *testing.T, store *pgstore.Store, epoch storagev1.ControllerEpochFence) {
			require.NoError(t, deliverSettle(t, store, epoch, "gdl-later", settleSender, "provider-1", requestTime))
		},
		"retried": func(t *testing.T, store *pgstore.Store, epoch storagev1.ControllerEpochFence) {
			require.NoError(t, terminateSettle(t, store, epoch, "gdl-later", settleSender, storagev1.GatewayDeliveryFailed))
			_, err := retrySettle(t, store, epoch, "gdl-later")
			require.NoError(t, err)
		},
	} {
		t.Run(name, func(t *testing.T) {
			store := newDataset(t)
			epoch := advance(t, store)
			event := accept(t, store, epoch, gatewayEvent("started", "gw-started", requestTime))
			seedSettleDelivery(t, store, settleSeed{event: event, id: "gdl-message", kind: "message", createdAt: requestTime})
			seedSettleDelivery(t, store, settleSeed{event: event, id: "gdl-later", kind: "message",
				createdAt: requestTime.Add(time.Nanosecond)})
			fail := func() {
				t.Helper()
				requireSettleClaim(t, store, epoch, settleSender, requestTime, "gdl-message")
				require.NoError(t, terminateSettle(t, store, epoch, "gdl-message", settleSender, storagev1.GatewayDeliveryFailed))
			}
			fail()
			_, err := retrySettle(t, store, epoch, "gdl-message")
			require.NoError(t, err)
			fail()
			requireSettleClaim(t, store, epoch, settleSender, requestTime, "gdl-later")
			settle(t, store, epoch)
			_, err = retrySettle(t, store, epoch, "gdl-message")
			require.ErrorIs(t, err, storagev1.ErrConflict)
			require.Equal(t, string(storagev1.GatewayDeliveryFailed), readSettleRow(t, store, "gdl-message").State)
		})
	}
}

func TestASuppressedTurnsMessageIsNotRetriedBehindALaterTurn(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	pinned := func(suffix string) storagev1.GatewayEvent {
		event := roomEvent(suffix, requestTime)
		event.SessionName = "gw-pinned"
		return event
	}
	first := accept(t, store, epoch, pinned("first"))
	linkGatewayTask(t, store, epoch, first, "uid-1")
	seedSettleDelivery(t, store, settleSeed{event: first, id: "gdl-post", kind: "message", createdAt: requestTime})
	projection := terminalProjection(first, "gdl-hidden", requestTime)
	projection.SuppressDelivery = true
	_, _, err := project(t, store, epoch, projection)
	require.NoError(t, err)
	second := accept(t, store, epoch, pinned("second"))
	seedSettleDelivery(t, store, settleSeed{event: second, id: "gdl-later", kind: "message",
		createdAt: requestTime.Add(-time.Second)})
	fail := func() {
		t.Helper()
		requireSettleClaim(t, store, epoch, settleSender, requestTime, "gdl-post")
		require.NoError(t, terminateSettle(t, store, epoch, "gdl-post", settleSender, storagev1.GatewayDeliveryFailed))
	}
	fail()
	_, err = retrySettle(t, store, epoch, "gdl-post")
	require.NoError(t, err)
	fail()
	requireSettleClaim(t, store, epoch, settleSender, requestTime, "gdl-later")
	_, err = retrySettle(t, store, epoch, "gdl-post")
	require.ErrorIs(t, err, storagev1.ErrConflict)
}

func TestAGatewayDeliveryClaimReplaysItsOriginalLease(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	event := accept(t, store, epoch, gatewayEvent("replay", "gw-replay", requestTime))
	seedSettleDelivery(t, store, settleSeed{event: event, id: "gdl-replay", kind: "final", createdAt: requestTime})
	claimCtx := writeContext(t, store, epoch, "ClaimNextGatewayDelivery")
	claimed, err := store.ClaimNextGatewayDelivery(claimCtx, namespace, settleSender, requestTime, time.Minute)
	require.NoError(t, err)
	requireSettleClaim(t, store, epoch, settleOtherSender, requestTime.Add(time.Minute), "gdl-replay")
	deliverCtx := writeContext(t, store, epoch, "MarkGatewayDeliveryDelivered")
	require.NoError(t, store.MarkGatewayDeliveryDelivered(deliverCtx, namespace, "gdl-replay", settleOtherSender,
		"provider-1", requestTime))
	staleCtx := writeContext(t, store, epoch, "ClaimNextGatewayDelivery")
	_, err = store.AdvanceControllerEpoch(t.Context(), advanceRequest(t, store, 2, "holder-b"))
	require.NoError(t, err)

	replayed, err := store.ClaimNextGatewayDelivery(claimCtx, namespace, settleSender, requestTime, time.Minute)
	require.NoError(t, err)
	require.Equal(t, claimed, replayed)
	require.NoError(t, store.MarkGatewayDeliveryDelivered(deliverCtx, namespace, "gdl-replay", settleOtherSender,
		"provider-1", requestTime))
	row := readSettleRow(t, store, "gdl-replay")
	require.Equal(t, string(storagev1.GatewayDeliveryDelivered), row.State)
	require.Equal(t, 2, row.Attempts)
	_, err = store.ClaimNextGatewayDelivery(staleCtx, namespace, settleSender, requestTime, time.Minute)
	require.ErrorIs(t, err, storagev1.ErrFenced)
}

func TestParallelGatewayDeliveryClaimsLeaseEachDeliveryOnce(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	const deliveries, senders = 3, 6
	for i := range deliveries {
		event := accept(t, store, epoch, gatewayEvent(fmt.Sprintf("parallel-%d", i), fmt.Sprintf("gw-parallel-%d", i),
			requestTime))
		seedSettleDelivery(t, store, settleSeed{event: event, id: fmt.Sprintf("gdl-parallel-%d", i), kind: "final",
			createdAt: requestTime})
	}
	claims := make([]*storagev1.GatewayDelivery, senders)
	results := make([]<-chan error, senders)
	for i := range senders {
		ctx := writeContext(t, store, epoch, "ClaimNextGatewayDelivery")
		results[i] = inBackground(func() error {
			var err error
			claims[i], err = store.ClaimNextGatewayDelivery(ctx, namespace, fmt.Sprintf("sender-%d", i), requestTime,
				time.Minute)
			return err
		})
	}
	leased := map[string]bool{}
	for i, result := range results {
		if err := <-result; err != nil {
			require.ErrorIs(t, err, storagev1.ErrNotFound)
			continue
		}
		require.False(t, leased[claims[i].ID])
		leased[claims[i].ID] = true
	}
	require.Len(t, leased, deliveries)
}

func TestAGatewayMessageRetryAndALaterClaimKeepTheirOrder(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	event := accept(t, store, epoch, gatewayEvent("race", "gw-race", requestTime))
	for range 8 {
		seedSettleDelivery(t, store, settleSeed{event: event, id: "gdl-message", kind: "message", createdAt: requestTime})
		seedSettleDelivery(t, store, settleSeed{event: event, id: "gdl-later", kind: "message",
			createdAt: requestTime.Add(time.Second)})
		requireSettleClaim(t, store, epoch, settleSender, requestTime, "gdl-message")
		require.NoError(t, terminateSettle(t, store, epoch, "gdl-message", settleSender, storagev1.GatewayDeliveryFailed))

		retryCtx := writeContext(t, store, epoch, "RetryGatewayDelivery")
		claimCtx := writeContext(t, store, epoch, "ClaimNextGatewayDelivery")
		retry := inBackground(func() error {
			_, err := store.RetryGatewayDelivery(retryCtx, namespace, "gdl-message", requestTime, requestTime.Add(time.Hour))
			return err
		})
		claimed, err := store.ClaimNextGatewayDelivery(claimCtx, namespace, settleSender, requestTime, time.Minute)
		retryErr := <-retry
		require.NoError(t, err)
		if retryErr == nil {
			require.Equal(t, "gdl-message", claimed.ID)
		} else {
			require.ErrorIs(t, retryErr, storagev1.ErrConflict)
			require.Equal(t, "gdl-later", claimed.ID)
		}
		execSQL(t, store, `DELETE FROM gateway_deliveries WHERE namespace = $1`, namespace)
	}
}
