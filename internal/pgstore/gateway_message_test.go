package pgstore_test

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
	"github.com/stretchr/testify/require"

	"github.com/orka-agents/orka-storage-postgres/internal/pgstore"
)

func interimTask(
	t *testing.T, store *pgstore.Store, epoch storagev1.ControllerEpochFence, event storagev1.GatewayEvent,
) *storagev1.GatewayEvent {
	t.Helper()
	admitted := accept(t, store, epoch, event)
	linkGatewayTask(t, store, epoch, admitted, "uid-"+event.ID)
	return storedGatewayEvent(t, store, event.ID)
}

func interimRequest(event *storagev1.GatewayEvent, requestID string) storagev1.GatewayMessageEnqueue {
	return storagev1.GatewayMessageEnqueue{
		Namespace: event.Namespace, NamespaceUID: event.NamespaceUID, EventID: event.ID, TaskName: event.TaskName,
		TaskUID: event.TaskUID, RequestID: requestID, Text: "working", MaxMessages: 10, MaxAttempts: 3,
		Now: requestTime, ExpiresAt: event.ExpiresAt,
	}
}

func interimBudget(request storagev1.GatewayMessageEnqueue) storagev1.GatewayMessageBudgetQuery {
	return storagev1.GatewayMessageBudgetQuery{
		Namespace: request.Namespace, NamespaceUID: request.NamespaceUID, EventID: request.EventID,
		TaskName: request.TaskName, TaskUID: request.TaskUID, RequestID: request.RequestID,
	}
}

func enqueueInterim(
	t *testing.T, store *pgstore.Store, epoch storagev1.ControllerEpochFence, request storagev1.GatewayMessageEnqueue,
) (*storagev1.GatewayDelivery, bool, error) {
	t.Helper()
	return store.EnqueueGatewayMessage(writeContext(t, store, epoch, "EnqueueGatewayMessage"), request)
}

func sendInterim(
	t *testing.T, store *pgstore.Store, epoch storagev1.ControllerEpochFence, request storagev1.GatewayMessageEnqueue,
) *storagev1.GatewayDelivery {
	t.Helper()
	delivery, created, err := enqueueInterim(t, store, epoch, request)
	require.NoError(t, err)
	require.True(t, created)
	return delivery
}

func createRequestedDelivery(
	t *testing.T, store *pgstore.Store, epoch storagev1.ControllerEpochFence, delivery *storagev1.GatewayDelivery,
) (*storagev1.GatewayDelivery, bool, error) {
	t.Helper()
	return store.CreateGatewayDelivery(writeContext(t, store, epoch, "CreateGatewayDelivery"), delivery)
}

func interimDeliveries(t *testing.T, store *pgstore.Store, eventID string) []storagev1.GatewayDelivery {
	t.Helper()
	deliveries, err := store.ListGatewayDeliveries(t.Context(), storagev1.GatewayDeliveryFilter{
		Namespace: namespace, EventID: eventID,
	})
	require.NoError(t, err)
	return deliveries
}

func interimDeliveryID(t *testing.T, event *storagev1.GatewayEvent, requestID string) string {
	t.Helper()
	identity, err := json.Marshal([]string{event.Namespace, event.NamespaceUID, event.ID, event.TaskUID, requestID})
	require.NoError(t, err)
	digest := sha256.Sum256(identity)
	return "gdm-" + hex.EncodeToString(digest[:])
}

func TestGatewayMessageEnqueueIsNonterminalAndDeduplicated(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	admitted := gatewayEvent("messages", "gw-messages", requestTime)
	admitted.ThreadID, admitted.ReplyTarget = "thread", " "
	admitted.TraceParent, admitted.TraceState = "trace-parent", "trace-state"
	event := interimTask(t, store, epoch, admitted)
	sessionBefore, err := store.GetSession(t.Context(), namespace, event.SessionName)
	require.NoError(t, err)

	request := interimRequest(event, "operation-<1>")
	ctx := writeContext(t, store, epoch, "EnqueueGatewayMessage")
	delivery, created, err := store.EnqueueGatewayMessage(ctx, request)
	require.NoError(t, err)
	require.True(t, created)
	id := interimDeliveryID(t, event, request.RequestID)
	require.Equal(t, storagev1.GatewayDelivery{
		ID: id, IdempotencyID: id, Namespace: namespace, NamespaceUID: event.NamespaceUID, GatewayUID: gatewayUID,
		GatewayGeneration: 1, GatewayName: "chat", BindingName: "room", EventID: event.ID, TaskName: event.TaskName,
		SessionName: "gw-messages", Kind: "message", State: storagev1.GatewayDeliveryPending, AccountID: "acct",
		ContextID: "context", ThreadID: "thread", ReplyTarget: "context", Text: "working", MaxAttempts: 3,
		NextAttemptAt: requestTime, ExpiresAt: event.ExpiresAt, TraceParent: "trace-parent", TraceState: "trace-state",
		CreatedAt: requestTime, UpdatedAt: requestTime,
	}, *delivery)
	replayed, created, err := store.EnqueueGatewayMessage(ctx, request)
	require.NoError(t, err)
	require.True(t, created)
	require.Equal(t, delivery, replayed)

	retry := request
	retry.Now, retry.ExpiresAt = requestTime.Add(time.Second), requestTime.Add(2*time.Hour)
	retry.MaxMessages, retry.MaxAttempts = 1, 7
	again, created, err := enqueueInterim(t, store, epoch, retry)
	require.NoError(t, err)
	require.False(t, created)
	require.Equal(t, delivery, again)
	retry.Text = "different"
	_, _, err = enqueueInterim(t, store, epoch, retry)
	require.ErrorIs(t, err, storagev1.ErrDuplicateMismatch)

	stored, err := store.GetGatewayDelivery(t.Context(), namespace, id)
	require.NoError(t, err)
	require.Equal(t, delivery, stored)
	_, err = store.GetGatewayDelivery(t.Context(), "tenant-b", id)
	require.ErrorIs(t, err, storagev1.ErrNotFound)
	require.Len(t, interimDeliveries(t, store, event.ID), 1)
	require.Equal(t, event, storedGatewayEvent(t, store, event.ID))
	sessionAfter, err := store.GetSession(t.Context(), namespace, event.SessionName)
	require.NoError(t, err)
	require.Equal(t, sessionBefore, sessionAfter)
}

func TestGatewayMessageEnqueueRefusesInvalidRequests(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	event := interimTask(t, store, epoch, gatewayEvent("refused", "gw-refused", requestTime))
	for name, refusal := range map[string]struct {
		change func(*storagev1.GatewayMessageEnqueue)
		want   error
	}{
		"Task replacement":      {func(r *storagev1.GatewayMessageEnqueue) { r.TaskUID = "replacement" }, storagev1.ErrConflict},
		"another Task":          {func(r *storagev1.GatewayMessageEnqueue) { r.TaskName = "other" }, storagev1.ErrConflict},
		"namespace replacement": {func(r *storagev1.GatewayMessageEnqueue) { r.NamespaceUID = "replacement" }, storagev1.ErrConflict},
		"another event":         {func(r *storagev1.GatewayMessageEnqueue) { r.EventID = "other" }, storagev1.ErrNotFound},
		"another namespace":     {func(r *storagev1.GatewayMessageEnqueue) { r.Namespace = "tenant-b" }, storagev1.ErrNotFound},
		"empty identity":        {func(r *storagev1.GatewayMessageEnqueue) { r.RequestID = "" }, storagev1.ErrValidation},
		"padded identity":       {func(r *storagev1.GatewayMessageEnqueue) { r.RequestID = " operation" }, storagev1.ErrValidation},
		"control identity":      {func(r *storagev1.GatewayMessageEnqueue) { r.RequestID = "a\x00b" }, storagev1.ErrValidation},
		"invalid identity":      {func(r *storagev1.GatewayMessageEnqueue) { r.RequestID = "\xff" }, storagev1.ErrValidation},
		"large identity": {func(r *storagev1.GatewayMessageEnqueue) {
			r.RequestID = strings.Repeat("x", 257)
		}, storagev1.ErrValidation},
		"zero cap":      {func(r *storagev1.GatewayMessageEnqueue) { r.MaxMessages = 0 }, storagev1.ErrValidation},
		"zero attempts": {func(r *storagev1.GatewayMessageEnqueue) { r.MaxAttempts = 0 }, storagev1.ErrValidation},
		"zero time":     {func(r *storagev1.GatewayMessageEnqueue) { r.Now = time.Time{} }, storagev1.ErrValidation},
		"past expiry":   {func(r *storagev1.GatewayMessageEnqueue) { r.ExpiresAt = r.Now }, storagev1.ErrValidation},
		"blank text":    {func(r *storagev1.GatewayMessageEnqueue) { r.Text = " \n" }, storagev1.ErrValidation},
		"large text": {func(r *storagev1.GatewayMessageEnqueue) {
			r.Text = strings.Repeat("x", 16<<10+1)
		}, storagev1.ErrValidation},
		"invalid text": {func(r *storagev1.GatewayMessageEnqueue) { r.Text = "\xff" }, storagev1.ErrValidation},
		"control text": {func(r *storagev1.GatewayMessageEnqueue) { r.Text = "x\x00y" }, storagev1.ErrValidation},
		"expired event": {func(r *storagev1.GatewayMessageEnqueue) {
			r.Now, r.ExpiresAt = event.ExpiresAt, event.ExpiresAt.Add(time.Hour)
		}, storagev1.ErrConflict},
	} {
		request := interimRequest(event, "operation")
		refusal.change(&request)
		delivery, created, err := enqueueInterim(t, store, epoch, request)
		require.ErrorIs(t, err, refusal.want, name)
		require.Nil(t, delivery, name)
		require.False(t, created, name)
	}
	require.Empty(t, interimDeliveries(t, store, event.ID))

	largest := interimRequest(event, strings.Repeat("r", 256))
	largest.Text = strings.Repeat("x", 16<<10-3) + "\r\n\t"
	require.Equal(t, largest.Text, sendInterim(t, store, epoch, largest).Text)

	execSQL(t, store, `UPDATE gateway_events SET protocol_version = 'orka.gateway.v2' WHERE id = $1`, event.ID)
	_, _, err := enqueueInterim(t, store, epoch, interimRequest(event, "protocol"))
	require.ErrorIs(t, err, storagev1.ErrValidation)
}

func TestGatewayMessageEnqueueNeedsTheTasksExactSessionLock(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	event := interimTask(t, store, epoch, gatewayEvent("locked", "gw-locked", requestTime))
	for name, lock := range map[string][2]string{
		"released":            {"", ""},
		"another Task":        {"another-task", event.TaskUID},
		"another incarnation": {event.TaskName, "replacement"},
	} {
		execSQL(t, store, `UPDATE sessions SET active_task = $2, active_task_uid = $3 WHERE name = $1`,
			event.SessionName, lock[0], lock[1])
		_, _, err := enqueueInterim(t, store, epoch, interimRequest(event, "operation"))
		require.ErrorIs(t, err, storagev1.ErrConflict, name)
	}
	execSQL(t, store, `UPDATE sessions SET active_task = $2, active_task_uid = $3 WHERE name = $1`,
		event.SessionName, event.TaskName, event.TaskUID)
	sendInterim(t, store, epoch, interimRequest(event, "operation"))

	execSQL(t, store, `UPDATE gateway_events SET delivery_id = 'gdl-linked' WHERE id = $1`, event.ID)
	_, _, err := enqueueInterim(t, store, epoch, interimRequest(event, "linked"))
	require.ErrorIs(t, err, storagev1.ErrConflict)
}

func TestGatewayMessageReplayOnlyLooksUpReceipts(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	event := interimTask(t, store, epoch, gatewayEvent("replay", "gw-replay", requestTime))
	request := interimRequest(event, "receipt")
	request.MaxMessages = 1
	lookup := request
	lookup.ReplayOnly = true
	missed, created, err := enqueueInterim(t, store, epoch, lookup)
	require.ErrorIs(t, err, storagev1.ErrGatewayMessageReplayOnly)
	require.NotErrorIs(t, err, storagev1.ErrUnavailable)
	require.Nil(t, missed)
	require.False(t, created)
	require.Empty(t, interimDeliveries(t, store, event.ID))
	seed := sendInterim(t, store, epoch, request)

	execSQL(t, store, `UPDATE sessions SET active_task = '', active_task_uid = '' WHERE name = $1`, event.SessionName)
	lookup.Now = requestTime.Add(25 * time.Hour)
	lookup.ExpiresAt = lookup.Now.Add(time.Hour)
	for _, state := range []storagev1.GatewayDeliveryState{
		storagev1.GatewayDeliveryPending, storagev1.GatewayDeliveryDelivered, storagev1.GatewayDeliveryDeadLettered,
	} {
		execSQL(t, store, `UPDATE gateway_deliveries SET state = $2 WHERE id = $1`, seed.ID, string(state))
		before, err := store.GetGatewayDelivery(t.Context(), namespace, seed.ID)
		require.NoError(t, err)
		require.Equal(t, state, before.State)
		receipt, created, err := enqueueInterim(t, store, epoch, lookup)
		require.NoError(t, err)
		require.False(t, created)
		require.Equal(t, before, receipt)
		require.Equal(t, []storagev1.GatewayDelivery{*before}, interimDeliveries(t, store, event.ID))
	}
	for name, refusal := range map[string]struct {
		change func(*storagev1.GatewayMessageEnqueue)
		want   error
	}{
		"text":     {func(r *storagev1.GatewayMessageEnqueue) { r.Text = "different" }, storagev1.ErrDuplicateMismatch},
		"Task":     {func(r *storagev1.GatewayMessageEnqueue) { r.TaskUID = "replacement" }, storagev1.ErrConflict},
		"event":    {func(r *storagev1.GatewayMessageEnqueue) { r.EventID = "missing" }, storagev1.ErrNotFound},
		"identity": {func(r *storagev1.GatewayMessageEnqueue) { r.RequestID = "new" }, storagev1.ErrGatewayMessageReplayOnly},
	} {
		changed := lookup
		refusal.change(&changed)
		_, _, err := enqueueInterim(t, store, epoch, changed)
		require.ErrorIs(t, err, refusal.want, name)
	}
}

func TestGatewayMessageCapHoldsAcrossConcurrentSendsAndStates(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	event := interimTask(t, store, epoch, gatewayEvent("capped", "gw-capped", requestTime))
	const limit, callers = 3, 8
	results := make([]<-chan error, callers)
	for i := range callers {
		ctx := writeContext(t, store, epoch, "EnqueueGatewayMessage")
		request := interimRequest(event, fmt.Sprintf("operation-%d", i))
		request.MaxMessages = limit
		results[i] = inBackground(func() error {
			_, _, err := store.EnqueueGatewayMessage(ctx, request)
			return err
		})
	}
	accepted := 0
	for _, result := range results {
		if err := <-result; err == nil {
			accepted++
		} else {
			require.ErrorIs(t, err, storagev1.ErrCapacity)
		}
	}
	require.Equal(t, limit, accepted)
	require.Len(t, interimDeliveries(t, store, event.ID), limit)

	late := interimRequest(event, "late")
	late.MaxMessages = limit
	for _, state := range []storagev1.GatewayDeliveryState{
		storagev1.GatewayDeliverySending, storagev1.GatewayDeliveryRetryScheduled, storagev1.GatewayDeliveryDelivered,
		storagev1.GatewayDeliveryFailed, storagev1.GatewayDeliveryDeadLettered, storagev1.GatewayDeliveryExpired,
	} {
		execSQL(t, store, `UPDATE gateway_deliveries SET state = $2 WHERE event_id = $1`, event.ID, string(state))
		_, _, err := enqueueInterim(t, store, epoch, late)
		require.ErrorIs(t, err, storagev1.ErrCapacity, state)
		budget, err := store.GetGatewayMessageBudget(t.Context(), interimBudget(late))
		require.NoError(t, err)
		require.Equal(t, storagev1.GatewayMessageBudget{Accepted: limit}, *budget, state)
	}
}

func TestConcurrentGatewayMessageReplaysTakeOneSlot(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	event := interimTask(t, store, epoch, gatewayEvent("same", "gw-same", requestTime))
	request := interimRequest(event, "same")
	request.MaxMessages = 1
	const callers = 6
	type outcome struct {
		id      string
		created bool
	}
	outcomes := make([]outcome, callers)
	results := make([]<-chan error, callers)
	for i := range callers {
		ctx := writeContext(t, store, epoch, "EnqueueGatewayMessage")
		results[i] = inBackground(func() error {
			delivery, created, err := store.EnqueueGatewayMessage(ctx, request)
			if err != nil {
				return err
			}
			outcomes[i] = outcome{id: delivery.ID, created: created}
			return nil
		})
	}
	for _, result := range results {
		require.NoError(t, <-result)
	}
	created := 0
	for _, outcome := range outcomes {
		require.Equal(t, interimDeliveryID(t, event, "same"), outcome.id)
		if outcome.created {
			created++
		}
	}
	require.Equal(t, 1, created)
	request.RequestID = "next"
	_, _, err := enqueueInterim(t, store, epoch, request)
	require.ErrorIs(t, err, storagev1.ErrCapacity)
}

func TestGatewayMessagesPrecedeTheTerminalReply(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	event := interimTask(t, store, epoch, gatewayEvent("ordered", "gw-ordered", requestTime))
	first := sendInterim(t, store, epoch, interimRequest(event, "first"))
	skewed := interimRequest(event, "second")
	skewed.Now = requestTime.Add(-time.Hour)
	second := sendInterim(t, store, epoch, skewed)
	require.Equal(t, first.CreatedAt.Add(time.Nanosecond), second.CreatedAt)
	require.Equal(t, skewed.Now, second.NextAttemptAt)
	require.Empty(t, storedGatewayEvent(t, store, event.ID).DeliveryID)

	terminal, created, err := project(t, store, epoch, terminalProjection(event, "aaa-terminal", requestTime.Add(-time.Hour)))
	require.NoError(t, err)
	require.True(t, created)
	require.Equal(t, second.CreatedAt.Add(time.Nanosecond), terminal.CreatedAt)
	require.Equal(t, []storagev1.GatewayDelivery{*terminal, *second, *first}, interimDeliveries(t, store, event.ID))
	require.Equal(t, terminal.ID, storedGatewayEvent(t, store, event.ID).DeliveryID)

	_, _, err = enqueueInterim(t, store, epoch, interimRequest(event, "late"))
	require.ErrorIs(t, err, storagev1.ErrConflict)
	again, created, err := enqueueInterim(t, store, epoch, interimRequest(event, "first"))
	require.NoError(t, err)
	require.False(t, created)
	require.Equal(t, first, again)
}

func TestAGatewayMessageRacingTheTerminalReplyIsOrderedOrRefused(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	for i := range 5 {
		suffix := fmt.Sprintf("race-%d", i)
		event := interimTask(t, store, epoch, gatewayEvent(suffix, "gw-"+suffix, requestTime))
		ctx := writeContext(t, store, epoch, "EnqueueGatewayMessage")
		request := interimRequest(event, "race")
		var message *storagev1.GatewayDelivery
		sent := inBackground(func() error {
			var err error
			message, _, err = store.EnqueueGatewayMessage(ctx, request)
			return err
		})
		terminal, _, projectErr := project(t, store, epoch,
			terminalProjection(event, "gdl-"+suffix, requestTime.Add(-time.Hour)))
		sendErr := <-sent
		require.NoError(t, projectErr)
		if errors.Is(sendErr, storagev1.ErrConflict) {
			require.Len(t, interimDeliveries(t, store, event.ID), 1)
			continue
		}
		require.NoError(t, sendErr)
		require.True(t, message.CreatedAt.Before(terminal.CreatedAt))
	}
}

func TestGatewayMessageBudgetCountsOneTaskIncarnation(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	event := interimTask(t, store, epoch, gatewayEvent("budget", "gw-budget", requestTime))
	other := interimTask(t, store, epoch, gatewayEvent("budget-other", "gw-budget-other", requestTime))
	request := interimRequest(event, "first")
	budget, err := store.GetGatewayMessageBudget(t.Context(), interimBudget(request))
	require.NoError(t, err)
	require.Equal(t, storagev1.GatewayMessageBudget{}, *budget)
	sendInterim(t, store, epoch, request)
	sendInterim(t, store, epoch, interimRequest(event, "second"))
	sendInterim(t, store, epoch, interimRequest(other, "first"))
	reply := gatewayReply(event, "gdl-budget", "error", requestTime)
	_, _, err = createRequestedDelivery(t, store, epoch, &reply)
	require.NoError(t, err)
	before := interimDeliveries(t, store, event.ID)

	for requestID, exists := range map[string]bool{"first": true, "second": true, "third": false} {
		request.RequestID = requestID
		budget, err := store.GetGatewayMessageBudget(t.Context(), interimBudget(request))
		require.NoError(t, err)
		require.Equal(t, storagev1.GatewayMessageBudget{Accepted: 2, RequestExists: exists}, *budget, requestID)
	}
	require.Equal(t, before, interimDeliveries(t, store, event.ID))

	for name, refusal := range map[string]struct {
		change func(*storagev1.GatewayMessageBudgetQuery)
		want   error
	}{
		"namespace":     {func(q *storagev1.GatewayMessageBudgetQuery) { q.Namespace = "tenant-b" }, storagev1.ErrNotFound},
		"namespace UID": {func(q *storagev1.GatewayMessageBudgetQuery) { q.NamespaceUID = "other" }, storagev1.ErrNotFound},
		"event":         {func(q *storagev1.GatewayMessageBudgetQuery) { q.EventID = other.ID }, storagev1.ErrNotFound},
		"Task name":     {func(q *storagev1.GatewayMessageBudgetQuery) { q.TaskName = other.TaskName }, storagev1.ErrNotFound},
		"Task UID":      {func(q *storagev1.GatewayMessageBudgetQuery) { q.TaskUID = other.TaskUID }, storagev1.ErrNotFound},
		"request ID":    {func(q *storagev1.GatewayMessageBudgetQuery) { q.RequestID = "" }, storagev1.ErrValidation},
	} {
		query := interimBudget(request)
		refusal.change(&query)
		budget, err := store.GetGatewayMessageBudget(t.Context(), query)
		require.ErrorIs(t, err, refusal.want, name)
		require.Nil(t, budget, name)
	}
}

func TestGatewayMessagesCheckTheTaskDataFence(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	fence := registeredTask(t, store, epoch)
	admitted := gatewayEvent("fenced", "gw-fenced", requestTime)
	admitted.TaskName = taskName
	event := interimTask(t, store, epoch, admitted)
	request := interimRequest(event, "fenced")
	sendCtx := storagev1.WithTaskDataFence(writeContext(t, store, epoch, "EnqueueGatewayMessage"), fence)
	_, created, err := store.EnqueueGatewayMessage(sendCtx, request)
	require.NoError(t, err)
	require.True(t, created)
	readCtx := storagev1.WithTaskDataFence(t.Context(), fence)
	budget, err := store.GetGatewayMessageBudget(readCtx, interimBudget(request))
	require.NoError(t, err)
	require.Equal(t, storagev1.GatewayMessageBudget{Accepted: 1, RequestExists: true}, *budget)

	require.NoError(t, store.DeleteResult(writeContext(t, store, epoch, "DeleteResult"), namespace, taskName))
	_, _, err = store.EnqueueGatewayMessage(sendCtx, request)
	require.ErrorIs(t, err, storagev1.ErrTaskDataCleanupChanged)
	invalid := request
	invalid.RequestID = ""
	for _, stale := range []storagev1.GatewayMessageEnqueue{request, interimRequest(event, "another"), invalid} {
		ctx := storagev1.WithTaskDataFence(writeContext(t, store, epoch, "EnqueueGatewayMessage"), fence)
		_, _, err := store.EnqueueGatewayMessage(ctx, stale)
		require.ErrorIs(t, err, storagev1.ErrTaskDataCleanupChanged)
		_, err = store.GetGatewayMessageBudget(readCtx, interimBudget(stale))
		require.ErrorIs(t, err, storagev1.ErrTaskDataCleanupChanged)
	}
	require.Len(t, interimDeliveries(t, store, event.ID), 1)
}

func TestGatewayMessageWritesNeedAReadyDatasetAndTheCurrentEpoch(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	event := interimTask(t, store, epoch, gatewayEvent("guarded", "gw-guarded", requestTime))
	send := func(fence storagev1.ControllerEpochFence) error {
		t.Helper()
		_, _, err := enqueueInterim(t, store, fence, interimRequest(event, "guarded"))
		return err
	}
	create := func(fence storagev1.ControllerEpochFence) error {
		t.Helper()
		reply := gatewayReply(event, "gdl-guarded", "error", requestTime)
		_, _, err := createRequestedDelivery(t, store, fence, &reply)
		return err
	}
	stale := epoch
	stale.HolderID = "another-holder"
	require.ErrorIs(t, send(stale), storagev1.ErrFenced)
	require.ErrorIs(t, create(stale), storagev1.ErrFenced)
	_, _, err := store.EnqueueGatewayMessage(t.Context(), interimRequest(event, "guarded"))
	require.ErrorIs(t, err, storagev1.ErrValidation)

	require.NoError(t, pgstore.SetDatasetStateForTest(t.Context(), store, storagev1.DatasetMigrating))
	require.ErrorIs(t, send(epoch), storagev1.ErrNotReady)
	require.ErrorIs(t, create(epoch), storagev1.ErrNotReady)
	require.NoError(t, pgstore.SetDatasetStateForTest(t.Context(), store, storagev1.DatasetReady))
	require.Empty(t, interimDeliveries(t, store, event.ID))
	require.NoError(t, send(epoch))
	require.NoError(t, create(epoch))
}

func TestCreateGatewayDeliveryFillsDefaultsAndWritesBack(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	event := interimTask(t, store, epoch, gatewayEvent("created", "gw-created", requestTime))
	request := gatewayReply(event, "gdl-created", "final", time.Time{})
	request.ExpiresAt = requestTime.Add(time.Hour)
	request.Metadata = map[string]string{"key": "value"}
	written := request
	ctx := writeContext(t, store, epoch, "CreateGatewayDelivery")
	before := time.Now()
	delivery, created, err := store.CreateGatewayDelivery(ctx, &written)
	after := time.Now()
	require.NoError(t, err)
	require.True(t, created)
	require.Equal(t, *delivery, written)
	require.Equal(t, storagev1.GatewayDeliveryPending, delivery.State)
	require.Equal(t, 10, delivery.MaxAttempts)
	require.Equal(t, request.Metadata, delivery.Metadata)
	require.WithinRange(t, delivery.CreatedAt, before.Add(-time.Second), after.Add(time.Second))
	require.Equal(t, delivery.CreatedAt, delivery.UpdatedAt)
	require.Equal(t, delivery.CreatedAt, delivery.NextAttemptAt)
	require.Equal(t, delivery.ID, storedGatewayEvent(t, store, event.ID).DeliveryID)

	replayed := request
	answer, created, err := store.CreateGatewayDelivery(ctx, &replayed)
	require.NoError(t, err)
	require.True(t, created)
	require.Equal(t, delivery, answer)
	require.Equal(t, written, replayed)

	repeated := request
	answer, created, err = createRequestedDelivery(t, store, epoch, &repeated)
	require.NoError(t, err)
	require.False(t, created)
	require.Equal(t, delivery, answer)
	require.Equal(t, 10, repeated.MaxAttempts)

	for name, change := range map[string]func(*storagev1.GatewayDelivery){
		"text":           func(d *storagev1.GatewayDelivery) { d.Text = "different" },
		"idempotency ID": func(d *storagev1.GatewayDelivery) { d.IdempotencyID = "different" },
		"reused idempotency ID": func(d *storagev1.GatewayDelivery) {
			d.ID, d.EventID, d.Text = "gdl-different", "other-event", "different"
		},
	} {
		changed := request
		change(&changed)
		given := changed
		_, _, err := createRequestedDelivery(t, store, epoch, &changed)
		require.ErrorIs(t, err, storagev1.ErrDuplicateMismatch, name)
		require.Equal(t, given, changed, name)
	}
	_, err = store.GetGatewayDelivery(t.Context(), namespace, "gdl-different")
	require.ErrorIs(t, err, storagev1.ErrNotFound)
}

func TestCreateGatewayDeliveryRefusesWhatItCannotSend(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	event := interimTask(t, store, epoch, gatewayEvent("invalid", "gw-invalid", requestTime))
	_, _, err := createRequestedDelivery(t, store, epoch, nil)
	require.ErrorIs(t, err, storagev1.ErrValidation)
	for name, change := range map[string]func(*storagev1.GatewayDelivery){
		"message kind": func(d *storagev1.GatewayDelivery) { d.Kind = "message" },
		"text":         func(d *storagev1.GatewayDelivery) { d.Text = " " },
		"generation":   func(d *storagev1.GatewayDelivery) { d.GatewayGeneration = 0 },
		"state":        func(d *storagev1.GatewayDelivery) { d.State = "Bogus" },
		"expiry":       func(d *storagev1.GatewayDelivery) { d.ExpiresAt = time.Time{} },
	} {
		reply := gatewayReply(event, "gdl-invalid", "final", requestTime)
		change(&reply)
		_, _, err := createRequestedDelivery(t, store, epoch, &reply)
		require.ErrorIs(t, err, storagev1.ErrValidation, name)
	}
	require.Empty(t, interimDeliveries(t, store, event.ID))
	require.Equal(t, event, storedGatewayEvent(t, store, event.ID))

	absent := gatewayEvent("absent", "gw-absent", requestTime)
	reply := gatewayReply(&absent, "gdl-absent", "final", requestTime)
	_, created, err := createRequestedDelivery(t, store, epoch, &reply)
	require.NoError(t, err)
	require.True(t, created)
}

func TestCreateGatewayDeliveryKeepsPinnedResultsOutOfTheRoom(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	event := interimTask(t, store, epoch, roomEvent("private", requestTime))
	refuse := func(kind string) {
		t.Helper()
		reply := gatewayReply(event, "gdl-private", kind, requestTime)
		reply.Text = "private working notes"
		_, _, err := createRequestedDelivery(t, store, epoch, &reply)
		require.ErrorIs(t, err, storagev1.ErrConflict)
		require.NotContains(t, err.Error(), reply.Text)
	}
	refuse("final")
	message := sendInterim(t, store, epoch, interimRequest(event, "explicit"))
	projection := terminalProjection(event, "gdl-private", requestTime)
	projection.SuppressDelivery = true
	_, _, err := project(t, store, epoch, projection)
	require.NoError(t, err)
	refuse("final")
	refuse("error")
	require.Equal(t, []storagev1.GatewayDelivery{*message}, interimDeliveries(t, store, event.ID))
	require.Empty(t, storedGatewayEvent(t, store, event.ID).DeliveryID)
}

func TestListGatewayDeliveriesFiltersAndPages(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	for i, suffix := range []string{"a", "b", "c", "d"} {
		event := gatewayEvent(suffix, "gw-"+suffix, requestTime)
		at := requestTime.Add(time.Duration(i/2) * time.Second)
		reply := gatewayReply(&event, "gdl-"+suffix, "final", at)
		if suffix == "d" {
			reply.GatewayUID, reply.GatewayName, reply.BindingName = "other-gateway", "other-chat", "other-room"
			reply.NamespaceUID = "other-namespace-uid"
			reply.State = storagev1.GatewayDeliveryFailed
		}
		_, created, err := createRequestedDelivery(t, store, epoch, &reply)
		require.NoError(t, err)
		require.True(t, created)
	}
	foreignEvent := gatewayEvent("foreign", "gw-foreign", requestTime)
	foreignEvent.Namespace = "tenant-b"
	foreign := gatewayReply(&foreignEvent, "gdl-foreign", "final", requestTime)
	_, _, err := createRequestedDelivery(t, store, epoch, &foreign)
	require.NoError(t, err)

	second := requestTime.Add(time.Second)
	for name, listing := range map[string]struct {
		filter storagev1.GatewayDeliveryFilter
		want   []string
	}{
		"all":           {storagev1.GatewayDeliveryFilter{}, []string{"gdl-d", "gdl-c", "gdl-b", "gdl-a"}},
		"limit":         {storagev1.GatewayDeliveryFilter{Limit: 2}, []string{"gdl-d", "gdl-c"}},
		"page":          {storagev1.GatewayDeliveryFilter{BeforeCreatedAt: &second, BeforeID: "gdl-d", Limit: 2}, []string{"gdl-c", "gdl-b"}},
		"time alone":    {storagev1.GatewayDeliveryFilter{BeforeCreatedAt: &requestTime, Limit: 1}, []string{"gdl-d"}},
		"namespace UID": {storagev1.GatewayDeliveryFilter{NamespaceUID: "other-namespace-uid"}, []string{"gdl-d"}},
		"gateway UID":   {storagev1.GatewayDeliveryFilter{GatewayUID: "other-gateway"}, []string{"gdl-d"}},
		"gateway UIDs": {storagev1.GatewayDeliveryFilter{GatewayUIDs: []string{" ", "other-gateway", "missing"}},
			[]string{"gdl-d"}},
		"ID":           {storagev1.GatewayDeliveryFilter{ID: "gdl-a"}, []string{"gdl-a"}},
		"gateway name": {storagev1.GatewayDeliveryFilter{GatewayName: "other-chat"}, []string{"gdl-d"}},
		"binding name": {storagev1.GatewayDeliveryFilter{BindingName: "other-room"}, []string{"gdl-d"}},
		"event":        {storagev1.GatewayDeliveryFilter{EventID: "gev-b"}, []string{"gdl-b"}},
		"session":      {storagev1.GatewayDeliveryFilter{SessionName: "gw-c"}, []string{"gdl-c"}},
		"task":         {storagev1.GatewayDeliveryFilter{TaskName: "gateway-task-a"}, []string{"gdl-a"}},
		"states": {storagev1.GatewayDeliveryFilter{States: []storagev1.GatewayDeliveryState{
			storagev1.GatewayDeliveryFailed, storagev1.GatewayDeliverySending,
		}}, []string{"gdl-d"}},
		"none": {storagev1.GatewayDeliveryFilter{EventID: "missing"}, []string{}},
	} {
		listing.filter.Namespace = namespace
		deliveries, err := store.ListGatewayDeliveries(t.Context(), listing.filter)
		require.NoError(t, err, name)
		ids := make([]string, 0, len(deliveries))
		for _, delivery := range deliveries {
			ids = append(ids, delivery.ID)
		}
		require.Equal(t, listing.want, ids, name)
	}
	for _, filter := range []storagev1.GatewayDeliveryFilter{
		{}, {Namespace: " "}, {Namespace: namespace, States: []storagev1.GatewayDeliveryState{"Bogus"}},
	} {
		_, err := store.ListGatewayDeliveries(t.Context(), filter)
		require.ErrorIs(t, err, storagev1.ErrValidation)
	}
}
