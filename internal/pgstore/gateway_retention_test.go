package pgstore_test

import (
	"context"
	"testing"
	"time"

	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
	"github.com/stretchr/testify/require"

	"github.com/orka-agents/orka-storage-postgres/internal/pgstore"
)

var (
	retentionCutoff = requestTime.Add(time.Hour)
	retentionNow    = requestTime.Add(2 * time.Hour)
)

func retentionTime(at time.Time) string {
	return at.UTC().Format("2006-01-02T15:04:05.000000000Z")
}

func maintainGateway(
	t *testing.T, store *pgstore.Store, epoch storagev1.ControllerEpochFence, now, cutoff time.Time,
) storagev1.GatewayMaintenanceResult {
	t.Helper()
	result, err := store.MaintainGatewayRecords(writeContext(t, store, epoch, "MaintainGatewayRecords"), namespace, now, cutoff)
	require.NoError(t, err)
	return result
}

func settledGatewayEvent(
	t *testing.T, store *pgstore.Store, epoch storagev1.ControllerEpochFence, suffix, session string,
) *storagev1.GatewayEvent {
	t.Helper()
	at := requestTime
	event := accept(t, store, epoch, gatewayEvent(suffix, session, at))
	linkGatewayTask(t, store, epoch, event, "uid-"+suffix)
	delivery := gatewayReply(event, "gdl-"+suffix, "error", at)
	delivery.State, delivery.DeliveredAt = storagev1.GatewayDeliveryDelivered, &at
	_, _, err := expireWithDelivery(t, store, epoch, storagev1.GatewayExpiryProjection{
		EventID: event.ID, Reason: "too late", CompletedAt: at, Delivery: delivery,
	})
	require.NoError(t, err)
	return storedGatewayEvent(t, store, event.ID)
}

func retentionCount(t *testing.T, store *pgstore.Store, query string, args ...any) int {
	t.Helper()
	var count int
	require.NoError(t, datasetConn(t, store).QueryRow(t.Context(), query, args...).Scan(&count))
	return count
}

func insertRetentionReceipt(t *testing.T, store *pgstore.Store, receipt storagev1.GatewayTaskCleanupReceipt) {
	t.Helper()
	execSQL(t, store, `INSERT INTO gateway_task_cleanup_receipts (namespace, namespace_uid, gateway_name, gateway_uid,
			binding_name, binding_uid, event_id, task_name, task_uid, session_name, compacted_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)`,
		receipt.Namespace, receipt.NamespaceUID, receipt.GatewayName, receipt.GatewayUID, receipt.BindingName,
		receipt.BindingUID, receipt.EventID, receipt.TaskName, receipt.TaskUID, receipt.SessionName,
		retentionTime(receipt.CompactedAt))
}

func retentionReceipt(event *storagev1.GatewayEvent, compactedAt time.Time) storagev1.GatewayTaskCleanupReceipt {
	return storagev1.GatewayTaskCleanupReceipt{
		Namespace: event.Namespace, NamespaceUID: event.NamespaceUID, GatewayName: event.GatewayName,
		GatewayUID: event.GatewayUID, BindingName: event.BindingName, BindingUID: event.BindingUID, EventID: event.ID,
		TaskName: event.TaskName, TaskUID: event.TaskUID, SessionName: event.SessionName, CompactedAt: compactedAt,
	}
}

func TestGatewayRetentionCompactsASettledEvent(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	event := settledGatewayEvent(t, store, epoch, "settled", "gw-settled")

	require.Zero(t, maintainGateway(t, store, epoch, retentionNow, requestTime), "the cutoff is exclusive")
	other, err := store.MaintainGatewayRecords(writeContext(t, store, epoch, "MaintainGatewayRecords"), "tenant-b",
		retentionNow, retentionCutoff)
	require.NoError(t, err)
	require.Zero(t, other, "maintenance stays in its namespace")

	ctx := writeContext(t, store, epoch, "MaintainGatewayRecords")
	result, err := store.MaintainGatewayRecords(ctx, namespace, retentionNow, retentionCutoff)
	require.NoError(t, err)
	require.Equal(t, storagev1.GatewayMaintenanceResult{
		DeletedEvents: 1, DeletedDeliveries: 1, UpsertedTombstones: 1, DeletedSessionMessages: 2, DeletedSessions: 1,
	}, result)
	replayed, err := store.MaintainGatewayRecords(ctx, namespace, retentionNow, retentionCutoff)
	require.NoError(t, err)
	require.Equal(t, result, replayed)

	receipt, err := store.GetGatewayTaskCleanupReceipt(t.Context(), namespace, event.TaskName, event.TaskUID)
	require.NoError(t, err)
	require.Equal(t, retentionReceipt(event, retentionNow), *receipt)
	_, err = store.GetGatewayEvent(t.Context(), namespace, event.ID)
	require.ErrorIs(t, err, storagev1.ErrNotFound)
	_, err = store.GetSession(t.Context(), namespace, "gw-settled")
	require.ErrorIs(t, err, storagev1.ErrNotFound)
	completion, err := store.GetSessionCleanupCompletion(t.Context(), namespace, "gw-settled")
	require.NoError(t, err)
	operationID, digest := pgstore.GatewaySessionCleanupOperationForTest(namespace, "gw-settled", "", gatewayUID, gatewayBinding)
	require.Equal(t, operationID, completion.OperationID)
	require.Equal(t, digest, completion.OperationDigest)

	envelope := gatewayEvent("settled", "gw-settled", requestTime)
	expiry := retentionNow.Add(retentionNow.Sub(retentionCutoff))
	duplicate, err := store.GetGatewayEventDuplicate(t.Context(), &envelope, expiry.Add(-time.Nanosecond))
	require.NoError(t, err)
	require.Equal(t, event.ID, duplicate.ID)
	require.Equal(t, storagev1.GatewayMaintenanceResult{DeletedTombstones: 1},
		maintainGateway(t, store, epoch, expiry, retentionCutoff))
	_, err = store.GetGatewayEventDuplicate(t.Context(), &envelope, requestTime)
	require.ErrorIs(t, err, storagev1.ErrNotFound)
	receipt, err = store.GetGatewayTaskCleanupReceipt(t.Context(), namespace, event.TaskName, event.TaskUID)
	require.NoError(t, err, "the receipt outlives the tombstone")
	require.True(t, receipt.CompactedAt.Equal(retentionNow))
}

func TestGatewayRetentionExpiresOnlyUnclaimedDeliveries(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	for _, delivery := range []struct {
		suffix, state, owner string
		claimUntil           any
	}{
		{"pending", "Pending", "", nil},
		{"retry", "RetryScheduled", "", nil},
		{"lapsed", "Sending", "sender", retentionTime(retentionNow)},
		{"live", "Sending", "sender", retentionTime(retentionNow.Add(time.Nanosecond))},
	} {
		settledGatewayEvent(t, store, epoch, delivery.suffix, "gw-"+delivery.suffix)
		execSQL(t, store, `UPDATE gateway_deliveries SET state = $2, claim_owner = $3, claim_until = $4, delivered_at = NULL
			WHERE id = $1`, "gdl-"+delivery.suffix, delivery.state, delivery.owner, delivery.claimUntil)
	}

	require.Equal(t, storagev1.GatewayMaintenanceResult{ExpiredDeliveries: 3},
		maintainGateway(t, store, epoch, retentionNow, retentionCutoff))
	require.Equal(t, 3, retentionCount(t, store, `SELECT count(*) FROM gateway_deliveries WHERE state = 'Expired'
		AND last_error = 'delivery expired' AND claim_owner = '' AND claim_until IS NULL AND updated_at = $1`,
		retentionTime(retentionNow)))
	require.Equal(t, 1, retentionCount(t, store, `SELECT count(*) FROM gateway_deliveries
		WHERE id = 'gdl-live' AND state = 'Sending' AND claim_owner = 'sender'`))
	require.Equal(t, 4, retentionCount(t, store, `SELECT count(*) FROM gateway_events`))
}

func TestGatewayRetentionKeepsAnEventsPostsTogether(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	settledGatewayEvent(t, store, epoch, "posts", "gw-posts")
	execSQL(t, store, `INSERT INTO gateway_deliveries (namespace, id, idempotency_id, namespace_uid, gateway_uid,
			gateway_generation, gateway_name, binding_name, event_id, task_name, session_name, kind, state, account_id,
			context_id, reply_target, text, next_attempt_at, expires_at, created_at, updated_at)
		SELECT namespace, 'gdl-post', 'gdl-post', namespace_uid, gateway_uid, gateway_generation, gateway_name,
			binding_name, event_id, task_name, session_name, 'message', 'RetryScheduled', account_id, context_id,
			reply_target, 'progress', next_attempt_at, $1, created_at, updated_at
		FROM gateway_deliveries WHERE id = 'gdl-posts'`, retentionTime(retentionNow.Add(time.Hour)))

	require.Zero(t, maintainGateway(t, store, epoch, retentionNow, retentionCutoff), "an unsettled post keeps the reply")
	execSQL(t, store, `UPDATE gateway_deliveries SET state = 'Delivered', updated_at = $1 WHERE id = 'gdl-post'`,
		retentionTime(retentionCutoff))
	require.Zero(t, maintainGateway(t, store, epoch, retentionNow, retentionCutoff), "a recent post keeps the reply")
	require.Equal(t, 2, retentionCount(t, store, `SELECT count(*) FROM gateway_deliveries`))

	require.Equal(t, storagev1.GatewayMaintenanceResult{
		DeletedEvents: 1, DeletedDeliveries: 2, UpsertedTombstones: 1, DeletedSessionMessages: 2, DeletedSessions: 1,
	}, maintainGateway(t, store, epoch, retentionNow, retentionCutoff.Add(time.Nanosecond)))
}

func TestGatewayRetentionKeepsTheSessionsSoul(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	const session = "gw-soul"
	digest := testDigest("soul")
	first := accept(t, store, epoch, gatewayEvent("first", session, requestTime))
	linkGatewayTask(t, store, epoch, first, "uid-first")
	projection := terminalProjection(first, "gdl-first", requestTime)
	projection.Message.Metadata = map[string]string{storagev1.SessionSoulDigestMetadata: digest}
	_, _, err := project(t, store, epoch, projection)
	require.NoError(t, err)
	execSQL(t, store, `UPDATE gateway_deliveries SET state = 'Delivered' WHERE id = 'gdl-first'`)
	second := accept(t, store, epoch, gatewayEvent("second", session, requestTime.Add(time.Minute)))
	linkGatewayTask(t, store, epoch, second, "uid-second")

	require.Equal(t, storagev1.GatewayMaintenanceResult{
		DeletedEvents: 1, DeletedDeliveries: 1, UpsertedTombstones: 1, DeletedSessionMessages: 2,
	}, maintainGateway(t, store, epoch, retentionNow, retentionCutoff))
	soul, err := store.ReadSessionSoul(t.Context(), namespace, session, second.TaskName, "uid-second")
	require.NoError(t, err)
	require.True(t, soul.Established)
	require.Equal(t, digest, soul.Digest)
	require.Equal(t, 1, soul.MessageCount)
	require.Equal(t, storagev1.GatewayUserMessageID(second.ID), soul.FirstMessageID)
	messages, err := store.LoadTranscript(t.Context(), namespace, session, 0)
	require.NoError(t, err)
	require.Len(t, messages, 1)
	require.Equal(t, 1, retentionCount(t, store, `SELECT count(*) FROM session_messages WHERE session_name = $1
		AND message_id = 'orka:soul-context' AND role = 'system' AND content = '' AND source_ref = ''`, session))
}

func TestGatewayRetentionRefusesAnotherOwnersReceipt(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	event := settledGatewayEvent(t, store, epoch, "owned", "gw-owned")
	earlier := requestTime.Add(time.Minute)
	foreign := retentionReceipt(event, earlier)
	foreign.EventID = "gev-foreign"
	insertRetentionReceipt(t, store, foreign)

	_, err := store.MaintainGatewayRecords(writeContext(t, store, epoch, "MaintainGatewayRecords"), namespace,
		retentionNow, retentionCutoff)
	require.ErrorIs(t, err, storagev1.ErrConflict)
	require.Equal(t, storagev1.GatewayEventExpired, storedGatewayEvent(t, store, event.ID).State)
	require.Equal(t, 1, retentionCount(t, store, `SELECT count(*) FROM gateway_deliveries`))
	require.Zero(t, retentionCount(t, store, `SELECT count(*) FROM gateway_event_tombstones`))
	session, err := store.GetSession(t.Context(), namespace, "gw-owned")
	require.NoError(t, err)
	require.Len(t, session.Messages, 2)

	execSQL(t, store, `UPDATE gateway_task_cleanup_receipts SET event_id = $1`, event.ID)
	require.Equal(t, 1, maintainGateway(t, store, epoch, retentionNow, retentionCutoff).DeletedEvents)
	receipt, err := store.GetGatewayTaskCleanupReceipt(t.Context(), namespace, event.TaskName, event.TaskUID)
	require.NoError(t, err)
	require.True(t, receipt.CompactedAt.Equal(earlier), "the first compaction time stays")
}

func TestGatewayRetentionLeavesBoundSessionsToTheirCleanup(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	settledGatewayEvent(t, store, epoch, "bound", "gw-bound")
	require.NoError(t, store.BindSessionCleanupIdentity(writeContext(t, store, epoch, "BindSessionCleanupIdentity"),
		namespace, "gw-bound", "session-uid"))

	result := maintainGateway(t, store, epoch, retentionNow, retentionCutoff)
	require.Equal(t, 1, result.DeletedEvents)
	require.Zero(t, result.DeletedSessions)
	page, err := store.ListGatewaySessionCleanupCandidates(t.Context(), storagev1.GatewaySessionCleanupFilter{
		TerminalCutoff: retentionCutoff, Limit: 10,
	})
	require.NoError(t, err)
	require.Equal(t, storagev1.GatewaySessionCleanupPage{
		Candidates: []storagev1.GatewaySessionCleanupCandidate{{
			Namespace: namespace, SessionName: "gw-bound", SessionUID: "session-uid",
			Proof: storagev1.GatewaySessionCleanupProof{
				GatewayUID: gatewayUID, BindingUID: gatewayBinding, CreatedAt: requestTime, TerminalCutoff: retentionCutoff,
			},
		}},
		NextNamespace: namespace, NextSessionName: "gw-bound", Complete: true,
	}, page)
}

func TestGatewayRetentionWaitsForADeliveryBeingRescheduled(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	event := settledGatewayEvent(t, store, epoch, "retried", "gw-retried")
	writer, err := datasetConn(t, store).Begin(t.Context())
	require.NoError(t, err)
	defer func() { _ = writer.Rollback(t.Context()) }()
	_, err = writer.Exec(t.Context(), `UPDATE gateway_deliveries SET state = 'Pending', updated_at = $1, expires_at = $2
		WHERE id = 'gdl-retried'`, retentionTime(retentionNow), retentionTime(retentionNow.Add(time.Hour)))
	require.NoError(t, err)

	ctx := writeContext(t, store, epoch, "MaintainGatewayRecords")
	var result storagev1.GatewayMaintenanceResult
	maintained := inBackground(func() error {
		var err error
		result, err = store.MaintainGatewayRecords(ctx, namespace, retentionNow, retentionCutoff)
		return err
	})
	waitUntilBlockedOrDone(t, store, "LOCK TABLE", func() bool { return len(maintained) > 0 })
	require.Empty(t, maintained, "maintenance waits for the write in progress")
	readCtx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	visible, readErr := store.GetGatewayEvent(readCtx, namespace, event.ID)
	require.NoError(t, readErr)
	require.Equal(t, event.ID, visible.ID)
	require.NoError(t, writer.Commit(t.Context()))
	require.NoError(t, <-maintained)
	require.Zero(t, result)
	require.Equal(t, event.ID, storedGatewayEvent(t, store, event.ID).ID)
}

func TestGatewayTaskCleanupReceiptsPageAndDeleteExactly(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	for _, key := range [][2]string{{"tenant-a", "uid-1"}, {"tenant-a", "uid-2"}, {"tenant-b", "uid-1"}} {
		insertRetentionReceipt(t, store, storagev1.GatewayTaskCleanupReceipt{
			Namespace: key[0], NamespaceUID: key[0] + "-uid", GatewayName: "chat", GatewayUID: gatewayUID,
			BindingName: "room", BindingUID: gatewayBinding, EventID: "gev-" + key[1], TaskName: "task", TaskUID: key[1],
			SessionName: "gw", CompactedAt: requestTime,
		})
	}
	list := func(filter storagev1.GatewayTaskCleanupReceiptFilter) [][2]string {
		t.Helper()
		receipts, err := store.ListGatewayTaskCleanupReceipts(t.Context(), filter)
		require.NoError(t, err)
		keys := make([][2]string, 0, len(receipts))
		for _, receipt := range receipts {
			keys = append(keys, [2]string{receipt.Namespace, receipt.TaskUID})
		}
		return keys
	}
	require.Equal(t, [][2]string{{"tenant-a", "uid-1"}, {"tenant-a", "uid-2"}},
		list(storagev1.GatewayTaskCleanupReceiptFilter{Limit: 2}))
	require.Equal(t, [][2]string{{"tenant-b", "uid-1"}}, list(storagev1.GatewayTaskCleanupReceiptFilter{
		AfterNamespace: "tenant-a", AfterTaskUID: "uid-2", Limit: 2,
	}))
	require.Equal(t, [][2]string{{"tenant-a", "uid-2"}}, list(storagev1.GatewayTaskCleanupReceiptFilter{
		Namespace: "tenant-a", AfterNamespace: "tenant-a", AfterTaskUID: "uid-1", Limit: 2,
	}))
	for _, filter := range []storagev1.GatewayTaskCleanupReceiptFilter{
		{Limit: 0}, {Limit: 101}, {Limit: 1, Namespace: " tenant"}, {Limit: 1, AfterNamespace: "tenant-a"},
		{Limit: 1, AfterTaskUID: "uid-1"},
	} {
		receipts, err := store.ListGatewayTaskCleanupReceipts(t.Context(), filter)
		require.ErrorIs(t, err, storagev1.ErrValidation)
		require.Nil(t, receipts)
	}

	remove := func(name string) {
		t.Helper()
		require.NoError(t, store.DeleteGatewayTaskCleanupReceipt(
			writeContext(t, store, epoch, "DeleteGatewayTaskCleanupReceipt"), "tenant-a", name, "uid-1"))
	}
	remove("another-task")
	_, err := store.GetGatewayTaskCleanupReceipt(t.Context(), "tenant-a", "task", "uid-1")
	require.NoError(t, err)
	_, err = store.GetGatewayTaskCleanupReceipt(t.Context(), "tenant-a", "another-task", "uid-1")
	require.ErrorIs(t, err, storagev1.ErrConflict)
	remove("task")
	remove("task")
	_, err = store.GetGatewayTaskCleanupReceipt(t.Context(), "tenant-a", "task", "uid-1")
	require.ErrorIs(t, err, storagev1.ErrNotFound)
	require.Equal(t, [][2]string{{"tenant-a", "uid-2"}, {"tenant-b", "uid-1"}},
		list(storagev1.GatewayTaskCleanupReceiptFilter{Limit: 10}))
}

func TestGatewaySessionCleanupCandidatesPagePastMalformedOwners(t *testing.T) {
	store := newDataset(t)
	owner := gatewayUID + "/" + gatewayBinding
	for _, session := range []struct {
		name, kind, owner, task string
		updatedAt               time.Time
	}{
		{"a-idle", "gateway", owner, "", requestTime},
		{"b-malformed", "gateway", owner + "/extra", "", requestTime},
		{"c-active", "gateway", owner, "task", requestTime},
		{"d-recent", "gateway", owner, "", retentionCutoff},
		{"e-task", "task", "", "", requestTime},
		{"f-idle", "gateway", owner, "", requestTime},
	} {
		execSQL(t, store, `INSERT INTO sessions (namespace, name, session_type, owner_type, owner_ref, active_task,
				created_at, updated_at) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`, namespace, session.name, session.kind,
			session.kind, session.owner, session.task, retentionTime(requestTime), retentionTime(session.updatedAt))
	}
	filter := storagev1.GatewaySessionCleanupFilter{Namespace: namespace, TerminalCutoff: retentionCutoff, Limit: 1}
	for _, want := range []struct{ next, candidate string }{
		{"a-idle", "a-idle"}, {"b-malformed", ""}, {"f-idle", "f-idle"},
	} {
		page, err := store.ListGatewaySessionCleanupCandidates(t.Context(), filter)
		require.NoError(t, err)
		require.False(t, page.Complete)
		require.Equal(t, want.next, page.NextSessionName)
		if want.candidate == "" {
			require.Empty(t, page.Candidates)
		} else {
			require.Len(t, page.Candidates, 1)
			require.Equal(t, want.candidate, page.Candidates[0].SessionName)
		}
		filter.AfterNamespace, filter.AfterSessionName = page.NextNamespace, page.NextSessionName
	}
	page, err := store.ListGatewaySessionCleanupCandidates(t.Context(), filter)
	require.NoError(t, err)
	require.Equal(t, storagev1.GatewaySessionCleanupPage{Complete: true}, page)
	page, err = store.ListGatewaySessionCleanupCandidates(t.Context(), storagev1.GatewaySessionCleanupFilter{
		Namespace: "tenant-b", TerminalCutoff: retentionCutoff, Limit: 1,
	})
	require.NoError(t, err)
	require.Equal(t, storagev1.GatewaySessionCleanupPage{Complete: true}, page)
}
