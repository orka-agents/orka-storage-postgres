package pgstore

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
)

const maxGatewayCleanupPage = 100

const gatewayWriteLock = `LOCK TABLE gateway_events, gateway_deliveries IN ROW EXCLUSIVE MODE`

const gatewayRetentionLock = `LOCK TABLE gateway_events, gateway_deliveries, gateway_event_tombstones,
	gateway_task_cleanup_receipts IN EXCLUSIVE MODE`

const deleteExpiredGatewayTombstones = `DELETE FROM gateway_event_tombstones
	WHERE ($1 = '' OR namespace = $1) AND expires_at <= $2`

const expireDueGatewayDeliveries = `UPDATE gateway_deliveries SET state = 'Expired', last_error = 'delivery expired',
		claim_owner = '', claim_until = NULL, updated_at = $2
	WHERE ($1 = '' OR namespace = $1) AND expires_at <= $2
		AND (state IN ('Pending', 'RetryScheduled')
			OR (state = 'Sending' AND (claim_until IS NULL OR claim_until <= $2)))`

const deleteSettledGatewayReplies = `DELETE FROM gateway_deliveries AS delivery
	WHERE ($1 = '' OR delivery.namespace = $1) AND delivery.updated_at < $2
		AND delivery.state IN ('Delivered', 'Failed', 'DeadLettered', 'Expired')
		AND NOT EXISTS (SELECT 1 FROM gateway_deliveries AS post
			WHERE post.namespace = delivery.namespace AND post.event_id = delivery.event_id AND post.kind = 'message')`

const retiredGatewayEvent = `($1 = '' OR event.namespace = $1) AND event.updated_at < $2
	AND event.state IN ('Completed', 'Rejected', 'DeadLettered', 'Expired')
	AND (event.state <> 'Expired' OR event.delivery_id <> '')`

const deleteSettledGatewayPosts = `DELETE FROM gateway_deliveries AS delivery USING gateway_events AS event
	WHERE delivery.namespace = event.namespace AND delivery.event_id = event.id AND ` + retiredGatewayEvent + `
		AND NOT EXISTS (SELECT 1 FROM gateway_deliveries AS live
			WHERE live.namespace = event.namespace AND live.event_id = event.id
				AND (live.updated_at >= $2 OR live.state NOT IN ('Delivered', 'Failed', 'DeadLettered', 'Expired')))`

const compactableGatewayEvent = retiredGatewayEvent + `
	AND NOT EXISTS (SELECT 1 FROM gateway_deliveries AS delivery
		WHERE delivery.namespace = event.namespace AND delivery.event_id = event.id)`

const gatewayTaskCleanupReceiptColumns = `namespace, namespace_uid, gateway_name, gateway_uid, binding_name,
	binding_uid, event_id, task_name, task_uid, session_name, compacted_at`

type gatewayTranscript struct{ namespace, name string }

func (s *Store) MaintainGatewayRecords(
	ctx context.Context, namespace string, now, terminalCutoff time.Time,
) (storagev1.GatewayMaintenanceResult, error) {
	return writeOperationLocking(ctx, s, "MaintainGatewayRecords", gatewayRetentionLock,
		func(ctx context.Context, tx pgx.Tx, dbNow time.Time) (storagev1.GatewayMaintenanceResult, error) {
			return maintainGatewayRecords(ctx, tx, namespace, now.UTC(), terminalCutoff.UTC(), dbNow)
		})
}

func maintainGatewayRecords(
	ctx context.Context, tx pgx.Tx, namespace string, now, cutoff, dbNow time.Time,
) (storagev1.GatewayMaintenanceResult, error) {
	var result storagev1.GatewayMaintenanceResult
	at, err := encodeTime(now)
	if err != nil {
		return result, err
	}
	before, err := encodeTime(cutoff)
	if err != nil {
		return result, err
	}
	tombstoneExpiresAt, err := encodeTime(now.Add(max(now.Sub(cutoff), 0)))
	if err != nil {
		return result, err
	}
	for _, sweep := range []struct {
		what, statement, bound string
		count                  *int
	}{
		{"delete expired gateway tombstones", deleteExpiredGatewayTombstones, at, &result.DeletedTombstones},
		{"expire gateway deliveries", expireDueGatewayDeliveries, at, &result.ExpiredDeliveries},
		{"delete settled gateway replies", deleteSettledGatewayReplies, before, &result.DeletedDeliveries},
		{"delete settled gateway posts", deleteSettledGatewayPosts, before, &result.DeletedDeliveries},
	} {
		swept, err := tx.Exec(ctx, sweep.statement, namespace, sweep.bound)
		if err != nil {
			return result, fmt.Errorf("%s: %w", sweep.what, err)
		}
		*sweep.count += int(swept.RowsAffected())
	}

	events, err := listCompactableGatewayEvents(ctx, tx, namespace, before)
	if err != nil || len(events) == 0 {
		return result, err
	}
	transcripts, guards, err := lockGatewayTranscripts(ctx, tx, events)
	if err != nil {
		return result, err
	}
	for _, event := range events {
		if err := archiveGatewayTaskCleanupReceipt(ctx, tx, event, now); err != nil {
			return result, err
		}
		if err := retainGatewayTombstone(ctx, tx, event, tombstoneExpiresAt, at); err != nil {
			return result, err
		}
		result.UpsertedTombstones++
		if event.SessionName == "" {
			continue
		}
		removed, err := pruneGatewayTranscript(ctx, tx, event)
		if err != nil {
			return result, err
		}
		result.DeletedSessionMessages += removed
	}

	deleted, err := tx.Exec(ctx, `DELETE FROM gateway_events AS event WHERE `+compactableGatewayEvent, namespace, before)
	if err != nil {
		return result, fmt.Errorf("delete compacted gateway events: %w", err)
	}
	result.DeletedEvents = int(deleted.RowsAffected())
	if result.DeletedEvents != len(events) {
		return result, fmt.Errorf("delete compacted gateway events: deleted %d of %d", result.DeletedEvents, len(events))
	}

	for _, transcript := range transcripts {
		if err := recountGatewayTranscript(ctx, tx, transcript); err != nil {
			return result, err
		}
		reclaimed, err := reclaimGatewayTranscript(ctx, tx, transcript, guards[transcript], now, cutoff, dbNow)
		if err != nil {
			return result, err
		}
		if reclaimed {
			result.DeletedSessions++
		}
	}
	return result, nil
}

func listCompactableGatewayEvents(
	ctx context.Context, tx pgx.Tx, namespace, before string,
) ([]*storagev1.GatewayEvent, error) {
	rows, err := tx.Query(ctx, `SELECT `+gatewayEventColumns+` FROM gateway_events AS event
		WHERE `+compactableGatewayEvent+` ORDER BY event.updated_at, event.id`, namespace, before)
	if err != nil {
		return nil, fmt.Errorf("list compactable gateway events: %w", err)
	}
	events, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (*storagev1.GatewayEvent, error) {
		return scanGatewayEvent(row)
	})
	if err != nil {
		return nil, fmt.Errorf("list compactable gateway events: %w", err)
	}
	return events, nil
}

func lockGatewayTranscripts(
	ctx context.Context, tx pgx.Tx, events []*storagev1.GatewayEvent,
) ([]gatewayTranscript, map[gatewayTranscript]sessionGuard, error) {
	var named []gatewayTranscript
	for _, event := range events {
		if event.SessionName != "" {
			named = append(named, gatewayTranscript{event.Namespace, event.SessionName})
		}
	}
	slices.SortFunc(named, func(a, b gatewayTranscript) int {
		return cmp.Or(strings.Compare(a.namespace, b.namespace), strings.Compare(a.name, b.name))
	})
	named = slices.Compact(named)
	transcripts := make([]gatewayTranscript, 0, len(named))
	guards := make(map[gatewayTranscript]sessionGuard, len(named))
	for _, transcript := range named {
		guard, err := lockSession(ctx, tx, transcript.namespace, transcript.name)
		if errors.Is(err, storagev1.ErrNotFound) {
			continue
		}
		if err != nil {
			return nil, nil, err
		}
		transcripts = append(transcripts, transcript)
		guards[transcript] = guard
	}
	return transcripts, guards, nil
}

func retainGatewayTombstone(
	ctx context.Context, tx pgx.Tx, event *storagev1.GatewayEvent, expiresAt, createdAt string,
) error {
	if _, err := tx.Exec(ctx, `INSERT INTO gateway_event_tombstones (namespace, gateway_uid, external_event_id, event_id,
			task_name, task_uid, envelope_digest, session_name, transcript_order, expires_at, created_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
		ON CONFLICT (namespace, gateway_uid, external_event_id) DO UPDATE SET
			event_id = EXCLUDED.event_id, task_name = EXCLUDED.task_name, task_uid = EXCLUDED.task_uid,
			envelope_digest = EXCLUDED.envelope_digest, session_name = EXCLUDED.session_name,
			transcript_order = EXCLUDED.transcript_order, expires_at = EXCLUDED.expires_at,
			created_at = EXCLUDED.created_at`,
		event.Namespace, event.GatewayUID, event.ExternalEventID, event.ID, event.TaskName, event.TaskUID,
		storagev1.GatewayEventEnvelopeDigest(event), event.SessionName, event.TranscriptOrder, expiresAt,
		createdAt); err != nil {
		return fmt.Errorf("retain the tombstone of gateway event %s/%s: %w", event.Namespace, event.ID, err)
	}
	return nil
}

func pruneGatewayTranscript(ctx context.Context, tx pgx.Tx, event *storagev1.GatewayEvent) (int, error) {
	removed := 0
	anchored, err := retainGatewaySoulAnchor(ctx, tx, event)
	if err != nil {
		return 0, err
	}
	if anchored {
		removed++
	}
	deleted, err := tx.Exec(ctx, `DELETE FROM session_messages WHERE namespace = $1 AND session_name = $2
			AND (message_id IN ($3, $4, $5) OR (source_type = 'gateway-event' AND source_ref = $6))`,
		event.Namespace, event.SessionName, storagev1.GatewayUserMessageID(event.ID),
		storagev1.GatewayAssistantMessageID(event.ID), storagev1.GatewayErrorMessageID(event.ID), event.ID)
	if err != nil {
		return 0, fmt.Errorf("delete the messages of gateway event %s/%s: %w", event.Namespace, event.ID, err)
	}
	return removed + int(deleted.RowsAffected()), nil
}

func retainGatewaySoulAnchor(ctx context.Context, tx pgx.Tx, event *storagev1.GatewayEvent) (bool, error) {
	var id int64
	var messageID, sourceType, sourceRef string
	var stored *string
	err := tx.QueryRow(ctx, sessionSoulHistorySQL+`SELECT id, message_id, source_type, source_ref,
			metadata ->> 'orka.ai/soul-configuration-digest'
		FROM soul_history WHERE role = 'assistant' OR source_type = $4
		ORDER BY sort_order, id LIMIT 1`,
		event.Namespace, event.SessionName, true, storagev1.SessionSoulAnchorSource).Scan(
		&id, &messageID, &sourceType, &sourceRef, &stored)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("read the soul revision of session %s/%s: %w", event.Namespace, event.SessionName, err)
	}
	if sourceType == storagev1.SessionSoulAnchorSource {
		return false, nil
	}
	if messageID != storagev1.GatewayAssistantMessageID(event.ID) && messageID != storagev1.GatewayErrorMessageID(event.ID) &&
		(sourceType != "gateway-event" || sourceRef != event.ID) {
		return false, nil
	}
	digest := deref(stored)
	if digest != "" {
		if err := storagev1.ValidateCanonicalDigest("retained Session soul digest", digest); err != nil {
			return false, err
		}
	}
	metadata, err := json.Marshal(map[string]string{storagev1.SessionSoulDigestMetadata: digest})
	if err != nil {
		return false, fmt.Errorf("encode the soul anchor of session %s/%s: %w", event.Namespace, event.SessionName, err)
	}
	if _, err := tx.Exec(ctx, `UPDATE session_messages SET message_id = $2, role = 'system', content = '', name = NULL,
			input = NULL, tool_calls = NULL, tool_call_id = NULL, source_type = $3, source_ref = '', metadata_json = $4
		WHERE id = $1`, id, reservedSoulAnchorID, storagev1.SessionSoulAnchorSource, string(metadata)); err != nil {
		return false, fmt.Errorf("retain the soul anchor of session %s/%s: %w", event.Namespace, event.SessionName, err)
	}
	return true, nil
}

func recountGatewayTranscript(ctx context.Context, tx pgx.Tx, transcript gatewayTranscript) error {
	if _, err := tx.Exec(ctx, `UPDATE sessions SET message_count = (SELECT count(*) FROM session_messages
			WHERE namespace = $1 AND session_name = $2 AND source_type <> $3)
		WHERE namespace = $1 AND name = $2 AND session_type = $4`,
		transcript.namespace, transcript.name, storagev1.SessionSoulAnchorSource, storagev1.SessionTypeGateway); err != nil {
		return fmt.Errorf("count the messages of session %s/%s: %w", transcript.namespace, transcript.name, err)
	}
	return nil
}

func reclaimGatewayTranscript(
	ctx context.Context, tx pgx.Tx, transcript gatewayTranscript, guard sessionGuard, now, cutoff, dbNow time.Time,
) (bool, error) {
	namespace, name := transcript.namespace, transcript.name
	before, err := encodeTime(cutoff)
	if err != nil {
		return false, err
	}
	var ownerRef, storedCreatedAt string
	err = tx.QueryRow(ctx, `SELECT session.owner_ref, session.created_at FROM sessions AS session
		WHERE session.namespace = $1 AND session.name = $2 AND session.session_type = $3 AND session.owner_type = $3
			AND session.active_task = '' AND session.active_task_uid = '' AND session.chat_turn_id = ''
			AND session.control_session_uid = '' AND session.updated_at < $4
			AND NOT EXISTS (SELECT 1 FROM session_turns WHERE namespace = $1 AND session_name = $2)
			AND NOT EXISTS (SELECT 1 FROM session_cleanup_intents WHERE namespace = $1 AND session_name = $2)
			AND NOT EXISTS (SELECT 1 FROM session_cleanup_completions WHERE namespace = $1 AND session_name = $2)
			AND NOT EXISTS (SELECT 1 FROM session_messages
				WHERE namespace = $1 AND session_name = $2 AND source_type <> $5)
			AND NOT EXISTS (SELECT 1 FROM gateway_events WHERE namespace = $1 AND session_name = $2)
			AND NOT EXISTS (SELECT 1 FROM gateway_deliveries WHERE namespace = $1 AND session_name = $2)`,
		namespace, name, gatewayOwner, before, storagev1.SessionSoulAnchorSource).Scan(&ownerRef, &storedCreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("read the retention state of session %s/%s: %w", namespace, name, err)
	}
	gatewayUID, bindingUID, ok := splitGatewayOwner(ownerRef)
	if !ok {
		return false, nil
	}
	createdAt, err := decodeTime(storedCreatedAt)
	if err != nil {
		return false, err
	}
	operationID, operationDigest := gatewaySessionCleanupOperation(namespace, name, "", gatewayUID, bindingUID)
	intent, err := normalizedCleanupIntent(storagev1.SessionCleanupIntent{
		Namespace: namespace, SessionName: name, OperationID: operationID, OperationDigest: operationDigest, PreparedAt: now,
		Gateway: &storagev1.GatewaySessionCleanupProof{
			GatewayUID: gatewayUID, BindingUID: bindingUID, CreatedAt: createdAt, TerminalCutoff: cutoff,
		},
	})
	if err != nil {
		return false, err
	}
	if _, err := checkCleanupEligibility(ctx, tx, intent, guard, true); err != nil {
		return false, err
	}
	if err := recordCleanupCompletion(ctx, tx, intent, dbNow); err != nil {
		return false, err
	}
	if err := advanceTaskDataCleanup(ctx, tx, namespace); err != nil {
		return false, err
	}
	if err := deleteNativeSession(ctx, tx, namespace, name); err != nil {
		return false, err
	}
	if _, err := tx.Exec(ctx, `DELETE FROM sessions WHERE namespace = $1 AND name = $2`, namespace, name); err != nil {
		return false, fmt.Errorf("delete session %s/%s: %w", namespace, name, err)
	}
	if err := detachSessionExecutionEvents(ctx, tx, namespace, name); err != nil {
		return false, err
	}
	return true, nil
}

func splitGatewayOwner(ownerRef string) (gatewayUID, bindingUID string, ok bool) {
	gatewayUID, bindingUID, _ = strings.Cut(ownerRef, "/")
	return gatewayUID, bindingUID, gatewayUID != "" && bindingUID != "" && !strings.Contains(bindingUID, "/")
}

func scanGatewayTaskCleanupReceipt(row pgx.Row) (storagev1.GatewayTaskCleanupReceipt, error) {
	var receipt storagev1.GatewayTaskCleanupReceipt
	var compactedAt string
	if err := row.Scan(&receipt.Namespace, &receipt.NamespaceUID, &receipt.GatewayName, &receipt.GatewayUID,
		&receipt.BindingName, &receipt.BindingUID, &receipt.EventID, &receipt.TaskName, &receipt.TaskUID,
		&receipt.SessionName, &compactedAt); err != nil {
		return storagev1.GatewayTaskCleanupReceipt{}, err
	}
	var err error
	receipt.CompactedAt, err = decodeTime(compactedAt)
	return receipt, err
}

func readGatewayTaskCleanupReceipt(
	ctx context.Context, tx pgx.Tx, namespace, taskName, taskUID string,
) (*storagev1.GatewayTaskCleanupReceipt, error) {
	receipt, err := scanGatewayTaskCleanupReceipt(tx.QueryRow(ctx, `SELECT `+gatewayTaskCleanupReceiptColumns+`
		FROM gateway_task_cleanup_receipts WHERE namespace = $1 AND task_uid = $2`, namespace, taskUID))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, storagev1.ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("read Gateway Task cleanup receipt: %w", err)
	}
	if err := receipt.Validate(namespace, taskName, taskUID); err != nil {
		return nil, err
	}
	return &receipt, nil
}

func archiveGatewayTaskCleanupReceipt(
	ctx context.Context, tx pgx.Tx, event *storagev1.GatewayEvent, now time.Time,
) error {
	if event.TaskName == "" || event.TaskUID == "" {
		return nil
	}
	receipt := storagev1.GatewayTaskCleanupReceipt{
		Namespace: event.Namespace, NamespaceUID: event.NamespaceUID,
		GatewayName: event.GatewayName, GatewayUID: event.GatewayUID,
		BindingName: event.BindingName, BindingUID: event.BindingUID,
		EventID: event.ID, TaskName: event.TaskName, TaskUID: event.TaskUID,
		SessionName: event.SessionName, CompactedAt: now,
	}
	if err := receipt.Validate(event.Namespace, event.TaskName, event.TaskUID); err != nil {
		return err
	}
	compactedAt, err := encodeTime(receipt.CompactedAt)
	if err != nil {
		return err
	}
	inserted, err := tx.Exec(ctx, `INSERT INTO gateway_task_cleanup_receipts (`+gatewayTaskCleanupReceiptColumns+`)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
		ON CONFLICT (namespace, task_uid) DO NOTHING`,
		receipt.Namespace, receipt.NamespaceUID, receipt.GatewayName, receipt.GatewayUID, receipt.BindingName,
		receipt.BindingUID, receipt.EventID, receipt.TaskName, receipt.TaskUID, receipt.SessionName, compactedAt)
	if err != nil {
		return fmt.Errorf("archive Gateway Task cleanup receipt: %w", err)
	}
	if inserted.RowsAffected() == 1 {
		return nil
	}
	existing, err := readGatewayTaskCleanupReceipt(ctx, tx, receipt.Namespace, receipt.TaskName, receipt.TaskUID)
	if err != nil {
		return err
	}
	identity := *existing
	identity.CompactedAt = receipt.CompactedAt
	if identity != receipt {
		return storagev1.ConflictErrorf("Gateway Task cleanup receipt belongs to another event or owner")
	}
	return nil
}

func validateGatewayTaskCleanupIdentity(namespace, taskName, taskUID string) error {
	return validateControlIdentifiers(namedValue{"Task namespace", namespace}, namedValue{"Task name", taskName},
		namedValue{"Task UID", taskUID})
}

func validateGatewayCleanupPage(what string, limit int, scope, afterNamespace, afterKey namedValue) error {
	if limit < 1 || limit > maxGatewayCleanupPage {
		return storagev1.ValidationErrorf("%s limit must be between 1 and %d", what, maxGatewayCleanupPage)
	}
	if scope.value != "" {
		if err := validateControlIdentifiers(scope); err != nil {
			return err
		}
	}
	if afterNamespace.value == "" && afterKey.value == "" {
		return nil
	}
	return validateControlIdentifiers(afterNamespace, afterKey)
}

func (s *Store) GetGatewayTaskCleanupReceipt(
	ctx context.Context, namespace, taskName, taskUID string,
) (*storagev1.GatewayTaskCleanupReceipt, error) {
	if err := validateGatewayTaskCleanupIdentity(namespace, taskName, taskUID); err != nil {
		return nil, err
	}
	var receipt *storagev1.GatewayTaskCleanupReceipt
	err := s.read(ctx, "GetGatewayTaskCleanupReceipt", func(ctx context.Context, tx pgx.Tx) error {
		var err error
		receipt, err = readGatewayTaskCleanupReceipt(ctx, tx, namespace, taskName, taskUID)
		return err
	})
	if err != nil {
		return nil, err
	}
	return receipt, nil
}

func (s *Store) ListGatewayTaskCleanupReceipts(
	ctx context.Context, filter storagev1.GatewayTaskCleanupReceiptFilter,
) ([]storagev1.GatewayTaskCleanupReceipt, error) {
	if err := validateGatewayCleanupPage("Gateway Task cleanup receipt", filter.Limit,
		namedValue{"Task namespace", filter.Namespace}, namedValue{"cursor namespace", filter.AfterNamespace},
		namedValue{"cursor Task UID", filter.AfterTaskUID}); err != nil {
		return nil, err
	}
	query := `SELECT ` + gatewayTaskCleanupReceiptColumns + ` FROM gateway_task_cleanup_receipts
		WHERE (namespace, task_uid) > ($1, $2)`
	args := []any{filter.AfterNamespace, filter.AfterTaskUID, filter.Limit}
	if filter.Namespace != "" {
		query += ` AND namespace = $4`
		args = append(args, filter.Namespace)
	}
	query += ` ORDER BY namespace, task_uid LIMIT $3`
	var receipts []storagev1.GatewayTaskCleanupReceipt
	err := s.read(ctx, "ListGatewayTaskCleanupReceipts", func(ctx context.Context, tx pgx.Tx) error {
		rows, err := tx.Query(ctx, query, args...)
		if err != nil {
			return fmt.Errorf("list Gateway Task cleanup receipts: %w", err)
		}
		listed, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (storagev1.GatewayTaskCleanupReceipt, error) {
			return scanGatewayTaskCleanupReceipt(row)
		})
		if err != nil {
			return fmt.Errorf("list Gateway Task cleanup receipts: %w", err)
		}
		for i := range listed {
			if err := listed[i].Validate(listed[i].Namespace, listed[i].TaskName, listed[i].TaskUID); err != nil {
				return err
			}
		}
		receipts = listed
		return nil
	})
	if err != nil {
		return nil, err
	}
	return receipts, nil
}

func (s *Store) DeleteGatewayTaskCleanupReceipt(ctx context.Context, namespace, taskName, taskUID string) error {
	_, err := writeOperation(ctx, s, "DeleteGatewayTaskCleanupReceipt", nil,
		func(ctx context.Context, tx pgx.Tx, _ time.Time) (noResult, error) {
			if err := validateGatewayTaskCleanupIdentity(namespace, taskName, taskUID); err != nil {
				return noResult{}, err
			}
			if _, err := tx.Exec(ctx, `DELETE FROM gateway_task_cleanup_receipts
				WHERE namespace = $1 AND task_name = $2 AND task_uid = $3`, namespace, taskName, taskUID); err != nil {
				return noResult{}, fmt.Errorf("delete Gateway Task cleanup receipt: %w", err)
			}
			return noResult{}, nil
		})
	return err
}

func (s *Store) ListGatewaySessionCleanupCandidates(
	ctx context.Context, filter storagev1.GatewaySessionCleanupFilter,
) (storagev1.GatewaySessionCleanupPage, error) {
	if err := validateGatewayCleanupPage("Gateway Session cleanup candidate", filter.Limit,
		namedValue{"Session namespace", filter.Namespace}, namedValue{"cursor namespace", filter.AfterNamespace},
		namedValue{"cursor Session name", filter.AfterSessionName}); err != nil {
		return storagev1.GatewaySessionCleanupPage{}, err
	}
	cutoff := filter.TerminalCutoff.UTC()
	before, err := encodeTime(cutoff)
	if err != nil {
		return storagev1.GatewaySessionCleanupPage{}, err
	}
	query := `SELECT session.namespace, session.name,
			COALESCE(NULLIF(session.control_session_uid, ''), (SELECT min(turn.session_uid) FROM session_turns AS turn
				WHERE turn.namespace = session.namespace AND turn.session_name = session.name), ''),
			session.owner_ref, session.created_at
		FROM sessions AS session
		WHERE (session.namespace, session.name) > ($1, $2) AND session.session_type = $3 AND session.owner_type = $3
			AND session.active_task = '' AND session.active_task_uid = '' AND session.chat_turn_id = ''
			AND session.updated_at < $4
			AND NOT EXISTS (SELECT 1 FROM session_messages AS message WHERE message.namespace = session.namespace
				AND message.session_name = session.name AND message.source_type <> $5)
			AND NOT EXISTS (SELECT 1 FROM gateway_events AS event
				WHERE event.namespace = session.namespace AND event.session_name = session.name)
			AND NOT EXISTS (SELECT 1 FROM gateway_deliveries AS delivery
				WHERE delivery.namespace = session.namespace AND delivery.session_name = session.name)`
	args := []any{filter.AfterNamespace, filter.AfterSessionName, gatewayOwner, before,
		storagev1.SessionSoulAnchorSource, filter.Limit}
	if filter.Namespace != "" {
		query += ` AND session.namespace = $7`
		args = append(args, filter.Namespace)
	}
	query += ` ORDER BY session.namespace, session.name LIMIT $6`
	var page storagev1.GatewaySessionCleanupPage
	err = s.read(ctx, "ListGatewaySessionCleanupCandidates", func(ctx context.Context, tx pgx.Tx) error {
		rows, err := tx.Query(ctx, query, args...)
		if err != nil {
			return fmt.Errorf("list Gateway Session cleanup candidates: %w", err)
		}
		page, err = scanGatewaySessionCleanupPage(rows, cutoff, filter.Limit)
		return err
	})
	if err != nil {
		return storagev1.GatewaySessionCleanupPage{}, err
	}
	return page, nil
}

func scanGatewaySessionCleanupPage(
	rows pgx.Rows, cutoff time.Time, limit int,
) (storagev1.GatewaySessionCleanupPage, error) {
	defer rows.Close()
	var page storagev1.GatewaySessionCleanupPage
	scanned := 0
	for rows.Next() {
		var candidate storagev1.GatewaySessionCleanupCandidate
		var ownerRef, createdAt string
		if err := rows.Scan(&candidate.Namespace, &candidate.SessionName, &candidate.SessionUID, &ownerRef,
			&createdAt); err != nil {
			return page, fmt.Errorf("read a Gateway Session cleanup candidate: %w", err)
		}
		scanned++
		page.NextNamespace, page.NextSessionName = candidate.Namespace, candidate.SessionName
		gatewayUID, bindingUID, ok := splitGatewayOwner(ownerRef)
		if !ok {
			continue
		}
		created, err := decodeTime(createdAt)
		if err != nil {
			return page, err
		}
		candidate.Proof = storagev1.GatewaySessionCleanupProof{
			GatewayUID: gatewayUID, BindingUID: bindingUID, CreatedAt: created, TerminalCutoff: cutoff,
		}
		page.Candidates = append(page.Candidates, candidate)
	}
	if err := rows.Err(); err != nil {
		return page, fmt.Errorf("list Gateway Session cleanup candidates: %w", err)
	}
	page.Complete = scanned < limit
	return page, nil
}
