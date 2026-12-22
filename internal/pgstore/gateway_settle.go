package pgstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
)

const (
	settlePendingSQL      = `'` + string(storagev1.GatewayDeliveryPending) + `'`
	settleRetrySQL        = `'` + string(storagev1.GatewayDeliveryRetryScheduled) + `'`
	settleSendingSQL      = `'` + string(storagev1.GatewayDeliverySending) + `'`
	settleDeliveredSQL    = `'` + string(storagev1.GatewayDeliveryDelivered) + `'`
	settleFailedSQL       = `'` + string(storagev1.GatewayDeliveryFailed) + `'`
	settleDeadLetteredSQL = `'` + string(storagev1.GatewayDeliveryDeadLettered) + `'`
	settleExpiredSQL      = `'` + string(storagev1.GatewayDeliveryExpired) + `'`
	settleFinalKindSQL    = `'` + gatewayDeliveryFinal + `'`
	settleErrorKindSQL    = `'` + gatewayDeliveryError + `'`
	settleMessageKindSQL  = `'` + gatewayDeliveryMessage + `'`

	settleUnsettledStatesSQL = settlePendingSQL + `, ` + settleRetrySQL + `, ` + settleSendingSQL

	settleClaimableSQL = `($1 = '' OR delivery.namespace = $1)
		AND delivery.state IN (` + settleUnsettledStatesSQL + `)
		AND (delivery.state <> ` + settleSendingSQL + ` OR delivery.claim_until IS NULL OR delivery.claim_until <= $2)`

	settleLaterStartedSQL = `(later.attempt_count > 0 OR later.manual_retry_count > 0
		OR (later.kind IN (` + settleFinalKindSQL + `, ` + settleErrorKindSQL + `)
			AND later.state IN (` + settleDeliveredSQL + `, ` + settleFailedSQL + `, ` + settleDeadLetteredSQL + `, ` +
		settleExpiredSQL + `)))`

	settleExhaustedDeliveriesSQL = `UPDATE gateway_deliveries AS delivery SET state = ` + settleDeadLetteredSQL + `,
			last_error = 'delivery attempts exhausted', claim_owner = '', claim_until = NULL, updated_at = $2
		WHERE ` + settleClaimableSQL + ` AND delivery.attempt_count >= delivery.max_attempts`

	settleExpiredMessagesSQL = `UPDATE gateway_deliveries AS delivery SET state = ` + settleExpiredSQL + `,
			last_error = 'delivery expired', claim_owner = '', claim_until = NULL, updated_at = $2
		WHERE ` + settleClaimableSQL + ` AND delivery.kind = ` + settleMessageKindSQL + ` AND delivery.expires_at <= $2`

	claimGatewayDeliverySQL = `WITH candidate AS (
			SELECT delivery.namespace AS candidate_namespace, delivery.id AS candidate_id
			FROM gateway_deliveries AS delivery
			LEFT JOIN gateway_events AS delivery_event
				ON delivery_event.namespace = delivery.namespace AND delivery_event.id = delivery.event_id
			WHERE ` + settleClaimableSQL + ` AND delivery.expires_at > $2 AND delivery.next_attempt_at <= $2
				AND delivery.attempt_count < delivery.max_attempts
				AND (delivery.session_name = '' OR NOT EXISTS (
					SELECT 1 FROM gateway_deliveries AS earlier
					LEFT JOIN gateway_events AS earlier_event
						ON earlier_event.namespace = earlier.namespace AND earlier_event.id = earlier.event_id
					WHERE earlier.namespace = delivery.namespace AND earlier.session_name = delivery.session_name
						AND earlier.state IN (` + settleUnsettledStatesSQL + `)
						AND CASE
							WHEN COALESCE(earlier_event.transcript_order, 0) > 0
								AND COALESCE(delivery_event.transcript_order, 0) > 0
								AND earlier_event.transcript_order <> delivery_event.transcript_order
							THEN earlier_event.transcript_order < delivery_event.transcript_order
							ELSE (earlier.created_at, earlier.id) < (delivery.created_at, delivery.id)
						END))
				AND (delivery.session_name = '' OR NOT EXISTS (
					SELECT 1 FROM gateway_events AS missing
					WHERE missing.namespace = delivery.namespace AND missing.session_name = delivery.session_name
						AND missing.state = '` + string(storagev1.GatewayEventExpired) + `' AND missing.delivery_id = ''
						AND missing.transcript_order > 0
						AND (COALESCE(delivery_event.transcript_order, 0) <= 0
							OR missing.transcript_order < delivery_event.transcript_order)))
			ORDER BY delivery.created_at, delivery.id LIMIT 1)
		UPDATE gateway_deliveries SET state = ` + settleSendingSQL + `, claim_owner = $3, claim_until = $4,
			attempt_count = attempt_count + 1, updated_at = $2
		FROM candidate WHERE namespace = candidate.candidate_namespace AND id = candidate.candidate_id
		RETURNING ` + gatewayDeliveryColumns

	retryGatewayDeliverySQL = `UPDATE gateway_deliveries AS delivery SET state = ` + settlePendingSQL + `,
			attempt_count = 0, manual_retry_count = manual_retry_count + 1, next_attempt_at = $3, expires_at = $4,
			last_error = '', claim_owner = '', claim_until = NULL, updated_at = $3
		WHERE delivery.namespace = $1 AND delivery.id = $2
			AND delivery.state IN (` + settleDeadLetteredSQL + `, ` + settleFailedSQL + `)
			AND (delivery.kind <> ` + settleMessageKindSQL + ` OR (
				NOT EXISTS (
					SELECT 1 FROM gateway_deliveries AS later
					WHERE later.namespace = delivery.namespace AND later.event_id = delivery.event_id
						AND (later.created_at, later.id) > (delivery.created_at, delivery.id)
						AND ` + settleLaterStartedSQL + `)
				AND NOT EXISTS (
					SELECT 1 FROM gateway_events AS suppressed
					JOIN gateway_events AS successor ON successor.namespace = suppressed.namespace
						AND successor.session_name = suppressed.session_name
						AND successor.transcript_order > suppressed.transcript_order
					JOIN gateway_deliveries AS later
						ON later.namespace = successor.namespace AND later.event_id = successor.id
					WHERE suppressed.namespace = delivery.namespace AND suppressed.id = delivery.event_id
						AND suppressed.explicit_replies_only
						AND suppressed.state = '` + string(storagev1.GatewayEventCompleted) + `'
						AND suppressed.delivery_id = '' AND suppressed.session_name <> ''
						AND ` + settleLaterStartedSQL + `)))
		RETURNING ` + gatewayDeliveryColumns
)

func (s *Store) ClaimNextGatewayDelivery(
	ctx context.Context, namespace, owner string, now time.Time, lease time.Duration,
) (*storagev1.GatewayDelivery, error) {
	return writeOperation(ctx, s, "ClaimNextGatewayDelivery", nil,
		func(ctx context.Context, tx pgx.Tx, dbNow time.Time) (*storagev1.GatewayDelivery, error) {
			if err := requireClaim(owner, lease); err != nil {
				return nil, err
			}
			claimedAt := controlTime(now, dbNow)
			at, err := encodeTime(claimedAt)
			if err != nil {
				return nil, err
			}
			until, err := encodeTime(claimedAt.Add(lease))
			if err != nil {
				return nil, err
			}
			return claimNextGatewayDelivery(ctx, tx, namespace, owner, at, until)
		})
}

func claimNextGatewayDelivery(
	ctx context.Context, tx pgx.Tx, namespace, owner, at, until string,
) (*storagev1.GatewayDelivery, error) {
	batch := &pgx.Batch{}
	batch.Queue(settleExhaustedDeliveriesSQL, namespace, at)
	batch.Queue(settleExpiredMessagesSQL, namespace, at)
	batch.Queue(claimGatewayDeliverySQL, namespace, at, owner, until)
	results := tx.SendBatch(ctx, batch)
	for range 2 {
		if _, err := results.Exec(); err != nil {
			_ = results.Close()
			return nil, fmt.Errorf("settle abandoned gateway deliveries: %w", err)
		}
	}
	delivery, err := scanGatewayDelivery(results.QueryRow())
	closeErr := results.Close()
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return nil, fmt.Errorf("claim a gateway delivery: %w", err)
	}
	if closeErr != nil {
		return nil, fmt.Errorf("claim a gateway delivery: %w", closeErr)
	}
	if err != nil {
		return nil, storagev1.ErrNotFound
	}
	return delivery, nil
}

func (s *Store) MarkGatewayDeliveryDelivered(
	ctx context.Context, namespace, id, owner, providerMessageID string, now time.Time,
) error {
	_, err := writeOperationLocking(ctx, s, "MarkGatewayDeliveryDelivered", gatewayWriteLock,
		func(ctx context.Context, tx pgx.Tx, dbNow time.Time) (noResult, error) {
			return noResult{}, markGatewayDeliveryDelivered(ctx, tx, namespace, id, owner, providerMessageID,
				controlTime(now, dbNow))
		})
	return err
}

func markGatewayDeliveryDelivered(
	ctx context.Context, tx pgx.Tx, namespace, id, owner, providerMessageID string, deliveredAt time.Time,
) error {
	at, err := encodeTime(deliveredAt)
	if err != nil {
		return err
	}
	delivery, err := readGatewayDeliveryWhere(ctx, tx, `namespace = $1 AND id = $2 FOR NO KEY UPDATE`, namespace, id)
	if err != nil {
		return err
	}
	if delivery.State == storagev1.GatewayDeliveryDelivered {
		if delivery.ProviderMessageID != providerMessageID {
			return storagev1.ConflictErrorf("gateway delivery %s/%s was delivered as another provider message", namespace, id)
		}
		return nil
	}
	if delivery.State != storagev1.GatewayDeliverySending || delivery.ClaimOwner != owner {
		return storagev1.ConflictErrorf("gateway delivery %s/%s is not leased to the caller", namespace, id)
	}
	marked, err := tx.Exec(ctx, `UPDATE gateway_deliveries SET state = $5, provider_message_id = $4, last_error = '',
			claim_owner = '', claim_until = NULL, delivered_at = $6, updated_at = $6
		WHERE namespace = $1 AND id = $2 AND state = $7 AND claim_owner = $3`,
		namespace, id, owner, providerMessageID, string(storagev1.GatewayDeliveryDelivered), at,
		string(storagev1.GatewayDeliverySending))
	if err != nil {
		return fmt.Errorf("mark gateway delivery %s/%s delivered: %w", namespace, id, err)
	}
	if marked.RowsAffected() == 0 {
		return storagev1.ConflictErrorf("gateway delivery %s/%s is not leased to the caller", namespace, id)
	}
	if delivery.Kind == gatewayDeliveryMessage {
		return nil
	}
	return projectGatewayDeliveryReceipt(ctx, tx, delivery, providerMessageID, deliveredAt)
}

func projectGatewayDeliveryReceipt(
	ctx context.Context, tx pgx.Tx, delivery *storagev1.GatewayDelivery, providerMessageID string, deliveredAt time.Time,
) error {
	at, err := encodeTime(deliveredAt)
	if err != nil {
		return err
	}
	var agentName string
	err = tx.QueryRow(ctx, `UPDATE gateway_events SET delivery_id = $3, provider_message_id = $4, updated_at = $5
		WHERE namespace = $1 AND id = $2 RETURNING agent_name`,
		delivery.Namespace, delivery.EventID, delivery.ID, providerMessageID, at).Scan(&agentName)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("record the delivery of gateway event %s/%s: %w", delivery.Namespace, delivery.EventID, err)
	}
	if delivery.SessionName != "" {
		if err := annotateGatewayReply(ctx, tx, delivery, providerMessageID); err != nil {
			return err
		}
	}
	if strings.TrimSpace(delivery.TaskName) == "" {
		return nil
	}
	content, err := json.Marshal(map[string]string{
		"gatewayEventId": delivery.EventID, "deliveryId": delivery.ID, "providerMessageId": providerMessageID,
	})
	if err != nil {
		return fmt.Errorf("encode the completion of gateway delivery %s/%s: %w", delivery.Namespace, delivery.ID, err)
	}
	_, err = appendExecutionEvent(ctx, tx, deliveredAt, &storagev1.ExecutionEvent{
		Namespace: delivery.Namespace, StreamType: storagev1.ExecutionEventStreamTypeTask, StreamID: delivery.TaskName,
		Type: storagev1.ExecutionEventTypeGatewayDeliveryCompleted, Severity: storagev1.ExecutionEventSeverityInfo,
		TaskName: delivery.TaskName, SessionName: delivery.SessionName, AgentName: agentName,
		Summary: "Gateway delivery completed", Content: content, CreatedAt: deliveredAt,
	}, "", nil)
	return err
}

func annotateGatewayReply(
	ctx context.Context, tx pgx.Tx, delivery *storagev1.GatewayDelivery, providerMessageID string,
) error {
	messageID := storagev1.GatewayErrorMessageID(delivery.EventID)
	if delivery.Kind == gatewayDeliveryFinal {
		messageID = storagev1.GatewayAssistantMessageID(delivery.EventID)
	}
	var encoded string
	err := tx.QueryRow(ctx, `SELECT metadata_json FROM session_messages
		WHERE namespace = $1 AND session_name = $2 AND message_id = $3 FOR NO KEY UPDATE`,
		delivery.Namespace, delivery.SessionName, messageID).Scan(&encoded)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("read the reply of gateway delivery %s/%s: %w", delivery.Namespace, delivery.ID, err)
	}
	metadata, err := decodeGatewayMetadata(encoded)
	if err != nil {
		return err
	}
	if metadata == nil {
		metadata = make(map[string]string, 2)
	}
	metadata["deliveryId"] = delivery.ID
	if providerMessageID != "" {
		metadata["providerMessageId"] = providerMessageID
	}
	if encoded, err = encodeGatewayMetadata(metadata); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `UPDATE session_messages SET metadata_json = $4
		WHERE namespace = $1 AND session_name = $2 AND message_id = $3`,
		delivery.Namespace, delivery.SessionName, messageID, encoded); err != nil {
		return fmt.Errorf("annotate the reply of gateway delivery %s/%s: %w", delivery.Namespace, delivery.ID, err)
	}
	return nil
}

func (s *Store) ScheduleGatewayDeliveryRetry(
	ctx context.Context, namespace, id, owner, reason string, nextAttemptAt time.Time,
) error {
	_, err := writeOperation(ctx, s, "ScheduleGatewayDeliveryRetry", nil,
		func(ctx context.Context, tx pgx.Tx, now time.Time) (noResult, error) {
			at, err := encodeTime(now)
			if err != nil {
				return noResult{}, err
			}
			next, err := encodeTime(controlTime(nextAttemptAt, now))
			if err != nil {
				return noResult{}, err
			}
			scheduled, err := tx.Exec(ctx, `UPDATE gateway_deliveries SET state = $7, last_error = $4, next_attempt_at = $5,
					claim_owner = '', claim_until = NULL, updated_at = $6
				WHERE namespace = $1 AND id = $2 AND state = $8 AND claim_owner = $3`,
				namespace, id, owner, reason, next, at, string(storagev1.GatewayDeliveryRetryScheduled),
				string(storagev1.GatewayDeliverySending))
			if err != nil {
				return noResult{}, fmt.Errorf("schedule a retry of gateway delivery %s/%s: %w", namespace, id, err)
			}
			if scheduled.RowsAffected() == 0 {
				return noResult{}, storagev1.ConflictErrorf("gateway delivery %s/%s is not leased to the caller", namespace, id)
			}
			return noResult{}, nil
		})
	return err
}

func (s *Store) MarkGatewayDeliveryTerminal(
	ctx context.Context, namespace, id, owner string, state storagev1.GatewayDeliveryState, reason string, now time.Time,
) error {
	_, err := writeOperation(ctx, s, "MarkGatewayDeliveryTerminal", nil,
		func(ctx context.Context, tx pgx.Tx, dbNow time.Time) (noResult, error) {
			if state != storagev1.GatewayDeliveryFailed && state != storagev1.GatewayDeliveryDeadLettered &&
				state != storagev1.GatewayDeliveryExpired {
				return noResult{}, storagev1.ValidationErrorf("unsupported terminal delivery state %q", state)
			}
			at, err := encodeTime(controlTime(now, dbNow))
			if err != nil {
				return noResult{}, err
			}
			marked, err := tx.Exec(ctx, `UPDATE gateway_deliveries SET state = $4, last_error = $5, claim_owner = '',
					claim_until = NULL, updated_at = $6
				WHERE namespace = $1 AND id = $2 AND state = $7 AND claim_owner = $3`,
				namespace, id, owner, string(state), reason, at, string(storagev1.GatewayDeliverySending))
			if err != nil {
				return noResult{}, fmt.Errorf("mark gateway delivery %s/%s terminal: %w", namespace, id, err)
			}
			if marked.RowsAffected() == 0 {
				return noResult{}, storagev1.ErrNotFound
			}
			return noResult{}, nil
		})
	return err
}

func (s *Store) RetryGatewayDelivery(
	ctx context.Context, namespace, id string, now, expiresAt time.Time,
) (*storagev1.GatewayDelivery, error) {
	return writeOperation(ctx, s, "RetryGatewayDelivery", nil,
		func(ctx context.Context, tx pgx.Tx, dbNow time.Time) (*storagev1.GatewayDelivery, error) {
			at, err := encodeTime(controlTime(now, dbNow))
			if err != nil {
				return nil, err
			}
			expires, err := encodeTime(expiresAt)
			if err != nil {
				return nil, err
			}
			delivery, err := scanGatewayDelivery(tx.QueryRow(ctx, retryGatewayDeliverySQL, namespace, id, at, expires))
			if err == nil {
				return delivery, nil
			}
			if !errors.Is(err, pgx.ErrNoRows) {
				return nil, fmt.Errorf("retry gateway delivery %s/%s: %w", namespace, id, err)
			}
			if _, err := readGatewayDeliveryWhere(ctx, tx, `namespace = $1 AND id = $2`, namespace, id); err != nil {
				return nil, err
			}
			return nil, storagev1.ConflictErrorf("gateway delivery %s/%s cannot be retried", namespace, id)
		})
}
