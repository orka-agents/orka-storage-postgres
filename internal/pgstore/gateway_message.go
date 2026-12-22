package pgstore

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
)

const (
	gatewayMessageProtocolVersion  = "orka.gateway.v1"
	gatewayMessageMaxIdentityBytes = 256
	gatewayMessageMaxTextBytes     = 16 << 10
)

const gatewayMessageCountSQL = `SELECT count(*) FROM gateway_events AS event
	JOIN gateway_deliveries AS delivery ON delivery.namespace = event.namespace AND delivery.event_id = event.id
	WHERE event.namespace = $1 AND event.task_name = $2 AND event.task_uid = $3 AND delivery.kind = $4`

const gatewayMessageBudgetSQL = `SELECT
		(SELECT count(*) FROM gateway_events AS admitted
			JOIN gateway_deliveries AS delivery
				ON delivery.namespace = admitted.namespace AND delivery.event_id = admitted.id
			WHERE admitted.namespace = event.namespace AND admitted.task_name = event.task_name
				AND admitted.task_uid = event.task_uid AND delivery.kind = $6),
		EXISTS (SELECT 1 FROM gateway_deliveries AS delivery
			WHERE delivery.namespace = event.namespace AND delivery.id = $7 AND delivery.event_id = event.id
				AND delivery.kind = $6)
	FROM gateway_events AS event
	WHERE event.namespace = $1 AND event.namespace_uid = $2 AND event.id = $3 AND event.task_name = $4
		AND event.task_uid = $5`

func (s *Store) CreateGatewayDelivery(
	ctx context.Context, delivery *storagev1.GatewayDelivery,
) (*storagev1.GatewayDelivery, bool, error) {
	if delivery == nil {
		return nil, false, storagev1.ValidationErrorf("gateway delivery is required")
	}
	request := *delivery
	type creation = resultPair[resultPair[*storagev1.GatewayDelivery, bool], storagev1.GatewayDelivery]
	result, err := writeOperationLocking(ctx, s, "CreateGatewayDelivery", gatewayWriteLock,
		func(ctx context.Context, tx pgx.Tx, now time.Time) (creation, error) {
			prepared := request
			if err := prepareGatewayDelivery(&prepared, now); err != nil {
				return creation{}, err
			}
			stored, created, err := createRequestedGatewayDelivery(ctx, tx, &prepared)
			if err != nil {
				return creation{}, err
			}
			return creation{
				First:  resultPair[*storagev1.GatewayDelivery, bool]{First: stored, Second: created},
				Second: prepared,
			}, nil
		})
	if err != nil {
		return nil, false, err
	}
	*delivery = result.Second
	return result.First.First, result.First.Second, nil
}

func createRequestedGatewayDelivery(
	ctx context.Context, tx pgx.Tx, delivery *storagev1.GatewayDelivery,
) (*storagev1.GatewayDelivery, bool, error) {
	event, err := readGatewayEvent(ctx, tx, delivery.Namespace, delivery.EventID)
	if errors.Is(err, storagev1.ErrNotFound) {
		return createGatewayDelivery(ctx, tx, &storagev1.GatewayEvent{}, delivery)
	}
	if err != nil {
		return nil, false, err
	}
	if event.ExplicitRepliesOnly && event.State == storagev1.GatewayEventCompleted && event.DeliveryID == "" {
		return nil, false, storagev1.ConflictErrorf("gateway event %s/%s completed without a terminal delivery",
			event.Namespace, event.ID)
	}
	return createGatewayDelivery(ctx, tx, event, delivery)
}

func (s *Store) GetGatewayDelivery(ctx context.Context, namespace, id string) (*storagev1.GatewayDelivery, error) {
	var delivery *storagev1.GatewayDelivery
	err := s.read(ctx, "GetGatewayDelivery", func(ctx context.Context, tx pgx.Tx) error {
		var err error
		delivery, err = readGatewayDeliveryWhere(ctx, tx, `namespace = $1 AND id = $2`, namespace, id)
		return err
	})
	if err != nil {
		return nil, err
	}
	return delivery, nil
}

func (s *Store) ListGatewayDeliveries(
	ctx context.Context, filter storagev1.GatewayDeliveryFilter,
) ([]storagev1.GatewayDelivery, error) {
	q, err := gatewayDeliveryListing(filter)
	if err != nil {
		return nil, err
	}
	var deliveries []storagev1.GatewayDelivery
	err = s.read(ctx, "ListGatewayDeliveries", func(ctx context.Context, tx pgx.Tx) error {
		deliveries = nil
		rows, err := tx.Query(ctx, q.sql.String(), q.args...)
		if err != nil {
			return fmt.Errorf("list gateway deliveries: %w", err)
		}
		defer rows.Close()
		for rows.Next() {
			delivery, err := scanGatewayDelivery(rows)
			if err != nil {
				return fmt.Errorf("list gateway deliveries: %w", err)
			}
			deliveries = append(deliveries, *delivery)
		}
		if err := rows.Err(); err != nil {
			return fmt.Errorf("list gateway deliveries: %w", err)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return deliveries, nil
}

func gatewayDeliveryListing(filter storagev1.GatewayDeliveryFilter) (*gatewayQuery, error) {
	if strings.TrimSpace(filter.Namespace) == "" {
		return nil, storagev1.ValidationErrorf("namespace is required")
	}
	q := &gatewayQuery{}
	q.sql.WriteString(`SELECT ` + gatewayDeliveryColumns + ` FROM gateway_deliveries WHERE true`)
	q.equal("namespace", filter.Namespace)
	q.equal("namespace_uid", filter.NamespaceUID)
	q.equal("gateway_uid", filter.GatewayUID)
	if uids := compactGatewayStrings(filter.GatewayUIDs); len(uids) > 0 {
		q.sql.WriteString(` AND gateway_uid = ANY(` + q.arg(uids) + `)`)
	}
	q.equal("id", filter.ID)
	q.equal("gateway_name", filter.GatewayName)
	q.equal("binding_name", filter.BindingName)
	q.equal("event_id", filter.EventID)
	q.equal("session_name", filter.SessionName)
	q.equal("task_name", filter.TaskName)
	if filter.BeforeCreatedAt != nil && filter.BeforeID != "" {
		before, err := encodeTime(*filter.BeforeCreatedAt)
		if err != nil {
			return nil, err
		}
		q.sql.WriteString(` AND (created_at, id) < (` + q.arg(before) + `, ` + q.arg(filter.BeforeID) + `)`)
	}
	if len(filter.States) > 0 {
		states := make([]string, 0, len(filter.States))
		for _, state := range filter.States {
			if !storagev1.IsValidGatewayDeliveryState(state) {
				return nil, storagev1.ValidationErrorf("unsupported gateway delivery state %q", state)
			}
			states = append(states, string(state))
		}
		q.sql.WriteString(` AND state = ANY(` + q.arg(states) + `)`)
	}
	q.sql.WriteString(` ORDER BY created_at DESC, id DESC LIMIT ` + q.arg(boundedGatewayLimit(filter.Limit)))
	return q, nil
}

func (s *Store) EnqueueGatewayMessage(
	ctx context.Context, request storagev1.GatewayMessageEnqueue,
) (*storagev1.GatewayDelivery, bool, error) {
	result, err := writeOperationLocking(ctx, s, "EnqueueGatewayMessage", gatewayWriteLock,
		func(ctx context.Context, tx pgx.Tx, _ time.Time) (resultPair[*storagev1.GatewayDelivery, bool], error) {
			if err := checkContextFence(ctx, tx, lockGuards); err != nil {
				return resultPair[*storagev1.GatewayDelivery, bool]{}, err
			}
			delivery, created, err := enqueueGatewayMessage(ctx, tx, request)
			return resultPair[*storagev1.GatewayDelivery, bool]{First: delivery, Second: created}, err
		})
	return result.First, result.Second, err
}

func enqueueGatewayMessage(
	ctx context.Context, tx pgx.Tx, request storagev1.GatewayMessageEnqueue,
) (*storagev1.GatewayDelivery, bool, error) {
	if err := validateGatewayMessageEnqueue(request); err != nil {
		return nil, false, err
	}
	event, err := readGatewayEvent(ctx, tx, request.Namespace, request.EventID)
	if err != nil {
		return nil, false, err
	}
	if event.NamespaceUID != request.NamespaceUID || event.TaskName != request.TaskName || event.TaskUID != request.TaskUID {
		return nil, false, storagev1.ConflictErrorf("gateway event %s/%s belongs to another namespace or Task incarnation",
			event.Namespace, event.ID)
	}
	delivery := newGatewayMessageDelivery(event, request)
	if err := validateGatewayMessageDelivery(event, delivery); err != nil {
		return nil, false, err
	}
	existing, err := readGatewayDeliveryWhere(ctx, tx, `namespace = $1 AND id = $2`, delivery.Namespace, delivery.ID)
	if err == nil {
		if existing.Kind != gatewayDeliveryMessage || existing.EventID != event.ID || existing.Text != request.Text {
			return nil, false, storagev1.ErrDuplicateMismatch
		}
		return existing, false, nil
	}
	if !errors.Is(err, storagev1.ErrNotFound) {
		return nil, false, err
	}
	if request.ReplayOnly {
		return nil, false, storagev1.ErrGatewayMessageReplayOnly
	}
	if event.State != storagev1.GatewayEventTaskCreated || event.DeliveryID != "" || !event.ExpiresAt.After(request.Now) {
		return nil, false, storagev1.ConflictErrorf("gateway event %s/%s no longer accepts messages", event.Namespace, event.ID)
	}
	if err := holdGatewayMessageSession(ctx, tx, event); err != nil {
		return nil, false, err
	}
	var accepted int64
	if err := tx.QueryRow(ctx, gatewayMessageCountSQL, event.Namespace, event.TaskName, event.TaskUID,
		gatewayDeliveryMessage).Scan(&accepted); err != nil {
		return nil, false, fmt.Errorf("count the messages of gateway event %s/%s: %w", event.Namespace, event.ID, err)
	}
	if accepted >= int64(request.MaxMessages) {
		return nil, false, fmt.Errorf("%w: the Task of gateway event %s/%s has sent %d messages, its limit",
			storagev1.ErrCapacity, event.Namespace, event.ID, accepted)
	}
	return createGatewayDelivery(ctx, tx, event, delivery)
}

func newGatewayMessageDelivery(
	event *storagev1.GatewayEvent, request storagev1.GatewayMessageEnqueue,
) *storagev1.GatewayDelivery {
	id := gatewayMessageDeliveryID(event.Namespace, event.NamespaceUID, event.ID, event.TaskUID, request.RequestID)
	replyTarget := strings.TrimSpace(event.ReplyTarget)
	if replyTarget == "" {
		replyTarget = event.ContextID
	}
	now := request.Now.UTC()
	return &storagev1.GatewayDelivery{
		ID: id, IdempotencyID: id, Namespace: event.Namespace, NamespaceUID: event.NamespaceUID,
		GatewayUID: event.GatewayUID, GatewayGeneration: event.GatewayGeneration, GatewayName: event.GatewayName,
		BindingName: event.BindingName, EventID: event.ID, TaskName: event.TaskName, SessionName: event.SessionName,
		Kind: gatewayDeliveryMessage, State: storagev1.GatewayDeliveryPending,
		AccountID: event.AccountID, ContextID: event.ContextID, ThreadID: event.ThreadID, ReplyTarget: replyTarget,
		Text: request.Text, MaxAttempts: request.MaxAttempts, NextAttemptAt: now, ExpiresAt: request.ExpiresAt.UTC(),
		TraceParent: event.TraceParent, TraceState: event.TraceState, CreatedAt: now, UpdatedAt: now,
	}
}

func holdGatewayMessageSession(ctx context.Context, tx pgx.Tx, event *storagev1.GatewayEvent) error {
	var activeTask, activeTaskUID string
	err := tx.QueryRow(ctx, `SELECT active_task, active_task_uid FROM sessions
		WHERE namespace = $1 AND name = $2 FOR NO KEY UPDATE`, event.Namespace, event.SessionName).Scan(
		&activeTask, &activeTaskUID)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("lock session %s/%s: %w", event.Namespace, event.SessionName, err)
	}
	if err != nil || activeTask != event.TaskName || activeTaskUID != event.TaskUID {
		return storagev1.ConflictErrorf("session %s/%s is not locked for task %q",
			event.Namespace, event.SessionName, event.TaskName)
	}
	return nil
}

func validateGatewayMessageIdentity(namespace, namespaceUID, eventID, taskName, taskUID, requestID string) error {
	for _, field := range []namedValue{
		{"namespace name", namespace}, {"namespace UID", namespaceUID}, {"event ID", eventID},
		{"task name", taskName}, {"task UID", taskUID}, {"request ID", requestID},
	} {
		if field.value == "" || field.value != strings.TrimSpace(field.value) ||
			len(field.value) > gatewayMessageMaxIdentityBytes || !utf8.ValidString(field.value) ||
			strings.ContainsFunc(field.value, unicode.IsControl) {
			return storagev1.ValidationErrorf("gateway message %s is invalid", field.name)
		}
	}
	return nil
}

func validateGatewayMessageEnqueue(request storagev1.GatewayMessageEnqueue) error {
	if err := validateGatewayMessageIdentity(request.Namespace, request.NamespaceUID, request.EventID, request.TaskName,
		request.TaskUID, request.RequestID); err != nil {
		return err
	}
	if request.MaxMessages <= 0 || request.MaxAttempts <= 0 {
		return storagev1.ValidationErrorf("gateway message limits must be positive")
	}
	if request.Now.IsZero() || !request.ExpiresAt.After(request.Now) {
		return storagev1.ValidationErrorf("gateway message requires a current time and future expiry")
	}
	if strings.TrimSpace(request.Text) == "" {
		return storagev1.ValidationErrorf("gateway message text is required")
	}
	return nil
}

func validateGatewayMessageDelivery(event *storagev1.GatewayEvent, delivery *storagev1.GatewayDelivery) error {
	if event.ProtocolVersion != gatewayMessageProtocolVersion {
		return storagev1.ValidationErrorf("gateway message delivery is invalid: unsupported protocolVersion %q",
			event.ProtocolVersion)
	}
	for _, field := range []namedValue{
		{gatewayAccountIDField, delivery.AccountID}, {gatewayContextIDField, delivery.ContextID},
		{"replyTarget", delivery.ReplyTarget},
	} {
		value := strings.TrimSpace(field.value)
		switch {
		case value == "":
			return storagev1.ValidationErrorf("gateway message delivery is invalid: %s is required", field.name)
		case len(value) > gatewayMessageMaxIdentityBytes:
			return storagev1.ValidationErrorf("gateway message delivery is invalid: %s exceeds %d bytes",
				field.name, gatewayMessageMaxIdentityBytes)
		case !utf8.ValidString(value) || strings.ContainsFunc(value, unicode.IsControl):
			return storagev1.ValidationErrorf("gateway message delivery is invalid: %s contains unsafe characters",
				field.name)
		}
	}
	if len(delivery.Text) > gatewayMessageMaxTextBytes || !utf8.ValidString(delivery.Text) ||
		strings.ContainsFunc(delivery.Text, unsafeGatewayMessageRune) {
		return storagev1.ValidationErrorf("gateway message delivery is invalid: delivery text is invalid")
	}
	return nil
}

func unsafeGatewayMessageRune(r rune) bool {
	return unicode.IsControl(r) && r != '\n' && r != '\r' && r != '\t'
}

func gatewayMessageDeliveryID(namespace, namespaceUID, eventID, taskUID, requestID string) string {
	identity, _ := json.Marshal([]string{namespace, namespaceUID, eventID, taskUID, requestID})
	digest := sha256.Sum256(identity)
	return "gdm-" + hex.EncodeToString(digest[:])
}

func (s *Store) GetGatewayMessageBudget(
	ctx context.Context, query storagev1.GatewayMessageBudgetQuery,
) (*storagev1.GatewayMessageBudget, error) {
	var budget storagev1.GatewayMessageBudget
	err := s.read(ctx, "GetGatewayMessageBudget", func(ctx context.Context, tx pgx.Tx) error {
		if err := checkContextFence(ctx, tx, readGuards); err != nil {
			return err
		}
		if err := validateGatewayMessageIdentity(query.Namespace, query.NamespaceUID, query.EventID, query.TaskName,
			query.TaskUID, query.RequestID); err != nil {
			return err
		}
		id := gatewayMessageDeliveryID(query.Namespace, query.NamespaceUID, query.EventID, query.TaskUID, query.RequestID)
		err := tx.QueryRow(ctx, gatewayMessageBudgetSQL, query.Namespace, query.NamespaceUID, query.EventID, query.TaskName,
			query.TaskUID, gatewayDeliveryMessage, id).Scan(&budget.Accepted, &budget.RequestExists)
		if errors.Is(err, pgx.ErrNoRows) {
			return storagev1.ErrNotFound
		}
		if err != nil {
			return fmt.Errorf("read the message budget of gateway event %s/%s: %w", query.Namespace, query.EventID, err)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return &budget, nil
}
