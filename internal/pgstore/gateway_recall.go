package pgstore

import (
	"context"
	"fmt"
	"slices"

	"github.com/jackc/pgx/v5"
	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
)

const (
	gatewayEventSourceType         = "gateway-event"
	gatewayPostedMessageSourceType = "gateway-delivery"
)

const gatewayPostedMessagesSQL = `SELECT delivery.id, delivery.event_id, delivery.text, delivery.delivered_at
	FROM gateway_events AS cutoff
	JOIN gateway_events AS event ON event.namespace = cutoff.namespace AND event.session_name = cutoff.session_name
		AND event.room_link_digest = cutoff.room_link_digest
	JOIN gateway_deliveries AS delivery ON delivery.namespace = event.namespace AND delivery.event_id = event.id
	WHERE cutoff.namespace = $1 AND cutoff.session_name = $2 AND cutoff.id = $3 AND cutoff.transcript_order = $4
		AND cutoff.explicit_replies_only AND cutoff.room_link_digest <> ''
		AND event.transcript_order BETWEEN $5 AND $6 AND event.explicit_replies_only
		AND delivery.session_name = event.session_name AND delivery.kind = $7 AND delivery.state = $8
		AND delivery.delivered_at IS NOT NULL
	ORDER BY event.transcript_order DESC, delivery.created_at DESC, delivery.id DESC LIMIT $9::bigint`

func loadConversation(
	ctx context.Context, tx pgx.Tx, namespace, name string, throughOrder int64, maxMessages int,
) ([]storagev1.SessionMessage, error) {
	messages, err := loadTranscript(ctx, tx, namespace, name, throughOrder, maxMessages)
	if err != nil {
		return nil, err
	}
	if throughOrder <= 0 || len(messages) == 0 {
		return messages, nil
	}
	cutoff := &messages[len(messages)-1]
	if cutoff.Order != throughOrder || !isGatewayUserMessage(cutoff) {
		return messages, nil
	}
	var firstOrder, lastOrder int64
	for i := range messages {
		if !gatewayQuestionBefore(&messages[i], throughOrder) {
			continue
		}
		if firstOrder == 0 {
			firstOrder = messages[i].Order
		}
		lastOrder = messages[i].Order
	}
	if firstOrder == 0 {
		return messages, nil
	}
	posted, err := loadGatewayPostedMessages(ctx, tx, namespace, name, cutoff, firstOrder, lastOrder, maxMessages)
	if err != nil {
		return nil, err
	}
	if len(posted) == 0 {
		return messages, nil
	}
	conversation := make([]storagev1.SessionMessage, 0, len(messages)+len(posted))
	for i := range messages {
		conversation = append(conversation, messages[i])
		if !gatewayQuestionBefore(&messages[i], throughOrder) {
			continue
		}
		for _, post := range posted[messages[i].SourceRef] {
			post.Order = messages[i].Order + 1
			conversation = append(conversation, post)
		}
	}
	if maxMessages > 0 && len(conversation) > maxMessages {
		conversation = conversation[len(conversation)-maxMessages:]
	}
	return conversation, nil
}

func isGatewayUserMessage(message *storagev1.SessionMessage) bool {
	return message.Role == "user" && message.SourceType == gatewayEventSourceType && message.Order > 0 &&
		message.ID == storagev1.GatewayUserMessageID(message.SourceRef)
}

func gatewayQuestionBefore(message *storagev1.SessionMessage, throughOrder int64) bool {
	return isGatewayUserMessage(message) && message.Order < throughOrder
}

func loadGatewayPostedMessages(
	ctx context.Context, tx pgx.Tx, namespace, name string, cutoff *storagev1.SessionMessage,
	firstOrder, lastOrder int64, maxMessages int,
) (map[string][]storagev1.SessionMessage, error) {
	var limit *int64
	if maxMessages > 0 {
		bound := int64(maxMessages)
		limit = &bound
	}
	rows, err := tx.Query(ctx, gatewayPostedMessagesSQL, namespace, name, cutoff.SourceRef, cutoff.Order,
		firstOrder, lastOrder, gatewayDeliveryMessage, string(storagev1.GatewayDeliveryDelivered), limit)
	if err != nil {
		return nil, fmt.Errorf("read the posted messages of session %s/%s: %w", namespace, name, err)
	}
	defer rows.Close()
	posted := map[string][]storagev1.SessionMessage{}
	for rows.Next() {
		post := storagev1.SessionMessage{Role: "assistant", SourceType: gatewayPostedMessageSourceType}
		var eventID, deliveredAt string
		if err := rows.Scan(&post.SourceRef, &eventID, &post.Content, &deliveredAt); err != nil {
			return nil, fmt.Errorf("read a posted message of session %s/%s: %w", namespace, name, err)
		}
		if post.Timestamp, err = decodeTime(deliveredAt); err != nil {
			return nil, err
		}
		post.ID = "gateway:" + eventID + ":message:" + post.SourceRef
		posted[eventID] = append(posted[eventID], post)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read the posted messages of session %s/%s: %w", namespace, name, err)
	}
	for _, posts := range posted {
		slices.Reverse(posts)
	}
	return posted, nil
}
