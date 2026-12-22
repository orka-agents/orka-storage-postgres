package pgstore

import (
	"context"
	"fmt"
	"maps"
	"time"

	"github.com/jackc/pgx/v5"
	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
)

// The limits on the turns one sender has in a linked room, as the SQLite
// engine sets them.
const (
	gatewayRoomSenderPendingLimit = 2
	gatewayRoomSenderWindowLimit  = 12
	gatewayRoomSenderWindow       = 5 * time.Minute
)

// The metadata that marks a reply kept in the transcript but not delivered.
const (
	gatewaySuppressedKey   = "deliverySuppressed"
	gatewaySuppressedValue = "true"
)

// checkGatewayRoomSender refuses with ErrCapacity a turn from a linked room
// whose sender has too many turns pending, or admitted within the window
// before now. An event of no linked room reads nothing. Each count has its
// own condition, so each reads one range of an index.
func checkGatewayRoomSender(ctx context.Context, tx pgx.Tx, event *storagev1.GatewayEvent, now time.Time) error {
	if event.RoomLinkDigest == "" {
		return nil
	}
	since, err := encodeTime(now.Add(-gatewayRoomSenderWindow))
	if err != nil {
		return err
	}
	const sender = `namespace = $1 AND gateway_uid = $2 AND account_id = $3 AND context_id = $4 AND sender_id = $5
		AND transcript_order > 0`
	var pending, admitted int64
	if err := tx.QueryRow(ctx, `SELECT
			(SELECT count(*) FROM gateway_events WHERE `+sender+` AND state = ANY($6)),
			(SELECT count(*) FROM gateway_events WHERE `+sender+` AND created_at > $7)`,
		event.Namespace, event.GatewayUID, event.AccountID, event.ContextID, event.SenderID, gatewayPendingStates,
		since).Scan(&pending, &admitted); err != nil {
		return fmt.Errorf("count the turns of a sender in gateway %s/%s: %w", event.Namespace, event.GatewayName, err)
	}
	if pending >= gatewayRoomSenderPendingLimit || admitted >= gatewayRoomSenderWindowLimit {
		return fmt.Errorf("%w: a sender in a room of gateway %s/%s has reached its limit of turns", storagev1.ErrCapacity,
			event.Namespace, event.GatewayName)
	}
	return nil
}

// validateGatewaySuppression checks a terminal projection against the reply
// policy its event was admitted with. Only a result can be suppressed, and
// only for an event pinned to explicit replies, whose result is never
// delivered: a controller that does not know the policy is refused.
func validateGatewaySuppression(
	event *storagev1.GatewayEvent, projection *storagev1.GatewayTerminalProjection, delivery *storagev1.GatewayDelivery,
) error {
	if !projection.SuppressDelivery {
		return refuseHiddenGatewayDelivery(event, delivery)
	}
	if !event.ExplicitRepliesOnly {
		return storagev1.ValidationErrorf("gateway terminal projection cannot suppress delivery of an event not pinned to explicit replies")
	}
	if delivery.Kind != gatewayDeliveryFinal {
		return storagev1.ValidationErrorf("gateway terminal projection can suppress only a successful result")
	}
	return nil
}

// refuseHiddenGatewayDelivery refuses with ErrConflict the delivery of a
// result that its event keeps out of the room.
func refuseHiddenGatewayDelivery(event *storagev1.GatewayEvent, delivery *storagev1.GatewayDelivery) error {
	if event.ExplicitRepliesOnly && delivery.Kind == gatewayDeliveryFinal {
		return storagev1.ConflictErrorf("gateway event %s/%s is pinned to explicit replies, so its result cannot be delivered",
			event.Namespace, event.ID)
	}
	return nil
}

// replayGatewayTerminal answers a projection of a completed event: with the
// event's delivery, or with none when both the event and the projection
// suppressed it. A projection that differs from the first in that is
// ErrDuplicateMismatch.
func replayGatewayTerminal(
	ctx context.Context, tx pgx.Tx, event *storagev1.GatewayEvent, projection *storagev1.GatewayTerminalProjection,
) (*storagev1.GatewayDelivery, error) {
	suppressed := event.ExplicitRepliesOnly && event.DeliveryID == ""
	if projection.SuppressDelivery != suppressed {
		return nil, storagev1.ErrDuplicateMismatch
	}
	if suppressed {
		return nil, checkSuppressedGatewayMessage(ctx, tx, event, &projection.Message)
	}
	return readGatewayDeliveryForEvent(ctx, tx, event.Namespace, event.ID)
}

// suppressedGatewayMetadata is the metadata of a reply that is not
// delivered: metadata without the names of a delivery, and marked.
func suppressedGatewayMetadata(metadata map[string]string) map[string]string {
	marked := maps.Clone(metadata)
	if marked == nil {
		marked = map[string]string{}
	}
	delete(marked, "deliveryId")
	delete(marked, "providerMessageId")
	marked[gatewaySuppressedKey] = gatewaySuppressedValue
	return marked
}

// checkSuppressedGatewayMessage refuses with ErrDuplicateMismatch a
// suppressed reply unless the event's Session holds the same one.
func checkSuppressedGatewayMessage(
	ctx context.Context, tx pgx.Tx, event *storagev1.GatewayEvent, message *storagev1.SessionMessage,
) error {
	var same bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM session_messages
		WHERE namespace = $1 AND session_name = $2 AND message_id = $3 AND role = $4 AND content = $5
			AND metadata_json::jsonb ->> $6 = $7)`,
		event.Namespace, event.SessionName, message.ID, message.Role, message.Content, gatewaySuppressedKey,
		gatewaySuppressedValue).Scan(&same); err != nil {
		return fmt.Errorf("read the reply of gateway event %q: %w", event.ID, err)
	}
	if !same {
		return storagev1.ErrDuplicateMismatch
	}
	return nil
}
