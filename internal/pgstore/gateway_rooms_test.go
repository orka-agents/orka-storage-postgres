package pgstore_test

import (
	"fmt"
	"testing"
	"time"

	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
	"github.com/stretchr/testify/require"
)

// roomEvent is a gatewayEvent of a linked room, each in a Session of its own.
func roomEvent(suffix string, at time.Time) storagev1.GatewayEvent {
	event := gatewayEvent(suffix, "gw-"+suffix, at)
	event.ExplicitRepliesOnly, event.RoomLinkDigest = true, "room-link"
	return event
}

// A sender in a linked room has two turns pending at most. Another sender,
// another room and an event of no linked room are not held to them, and a
// repeated event is answered rather than counted.
func TestALinkedRoomLimitsASendersPendingTurns(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	first := accept(t, store, epoch, roomEvent("first", requestTime))
	accept(t, store, epoch, roomEvent("second", requestTime))
	_, _, err := admitGateway(t, store, epoch, acceptance(roomEvent("third", requestTime)))
	require.ErrorIs(t, err, storagev1.ErrCapacity)

	again, created, err := admitGateway(t, store, epoch, acceptance(roomEvent("first", requestTime)))
	require.NoError(t, err)
	require.False(t, created)
	require.Equal(t, first.ID, again.ID)

	sender := roomEvent("sender", requestTime)
	sender.SenderID = "another-sender"
	accept(t, store, epoch, sender)
	room := roomEvent("room", requestTime)
	room.ContextID, room.ReplyTarget = "another-room", "another-room"
	accept(t, store, epoch, room)

	linkGatewayTask(t, store, epoch, first, "uid-1")
	projection := terminalProjection(first, "gdl-first", requestTime)
	projection.SuppressDelivery = true
	_, _, err = project(t, store, epoch, projection)
	require.NoError(t, err)
	accept(t, store, epoch, roomEvent("third", requestTime))
	accept(t, store, epoch, gatewayEvent("unlinked", "gw-unlinked", requestTime))
}

// A sender in a linked room is admitted twelve turns in five minutes at
// most, counting those that have completed.
func TestALinkedRoomLimitsASendersTurnsOverTime(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	for i := range 12 {
		event := accept(t, store, epoch, roomEvent(fmt.Sprintf("turn-%d", i), requestTime))
		execSQL(t, store, `UPDATE gateway_events SET state = 'Completed' WHERE namespace = $1 AND id = $2`, namespace, event.ID)
	}
	_, _, err := admitGateway(t, store, epoch, acceptance(roomEvent("within", requestTime.Add(5*time.Minute-time.Second))))
	require.ErrorIs(t, err, storagev1.ErrCapacity)
	accept(t, store, epoch, roomEvent("after", requestTime.Add(5*time.Minute)))
}

// Turns a sender starts together cannot all take the last place.
func TestConcurrentTurnsOfASenderKeepTheRoomsLimit(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	accept(t, store, epoch, roomEvent("held", requestTime))
	const turns = 6
	results := make([]<-chan error, turns)
	for i := range turns {
		ctx := writeContext(t, store, epoch, "AdmitGatewayEvent")
		admission := acceptance(roomEvent(fmt.Sprintf("racing-%d", i), requestTime))
		results[i] = inBackground(func() error {
			_, _, err := store.AdmitGatewayEvent(ctx, admission)
			return err
		})
	}
	admitted := 0
	for _, result := range results {
		if err := <-result; err == nil {
			admitted++
		} else {
			require.ErrorIs(t, err, storagev1.ErrCapacity)
		}
	}
	require.Equal(t, 1, admitted)
}

// The result of an event pinned to explicit replies completes the event in
// its transcript, marked, and never as a delivery; a replay must agree.
func TestASuppressedReplyStaysInTheTranscript(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	event := accept(t, store, epoch, roomEvent("pinned", requestTime))
	linkGatewayTask(t, store, epoch, event, "uid-1")

	visible := terminalProjection(event, "gdl-pinned", requestTime)
	_, _, err := project(t, store, epoch, visible)
	require.ErrorIs(t, err, storagev1.ErrConflict, "a controller that does not know the policy")
	require.Equal(t, storagev1.GatewayEventTaskCreated, storedGatewayEvent(t, store, event.ID).State)

	suppressed := terminalProjection(event, "gdl-pinned", requestTime)
	suppressed.SuppressDelivery = true
	suppressed.Message.Metadata = map[string]string{"deliveryId": "gdl-pinned", "model": "kept"}
	for range 2 {
		delivery, created, err := project(t, store, epoch, suppressed)
		require.NoError(t, err)
		require.Nil(t, delivery)
		require.False(t, created)
	}
	completed := storedGatewayEvent(t, store, event.ID)
	require.Equal(t, storagev1.GatewayEventCompleted, completed.State)
	require.Empty(t, completed.DeliveryID)
	session, err := store.GetSession(t.Context(), namespace, event.SessionName)
	require.NoError(t, err)
	require.Empty(t, session.ActiveTask)
	require.Len(t, session.Messages, 2)
	require.Equal(t, map[string]string{"deliverySuppressed": "true", "model": "kept"}, session.Messages[1].Metadata)
	var deliveries int
	require.NoError(t, datasetConn(t, store).QueryRow(t.Context(), `SELECT count(*) FROM gateway_deliveries`).Scan(&deliveries))
	require.Zero(t, deliveries)

	_, _, err = project(t, store, epoch, visible)
	require.ErrorIs(t, err, storagev1.ErrConflict, "a replay that would deliver")
	suppressed.Message.Content, suppressed.Delivery.Text = "another reply", "another reply"
	_, _, err = project(t, store, epoch, suppressed)
	require.ErrorIs(t, err, storagev1.ErrDuplicateMismatch, "a replay of another reply")
}

// Only the result of a pinned event can be suppressed; its error is
// delivered.
func TestOnlyAPinnedResultIsSuppressed(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	ordinary := accept(t, store, epoch, gatewayEvent("ordinary", "gw-ordinary", requestTime))
	linkGatewayTask(t, store, epoch, ordinary, "uid-1")
	projection := terminalProjection(ordinary, "gdl-ordinary", requestTime)
	projection.SuppressDelivery = true
	_, _, err := project(t, store, epoch, projection)
	require.ErrorIs(t, err, storagev1.ErrValidation)

	pinned := accept(t, store, epoch, roomEvent("pinned", requestTime))
	linkGatewayTask(t, store, epoch, pinned, "uid-2")
	failure := terminalProjection(pinned, "gdl-error", requestTime)
	failure.Message.ID, failure.Delivery.Kind = storagev1.GatewayErrorMessageID(pinned.ID), "error"
	failure.SuppressDelivery = true
	_, _, err = project(t, store, epoch, failure)
	require.ErrorIs(t, err, storagev1.ErrValidation)
	failure.SuppressDelivery = false
	delivery, created, err := project(t, store, epoch, failure)
	require.NoError(t, err)
	require.True(t, created)
	require.Equal(t, "gdl-error", delivery.ID)
}
