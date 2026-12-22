package pgstore_test

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
	"github.com/stretchr/testify/require"

	"github.com/orka-agents/orka-storage-postgres/internal/pgstore"
)

const (
	recallSession    = "gw-recall"
	recallTimeLayout = "2006-01-02T15:04:05.000000000Z"
)

type recallPost struct {
	id, text, eventID, session, kind string
	state                            storagev1.GatewayDeliveryState
	createdAt                        time.Time
	deliveredAt                      *time.Time
}

func confirmedPost(event *storagev1.GatewayEvent, id, text string) recallPost {
	deliveredAt := requestTime.Add(time.Minute)
	return recallPost{
		id: id, text: text, eventID: event.ID, session: event.SessionName, kind: "message",
		state: storagev1.GatewayDeliveryDelivered, createdAt: requestTime, deliveredAt: &deliveredAt,
	}
}

func storeRecallPosts(t *testing.T, store *pgstore.Store, posts ...recallPost) {
	t.Helper()
	conn := datasetConn(t, store)
	for _, post := range posts {
		var deliveredAt *string
		if post.deliveredAt != nil {
			encoded := post.deliveredAt.Format(recallTimeLayout)
			deliveredAt = &encoded
		}
		_, err := conn.Exec(t.Context(), `INSERT INTO gateway_deliveries (namespace, id, idempotency_id, gateway_uid,
				gateway_name, event_id, session_name, kind, state, account_id, context_id, reply_target, text,
				next_attempt_at, expires_at, created_at, updated_at, delivered_at)
			VALUES ($1, $2, $2, $3, 'chat', $4, $5, $6, $7, 'acct', 'context', 'context', $8, $9, $9, $9, $9, $10)`,
			namespace, post.id, gatewayUID, post.eventID, post.session, post.kind, string(post.state), post.text,
			post.createdAt.Format(recallTimeLayout), deliveredAt)
		require.NoError(t, err)
	}
}

func recallEvent(suffix string) storagev1.GatewayEvent {
	event := roomEvent(suffix, requestTime)
	event.SessionName, event.SenderID = recallSession, "sender-"+suffix
	return event
}

func completeRecallTurn(
	t *testing.T, store *pgstore.Store, epoch storagev1.ControllerEpochFence, event *storagev1.GatewayEvent,
) {
	t.Helper()
	linkGatewayTask(t, store, epoch, event, "uid-"+event.ID)
	projection := terminalProjection(event, "gdl-"+event.ID, requestTime)
	projection.SuppressDelivery = true
	_, _, err := project(t, store, epoch, projection)
	require.NoError(t, err)
}

func recallThrough(
	t *testing.T, store *pgstore.Store, event *storagev1.GatewayEvent, maxMessages int,
) []storagev1.SessionMessage {
	t.Helper()
	messages, err := store.LoadTranscriptThrough(t.Context(), namespace, event.SessionName,
		storagev1.GatewayUserMessageID(event.ID), maxMessages)
	require.NoError(t, err)
	return messages
}

func recalledContents(messages []storagev1.SessionMessage) []string {
	contents := make([]string, 0, len(messages))
	for _, message := range messages {
		contents = append(contents, message.Content)
	}
	return contents
}

func TestGatewayFollowUpRecallsConfirmedPosts(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	first := accept(t, store, epoch, recallEvent("first"))
	completeRecallTurn(t, store, epoch, first)
	next := accept(t, store, epoch, recallEvent("second"))
	latest := confirmedPost(first, "gdm-0", "roll it back")
	latest.createdAt = requestTime.Add(time.Nanosecond)
	storeRecallPosts(t, store,
		latest,
		confirmedPost(first, "gdm-b", "it failed"),
		confirmedPost(first, "gdm-a", "the rollout caused it"),
		confirmedPost(next, "gdm-current", "current answer"),
	)

	all := []string{first.Text, "the rollout caused it", "it failed", "roll it back", "done", next.Text}
	messages := recallThrough(t, store, next, 50)
	require.Equal(t, all, recalledContents(messages))
	require.Equal(t, storagev1.SessionMessage{
		ID: "gateway:" + first.ID + ":message:gdm-a", Order: first.TranscriptOrder + 1, Role: "assistant",
		Content: "the rollout caused it", SourceType: "gateway-delivery", SourceRef: "gdm-a",
		Timestamp: requestTime.Add(time.Minute),
	}, messages[1])
	require.Equal(t, storagev1.GatewayUserMessageID(next.ID), messages[5].ID)

	for maxMessages, want := range map[int][]string{
		0: all, 1: all[5:], 2: all[4:], 3: all[3:], 4: all[2:], 5: all[1:], 6: all,
	} {
		require.Equal(t, want, recalledContents(recallThrough(t, store, next, maxMessages)), "limit %d", maxMessages)
	}
	require.Equal(t, []string{first.Text}, recalledContents(recallThrough(t, store, first, 50)))

	ordinary := []string{first.Text, "done", next.Text}
	for _, maxMessages := range []int{0, 50} {
		transcript, err := store.LoadTranscript(t.Context(), namespace, recallSession, maxMessages)
		require.NoError(t, err)
		require.Equal(t, ordinary, recalledContents(transcript))
	}
	session, err := store.GetSession(t.Context(), namespace, recallSession)
	require.NoError(t, err)
	require.EqualValues(t, 3, session.MessageCount)
	require.Equal(t, ordinary, recalledContents(session.Messages))
}

func TestGatewayFollowUpOmitsUnconfirmedPosts(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	first := accept(t, store, epoch, recallEvent("first"))
	next := accept(t, store, epoch, recallEvent("second"))
	posts := make([]recallPost, 0, 10)
	for i, state := range []storagev1.GatewayDeliveryState{
		storagev1.GatewayDeliveryPending, storagev1.GatewayDeliverySending, storagev1.GatewayDeliveryRetryScheduled,
		storagev1.GatewayDeliveryFailed, storagev1.GatewayDeliveryDeadLettered, storagev1.GatewayDeliveryExpired,
	} {
		post := confirmedPost(first, fmt.Sprintf("gdm-state-%d", i), "state "+string(state))
		post.state = state
		posts = append(posts, post)
	}
	for _, kind := range []string{"final", "error"} {
		post := confirmedPost(first, "gdm-kind-"+kind, "kind "+kind)
		post.kind = kind
		posts = append(posts, post)
	}
	unreceipted := confirmedPost(first, "gdm-unreceipted", "late answer")
	unreceipted.deliveredAt = nil
	elsewhere := confirmedPost(first, "gdm-elsewhere", "another session")
	elsewhere.session = "gw-elsewhere"
	storeRecallPosts(t, store, append(posts, unreceipted, elsewhere)...)
	require.Equal(t, []string{first.Text, next.Text}, recalledContents(recallThrough(t, store, next, 50)))

	execSQL(t, store, `UPDATE gateway_deliveries SET delivered_at = $2 WHERE id = $1`, unreceipted.id,
		requestTime.Format(recallTimeLayout))
	for range 2 {
		require.Equal(t, []string{first.Text, "late answer", next.Text},
			recalledContents(recallThrough(t, store, next, 50)))
	}
}

func TestGatewayPostRecallRequiresMatchingRoomGrants(t *testing.T) {
	type grant struct {
		explicit bool
		room     string
	}
	room := grant{explicit: true, room: "room-link"}
	otherRoom := grant{explicit: true, room: "other-link"}
	ordinary := grant{explicit: true}
	unpinnedRoom := grant{room: "room-link"}
	store := newDataset(t)
	epoch := advance(t, store)
	for i, test := range []struct {
		name             string
		earlier, current grant
		recalled         bool
	}{
		{name: "same room link", earlier: room, current: room, recalled: true},
		{name: "ordinary explicit replies", earlier: ordinary, current: ordinary},
		{name: "ordinary post before a room link", earlier: ordinary, current: room},
		{name: "room post before an ordinary turn", earlier: room, current: ordinary},
		{name: "room post before an unpinned turn", earlier: room},
		{name: "room link changed", earlier: room, current: otherRoom},
		{name: "current turn lacks explicit replies", earlier: room, current: unpinnedRoom},
		{name: "earlier turn lacks explicit replies", earlier: unpinnedRoom, current: room},
		{name: "neither turn has explicit replies", earlier: unpinnedRoom, current: unpinnedRoom},
	} {
		t.Run(test.name, func(t *testing.T) {
			start := func(turn string, pins grant) *storagev1.GatewayEvent {
				event := recallEvent(fmt.Sprintf("%s-%d", turn, i))
				event.SessionName = fmt.Sprintf("%s-%d", recallSession, i)
				event.ExplicitRepliesOnly, event.RoomLinkDigest = pins.explicit, pins.room
				return accept(t, store, epoch, event)
			}
			first := start("first", test.earlier)
			storeRecallPosts(t, store, confirmedPost(first, fmt.Sprintf("gdm-%d", i), "posted answer"))
			next := start("second", test.current)
			want := []string{first.Text, next.Text}
			if test.recalled {
				want = []string{first.Text, "posted answer", next.Text}
			}
			for _, maxMessages := range []int{0, 50} {
				require.Equal(t, want, recalledContents(recallThrough(t, store, next, maxMessages)))
			}
		})
	}
}

func TestGatewayPostRecallSkipsOtherRoomLinksBeforeLimiting(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	first := accept(t, store, epoch, recallEvent("first"))
	relinkedEvent := recallEvent("relinked")
	relinkedEvent.RoomLinkDigest = "other-link"
	relinked := accept(t, store, epoch, relinkedEvent)
	next := accept(t, store, epoch, recallEvent("restored"))
	posts := make([]recallPost, 0, 6)
	posts = append(posts, confirmedPost(first, "gdm-linked", "linked answer"))
	for i := range 5 {
		posts = append(posts, confirmedPost(relinked, fmt.Sprintf("gdm-other-%d", i), "other room"))
	}
	storeRecallPosts(t, store, posts...)

	all := []string{first.Text, "linked answer", relinked.Text, next.Text}
	for maxMessages, want := range map[int][]string{0: all, 2: all[2:], 3: all[1:], 4: all} {
		require.Equal(t, want, recalledContents(recallThrough(t, store, next, maxMessages)), "limit %d", maxMessages)
	}
}

func TestGatewayPostRecallRequiresTheAdmittedTurn(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	other := recallEvent("other")
	other.SessionName = "gw-other"
	first := accept(t, store, epoch, recallEvent("first"))
	completeRecallTurn(t, store, epoch, first)
	next := accept(t, store, epoch, recallEvent("second"))
	completeRecallTurn(t, store, epoch, next)
	storeRecallPosts(t, store,
		confirmedPost(first, "gdm-first", "posted answer"),
		confirmedPost(accept(t, store, epoch, other), "gdm-other", "answer elsewhere"),
	)
	require.Equal(t, []string{first.Text, "posted answer", "done", next.Text},
		recalledContents(recallThrough(t, store, next, 50)))

	reply, err := store.LoadTranscriptThrough(t.Context(), namespace, recallSession,
		storagev1.GatewayAssistantMessageID(next.ID), 50)
	require.NoError(t, err)
	require.Equal(t, []string{first.Text, "done", next.Text, "done"}, recalledContents(reply))

	createSession(t, store, epoch, "plain")
	require.NoError(t, store.AppendMessages(writeContext(t, store, epoch, "AppendMessages"), namespace, "plain",
		[]storagev1.SessionMessage{
			{
				ID: storagev1.GatewayUserMessageID(first.ID), Order: first.TranscriptOrder, Role: "user",
				Content: "copied question", SourceType: "gateway-event", SourceRef: first.ID,
			},
			{
				ID: storagev1.GatewayUserMessageID(next.ID), Order: next.TranscriptOrder, Role: "user",
				Content: "copied follow-up", SourceType: "gateway-event", SourceRef: next.ID,
			},
		}))
	copied, err := store.LoadTranscriptThrough(t.Context(), namespace, "plain",
		storagev1.GatewayUserMessageID(next.ID), 50)
	require.NoError(t, err)
	require.Equal(t, []string{"copied question", "copied follow-up"}, recalledContents(copied))

	ordinary := []string{first.Text, "done", next.Text}
	execSQL(t, store, `UPDATE gateway_events SET transcript_order = transcript_order + 100 WHERE id = $1`, next.ID)
	require.Equal(t, ordinary, recalledContents(recallThrough(t, store, next, 50)), "another transcript order")
	execSQL(t, store, `DELETE FROM gateway_events WHERE id = $1`, next.ID)
	require.Equal(t, ordinary, recalledContents(recallThrough(t, store, next, 50)), "no admission record")
}

type recallInterleaving struct{ beforePosts func() }

func (r *recallInterleaving) trace(config *pgxpool.Config) { config.ConnConfig.Tracer = r }

func (r *recallInterleaving) TraceQueryStart(
	ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData,
) context.Context {
	if r.beforePosts != nil && strings.Contains(data.SQL, "JOIN gateway_deliveries") {
		interleave := r.beforePosts
		r.beforePosts = nil
		interleave()
	}
	return ctx
}

func (r *recallInterleaving) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func TestGatewayPostRecallReadsOneSnapshot(t *testing.T) {
	interleaving := &recallInterleaving{}
	store := newDataset(t, interleaving.trace)
	epoch := advance(t, store)
	first := accept(t, store, epoch, recallEvent("first"))
	next := accept(t, store, epoch, recallEvent("second"))
	storeRecallPosts(t, store, confirmedPost(first, "gdm-before", "before the read"))
	interleaved := false
	interleaving.beforePosts = func() {
		interleaved = true
		storeRecallPosts(t, store, confirmedPost(first, "gdm-during", "during the read"))
	}
	require.Equal(t, []string{first.Text, "before the read", next.Text},
		recalledContents(recallThrough(t, store, next, 50)))
	require.True(t, interleaved)
	require.Equal(t, []string{first.Text, "before the read", "during the read", next.Text},
		recalledContents(recallThrough(t, store, next, 50)))
}
