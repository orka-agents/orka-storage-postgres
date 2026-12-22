package pgstore_test

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
	"github.com/stretchr/testify/require"
)

const (
	inboxPageBytes   = 1024 * 1024
	inboxWindowBytes = 128 * 1024
	inboxHeaderBytes = 256
	inboxBodyBytes   = inboxWindowBytes - inboxHeaderBytes
	inboxHistoryRows = "m.body"
)

func inboxText(mark, size int) string {
	const wide = "界"
	prefix := fmt.Sprint(mark)
	rest := size - len(prefix)
	return prefix + strings.Repeat(wide, rest/len(wide)) + strings.Repeat("x", rest%len(wide))
}

func answerInboxTurn(
	t *testing.T, store storagev1.TeammateInboxStore, scope storagev1.TeammateScope, running storagev1.TeammateTurn, reply string,
) {
	t.Helper()
	staged := advanceInbox(t, store, inboxStage(scope, running, reply))
	advanceInbox(t, store, inboxFinish(scope, staged, "Succeeded"))
}

func storedInboxMessages(
	t *testing.T, store storagev1.TeammateInboxStore, scope storagev1.TeammateScope, sent []string,
) []storagev1.TeammateMessage {
	t.Helper()
	var stored []storagev1.TeammateMessage
	after := ""
	for range sent {
		page, err := store.ListTeammateMessages(t.Context(), storagev1.TeammatePageRequest{TeammateScope: scope, After: after, Limit: 1})
		require.NoError(t, err)
		stored = append(stored, page.Messages...)
		if after = page.Next; after == "" {
			break
		}
	}
	require.Empty(t, after, "the listing ends with the last message sent")
	require.True(t, slices.Equal(sent, inboxTexts(stored)), "the listing holds every body sent, in order")
	return stored
}

func inboxMessageIDs(messages []storagev1.TeammateMessage) []string {
	ids := make([]string, len(messages))
	for i, message := range messages {
		ids[i] = message.ID
	}
	return ids
}

func requireInboxMessages(t *testing.T, want, got []storagev1.TeammateMessage) {
	t.Helper()
	require.Equal(t, inboxMessageIDs(want), inboxMessageIDs(got))
	require.True(t, slices.Equal(want, got), "each message keeps its exact body and metadata")
}

func inboxHistory(
	t *testing.T, store storagev1.TeammateInboxStore, scope storagev1.TeammateScope, turn storagev1.TeammateTurn, after string, size int,
) storagev1.TeammateTurn {
	t.Helper()
	request := inboxTurnRequest("history", scope, turn)
	request.After, request.PageSize = after, size
	return advanceInbox(t, store, request)
}

func TestTeammateReplayFillsItsWindowWithWholeTurns(t *testing.T) {
	log := &queryLog{}
	store := newDataset(t, log.trace)
	fence := advance(t, store)
	const (
		pairHeaders = 2 * inboxHeaderBytes
		smallest    = pairHeaders + 2
		exact       = inboxBodyBytes - 2*pairHeaders - 4096 - 60000 - 3000 - 50000
	)
	for name, test := range map[string]struct {
		prior   [][2]int
		current int
		kept    int
	}{
		"exact":         {[][2]int{{4096, 60000}, {3000, 50000}}, exact, 2},
		"over":          {[][2]int{{4096, 60000}, {3000, 50000}}, exact + 1, 1},
		"blocked":       {[][2]int{{1, 1}, {60000, 70000}, {1, 1}}, 1000, 1},
		"large-exact":   {[][2]int{{1, 1}}, inboxBodyBytes - smallest, 1},
		"large-over":    {[][2]int{{1, 1}}, inboxBodyBytes - smallest + 1, 0},
		"largest-input": {[][2]int{{1, 1}}, inboxBodyBytes, 0},
	} {
		t.Run(name, func(t *testing.T) {
			scope := holdInbox(t, store, inboxScope(name, fence), inboxAmpleHourly)
			var sent []string
			for i, sizes := range test.prior {
				question, answer := inboxText(2*i, sizes[0]), inboxText(2*i+1, sizes[1])
				admitToInbox(t, store, teammateInboxMessage(scope, fmt.Sprintf("question-%d", i), question))
				answerInboxTurn(t, store, scope, startInboxTurn(t, store, scope), answer)
				sent = append(sent, question, answer)
			}
			current := inboxText(len(sent), test.current)
			admitToInbox(t, store, teammateInboxMessage(scope, "current", current))
			sent = append(sent, current)
			running := startInboxTurn(t, store, scope)
			stored := storedInboxMessages(t, store, scope, sent)

			log.take("")
			replayed := advanceInbox(t, store, inboxTurnRequest("replay", scope, running))
			require.Equal(t, []int64{int64(test.kept)}, log.take("framed_bytes"), "only complete turns inside the window cross the wire")
			require.Empty(t, replayed.Next)
			requireInboxMessages(t, stored[len(stored)-1-2*test.kept:], replayed.Messages)
		})
	}
}

func TestTeammateHistoryFillsAPageToItsLastByte(t *testing.T) {
	log := &queryLog{}
	store := newDataset(t, log.trace)
	scope := holdInbox(t, store, inboxScope("bytes", advance(t, store)), inboxAmpleHourly)
	const full = inboxPageBytes / inboxBodyBytes
	var sent []string
	for i := 0; i < full; i += 2 {
		question, answer := inboxText(i, inboxBodyBytes), inboxText(i+1, inboxBodyBytes)
		admitToInbox(t, store, teammateInboxMessage(scope, fmt.Sprintf("question-%d", i), question))
		answerInboxTurn(t, store, scope, startInboxTurn(t, store, scope), answer)
		sent = append(sent, question, answer)
	}
	tail := inboxText(full, inboxPageBytes-full*inboxBodyBytes)
	admitToInbox(t, store, teammateInboxMessage(scope, "tail", tail))
	sent = append(sent, tail)
	running := startInboxTurn(t, store, scope)
	stored := storedInboxMessages(t, store, scope, sent)
	whole := inboxHistory(t, store, scope, running, "", 0)
	requireInboxMessages(t, stored, whole.Messages)
	require.Empty(t, whole.Next, "a page of exactly the byte limit can be the last")

	answer, last := inboxText(full+1, inboxBodyBytes), "?"
	answerInboxTurn(t, store, scope, running, answer)
	admitToInbox(t, store, teammateInboxMessage(scope, "last", last))
	sent = append(sent, answer, last)
	running = startInboxTurn(t, store, scope)
	stored = storedInboxMessages(t, store, scope, sent)
	for name, page := range map[string]struct {
		after string
		want  []storagev1.TeammateMessage
		next  string
	}{
		"first page":              {"", stored[:full+1], stored[full].ID},
		"after the first page":    {stored[full].ID, stored[full+1:], ""},
		"one byte past the limit": {stored[0].ID, stored[1 : full+2], stored[full+1].ID},
		"after the excluded byte": {stored[full+1].ID, stored[full+2:], ""},
	} {
		t.Run(name, func(t *testing.T) {
			history := inboxHistory(t, store, scope, running, page.after, 0)
			requireInboxMessages(t, page.want, history.Messages)
			require.Equal(t, page.next, history.Next)
		})
	}

	log.take("")
	inboxHistory(t, store, scope, running, "", 0)
	require.Equal(t, []int64{full + 2}, log.take(inboxHistoryRows), "the page and the one message past its byte limit")
}

func TestTeammateHistoryPagesLookOneMessageAhead(t *testing.T) {
	log := &queryLog{}
	store := newDataset(t, log.trace)
	scope := holdInbox(t, store, inboxScope("count", advance(t, store)), inboxAmpleHourly)
	sent := make([]string, 0, 6)
	sent = append(sent, "première question", "第二の質問", "третий вопрос", "queued 🙂 question")
	var queued string
	for i, text := range sent {
		queued = admitToInbox(t, store, teammateInboxMessage(scope, fmt.Sprintf("question-%d", i), text)).EntryID
	}
	for _, answer := range []string{"réponse", "答え"} {
		answerInboxTurn(t, store, scope, startInboxTurn(t, store, scope), answer)
		sent = append(sent, answer)
	}
	running := startInboxTurn(t, store, scope)
	visible := slices.DeleteFunc(storedInboxMessages(t, store, scope, sent), func(message storagev1.TeammateMessage) bool {
		return message.EntryID == queued
	})
	require.Len(t, visible, len(sent)-1)

	for size := 1; size <= len(visible)+1; size++ {
		t.Run(fmt.Sprintf("pages of %d", size), func(t *testing.T) {
			after := ""
			for start := 0; start < len(visible); start += size {
				rest := visible[start:]
				want, next := rest[:min(size, len(rest))], ""
				if len(rest) > size {
					next = rest[size-1].ID
				}
				log.take("")
				page := inboxHistory(t, store, scope, running, after, size)
				require.Equal(t, []int64{int64(min(size+1, len(rest)))}, log.take(inboxHistoryRows), "the page and one message more")
				requireInboxMessages(t, want, page.Messages)
				require.Equal(t, next, page.Next)
				after = page.Next
			}
		})
	}
}
