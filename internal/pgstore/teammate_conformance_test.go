package pgstore_test

import (
	"fmt"
	"testing"
	"time"

	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
	"github.com/orka-agents/orka/pkg/storage/v1/storagetest"
	"github.com/orka-agents/orka/pkg/storage/v1/wire"
	"github.com/orka-agents/orka/pkg/storage/v1/wire/wiretest"
	"github.com/stretchr/testify/require"

	"github.com/orka-agents/orka-storage-postgres/internal/pgstore"
)

const (
	inboxRacers      = 4
	inboxAmpleHourly = 100
)

var _ storagev1.TeammateInboxStore = (*pgstore.Store)(nil)

func newInboxStore(t *testing.T) (*pgstore.Store, storagev1.ControllerEpochFence) {
	t.Helper()
	store := newDataset(t)
	return store, advance(t, store)
}

func openInboxPeer(t *testing.T, store *pgstore.Store) *pgstore.Store {
	t.Helper()
	location, ok := locations.Load(store)
	require.True(t, ok, "the store came from this suite")
	return openStore(t, location.(datasetLocation))
}

func takeOverInbox(
	t *testing.T, store *pgstore.Store, fence storagev1.ControllerEpochFence,
) (*pgstore.Store, storagev1.ControllerEpochFence) {
	t.Helper()
	peer := openInboxPeer(t, store)
	fence.Epoch++
	fence.HolderID = fmt.Sprintf("holder-%d", fence.Epoch)
	_, err := peer.AdvanceControllerEpoch(t.Context(), advanceRequest(t, peer, fence.Epoch, fence.HolderID))
	require.NoError(t, err)
	return peer, fence
}

func TestTeammateInboxConformance(t *testing.T) {
	storagetest.RunTeammateInbox(t, func(t *testing.T) (storagev1.TeammateInboxStore, storagev1.ControllerEpochFence) {
		return newInboxStore(t)
	})
}

func TestTeammateInboxConformanceOverWire(t *testing.T) {
	storagetest.RunTeammateInbox(t, func(t *testing.T) (storagev1.TeammateInboxStore, storagev1.ControllerEpochFence) {
		store, fence := newInboxStore(t)
		return wiretest.Serve(t, wire.ServerConfig{State: store}), fence
	})
}

func TestTeammateEventConformance(t *testing.T) {
	storagetest.RunTeammateEvents(t, func(t *testing.T) (storagev1.TeammateInboxStore, storagev1.ControllerEpochFence) {
		return newInboxStore(t)
	}, func(
		t *testing.T, opened storagev1.TeammateInboxStore, fence storagev1.ControllerEpochFence,
	) (storagev1.TeammateInboxStore, storagev1.ControllerEpochFence) {
		return takeOverInbox(t, opened.(*pgstore.Store), fence)
	})
}

func TestTeammateEventConformanceOverWire(t *testing.T) {
	served := map[storagev1.TeammateInboxStore]*pgstore.Store{}
	serve := func(
		t *testing.T, store *pgstore.Store, fence storagev1.ControllerEpochFence,
	) (storagev1.TeammateInboxStore, storagev1.ControllerEpochFence) {
		client := wiretest.Serve(t, wire.ServerConfig{State: store})
		served[client] = store
		return client, fence
	}
	storagetest.RunTeammateEvents(t, func(t *testing.T) (storagev1.TeammateInboxStore, storagev1.ControllerEpochFence) {
		store, fence := newInboxStore(t)
		return serve(t, store, fence)
	}, func(
		t *testing.T, opened storagev1.TeammateInboxStore, fence storagev1.ControllerEpochFence,
	) (storagev1.TeammateInboxStore, storagev1.ControllerEpochFence) {
		store, ok := served[opened]
		require.True(t, ok, "the reopened client came from this suite")
		peer, next := takeOverInbox(t, store, fence)
		return serve(t, peer, next)
	})
}

func TestDescribeDeclaresTheTeammateInbox(t *testing.T) {
	store := newDataset(t)
	info, err := store.Describe(t.Context())
	require.NoError(t, err)
	require.Equal(t, storagev1.ContractRevision, info.ContractRevision)
	require.Contains(t, info.Capabilities, storagev1.TeammateInboxCapability)
	require.Contains(t, info.Capabilities, storagev1.TeammateEventsCapability)

	client := wiretest.Serve(t, wire.ServerConfig{State: store, Artifacts: store})
	require.True(t, client.TeammateInboxAvailable())
	require.True(t, client.TeammateEventsAvailable())
	_, server, err := client.DescribeServer(t.Context())
	require.NoError(t, err)
	require.Contains(t, server.Families, wire.TeammateInboxFamily)
}

func inboxScope(name string, fence storagev1.ControllerEpochFence) storagev1.TeammateScope {
	return storagev1.TeammateScope{
		Namespace: "tenant-" + name, UID: "teammate-shared", Issuer: "https://" + name + ".example.org", Subject: "subject-" + name, Fence: fence,
	}
}

func holdInbox(t *testing.T, store storagev1.TeammateInboxStore, scope storagev1.TeammateScope, hourly int64) storagev1.TeammateScope {
	t.Helper()
	request := storagev1.TeammateClaimRequest{
		TeammateScope: scope, Action: "reserve", HourlyLimit: hourly,
		AgentUID: "agent-" + scope.Namespace, ServiceAccountUID: "account-" + scope.Namespace,
	}
	pending, err := store.ReconcileTeammateClaim(t.Context(), request)
	require.NoError(t, err)
	request.Action, request.Generation = "activate", pending.Generation
	held, err := store.ReconcileTeammateClaim(t.Context(), request)
	require.NoError(t, err)
	require.Equal(t, "Held", held.State)
	scope.Generation = held.Generation
	return scope
}

func moveInbox(t *testing.T, store storagev1.TeammateInboxStore, scope storagev1.TeammateScope, action string) storagev1.TeammateClaim {
	t.Helper()
	claim, err := store.ReconcileTeammateClaim(t.Context(), storagev1.TeammateClaimRequest{TeammateScope: scope, Action: action})
	require.NoError(t, err, action)
	return claim
}

func teammateInboxMessage(scope storagev1.TeammateScope, key, text string) storagev1.TeammateInput {
	return storagev1.TeammateInput{TeammateScope: scope, Kind: "message", Key: key, Text: text}
}

func admitToInbox(t *testing.T, store storagev1.TeammateInboxStore, input storagev1.TeammateInput) storagev1.TeammateReceipt {
	t.Helper()
	receipt, err := store.AdmitTeammateInput(t.Context(), input)
	require.NoError(t, err)
	require.NotEmpty(t, receipt.EntryID)
	return receipt
}

func inboxMessages(t *testing.T, store storagev1.TeammateInboxStore, scope storagev1.TeammateScope) []storagev1.TeammateMessage {
	t.Helper()
	page, err := store.ListTeammateMessages(t.Context(), storagev1.TeammatePageRequest{TeammateScope: scope})
	require.NoError(t, err)
	require.Empty(t, page.Next)
	return page.Messages
}

func inboxTexts(messages []storagev1.TeammateMessage) []string {
	texts := make([]string, len(messages))
	for i, message := range messages {
		texts[i] = message.Text
	}
	return texts
}

func inboxClaimRequest(scope storagev1.TeammateScope) storagev1.TeammateTurnRequest {
	return storagev1.TeammateTurnRequest{TeammateScope: scope, Action: "claim", LeaseDuration: time.Minute}
}

func inboxTurnRequest(action string, scope storagev1.TeammateScope, turn storagev1.TeammateTurn) storagev1.TeammateTurnRequest {
	return storagev1.TeammateTurnRequest{
		TeammateScope: scope, Action: action, EntryID: turn.EntryID, TaskName: turn.TaskName, TaskUID: turn.TaskUID,
		AttemptID: turn.AttemptID, ClaimGeneration: turn.ClaimGeneration, Epoch: turn.Epoch, StopGeneration: turn.StopGeneration,
	}
}

func advanceInbox(t *testing.T, store storagev1.TeammateInboxStore, request storagev1.TeammateTurnRequest) storagev1.TeammateTurn {
	t.Helper()
	turn, err := store.AdvanceTeammateTurn(t.Context(), request)
	require.NoError(t, err, request.Action)
	return turn
}

func beginInboxTurn(
	t *testing.T, store storagev1.TeammateInboxStore, scope storagev1.TeammateScope, bound storagev1.TeammateTurn,
) storagev1.TeammateTurn {
	t.Helper()
	begin := inboxTurnRequest("begin", scope, bound)
	begin.AttemptID = "attempt-" + bound.EntryID
	begin.CharterDigest = storagev1.CanonicalBytesDigest([]byte("charter"))
	running := advanceInbox(t, store, begin)
	require.Equal(t, "Running", running.State)
	return running
}

func startInboxTurn(t *testing.T, store storagev1.TeammateInboxStore, scope storagev1.TeammateScope) storagev1.TeammateTurn {
	t.Helper()
	bind := inboxTurnRequest("bind", scope, advanceInbox(t, store, inboxClaimRequest(scope)))
	bind.TaskUID = "task-" + bind.EntryID
	return beginInboxTurn(t, store, scope, advanceInbox(t, store, bind))
}

func inboxStage(scope storagev1.TeammateScope, turn storagev1.TeammateTurn, reply string) storagev1.TeammateTurnRequest {
	request := inboxTurnRequest("stage", scope, turn)
	request.Reply = reply
	return request
}

func inboxFinish(scope storagev1.TeammateScope, turn storagev1.TeammateTurn, outcome string) storagev1.TeammateTurnRequest {
	request := inboxTurnRequest("finish", scope, turn)
	request.Outcome = outcome
	return request
}

func TestTeammateOwnersSharingAUIDStayIsolated(t *testing.T) {
	store, fence := newInboxStore(t)
	left := holdInbox(t, store, inboxScope("left", fence), inboxAmpleHourly)
	right := holdInbox(t, store, inboxScope("right", fence), inboxAmpleHourly)
	const leftText, rightText = "left-private-question", "right-private-question"
	leftReceipt := admitToInbox(t, store, teammateInboxMessage(left, "shared-key", leftText))
	rightReceipt := admitToInbox(t, store, teammateInboxMessage(right, "shared-key", rightText))
	require.NotEqual(t, leftReceipt.EntryID, rightReceipt.EntryID)
	leftTurn, rightTurn := startInboxTurn(t, store, left), startInboxTurn(t, store, right)
	require.Equal(t, leftReceipt.EntryID, leftTurn.EntryID)
	require.Equal(t, rightReceipt.EntryID, rightTurn.EntryID)
	require.NotEqual(t, leftTurn.TaskName, rightTurn.TaskName)
	require.Equal(t, []string{leftText}, inboxTexts(advanceInbox(t, store, inboxTurnRequest("replay", left, leftTurn)).Messages))
	require.Equal(t, []string{rightText}, inboxTexts(advanceInbox(t, store, inboxTurnRequest("replay", right, rightTurn)).Messages))

	leftMessages, rightMessages := inboxMessages(t, store, left), inboxMessages(t, store, right)
	require.Equal(t, []string{leftText}, inboxTexts(leftMessages))
	require.Equal(t, []string{rightText}, inboxTexts(rightMessages))
	leftClaim, rightClaim := moveInbox(t, store, left, "inspect"), moveInbox(t, store, right, "inspect")

	refuse := func(what string, want error, result any, err error) {
		t.Helper()
		require.ErrorIs(t, err, want, what)
		require.Zero(t, result, what)
		for _, private := range []string{leftText, rightText, left.Subject, right.Subject} {
			require.NotContains(t, err.Error(), private, what)
		}
	}
	otherIssuer, otherSubject, otherNamespace := left, left, left
	otherIssuer.Issuer = right.Issuer
	otherSubject.Subject = right.Subject
	otherNamespace.Namespace = right.Namespace
	for name, forged := range map[string]storagev1.TeammateScope{
		"another issuer": otherIssuer, "another subject": otherSubject, "another owner's namespace": otherNamespace,
	} {
		page, err := store.ListTeammateMessages(t.Context(), storagev1.TeammatePageRequest{TeammateScope: forged})
		refuse("list with "+name, storagev1.ErrConflict, page, err)
		receipt, err := store.AdmitTeammateInput(t.Context(), teammateInboxMessage(forged, "shared-key", leftText))
		refuse("admit with "+name, storagev1.ErrConflict, receipt, err)
		claim, err := store.ReconcileTeammateClaim(t.Context(), storagev1.TeammateClaimRequest{TeammateScope: forged, Action: "suspend"})
		refuse("suspend with "+name, storagev1.ErrConflict, claim, err)
		for _, request := range []storagev1.TeammateTurnRequest{
			inboxClaimRequest(forged),
			inboxTurnRequest("inspect", forged, leftTurn),
			inboxTurnRequest("replay", forged, leftTurn),
			inboxTurnRequest("history", forged, leftTurn),
			inboxStage(forged, leftTurn, "misdirected answer"),
			inboxFinish(forged, leftTurn, "Failed"),
		} {
			turn, err := store.AdvanceTeammateTurn(t.Context(), request)
			refuse(request.Action+" with "+name, storagev1.ErrConflict, turn, err)
		}
	}
	for _, request := range []storagev1.TeammateTurnRequest{
		inboxTurnRequest("inspect", right, leftTurn),
		inboxTurnRequest("replay", right, leftTurn),
		inboxStage(right, leftTurn, "misdirected answer"),
		inboxFinish(right, leftTurn, "Failed"),
	} {
		turn, err := store.AdvanceTeammateTurn(t.Context(), request)
		refuse(request.Action+" of another owner's entry", storagev1.ErrNotFound, turn, err)
	}
	page, err := store.ListTeammateMessages(t.Context(), storagev1.TeammatePageRequest{TeammateScope: right, After: leftMessages[0].ID})
	refuse("another owner's cursor", storagev1.ErrTeammateCursorExpired, page, err)
	require.Equal(t, leftClaim, moveInbox(t, store, left, "inspect"))
	require.Equal(t, rightClaim, moveInbox(t, store, right, "inspect"))

	moveInbox(t, store, left, "retire")
	advanceInbox(t, store, inboxFinish(left, leftTurn, "Cancelled"))
	moveInbox(t, store, left, "purge")
	moveInbox(t, store, left, "release")
	_, err = store.ListTeammateMessages(t.Context(), storagev1.TeammatePageRequest{TeammateScope: left})
	require.ErrorIs(t, err, storagev1.ErrNotFound)

	require.Equal(t, rightClaim, moveInbox(t, store, right, "inspect"), "purging one owner leaves the other's claim")
	require.Equal(t, rightMessages, inboxMessages(t, store, right))
	require.Equal(t, rightReceipt.EntryID, admitToInbox(t, store, teammateInboxMessage(right, "shared-key", rightText)).EntryID)
	staged := advanceInbox(t, store, inboxStage(right, rightTurn, "right answer"))
	advanceInbox(t, store, inboxFinish(right, staged, "Succeeded"))
	require.Equal(t, []string{rightText, "right answer"}, inboxTexts(inboxMessages(t, store, right)))
}

func raceInboxStores(t *testing.T, stores [2]*pgstore.Store, call func(store *pgstore.Store, caller int) error) []error {
	t.Helper()
	release := holdLock(t, stores[0], `SELECT 1 FROM dataset FOR UPDATE`)
	results := make([]<-chan error, inboxRacers)
	for caller := range results {
		results[caller] = inBackground(func() error { return call(stores[caller%len(stores)], caller) })
	}
	waitUntilWaitingOrDone(t, stores[0], datasetRead, inboxRacers, func() bool { return false })
	release()
	errs := make([]error, inboxRacers)
	for caller, result := range results {
		errs[caller] = <-result
	}
	return errs
}

func requireOneInboxWinner(t *testing.T, errs []error, want error) int {
	t.Helper()
	winner := -1
	for caller, err := range errs {
		if err != nil {
			require.ErrorIs(t, err, want, "caller %d", caller)
			continue
		}
		require.Equal(t, -1, winner, "callers %d and %d both succeeded", winner, caller)
		winner = caller
	}
	require.NotEqual(t, -1, winner, "no caller succeeded")
	return winner
}

func TestTeammateStoresShareOneHourlyLimit(t *testing.T) {
	store, fence := newInboxStore(t)
	stores := [2]*pgstore.Store{store, openInboxPeer(t, store)}
	scope := holdInbox(t, store, inboxScope("quota", fence), 1)
	receipts := make([]storagev1.TeammateReceipt, inboxRacers)
	winner := requireOneInboxWinner(t, raceInboxStores(t, stores, func(store *pgstore.Store, caller int) error {
		var err error
		receipts[caller], err = store.AdmitTeammateInput(t.Context(),
			teammateInboxMessage(scope, fmt.Sprintf("key-%d", caller), fmt.Sprintf("question %d", caller)))
		return err
	}), storagev1.ErrCapacity)
	for _, store := range stores {
		require.EqualValues(t, 1, moveInbox(t, store, scope, "inspect").Queued)
		messages := inboxMessages(t, store, scope)
		require.Equal(t, []string{fmt.Sprintf("question %d", winner)}, inboxTexts(messages))
		require.Equal(t, receipts[winner].EntryID, messages[0].EntryID)
	}
}

func TestTeammateStoresBindOneTaskAndPublishOneReply(t *testing.T) {
	store, fence := newInboxStore(t)
	stores := [2]*pgstore.Store{store, openInboxPeer(t, store)}
	scope := holdInbox(t, store, inboxScope("turn", fence), inboxAmpleHourly)
	receipt := admitToInbox(t, store, teammateInboxMessage(scope, "question", "question"))

	turns := make([]storagev1.TeammateTurn, inboxRacers)
	for caller, err := range raceInboxStores(t, stores, func(store *pgstore.Store, caller int) error {
		var err error
		turns[caller], err = store.AdvanceTeammateTurn(t.Context(), inboxClaimRequest(scope))
		return err
	}) {
		require.NoError(t, err, "caller %d", caller)
		require.Equal(t, receipt.EntryID, turns[caller].EntryID)
		require.Equal(t, turns[0].ClaimGeneration, turns[caller].ClaimGeneration)
	}

	claimed := turns[0]
	winner := requireOneInboxWinner(t, raceInboxStores(t, stores, func(store *pgstore.Store, caller int) error {
		bind := inboxTurnRequest("bind", scope, claimed)
		bind.TaskUID = fmt.Sprintf("task-%d", caller)
		var err error
		turns[caller], err = store.AdvanceTeammateTurn(t.Context(), bind)
		return err
	}), storagev1.ErrConflict)
	require.Equal(t, fmt.Sprintf("task-%d", winner), turns[winner].TaskUID)

	running := beginInboxTurn(t, stores[1], scope, turns[winner])
	winner = requireOneInboxWinner(t, raceInboxStores(t, stores, func(store *pgstore.Store, caller int) error {
		var err error
		turns[caller], err = store.AdvanceTeammateTurn(t.Context(), inboxStage(scope, running, fmt.Sprintf("answer %d", caller)))
		return err
	}), storagev1.ErrConflict)

	finish := inboxFinish(scope, turns[winner], "Succeeded")
	for caller, err := range raceInboxStores(t, stores, func(store *pgstore.Store, _ int) error {
		_, err := store.AdvanceTeammateTurn(t.Context(), finish)
		return err
	}) {
		require.NoError(t, err, "caller %d", caller)
	}
	for _, store := range stores {
		require.Equal(t, []string{"question", fmt.Sprintf("answer %d", winner)}, inboxTexts(inboxMessages(t, store, scope)))
		_, err := store.AdvanceTeammateTurn(t.Context(), inboxClaimRequest(scope))
		require.ErrorIs(t, err, storagev1.ErrNotFound)
	}
}

func TestTeammateSuspensionLeavesNoRacingInputQueued(t *testing.T) {
	store, fence := newInboxStore(t)
	stores := [2]*pgstore.Store{store, openInboxPeer(t, store)}
	scope := holdInbox(t, store, inboxScope("suspension", fence), inboxAmpleHourly)
	input := func(caller int) storagev1.TeammateInput {
		return teammateInboxMessage(scope, fmt.Sprintf("key-%d", caller), "question")
	}
	receipts := make([]storagev1.TeammateReceipt, inboxRacers)
	for caller, err := range raceInboxStores(t, stores, func(store *pgstore.Store, caller int) error {
		var err error
		if caller == 0 {
			_, err = store.ReconcileTeammateClaim(t.Context(), storagev1.TeammateClaimRequest{TeammateScope: scope, Action: "suspend"})
			return err
		}
		receipts[caller], err = store.AdmitTeammateInput(t.Context(), input(caller))
		return err
	}) {
		require.NoError(t, err, "caller %d", caller)
	}
	claim := moveInbox(t, stores[1], scope, "inspect")
	require.Equal(t, "Suspended", claim.State)
	require.Zero(t, claim.Queued)
	for caller := 1; caller < inboxRacers; caller++ {
		require.Equal(t, storagev1.TeammateReceipt{EntryID: receipts[caller].EntryID, State: "Suspended"},
			admitToInbox(t, stores[caller%len(stores)], input(caller)))
	}
	moveInbox(t, store, scope, "resume")
	_, err := stores[1].AdvanceTeammateTurn(t.Context(), inboxClaimRequest(scope))
	require.ErrorIs(t, err, storagev1.ErrNotFound, "resuming revives no racing input")
}

func TestTeammateTakeoverFencesTheOldController(t *testing.T) {
	store, fence := newInboxStore(t)
	old := holdInbox(t, store, inboxScope("takeover", fence), inboxAmpleHourly)
	receipt := admitToInbox(t, store, teammateInboxMessage(old, "question", "question"))
	running := startInboxTurn(t, store, old)
	peer, next := takeOverInbox(t, store, fence)
	before := moveInbox(t, peer, old, "inspect")
	for _, store := range []*pgstore.Store{store, peer} {
		_, err := store.AdmitTeammateInput(t.Context(), teammateInboxMessage(old, "late", "late question"))
		require.ErrorIs(t, err, storagev1.ErrFenced)
		_, err = store.ReconcileTeammateClaim(t.Context(), storagev1.TeammateClaimRequest{TeammateScope: old, Action: "suspend"})
		require.ErrorIs(t, err, storagev1.ErrFenced)
		_, err = store.AdvanceTeammateTurn(t.Context(), inboxStage(old, running, "late answer"))
		require.ErrorIs(t, err, storagev1.ErrFenced)
	}
	require.Equal(t, before, moveInbox(t, store, old, "inspect"))

	current := old
	current.Fence = next
	require.Equal(t, receipt.EntryID, admitToInbox(t, peer, teammateInboxMessage(current, "question", "question")).EntryID)
	staged := advanceInbox(t, peer, inboxStage(current, running, "answer"))
	advanceInbox(t, store, inboxFinish(current, staged, "Succeeded"))
	require.Equal(t, []string{"question", "answer"}, inboxTexts(inboxMessages(t, store, current)))
}

func TestTeammateWritesNeedAReadyDataset(t *testing.T) {
	store, fence := newInboxStore(t)
	scope := holdInbox(t, store, inboxScope("maintenance", fence), inboxAmpleHourly)
	before := moveInbox(t, store, scope, "inspect")
	require.NoError(t, pgstore.SetDatasetStateForTest(t.Context(), store, storagev1.DatasetMigrating))
	_, err := store.AdmitTeammateInput(t.Context(), teammateInboxMessage(scope, "question", "question"))
	require.ErrorIs(t, err, storagev1.ErrNotReady)
	_, err = store.ReconcileTeammateClaim(t.Context(), storagev1.TeammateClaimRequest{TeammateScope: scope, Action: "suspend"})
	require.ErrorIs(t, err, storagev1.ErrNotReady)
	_, err = store.AdvanceTeammateTurn(t.Context(), inboxClaimRequest(scope))
	require.ErrorIs(t, err, storagev1.ErrNotReady)

	require.NoError(t, pgstore.SetDatasetStateForTest(t.Context(), store, storagev1.DatasetReady))
	require.Equal(t, before, moveInbox(t, store, scope, "inspect"))
	require.Empty(t, inboxMessages(t, store, scope))
	admitToInbox(t, store, teammateInboxMessage(scope, "question", "question"))
}

func TestTeammateWritesLeaveNoOperationReceipt(t *testing.T) {
	store, fence := newInboxStore(t)
	scope := holdInbox(t, store, inboxScope("privacy", fence), inboxAmpleHourly)
	ctx := writeContext(t, store, fence, "AdmitTeammateInput")
	_, err := store.AdmitTeammateInput(ctx, teammateInboxMessage(scope, "question", "private question"))
	require.NoError(t, err)
	running := startInboxTurn(t, store, scope)
	_, err = store.AdvanceTeammateTurn(writeContext(t, store, fence, "AdvanceTeammateTurn"), inboxStage(scope, running, "private answer"))
	require.NoError(t, err)
	var receipts int
	require.NoError(t, datasetConn(t, store).QueryRow(t.Context(), `SELECT count(*) FROM operation_receipts`).Scan(&receipts))
	require.Zero(t, receipts)
}
