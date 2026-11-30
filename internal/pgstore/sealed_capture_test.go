package pgstore_test

import (
	"crypto/rand"
	"encoding/base64"
	"testing"
	"time"

	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
	"github.com/stretchr/testify/require"

	"github.com/orka-agents/orka-storage-postgres/internal/pgstore"
)

// captureNative saves a native capture of the Session name for the owner
// uid, at the transcript boundary count and through.
func captureNative(
	t *testing.T, store *pgstore.Store, epoch storagev1.ControllerEpochFence,
	name, uid, operation string, generation int64, count int, through string,
) error {
	t.Helper()
	record := storagev1.SealedNativeSession{
		Namespace: namespace, SessionName: name, SessionUID: uid, RecordDigest: testDigest("record " + operation),
		DataDigest: testDigest("data " + operation), SourceOperationID: operation, RuntimeSessionGeneration: generation,
		MessageCount: count, ThroughMessageID: through, Nonce: opaqueBytes("nonce"), Ciphertext: opaqueBytes("ciphertext"),
	}
	return store.SaveSealedNativeSession(writeContext(t, store, epoch, "SaveSealedNativeSession"),
		storagev1.SaveSealedNativeSessionRequest{Record: record, RequestDigest: testDigest("request " + operation)})
}

// A capture covers the transcript only at its exact boundary: the message
// count and the last message's ID. One with the right count and an earlier
// message ID is refused and leaves the stored checkpoint as it was.
func TestACaptureMustEndAtTheLastMessage(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	createSession(t, store, epoch, "boundary")
	require.NoError(t, store.AppendMessages(writeContext(t, store, epoch, "AppendMessages"), namespace, "boundary",
		[]storagev1.SessionMessage{{ID: "m1", Role: "user", Content: "one"}, {ID: "m2", Role: "assistant", Content: "two"}}))
	require.NoError(t, store.BindSessionCleanupIdentity(writeContext(t, store, epoch, "BindSessionCleanupIdentity"),
		namespace, "boundary", "uid-boundary"))

	err := captureNative(t, store, epoch, "boundary", "uid-boundary", "capture-early", 1, 2, "m1")
	require.ErrorIs(t, err, storagev1.ErrConflict)
	_, err = store.GetSealedNativeSession(t.Context(), namespace, "boundary", "uid-boundary")
	require.ErrorIs(t, err, storagev1.ErrNotFound, "a refused first capture stores nothing")

	require.NoError(t, captureNative(t, store, epoch, "boundary", "uid-boundary", "capture-1", 1, 2, "m2"))
	err = captureNative(t, store, epoch, "boundary", "uid-boundary", "capture-2", 2, 2, "m1")
	require.ErrorIs(t, err, storagev1.ErrConflict)
	stored, err := store.GetSealedNativeSession(t.Context(), namespace, "boundary", "uid-boundary")
	require.NoError(t, err)
	require.EqualValues(t, 1, stored.RuntimeSessionGeneration)
	require.Equal(t, "capture-1", stored.SourceOperationID)
	require.Equal(t, 2, stored.MessageCount)
	require.Equal(t, "m2", stored.ThroughMessageID)
}

// A chat turn reserved before a Session's first native capture does not
// commit after it: the Session then continues only through native
// continuity, and the turn's messages would leave the checkpoint behind the
// transcript.
func TestAChatTurnDoesNotCommitAfterTheFirstCapture(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	session := &storagev1.SessionRecord{Namespace: namespace, Name: "chat", SessionType: storagev1.SessionTypeChat}
	_, err := store.AcquireChatTurn(writeContext(t, store, epoch, "AcquireChatTurn"), storagev1.AcquireChatTurnRequest{
		Session: session, TurnID: "turn-1", Now: requestTime, ExpiresAt: requestTime.Add(time.Minute),
	})
	require.NoError(t, err)
	require.NoError(t, store.BindSessionCleanupIdentity(writeContext(t, store, epoch, "BindSessionCleanupIdentity"),
		namespace, "chat", "uid-chat"))
	require.NoError(t, captureNative(t, store, epoch, "chat", "uid-chat", "capture-1", 1, 0, ""))

	err = store.CommitSessionTurn(writeContext(t, store, epoch, "CommitSessionTurn"), storagev1.CommitSessionTurnRequest{
		Session: session, TurnID: "turn-1", Now: requestTime,
		Messages: []storagev1.SessionMessage{{ID: "m1", Role: "user", Content: "hello"}},
	})
	require.ErrorIs(t, err, storagev1.ErrConflict)
	transcript, err := store.GetSession(t.Context(), namespace, "chat")
	require.NoError(t, err)
	require.Empty(t, transcript.Messages)
	_, err = store.GetSealedNativeSession(t.Context(), namespace, "chat", "uid-chat")
	require.NoError(t, err, "the capture still covers the transcript")
}

// Native operations take the longest identifiers the contract allows: a
// namespace, Session name and operation ID of 1,024 bytes each, random so
// that PostgreSQL cannot compress them into a B-tree entry.
func TestNativeOperationsTakeTheLongestIdentifiers(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	long := func() string {
		t.Helper()
		random := make([]byte, storagev1.MaxControlIdentifierBytes*3/4)
		_, err := rand.Read(random)
		require.NoError(t, err)
		return base64.RawURLEncoding.EncodeToString(random)
	}
	space, name, importID, captureID := long(), long(), long(), long()
	require.Len(t, space, storagev1.MaxControlIdentifierBytes)

	record := storagev1.SealedNativeSession{
		Namespace: space, SessionName: name, RecordDigest: testDigest("record"), DataDigest: testDigest("data"),
		SourceOperationID: importID, Nonce: opaqueBytes("nonce"), Ciphertext: opaqueBytes("ciphertext"),
	}
	request := storagev1.StageSealedNativeSessionImportRequest{Record: record, Receipt: storagev1.NativeSessionImportReceipt{
		Namespace: space, SessionName: name, OperationID: importID, RequestDigest: testDigest("import"),
		DataDigest: record.DataDigest, ProviderSessionID: "provider", CreatedAt: requestTime,
	}}
	for range 2 {
		receipt, err := store.StageSealedNativeSessionImport(writeContext(t, store, epoch, "StageSealedNativeSessionImport"), request)
		require.NoError(t, err)
		require.Equal(t, importID, receipt.OperationID)
	}

	require.NoError(t, store.BindSessionCleanupIdentity(writeContext(t, store, epoch, "BindSessionCleanupIdentity"),
		space, name, "uid-long"))
	capture := record
	capture.SessionUID, capture.RuntimeSessionGeneration, capture.SourceOperationID = "uid-long", 1, captureID
	for range 2 {
		require.NoError(t, store.SaveSealedNativeSession(writeContext(t, store, epoch, "SaveSealedNativeSession"),
			storagev1.SaveSealedNativeSessionRequest{Record: capture, RequestDigest: testDigest("capture")}))
	}
	stored, err := store.GetSealedNativeSession(t.Context(), space, name, "uid-long")
	require.NoError(t, err)
	require.Equal(t, captureID, stored.SourceOperationID)
}
