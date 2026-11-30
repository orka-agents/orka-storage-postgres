package pgstore_test

import (
	"bytes"
	"strings"
	"testing"
	"time"

	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
	"github.com/stretchr/testify/require"

	"github.com/orka-agents/orka-storage-postgres/internal/pgstore"
)

// opaqueBytes are sealed bytes no text type could hold: a NUL, invalid
// UTF-8 and every byte value.
func opaqueBytes(label string) []byte {
	value := []byte{0, 0xff, 0xfe, 0xc3, 0x28}
	for b := range 256 {
		value = append(value, byte(b))
	}
	return append(value, label...)
}

func testDigest(label string) string {
	return storagev1.CanonicalBytesDigest([]byte(label))
}

// importNative stages a native import that creates the Session "native".
func importNative(t *testing.T, store *pgstore.Store, epoch storagev1.ControllerEpochFence) storagev1.SealedNativeSession {
	t.Helper()
	request := nativeImport("native", "import-native")
	_, err := store.StageSealedNativeSessionImport(writeContext(t, store, epoch, "StageSealedNativeSessionImport"), request)
	require.NoError(t, err)
	return request.Record
}

func nativeImport(name, operation string) storagev1.StageSealedNativeSessionImportRequest {
	record := storagev1.SealedNativeSession{
		Namespace: namespace, SessionName: name, RecordDigest: testDigest("record " + name),
		DataDigest: testDigest("data " + name), SourceOperationID: operation,
		Nonce: opaqueBytes("nonce"), Ciphertext: opaqueBytes("ciphertext"),
	}
	return storagev1.StageSealedNativeSessionImportRequest{
		Record: record,
		Receipt: storagev1.NativeSessionImportReceipt{
			Namespace: namespace, SessionName: name, OperationID: operation, RequestDigest: testDigest("request " + operation),
			DataDigest: record.DataDigest, ProviderSessionID: "provider-" + name, CreatedAt: requestTime,
		},
	}
}

// Sealed bytes are stored and returned exactly, whatever they hold.
func TestSealedBytesRoundTripExactly(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	snapshot := storagev1.SealedAgentExecutionSnapshot{
		Key:           storagev1.AgentExecutionSnapshotKey{TaskUID: "task-uid", Digest: testDigest("snapshot")},
		SchemaVersion: 1, Nonce: opaqueBytes("nonce"), Ciphertext: opaqueBytes("ciphertext"), CreatedAt: requestTime,
	}
	require.NoError(t, store.CreateSealedAgentExecutionSnapshot(
		writeContext(t, store, epoch, "CreateSealedAgentExecutionSnapshot"), snapshot))
	got, err := store.GetSealedAgentExecutionSnapshot(t.Context(), snapshot.Key)
	require.NoError(t, err)
	require.True(t, bytes.Equal(snapshot.Nonce, got.Nonce))
	require.True(t, bytes.Equal(snapshot.Ciphertext, got.Ciphertext))

	record := importNative(t, store, epoch)
	native, err := store.GetSealedNativeSession(t.Context(), namespace, "native", "")
	require.NoError(t, err)
	require.True(t, bytes.Equal(record.Nonce, native.Nonce))
	require.True(t, bytes.Equal(record.Ciphertext, native.Ciphertext))
}

// The contract's bounds: a sealed page holds 1 through
// MaxSealedRecordPageSize records, and a native record's identifiers are at
// most MaxControlIdentifierBytes.
func TestSealedRecordBounds(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	for _, limit := range []int{0, -1, storagev1.MaxSealedRecordPageSize + 1} {
		_, err := store.ListSealedAgentExecutionSnapshots(t.Context(), "", limit)
		require.ErrorIs(t, err, storagev1.ErrValidation, "limit %d", limit)
		_, err = store.ListSealedNativeSessions(t.Context(), "", limit)
		require.ErrorIs(t, err, storagev1.ErrValidation, "limit %d", limit)
	}
	_, err := store.ListSealedAgentExecutionSnapshots(t.Context(), "", storagev1.MaxSealedRecordPageSize)
	require.NoError(t, err)
	_, err = store.ListSealedNativeSessions(t.Context(), "", storagev1.MaxSealedRecordPageSize)
	require.NoError(t, err)

	long := strings.Repeat("n", storagev1.MaxControlIdentifierBytes+1)
	request := nativeImport(long, "import-long")
	_, err = store.StageSealedNativeSessionImport(writeContext(t, store, epoch, "StageSealedNativeSessionImport"), request)
	require.ErrorIs(t, err, storagev1.ErrValidation)
	_, err = store.ListAgentExecutionSnapshotMetadataBefore(t.Context(), time.Time{})
	require.ErrorIs(t, err, storagev1.ErrValidation)
}

// A staged import carries no runtime ownership, and its receipt must
// describe the staged record.
func TestNativeImportValidation(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	for name, mutate := range map[string]func(*storagev1.StageSealedNativeSessionImportRequest){
		"message count": func(r *storagev1.StageSealedNativeSessionImportRequest) {
			r.Record.MessageCount, r.Record.ThroughMessageID = 1, "m"
		},
		"receipt namespace": func(r *storagev1.StageSealedNativeSessionImportRequest) { r.Receipt.Namespace = "other" },
		"receipt name":      func(r *storagev1.StageSealedNativeSessionImportRequest) { r.Receipt.SessionName = "other" },
		"receipt operation": func(r *storagev1.StageSealedNativeSessionImportRequest) { r.Receipt.OperationID = "other" },
		"receipt data":      func(r *storagev1.StageSealedNativeSessionImportRequest) { r.Receipt.DataDigest = testDigest("other") },
		"request digest":    func(r *storagev1.StageSealedNativeSessionImportRequest) { r.Receipt.RequestDigest = "plain" },
		"creation time":     func(r *storagev1.StageSealedNativeSessionImportRequest) { r.Receipt.CreatedAt = time.Time{} },
	} {
		request := nativeImport("invalid", "import-invalid")
		mutate(&request)
		_, err := store.StageSealedNativeSessionImport(writeContext(t, store, epoch, "StageSealedNativeSessionImport"), request)
		require.ErrorIs(t, err, storagev1.ErrValidation, name)
	}
	page, err := store.ListSealedNativeSessions(t.Context(), "", 10)
	require.NoError(t, err)
	require.Empty(t, page.Sessions)
}

// An import never takes a gateway Session.
func TestNativeImportRefusesAGatewaySession(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	require.NoError(t, store.CreateSession(writeContext(t, store, epoch, "CreateSession"), &storagev1.SessionRecord{
		Namespace: namespace, Name: "gateway", SessionType: storagev1.SessionTypeGateway, CreatedAt: requestTime, UpdatedAt: requestTime,
	}))
	_, err := store.StageSealedNativeSessionImport(writeContext(t, store, epoch, "StageSealedNativeSessionImport"),
		nativeImport("gateway", "import-gateway"))
	require.ErrorIs(t, err, storagev1.ErrGatewayOwnedSession)
}

// A Session with native state takes no Task lock, transcript write or chat
// turn: its checkpoint boundary moves only through native continuity.
func TestNativeSessionRefusesLegacyWrites(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	importNative(t, store, epoch)

	err := store.AcquireLock(writeContext(t, store, epoch, "AcquireLock"), namespace, "native", "task-a", "uid-a", requestTime)
	require.ErrorIs(t, err, storagev1.ErrValidation)
	messages := []storagev1.SessionMessage{{ID: "m1", Role: "user", Content: "hello"}}
	err = store.AppendMessages(writeContext(t, store, epoch, "AppendMessages"), namespace, "native", messages)
	require.ErrorIs(t, err, storagev1.ErrValidation)
	err = store.AppendMessagesWithLock(writeContext(t, store, epoch, "AppendMessagesWithLock"), storagev1.SessionOwnerWrite{
		Namespace: namespace, Name: "native", OwnerName: "task-a", OwnerUID: "uid-a", Now: requestTime,
	}, messages)
	require.ErrorIs(t, err, storagev1.ErrValidation)
	_, err = store.AcquireChatTurn(writeContext(t, store, epoch, "AcquireChatTurn"), storagev1.AcquireChatTurnRequest{
		Session: &storagev1.SessionRecord{Namespace: namespace, Name: "native", SessionType: storagev1.SessionTypeChat},
		TurnID:  "turn-1", Now: requestTime, ExpiresAt: requestTime.Add(time.Minute),
	})
	require.ErrorIs(t, err, storagev1.ErrConflict)

	session, err := store.GetSession(t.Context(), namespace, "native")
	require.NoError(t, err)
	require.Empty(t, session.ActiveTask)
	require.Empty(t, session.Messages)
	_, err = store.GetSealedNativeSession(t.Context(), namespace, "native", "")
	require.NoError(t, err, "the record still covers the transcript")
}

// Deleting a Session with native state removes the state and reserves the
// name: no Session of that name is created again.
func TestDeletingANativeSessionReservesItsName(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	importNative(t, store, epoch)
	require.NoError(t, store.DeleteSession(writeContext(t, store, epoch, "DeleteSession"), namespace, "native", requestTime))

	_, err := store.GetSealedNativeSession(t.Context(), namespace, "native", "")
	require.ErrorIs(t, err, storagev1.ErrNotFound)
	page, err := store.ListSealedNativeSessions(t.Context(), "", 10)
	require.NoError(t, err)
	require.Empty(t, page.Sessions)

	err = store.CreateSession(writeContext(t, store, epoch, "CreateSession"), &storagev1.SessionRecord{
		Namespace: namespace, Name: "native", SessionType: "task", CreatedAt: requestTime, UpdatedAt: requestTime,
	})
	require.ErrorIs(t, err, storagev1.ErrConflict)
	_, err = store.AcquireChatTurn(writeContext(t, store, epoch, "AcquireChatTurn"), storagev1.AcquireChatTurnRequest{
		Session: &storagev1.SessionRecord{Namespace: namespace, Name: "native", SessionType: storagev1.SessionTypeChat},
		TurnID:  "turn-1", Now: requestTime, ExpiresAt: requestTime.Add(time.Minute),
	})
	require.ErrorIs(t, err, storagev1.ErrConflict)
	_, err = store.StageSealedNativeSessionImport(writeContext(t, store, epoch, "StageSealedNativeSessionImport"),
		nativeImport("native", "import-again"))
	require.ErrorIs(t, err, storagev1.ErrConflict)
	_, err = store.GetSessionType(t.Context(), namespace, "native")
	require.ErrorIs(t, err, storagev1.ErrNotFound, "nothing recreated the Session")

	// A Session deleted without native state leaves its name free.
	createSession(t, store, epoch, "plain")
	require.NoError(t, store.DeleteSession(writeContext(t, store, epoch, "DeleteSession"), namespace, "plain", requestTime))
	createSession(t, store, epoch, "plain")
}

// A chat turn that reaches a native Session's name behind its deletion finds
// the name reserved, not a free name to create a Session under.
func TestChatTurnBehindANativeDeletionFindsTheNameReserved(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	importNative(t, store, epoch)

	deleteCtx := writeContext(t, store, epoch, "DeleteSession")
	acquireCtx := writeContext(t, store, epoch, "AcquireChatTurn")
	release := holdReceipts(t, store)
	deleted := inBackground(func() error { return store.DeleteSession(deleteCtx, namespace, "native", requestTime) })
	waitForLockWaiter(t, store, "INSERT INTO operation_receipts")
	acquired := inBackground(func() error {
		_, err := store.AcquireChatTurn(acquireCtx, storagev1.AcquireChatTurnRequest{
			Session: &storagev1.SessionRecord{Namespace: namespace, Name: "native", SessionType: storagev1.SessionTypeChat},
			TurnID:  "turn-1", Now: requestTime, ExpiresAt: requestTime.Add(time.Minute),
		})
		return err
	})
	waitUntilBlockedOrDone(t, store, "sessions", func() bool { return len(acquired) > 0 })
	release()

	require.NoError(t, <-deleted)
	require.ErrorIs(t, <-acquired, storagev1.ErrConflict)
	_, err := store.GetSessionType(t.Context(), namespace, "native")
	require.ErrorIs(t, err, storagev1.ErrNotFound)
}

// Two imports of one name under different operations: one creates the
// Session, the other is refused, whichever commits first.
func TestConcurrentImportsOfOneNameCreateItOnce(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	const writers = 8
	results := make([]<-chan error, writers)
	for i := range writers {
		ctx := writeContext(t, store, epoch, "StageSealedNativeSessionImport")
		request := nativeImport("contested", "import-"+string(rune('a'+i)))
		results[i] = inBackground(func() error {
			_, err := store.StageSealedNativeSessionImport(ctx, request)
			return err
		})
	}
	succeeded := 0
	for i := range writers {
		err := <-results[i]
		if err == nil {
			succeeded++
			continue
		}
		require.ErrorIs(t, err, storagev1.ErrConflict)
	}
	require.Equal(t, 1, succeeded)
}
