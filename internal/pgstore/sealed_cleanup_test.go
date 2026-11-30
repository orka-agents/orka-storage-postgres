package pgstore_test

import (
	"testing"

	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
	"github.com/stretchr/testify/require"
)

// While a Session's cleanup is pending, its native state is neither read nor
// captured.
func TestAPendingCleanupFencesNativeState(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	record := importNative(t, store, epoch)
	require.NoError(t, store.BindSessionCleanupIdentity(writeContext(t, store, epoch, "BindSessionCleanupIdentity"),
		namespace, "native", "uid-native"))
	_, err := store.GetSealedNativeSession(t.Context(), namespace, "native", "uid-native")
	require.NoError(t, err, "the owner that binds an import reads it")

	prepareCleanup(t, store, epoch, cleanupIntent("native", "uid-native"))
	_, err = store.GetSealedNativeSession(t.Context(), namespace, "native", "uid-native")
	require.ErrorIs(t, err, storagev1.ErrConflict)
	capture := record
	capture.SessionUID, capture.RuntimeSessionGeneration, capture.SourceOperationID = "uid-native", 1, "capture-1"
	err = store.SaveSealedNativeSession(writeContext(t, store, epoch, "SaveSealedNativeSession"),
		storagev1.SaveSealedNativeSessionRequest{Record: capture, RequestDigest: testDigest("capture-1")})
	require.ErrorIs(t, err, storagev1.ErrConflict)
}

// An import never takes a name whose cleanup is pending or completed, even a
// transcript-only completion that a new Session could reuse.
func TestNativeImportRefusesACleanedUpName(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	prepareCleanup(t, store, epoch, cleanupIntent("pending", "uid-pending"))
	execSQL(t, store, `INSERT INTO session_cleanup_completions
		(namespace, session_name, session_uid, operation_id, operation_digest, completed_at)
		VALUES ($1, 'completed', '', 'delete-completed', $2, '2030-01-02T03:04:05.000000000Z')`,
		namespace, testDigest("delete-completed"))
	for _, name := range []string{"pending", "completed"} {
		_, err := store.StageSealedNativeSessionImport(writeContext(t, store, epoch, "StageSealedNativeSessionImport"),
			nativeImport(name, "import-"+name))
		require.ErrorIs(t, err, storagev1.ErrConflict, name)
		_, err = store.GetSessionType(t.Context(), namespace, name)
		require.ErrorIs(t, err, storagev1.ErrNotFound, name)
	}
}

// A completed cleanup removes the Session's native state and reserves its
// name as DeleteSession does, even when the completion itself leaves the
// name free.
func TestCompletingACleanupReservesANativeName(t *testing.T) {
	store := newDataset(t)
	epoch := advance(t, store)
	importNative(t, store, epoch)
	intent := cleanupIntent("native", "")
	prepareCleanup(t, store, epoch, intent)
	require.NoError(t, completeCleanup(t, store, epoch, intent))

	page, err := store.ListSealedNativeSessions(t.Context(), "", 10)
	require.NoError(t, err)
	require.Empty(t, page.Sessions)
	err = store.CreateSession(writeContext(t, store, epoch, "CreateSession"), &storagev1.SessionRecord{
		Namespace: namespace, Name: "native", SessionType: "task", CreatedAt: requestTime, UpdatedAt: requestTime,
	})
	require.ErrorIs(t, err, storagev1.ErrConflict)
}
