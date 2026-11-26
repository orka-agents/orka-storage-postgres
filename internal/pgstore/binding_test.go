package pgstore_test

import (
	"testing"

	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
	"github.com/stretchr/testify/require"
)

// A network provider refuses an embedded binding as invalid, even when the
// rest of the request matches the stored binding or names another
// installation.
func TestEmbeddedBindingIsRefusedBeforeTheStoredBinding(t *testing.T) {
	store := newDataset(t)
	info, err := store.Describe(t.Context())
	require.NoError(t, err)
	request := storagev1.BindDatasetRequest{
		DatasetID: info.DatasetID, InstallationID: installation, RecordUID: "record-a", SwitchGeneration: 1,
		Mode: storagev1.BindFresh,
	}
	_, err = store.BindDataset(t.Context(), request)
	require.NoError(t, err)

	request.Mode = storagev1.BindEmbedded
	_, err = store.BindDataset(t.Context(), request)
	require.ErrorIs(t, err, storagev1.ErrValidation)

	request.InstallationID = "installation-b"
	_, err = store.BindDataset(t.Context(), request)
	require.ErrorIs(t, err, storagev1.ErrValidation)
	require.NotErrorIs(t, err, storagev1.ErrConflict)
}
