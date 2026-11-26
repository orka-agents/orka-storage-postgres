package pgstore_test

import (
	"testing"
	"time"

	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
	"github.com/stretchr/testify/require"

	"github.com/orka-agents/orka-storage-postgres/internal/pgstore"
)

const installation = "installation-a"

// advanceRequest moves the dataset's controller epoch to epoch, held by
// holder.
func advanceRequest(t *testing.T, store *pgstore.Store, epoch int64, holder string) storagev1.AdvanceControllerEpochRequest {
	t.Helper()
	info, err := store.Describe(t.Context())
	require.NoError(t, err)
	now := time.Now().UTC()
	return storagev1.AdvanceControllerEpochRequest{
		DatasetID: info.DatasetID, InstallationID: installation,
		Epoch: storagev1.ControllerEpoch{
			Name: storagev1.DefaultControllerEpochName, Epoch: epoch, HolderID: holder,
			RequestDigest: storagev1.CanonicalBytesDigest([]byte(holder)), Version: epoch,
			AcquiredAt: now, UpdatedAt: now,
		},
	}
}
