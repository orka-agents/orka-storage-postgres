package pgstore_test

import (
	"slices"
	"testing"

	"github.com/orka-agents/orka/pkg/storage/v1/wire"
	"github.com/orka-agents/orka/pkg/storage/v1/wire/wiretest"
	"github.com/stretchr/testify/require"

	"github.com/orka-agents/orka-storage-postgres/internal/pgstore"
)

// The wire server declares in Describe every wired family the Store
// implements in full, and withholds each family with a method it has not
// ported yet: so far the Gateway delivery and cleanup families and the
// security scan, finding and scan ingestion families.
func TestDescribeDeclaresTheImplementedFamilies(t *testing.T) {
	store := newDataset(t)
	conn := wiretest.Dial(t, wire.ServerConfig{State: store, Artifacts: store})
	_, server, err := wire.NewClient(conn, wire.ClientConfig{}).DescribeServer(t.Context())
	require.NoError(t, err)
	require.EqualValues(t, wire.ProtocolRevision, server.ProtocolRevision)

	withheld := slices.DeleteFunc(wire.WiredFamilies(), func(family string) bool {
		return slices.Contains(server.Families, family)
	})
	require.Equal(t, []string{
		"GatewayDeliveryStore", "GatewaySessionCleanupCandidateStore",
		"GatewayTaskCleanupReceiptMaintenanceStore", "GatewayTaskCleanupReceiptStore",
		"ScanIngestionStore", "SecurityFindingStore", "SecurityScanStore",
	}, withheld, "declared: %v", server.Families)
	require.Contains(t, server.Families, "GatewayEventStore")
	require.Contains(t, server.Families, "OutboxPersistenceStore")
	require.Contains(t, server.Families, "OutboxBacklogReader")
	require.NotEmpty(t, pgstore.UnimplementedMethods(), "the Store still stubs the methods of the withheld families")
}
