package pgstore_test

import (
	"regexp"
	"strings"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
	"github.com/orka-agents/orka/pkg/storage/v1/storagetest"
	"github.com/orka-agents/orka/pkg/storage/v1/wire/wiretest"
	"github.com/stretchr/testify/require"

	"github.com/orka-agents/orka-storage-postgres/internal/pgstore"
	"github.com/orka-agents/orka-storage-postgres/internal/pgtest"
)

// datasetLocation is where a provider's dataset lives, so the durability
// harness can open it again.
type datasetLocation struct {
	dsn    string
	schema string
}

var locations sync.Map // *pgstore.Store -> datasetLocation

// openStore opens a provider over an existing dataset, with pools
// configured as the adapter configures its own, then by each configure
// function.
func openStore(t *testing.T, location datasetLocation, configure ...func(*pgxpool.Config)) *pgstore.Store {
	t.Helper()
	store, err := pgstore.New(pgstore.Config{
		Main:    pgtest.Pool(t, location.dsn, location.schema, 4, configure...),
		Control: pgtest.Pool(t, location.dsn, location.schema, 2, configure...),
	})
	require.NoError(t, err)
	locations.Store(store, location)
	t.Cleanup(func() { locations.Delete(store) })
	return store
}

// newDataset migrates a new schema and opens a provider over it.
func newDataset(t *testing.T, configure ...func(*pgxpool.Config)) *pgstore.Store {
	t.Helper()
	dsn := pgtest.DSN(t)
	schema := pgtest.NewSchema(t, dsn)
	require.NoError(t, pgstore.Migrate(t.Context(), pgtest.Conn(t, dsn), schema))
	return openStore(t, datasetLocation{dsn: dsn, schema: schema}, configure...)
}

// conformanceDataset is the suite's factory: a provider over a new dataset,
// for the cases this layer has ported.
func conformanceDataset(t *testing.T) *pgstore.Store {
	t.Helper()
	skipUnported(t)
	return newDataset(t)
}

// skipUnported skips a suite case outside the ported cases, or one that
// waits for a family not ported yet.
func skipUnported(t *testing.T) {
	t.Helper()
	_, name, _ := strings.Cut(t.Name(), "/")
	if !portedCases.MatchString(name) || waitingCases.MatchString(name) {
		t.Skip("not ported yet")
	}
}

// portedCases matches the names of the suite cases, below the top-level
// test, that the provider serves so far.
var portedCases = regexp.MustCompile(`^(` + strings.Join(ported, "|") + `)`)

// waitingCases matches the cases of ported families that need a family not
// ported yet.
var waitingCases = regexp.MustCompile(`^(` + strings.Join(waiting, "|") + `)`)

// harnesses are the optional suite harnesses. The maintenance harness moves
// the dataset to migrating and back as Migrate does. A restart opens new
// pools and a new provider over the same schema; the adapter declares no
// automatic failover.
func harnesses() []storagetest.Option {
	return []storagetest.Option{
		storagetest.WithMaintenance(storagetest.MaintenanceHarness{
			Enter: func(t *testing.T, provider storagev1.ProviderDescriber) {
				require.NoError(t, pgstore.SetDatasetStateForTest(t.Context(), provider.(*pgstore.Store), storagev1.DatasetMigrating))
			},
			Exit: func(t *testing.T, provider storagev1.ProviderDescriber) {
				require.NoError(t, pgstore.SetDatasetStateForTest(t.Context(), provider.(*pgstore.Store), storagev1.DatasetReady))
			},
			// Every write is refused while the dataset is migrating,
			// including IsLocked, which the suite reads through.
			RefusesReadingWrites: true,
		}),
		storagetest.WithDurability(storagetest.DurabilityHarness{
			Restart: func(t *testing.T, provider storagev1.ProviderDescriber) storagev1.ProviderDescriber {
				t.Helper()
				location, ok := locations.Load(provider)
				require.True(t, ok, "the restarted provider came from this suite")
				return openStore(t, location.(datasetLocation))
			},
		}),
	}
}

func TestStateConformance(t *testing.T) {
	storagetest.RunState(t, func(t *testing.T) storagev1.StateProvider {
		return conformanceDataset(t)
	}, append(harnesses(), storagetest.Parallel())...)
}

func TestArtifactConformance(t *testing.T) {
	storagetest.RunArtifacts(t, func(t *testing.T) storagev1.ArtifactProvider {
		return conformanceDataset(t)
	}, append(harnesses(), storagetest.Parallel())...)
}

// The suite runs again with the families that have wire RPCs served over a
// TLS gRPC loopback by Orka's server library and called through its client.
// The server recomputes each write's request digest, as a transport across a
// process boundary does.
func TestStateConformanceOverWire(t *testing.T) {
	storagetest.RunState(t, func(t *testing.T) storagev1.StateProvider {
		return wiretest.State(t, conformanceDataset(t))
	}, storagetest.Parallel(), storagetest.RecomputesRequestDigests(wiretest.Methods()...))
}

func TestArtifactConformanceOverWire(t *testing.T) {
	storagetest.RunArtifacts(t, func(t *testing.T) storagev1.ArtifactProvider {
		return wiretest.Artifacts(t, conformanceDataset(t))
	}, storagetest.Parallel(), storagetest.RecomputesRequestDigests(wiretest.ArtifactsMethods()...))
}
