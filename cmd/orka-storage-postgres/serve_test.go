package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
	"github.com/orka-agents/orka/pkg/storage/v1/wire"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/credentials"

	"github.com/orka-agents/orka-storage-postgres/internal/pgstore"
	"github.com/orka-agents/orka-storage-postgres/internal/pgtest"
)

// describeCounter is a Store that counts its Describe calls.
type describeCounter struct {
	*pgstore.Store
	describes atomic.Int32
}

func (s *describeCounter) Describe(ctx context.Context) (storagev1.ProviderInfo, error) {
	s.describes.Add(1)
	return s.Store.Describe(ctx)
}

// bearerToken sends token as each call's bearer token.
type bearerToken string

func (b bearerToken) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	return map[string]string{"authorization": "Bearer " + string(b)}, nil
}

func (bearerToken) RequireTransportSecurity() bool { return true }

// The adapter gives adapterkit its description age, so the wire server
// admits reads that name the dataset on a recent description instead of
// describing the Store before each one.
func TestReadsReuseARecentDescription(t *testing.T) {
	require.Equal(t, 5*time.Second, descriptionMaxAge)
	dsn := pgtest.DSN(t)
	schema := pgtest.NewSchema(t, dsn)
	require.NoError(t, pgstore.Migrate(t.Context(), pgtest.Conn(t, dsn), schema))
	store, err := pgstore.New(pgstore.Config{
		Main: pgtest.Pool(t, dsn, schema, 4), Control: pgtest.Pool(t, dsn, schema, 2),
	})
	require.NoError(t, err)
	counter := &describeCounter{Store: store}

	dir := t.TempDir()
	certFile, keyFile := writeServingCertificate(t, dir)
	opts := options{
		address: freeAddress(t), probeAddress: freeAddress(t), certFile: certFile, keyFile: keyFile,
		bearerTokenDir: bearerTokenDir(t),
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- serve(ctx, opts, counter, slog.New(slog.NewTextHandler(io.Discard, nil))) }()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			require.NoError(t, err)
		case <-time.After(time.Minute):
			t.Error("the adapter did not stop")
		}
	})
	probe := &http.Client{Timeout: time.Second}
	require.Eventually(t, func() bool {
		return readyStatus(probe, "http://"+opts.probeAddress+"/readyz") == http.StatusOK
	}, 30*time.Second, 50*time.Millisecond, "the adapter reports ready")

	certificate, err := os.ReadFile(filepath.Clean(certFile))
	require.NoError(t, err)
	roots := x509.NewCertPool()
	require.True(t, roots.AppendCertsFromPEM(certificate))
	conn, err := wire.Dial("passthrough:///"+opts.address, wire.DialConfig{
		TransportCredentials: credentials.NewTLS(&tls.Config{MinVersion: tls.VersionTLS13, RootCAs: roots}),
		PerRPCCredentials:    bearerToken("client-token"),
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	info, server, err := wire.NewClient(conn, wire.ClientConfig{}).DescribeServer(t.Context())
	require.NoError(t, err)
	client := wire.NewClient(conn, wire.ClientConfig{
		Dataset: info.DatasetID, ServerRevision: int(server.ProtocolRevision), Limits: info.Limits,
	})

	// DescribeServer has just described the Store, so these reads come well
	// within the description age. A server without one describes before
	// every read.
	before := counter.describes.Load()
	for range 3 {
		_, err := client.ListArtifacts(t.Context(), storagev1.ArtifactOwner{Namespace: "tenant-a", TaskName: "task-1"})
		require.NoError(t, err)
	}
	require.LessOrEqual(t, counter.describes.Load()-before, int32(1), "reads reuse the recent description")
}
