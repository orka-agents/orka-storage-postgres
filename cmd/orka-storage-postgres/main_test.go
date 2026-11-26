package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
	"github.com/stretchr/testify/require"

	"github.com/orka-agents/orka-storage-postgres/internal/pgstore"
)

// refusingCredential fails every token request, so no test signs in with
// whatever Azure identity the machine running it has.
type refusingCredential struct{ t *testing.T }

func (c refusingCredential) GetToken(context.Context, policy.TokenRequestOptions) (azcore.AccessToken, error) {
	c.t.Error("a test requested an Entra ID token")
	return azcore.AccessToken{}, errors.New("tests do not request Entra ID tokens")
}

// noTokens replaces the Entra ID credential with refusingCredential for the
// rest of the test.
func noTokens(t *testing.T) {
	t.Helper()
	previous := newCredential
	newCredential = func() (azcore.TokenCredential, error) { return refusingCredential{t: t}, nil }
	t.Cleanup(func() { newCredential = previous })
}

func TestOptionsAreValidated(t *testing.T) {
	noTokens(t)
	for name, args := range map[string][]string{
		"no database":        {},
		"unknown migrate":    {"--database-url", "postgres://localhost/orka", "--migrate", "sometimes"},
		"no connections":     {"--database-url", "postgres://localhost/orka", "--max-conns", "0"},
		"extra arguments":    {"--database-url", "postgres://localhost/orka", "serve"},
		"unknown flag":       {"--database-url", "postgres://localhost/orka", "--unknown"},
		"migrate, no flags":  {"migrate"},
		"unknown durability": {"--database-url", "postgres://localhost/orka", "--durability", "async-replicated"},
	} {
		t.Run(name, func(t *testing.T) {
			_, _, err := parseOptions(args, io.Discard)
			require.Error(t, err)
		})
	}
	command, opts, err := parseOptions([]string{"migrate", "--database-url", "postgres://localhost/orka", "--schema", "s"}, io.Discard)
	require.NoError(t, err)
	require.Equal(t, "migrate", command)
	require.Equal(t, "s", opts.schema)
	require.Equal(t, "entra", opts.auth, "Entra ID is the default sign-in")
}

// The connection string comes from the environment when the flag is not
// given, and a flag error never prints it, since it might carry a secret.
func TestTheDatabaseURLFromTheEnvironmentIsNeverPrinted(t *testing.T) {
	const fromEnv = "postgres://adapter@localhost/orka?application_name=from-env"
	t.Setenv(databaseURLEnv, fromEnv)
	_, opts, err := parseOptions(nil, io.Discard)
	require.NoError(t, err)
	require.Equal(t, fromEnv, opts.databaseURL)
	_, opts, err = parseOptions([]string{"--database-url", "postgres://adapter@localhost/flag"}, io.Discard)
	require.NoError(t, err)
	require.Equal(t, "postgres://adapter@localhost/flag", opts.databaseURL, "the flag wins over the environment")

	var usage strings.Builder
	_, _, err = parseOptions([]string{"--unknown"}, &usage)
	require.Error(t, err)
	require.NotContains(t, usage.String(), "from-env")
}

func TestPasswordAuthenticationNeedsAFile(t *testing.T) {
	_, err := connectionOptions(options{schema: "orka", auth: "password"})
	require.ErrorContains(t, err, "--password-file")
	_, err = connectionOptions(options{schema: "orka", auth: "entra", passwordFile: "/secret"})
	require.ErrorContains(t, err, "--password-file is only for --auth=password")
	_, err = connectionOptions(options{schema: "orka", auth: "token"})
	require.Error(t, err)
}

// An adapter that does not implement the whole contract refuses to serve
// unless told otherwise, before it migrates or opens any connection.
func TestAnIncompleteAdapterDoesNotServe(t *testing.T) {
	password := filepath.Join(t.TempDir(), "password")
	require.NoError(t, os.WriteFile(password, []byte("secret\n"), 0o600))
	for _, migrate := range []string{"auto", "off"} {
		err := run(t.Context(), []string{
			"--database-url", "postgres://adapter@127.0.0.1:1/orka", "--auth", "password", "--password-file", password,
			"--migrate", migrate,
		}, io.Discard, slog.New(slog.DiscardHandler))
		require.ErrorContains(t, err, "--allow-incomplete", "--migrate=%s", migrate)
	}
}

// An incomplete build served with --allow-incomplete fails its health check,
// so its readiness probe stays down and no client takes it for a working
// provider.
func TestAnIncompleteBuildIsNeverHealthy(t *testing.T) {
	require.False(t, pgstore.Complete())
	served := servedStore(nil)
	require.ErrorIs(t, served.HealthCheck(t.Context()), storagev1.ErrIncompatible)
	require.ErrorContains(t, served.HealthCheck(t.Context()), "only in part")
}

// Under Entra sign-in, a password from the connection string's environment
// is refused, not dropped, on the migration connection and on the pools,
// before any token is requested or connection made.
func TestEntraSignInRefusesAPassword(t *testing.T) {
	noTokens(t)
	t.Setenv("PGPASSWORD", "placeholder")
	dsn := "postgres://adapter@127.0.0.1:1/orka?sslmode=verify-full"
	logger := slog.New(slog.DiscardHandler)
	err := run(t.Context(), []string{"migrate", "--database-url", dsn}, io.Discard, logger)
	require.ErrorContains(t, err, "takes no password")
	err = run(t.Context(), []string{"--database-url", dsn, "--migrate", "off", "--allow-incomplete"}, io.Discard, logger)
	require.ErrorContains(t, err, "takes no password")
}
