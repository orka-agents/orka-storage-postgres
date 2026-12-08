// Command orka-storage-postgres serves Orka's orka.storage.v1 contract from
// PostgreSQL as a separately deployed storage adapter.
//
// It migrates the dataset schema, opens its connection pools and serves both
// contract parts with Orka's adapterkit: TLS, client authentication, limits
// per call class, and health, readiness and metrics endpoints.
//
//	orka-storage-postgres [flags]          migrate (unless --migrate=off) and serve
//	orka-storage-postgres migrate [flags]  migrate and exit
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azidentity"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
	"github.com/orka-agents/orka/pkg/storage/v1/wire/adapterkit"

	"github.com/orka-agents/orka-storage-postgres/internal/pgconn"
	"github.com/orka-agents/orka-storage-postgres/internal/pgstore"
)

// version is set at build time.
var version = "dev"

const (
	adapterName    = "orka-storage-postgres"
	serveCommand   = "serve"
	migrateCommand = "migrate"
	migrateAuto    = "auto"
	migrateOff     = "off"
	// databaseURLEnv holds the connection string when --database-url is
	// not given.
	databaseURLEnv = "ORKA_STORAGE_POSTGRES_DATABASE_URL"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()
	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	if err := run(ctx, os.Args[1:], os.Stderr, logger); err != nil {
		logger.Error("orka-storage-postgres stopped", "error", err)
		os.Exit(1)
	}
}

// listFlag collects a repeatable flag.
type listFlag []string

func (l *listFlag) String() string { return strings.Join(*l, ",") }

func (l *listFlag) Set(value string) error {
	*l = append(*l, value)
	return nil
}

type options struct {
	databaseURL     string
	schema          string
	auth            string
	passwordFile    string
	durability      string
	migrate         string
	maxConns        int
	controlMaxConns int
	allowIncomplete bool

	address        string
	probeAddress   string
	certFile       string
	keyFile        string
	bearerTokenDir string
	saAudiences    listFlag
	saAccounts     listFlag
	clientCAFile   string
	clientURIs     listFlag
	clientDNSNames listFlag
	passwordHosts  listFlag
}

func parseOptions(args []string, output io.Writer) (command string, opts options, err error) {
	command = serveCommand
	if len(args) > 0 && args[0] == migrateCommand {
		command, args = migrateCommand, args[1:]
	}
	flags := flag.NewFlagSet(adapterName, flag.ContinueOnError)
	flags.SetOutput(output)
	// The environment is read after parsing, not as the flag's default, so
	// usage output never prints a connection string that may carry a secret.
	flags.StringVar(&opts.databaseURL, "database-url", "",
		"PostgreSQL connection string, without a password; --auth=entra needs sslmode=verify-full "+
			"(default $"+databaseURLEnv+")")
	flags.StringVar(&opts.schema, "schema", "orka", "schema that holds the dataset")
	flags.StringVar(&opts.auth, "auth", string(pgconn.AuthEntra), "how to sign in to PostgreSQL: entra or password")
	flags.StringVar(&opts.passwordFile, "password-file", "", "file holding the password, for --auth=password")
	flags.StringVar(&opts.durability, "durability", string(storagev1.DurabilityLocalFsync),
		"durability class the server supports: local-fsync; synchronous-replicated for a server with synchronous high "+
			"availability; local-buffered for a development server that does not sync its commits")
	flags.StringVar(&opts.migrate, "migrate", migrateAuto, "migrate the dataset schema before serving: auto or off")
	flags.IntVar(&opts.maxConns, "max-conns", 16, "connections in the main pool")
	flags.IntVar(&opts.controlMaxConns, "control-max-conns", 2, "connections reserved for health and ownership calls")
	flags.BoolVar(&opts.allowIncomplete, "allow-incomplete", false,
		"serve although the adapter does not implement every contract method yet; for development only")
	flags.StringVar(&opts.address, "address", adapterkit.DefaultAddress, "storage listen address")
	flags.StringVar(&opts.probeAddress, "probe-address", adapterkit.DefaultProbeAddress, "health, readiness and metrics listen address")
	flags.StringVar(&opts.certFile, "tls-cert-file", "", "PEM serving certificate with its chain")
	flags.StringVar(&opts.keyFile, "tls-key-file", "", "PEM serving private key")
	flags.StringVar(&opts.bearerTokenDir, "bearer-token-dir", "", "directory of accepted client bearer tokens (files named token*)")
	flags.Var(&opts.saAudiences, "sa-token-audience",
		"audience a client's Kubernetes ServiceAccount token must carry; repeatable. With --sa-token-allowed-service-account, "+
			"the adapter verifies client tokens with the TokenReview API instead of --bearer-token-dir")
	flags.Var(&opts.saAccounts, "sa-token-allowed-service-account",
		"ServiceAccount, as system:serviceaccount:<namespace>:<name>, whose token a client may present; repeatable")
	flags.StringVar(&opts.clientCAFile, "client-ca-file", "", "PEM CA bundle for mTLS client certificates")
	flags.Var(&opts.clientURIs, "allowed-client-uri", "URI SAN an mTLS client may present; repeatable")
	flags.Var(&opts.clientDNSNames, "allowed-client-dns-name", "DNS SAN an mTLS client may present; repeatable")
	flags.Var(&opts.passwordHosts, "password-host",
		"host besides loopback addresses and Unix sockets that --auth=password may reach, such as a CI database; repeatable")
	if err := flags.Parse(args); err != nil {
		return "", options{}, err
	}
	if opts.databaseURL == "" {
		opts.databaseURL = os.Getenv(databaseURLEnv)
	}
	if flags.NArg() > 0 {
		return "", options{}, fmt.Errorf("unexpected arguments: %s", strings.Join(flags.Args(), " "))
	}
	switch {
	case opts.databaseURL == "":
		return "", options{}, errors.New("--database-url is required")
	case opts.migrate != migrateAuto && opts.migrate != migrateOff:
		return "", options{}, fmt.Errorf("--migrate must be auto or off, not %q", opts.migrate)
	case opts.maxConns < 1 || opts.controlMaxConns < 1:
		return "", options{}, errors.New("--max-conns and --control-max-conns must be at least 1")
	}
	switch storagev1.DurabilityClass(opts.durability) {
	case storagev1.DurabilityLocalFsync, storagev1.DurabilitySynchronousReplicated, storagev1.DurabilityLocalBuffered:
	default:
		return "", options{}, fmt.Errorf("--durability must be %s, %s or %s, not %q", storagev1.DurabilityLocalFsync,
			storagev1.DurabilitySynchronousReplicated, storagev1.DurabilityLocalBuffered, opts.durability)
	}
	return command, opts, nil
}

func run(ctx context.Context, args []string, output io.Writer, logger *slog.Logger) error {
	command, opts, err := parseOptions(args, output)
	if err != nil {
		return err
	}
	connOptions, err := connectionOptions(opts)
	if err != nil {
		return err
	}
	// A build that will not serve leaves the dataset as it is.
	if command == serveCommand && !pgstore.Complete() && !opts.allowIncomplete {
		return fmt.Errorf("this build implements the storage contract only in part (%d methods missing); "+
			"it serves only with --allow-incomplete", len(pgstore.UnimplementedMethods()))
	}
	if command == migrateCommand || opts.migrate == migrateAuto {
		if err := migrate(ctx, opts, connOptions); err != nil {
			return err
		}
		logger.Info("dataset schema is current", "schema", opts.schema, "version", pgstore.SchemaVersion())
	}
	if command == migrateCommand {
		return nil
	}
	mainPool, err := openPool(ctx, opts, connOptions, opts.maxConns)
	if err != nil {
		return err
	}
	defer mainPool.Close()
	controlPool, err := openPool(ctx, opts, connOptions, opts.controlMaxConns)
	if err != nil {
		return err
	}
	defer controlPool.Close()
	store, err := pgstore.New(pgstore.Config{
		Main: mainPool, Control: controlPool, Durability: storagev1.DurabilityClass(opts.durability),
	})
	if err != nil {
		return err
	}
	info, err := store.Describe(ctx)
	if err != nil {
		return fmt.Errorf("describe the dataset: %w", err)
	}
	if string(info.Durability) != opts.durability {
		return fmt.Errorf("the server's settings support durability class %s, not the declared %s", info.Durability, opts.durability)
	}
	logger.Info("serving", "dataset", info.DatasetID, "schema", opts.schema, "durability", info.Durability,
		"incarnation", info.Incarnation, "version", version)
	// An incomplete build reports ready like a complete one: a client that
	// calls a method it does not implement gets ErrIncompatible, and the log
	// names those methods.
	if missing := pgstore.UnimplementedMethods(); len(missing) > 0 {
		logger.Warn("serving an incomplete build: the methods listed return ErrIncompatible",
			"missing", len(missing), "methods", missing)
	}
	return serve(ctx, opts, store, logger)
}

// descriptionMaxAge is how old a description of the dataset may be for the
// wire server to admit a read that names the dataset on it, instead of
// describing the Store first. The dataset changes under the adapter only by
// an operator's switch, which the controller's hold fences, and every
// transaction reads the dataset row again.
const descriptionMaxAge = 5 * time.Second

// provider is what the adapter serves: both parts of the contract, from
// one Store.
type provider interface {
	storagev1.StateProvider
	storagev1.ArtifactProvider
}

// serve serves store over the wire until ctx ends, as opts configure it.
func serve(ctx context.Context, opts options, store provider, logger *slog.Logger) error {
	return adapterkit.Serve(ctx, adapterkit.Config{
		State:                 store,
		Artifacts:             store,
		AdapterName:           adapterName,
		AdapterVersion:        version,
		Address:               opts.address,
		ProbeAddress:          opts.probeAddress,
		CertFile:              opts.certFile,
		KeyFile:               opts.keyFile,
		BearerTokenDir:        opts.bearerTokenDir,
		ServiceAccountTokens:  serviceAccountTokens(opts),
		ClientCAFile:          opts.clientCAFile,
		AllowedClientURIs:     opts.clientURIs,
		AllowedClientDNSNames: opts.clientDNSNames,
		DescriptionMaxAge:     descriptionMaxAge,
		Logger:                logger,
	})
}

// serviceAccountTokens returns the Kubernetes ServiceAccount token
// authentication the flags ask for, or nil when they ask for none.
// adapterkit validates it with the rest of its configuration.
func serviceAccountTokens(opts options) *adapterkit.ServiceAccountTokens {
	if len(opts.saAudiences) == 0 && len(opts.saAccounts) == 0 {
		return nil
	}
	return &adapterkit.ServiceAccountTokens{Audiences: opts.saAudiences, AllowedServiceAccounts: opts.saAccounts}
}

func connectionOptions(opts options) (pgconn.Options, error) {
	connOptions := pgconn.Options{
		Schema: opts.schema, ApplicationName: adapterName, Auth: pgconn.Auth(opts.auth), PasswordHosts: opts.passwordHosts,
	}
	switch connOptions.Auth {
	case pgconn.AuthEntra:
		if opts.passwordFile != "" {
			return pgconn.Options{}, errors.New("--password-file is only for --auth=password")
		}
		credential, err := newCredential()
		if err != nil {
			return pgconn.Options{}, fmt.Errorf("set up the Entra ID credential: %w", err)
		}
		connOptions.Tokens = pgconn.NewTokenSource(credential, pgconn.EntraScope)
	case pgconn.AuthPassword:
		if opts.passwordFile == "" {
			return pgconn.Options{}, errors.New("--auth=password needs --password-file")
		}
	default:
		return pgconn.Options{}, fmt.Errorf("--auth must be %s or %s, not %q", pgconn.AuthEntra, pgconn.AuthPassword, opts.auth)
	}
	return connOptions, nil
}

// newCredential returns the Entra ID credential: workload identity in
// Kubernetes, or another source DefaultAzureCredential finds.
var newCredential = func() (azcore.TokenCredential, error) { return azidentity.NewDefaultAzureCredential(nil) }

// setPassword sets the password from --password-file, when one is given.
// Otherwise it leaves the password the connection string, PGPASSWORD or a
// passfile supplied, so that Entra sign-in refuses it instead of dropping
// it.
func setPassword(opts options, password *string) error {
	if opts.passwordFile == "" {
		return nil
	}
	data, err := os.ReadFile(opts.passwordFile)
	if err != nil {
		return fmt.Errorf("read --password-file: %w", err)
	}
	*password = strings.TrimSpace(string(data))
	return nil
}

func migrate(ctx context.Context, opts options, connOptions pgconn.Options) error {
	config, err := pgx.ParseConfig(opts.databaseURL)
	if err != nil {
		return fmt.Errorf("parse --database-url: %w", err)
	}
	if err := setPassword(opts, &config.Password); err != nil {
		return err
	}
	if err := pgconn.ConfigureConn(ctx, config, connOptions); err != nil {
		return err
	}
	conn, err := pgx.ConnectConfig(ctx, config)
	if err != nil {
		return fmt.Errorf("connect to migrate: %w", err)
	}
	defer func() { _ = conn.Close(context.WithoutCancel(ctx)) }()
	return pgstore.Migrate(ctx, conn, opts.schema)
}

func openPool(ctx context.Context, opts options, connOptions pgconn.Options, maxConns int) (*pgxpool.Pool, error) {
	config, err := pgxpool.ParseConfig(opts.databaseURL)
	if err != nil {
		return nil, fmt.Errorf("parse --database-url: %w", err)
	}
	if err := setPassword(opts, &config.ConnConfig.Password); err != nil {
		return nil, err
	}
	connOptions.MaxConns = int32(min(maxConns, 1<<16))
	if err := pgconn.Configure(config, connOptions); err != nil {
		return nil, err
	}
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		return nil, fmt.Errorf("open the connection pool: %w", err)
	}
	return pool, nil
}
