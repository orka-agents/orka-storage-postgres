// Package pgtest gives tests an isolated dataset schema on a shared
// PostgreSQL test database.
package pgtest

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/orka-agents/orka-storage-postgres/internal/pgstore"
)

const (
	// DSNEnv names the connection string of the test database. Tests that
	// need a database skip without it.
	DSNEnv = "ORKA_STORAGE_POSTGRES_TEST_DSN"
	// RequireEnv, when set to 1, makes those tests fail instead of skipping,
	// so CI cannot pass without running them.
	RequireEnv = "ORKA_STORAGE_POSTGRES_REQUIRE_DB"
)

// DSN returns the test database's connection string, or skips t when none
// is configured.
func DSN(t testing.TB) string {
	t.Helper()
	dsn := os.Getenv(DSNEnv)
	if dsn == "" {
		if os.Getenv(RequireEnv) == "1" {
			t.Fatalf("%s is required when %s=1", DSNEnv, RequireEnv)
		}
		t.Skipf("%s is not set", DSNEnv)
	}
	return dsn
}

// NewSchema returns the name of a schema no other test uses, and drops it
// with everything in it when the test ends. The name has upper case and a
// hyphen, so it needs quoting, and every test checks that the provider
// quotes it.
func NewSchema(t testing.TB, dsn string) string {
	t.Helper()
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		t.Fatal(err)
	}
	schema := "Test-" + hex.EncodeToString(b[:])
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		conn, err := pgx.Connect(ctx, dsn)
		if err != nil {
			t.Errorf("connect to drop schema %s: %v", schema, err)
			return
		}
		defer func() { _ = conn.Close(ctx) }()
		if _, err := conn.Exec(ctx, `DROP SCHEMA IF EXISTS `+pgx.Identifier{schema}.Sanitize()+` CASCADE`); err != nil {
			t.Errorf("drop schema %s: %v", schema, err)
		}
	})
	return schema
}

// Conn opens a single connection to the test database and closes it when
// the test ends.
func Conn(t testing.TB, dsn string) *pgx.Conn {
	t.Helper()
	conn, err := pgx.Connect(t.Context(), dsn)
	if err != nil {
		t.Fatalf("connect to the test database: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	return conn
}

// Pool opens a pool to schema on the test database, with the session
// settings the adapter's pools use, and closes it when the test ends. Each
// configure function then adjusts the pool's configuration.
func Pool(t testing.TB, dsn, schema string, maxConns int32, configure ...func(*pgxpool.Config)) *pgxpool.Pool {
	t.Helper()
	config, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatalf("parse %s: %v", DSNEnv, err)
	}
	if err := pgstore.ConfigureSession(config.ConnConfig, schema); err != nil {
		t.Fatalf("configure the test pool: %v", err)
	}
	config.ConnConfig.RuntimeParams["application_name"] = "orka-storage-postgres-test"
	config.MaxConns = maxConns
	for _, configure := range configure {
		configure(config)
	}
	pool, err := pgxpool.NewWithConfig(t.Context(), config)
	if err != nil {
		t.Fatalf("open the test pool: %v", err)
	}
	t.Cleanup(pool.Close)
	return pool
}

// NewDatabase creates a database with the server encoding encoding and the C
// locale on the test server, drops it when the test ends, and returns a
// connection string for it. The test role must be allowed to create
// databases.
func NewDatabase(t testing.TB, dsn, encoding string) string {
	t.Helper()
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		t.Fatal(err)
	}
	name := "orka_test_" + hex.EncodeToString(b[:])
	if _, err := Conn(t, dsn).Exec(t.Context(), `CREATE DATABASE `+pgx.Identifier{name}.Sanitize()+
		` WITH TEMPLATE template0 ENCODING '`+encoding+`' LC_COLLATE 'C' LC_CTYPE 'C'`); err != nil {
		t.Fatalf("create database %s: %v", name, err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		conn, err := pgx.Connect(ctx, dsn)
		if err != nil {
			t.Errorf("connect to drop database %s: %v", name, err)
			return
		}
		defer func() { _ = conn.Close(ctx) }()
		if _, err := conn.Exec(ctx, `DROP DATABASE IF EXISTS `+pgx.Identifier{name}.Sanitize()+` WITH (FORCE)`); err != nil {
			t.Errorf("drop database %s: %v", name, err)
		}
	})
	if strings.HasPrefix(dsn, "postgres://") || strings.HasPrefix(dsn, "postgresql://") {
		u, err := url.Parse(dsn)
		if err != nil {
			t.Fatalf("parse %s: %v", DSNEnv, err)
		}
		u.Path = "/" + name
		return u.String()
	}
	return dsn + " dbname=" + name
}
