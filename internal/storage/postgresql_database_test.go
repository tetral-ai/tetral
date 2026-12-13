package storage

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"
)

const sensitivePasswordSentinel = "do-not-leak-this"

func requirePostgreSQLTestDSN(t testing.TB) string {
	t.Helper()
	dsn := os.Getenv("TETRAL_TEST_DATABASE_URL")
	if dsn == "" {
		t.Fatal("TETRAL_TEST_DATABASE_URL is required: set it to a real PostgreSQL test DSN. CI provides it automatically.")
	}
	return dsn
}

func TestOpenPostgreSQLDatabaseReturnsErrorWhenDSNEmpty(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	_, err := OpenPostgreSQLDatabase(ctx, "TETRAL_DATABASE_URL", "")
	if err == nil {
		t.Fatal("expected error for empty DSN, got nil")
	}
	msg := err.Error()
	if !strings.Contains(msg, "TETRAL_DATABASE_URL") {
		t.Errorf("error message must name the env var, got %q", msg)
	}
	if strings.Contains(msg, "postgres://") || strings.Contains(msg, "postgresql://") {
		t.Errorf("error message must not contain a connection string, got %q", msg)
	}
}

type redactionCase struct {
	name string
	dsn  string
}

func sensitiveDSNRedactionCases(host string) []redactionCase {
	return []redactionCase{
		{
			name: "userinfo_password",
			dsn:  "postgres://tetral:" + sensitivePasswordSentinel + "@" + host + "/tetral?connect_timeout=1",
		},
		{
			name: "sslpassword_query",
			dsn:  "postgres://tetral@" + host + "/tetral?sslpassword=" + sensitivePasswordSentinel + "&connect_timeout=1",
		},
		{
			name: "passfile_query",
			dsn:  "postgres://tetral@" + host + "/tetral?passfile=" + sensitivePasswordSentinel + "&connect_timeout=1",
		},
		{
			name: "arbitrary_query_parameter",
			dsn:  "postgres://tetral@" + host + "/tetral?application_name=" + sensitivePasswordSentinel + "&connect_timeout=1",
		},
		{
			name: "full_raw_dsn",
			dsn:  "postgres://tetral:" + sensitivePasswordSentinel + "@" + host + "/tetral?sslpassword=" + sensitivePasswordSentinel + "&passfile=" + sensitivePasswordSentinel + "&application_name=" + sensitivePasswordSentinel + "&connect_timeout=1",
		},
	}
}

func assertRedacted(t *testing.T, err error, dsn string) {
	t.Helper()
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	msg := err.Error()
	if strings.Contains(msg, sensitivePasswordSentinel) {
		t.Errorf("error message must not contain sentinel password %q, got %q", sensitivePasswordSentinel, msg)
	}
	if strings.Contains(msg, dsn) {
		t.Errorf("error message must not contain raw DSN, got %q", msg)
	}
	for _, scheme := range []string{"postgres://", "postgresql://"} {
		if idx := strings.Index(msg, scheme); idx >= 0 {
			tail := msg[idx:]
			if strings.Contains(tail, "@") {
				t.Errorf("error message must not contain a userinfo-bearing connection string fragment, got %q", msg)
			}
		}
	}
}

func TestOpenPostgreSQLDatabaseRedactsMalformedDSN(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for _, tc := range sensitiveDSNRedactionCases("@@@notahost@@@") {
		t.Run(tc.name, func(t *testing.T) {
			_, err := OpenPostgreSQLDatabase(ctx, "TETRAL_TEST_DATABASE_URL", tc.dsn)
			assertRedacted(t, err, tc.dsn)
			if !strings.Contains(err.Error(), "TETRAL_TEST_DATABASE_URL") {
				t.Errorf("error must name supplied env var, got %q", err.Error())
			}
		})
	}
}

func TestOpenPostgreSQLDatabaseRedactsUnreachableDSN(t *testing.T) {
	t.Parallel()
	const unreachableHost = "127.0.0.1:1"
	for _, tc := range sensitiveDSNRedactionCases(unreachableHost) {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			_, err := OpenPostgreSQLDatabase(ctx, "TETRAL_TEST_DATABASE_URL", tc.dsn)
			assertRedacted(t, err, tc.dsn)
		})
	}
}

func TestOpenPostgreSQLDatabaseOpensValidConnection(t *testing.T) {
	t.Parallel()
	dsn := requirePostgreSQLTestDSN(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	db, err := OpenPostgreSQLDatabase(ctx, "TETRAL_TEST_DATABASE_URL", dsn)
	if err != nil {
		t.Fatalf("OpenPostgreSQLDatabase: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := db.PingContext(ctx); err != nil {
		t.Fatalf("PingContext after open: %v", err)
	}
}

func TestOpenPostgreSQLDatabaseFromEnvReadsTetralDatabaseURL(t *testing.T) {
	dsn := requirePostgreSQLTestDSN(t)
	t.Setenv("TETRAL_DATABASE_URL", dsn)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	db, err := OpenPostgreSQLDatabaseFromEnv(ctx)
	if err != nil {
		t.Fatalf("OpenPostgreSQLDatabaseFromEnv: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := db.PingContext(ctx); err != nil {
		t.Fatalf("PingContext: %v", err)
	}
}

func TestOpenPostgreSQLDatabaseFromEnvReportsMissingTetralDatabaseURL(t *testing.T) {
	t.Setenv("TETRAL_DATABASE_URL", "")
	ctx := context.Background()
	_, err := OpenPostgreSQLDatabaseFromEnv(ctx)
	if err == nil {
		t.Fatal("expected error when TETRAL_DATABASE_URL is unset, got nil")
	}
	if !strings.Contains(err.Error(), "TETRAL_DATABASE_URL") {
		t.Errorf("missing-config error must name TETRAL_DATABASE_URL, got %q", err.Error())
	}
}

func TestOpenPostgreSQLDatabaseFromEnvDoesNotFallBackToTestVar(t *testing.T) {
	t.Setenv("TETRAL_DATABASE_URL", "")
	t.Setenv("TETRAL_TEST_DATABASE_URL", "postgres://tetral:should-not-be-read@127.0.0.1:1/tetral")
	ctx := context.Background()
	_, err := OpenPostgreSQLDatabaseFromEnv(ctx)
	if err == nil {
		t.Fatal("expected missing-config error, got nil")
	}
	msg := err.Error()
	if !strings.Contains(msg, "TETRAL_DATABASE_URL") {
		t.Errorf("missing-config error must name TETRAL_DATABASE_URL, got %q", msg)
	}
	if strings.Contains(msg, "TETRAL_TEST_DATABASE_URL") {
		t.Errorf("missing-config error must not echo TETRAL_TEST_DATABASE_URL, got %q", msg)
	}
}

func TestConfigurePostgreSQLConnectionPreservesSecureSslmode(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name    string
		sslmode string
	}{
		{"sslmode_require", "require"},
		{"sslmode_verify_full", "verify-full"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dsn := "postgres://tetral@example.invalid/tetral?sslmode=" + tc.sslmode
			cfg, err := configurePostgreSQLConnection(dsn)
			if err != nil {
				t.Fatalf("configurePostgreSQLConnection(%q): %v", dsn, err)
			}
			if cfg.TLSConfig == nil {
				t.Errorf("sslmode=%s parsed without TLS — must not be downgraded to sslmode=disable", tc.sslmode)
			}
		})
	}
}
