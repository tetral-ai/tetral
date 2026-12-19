package storage

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"os"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"

	"github.com/tetral-ai/tetral/internal/schemaidentity"
)

func TestPostgreSQLVersionOneCurrentStateConvergesOnSecondApplication(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	db := newEmptyPostgreSQLDatabase(t)
	for attempt := 0; attempt < 2; attempt++ {
		if err := MigrateSchema(ctx, db); err != nil {
			t.Fatalf("apply current Version 1 state attempt %d: %v", attempt+1, err)
		}
	}
}

func TestADatabaseOfVersionOneKeepsItsKeysAndHistoryAndTakesAKeyOfAnyProviderOfTheShapeAfterVersionTwo(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	db := newEmptyPostgreSQLDatabase(t)
	if err := migrateSchema(ctx, db, postgresqlMigrationRegistry()[:1], false); err != nil {
		t.Fatalf("version one: %v", err)
	}
	insert := func(provider string) error {
		_, err := db.ExecContext(ctx, `INSERT INTO platform_provider_keys (key_id, provider_id, encrypted_key, cache_scope, status, updated_at)
			VALUES ('pfk_' || md5($1), $1, decode('0102', 'hex'), $1, 'disabled', '2026-12-19T00:00:00Z')`, provider)
		return err
	}
	for _, provider := range []string{"anthropic", "openai", "deepseek"} {
		if err := insert(provider); err != nil {
			t.Fatalf("a key of %s on version one: %v", provider, err)
		}
	}
	if insert("minimax") == nil {
		t.Fatal("version one stored a key of minimax")
	}
	stored := func() string {
		var keys, history string
		if err := db.QueryRowContext(ctx, `SELECT
			(SELECT string_agg(concat_ws(' ', key_id, provider_id, encode(encrypted_key, 'hex'), weight, priority, cache_scope, status, updated_at), ', ' ORDER BY key_id) FROM platform_provider_keys),
			(SELECT string_agg(concat_ws(' ', version, checksum, applied_at), ', ' ORDER BY version) FROM tetral_schema_migrations)`).Scan(&keys, &history); err != nil {
			t.Fatal(err)
		}
		return keys + " | " + history
	}
	before := stored()
	if err := MigrateSchema(ctx, db); err != nil {
		t.Fatalf("version two: %v", err)
	}
	if after := stored(); !strings.HasPrefix(after, before+", 2 "+schemaidentity.PostgreSQLSchemaVersionTwoChecksum) {
		t.Fatalf("after version two the keys and history are\n%s\nwant those of version one\n%s\nfollowed by version two", after, before)
	}
	for _, provider := range []string{"minimax", "stepfun", "a-provider-of-a-later-release"} {
		if err := insert(provider); err != nil {
			t.Fatalf("a key of %s on version two: %v", provider, err)
		}
	}
	for _, provider := range []string{"", "Moonshot AI", "-minimax"} {
		if insert(provider) == nil {
			t.Fatalf("version two stored a key of %q", provider)
		}
	}
}

func newEmptyPostgreSQLDatabase(t *testing.T) *sql.DB {
	t.Helper()
	ctx := context.Background()
	config, err := pgx.ParseConfig(os.Getenv("TETRAL_TEST_DATABASE_URL"))
	if err != nil {
		t.Fatal("TETRAL_TEST_DATABASE_URL must be a PostgreSQL administrative DSN")
	}
	control := stdlib.OpenDB(*config)
	t.Cleanup(func() { _ = control.Close() })
	suffix := make([]byte, 8)
	if _, err := rand.Read(suffix); err != nil {
		t.Fatal(err)
	}
	name := "tetral_current_state_" + hex.EncodeToString(suffix)
	if _, err := control.ExecContext(ctx, "CREATE DATABASE "+pgx.Identifier{name}.Sanitize()); err != nil {
		t.Fatal(err)
	}
	config.Database = name
	db := stdlib.OpenDB(*config)
	t.Cleanup(func() {
		_ = db.Close()
		_, _ = control.ExecContext(context.Background(), `SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname=$1`, name)
		_, _ = control.ExecContext(context.Background(), "DROP DATABASE IF EXISTS "+pgx.Identifier{name}.Sanitize())
	})
	return db
}
