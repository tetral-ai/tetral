package storage

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"fmt"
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

func TestADatabaseOfVersionTwoKeepsItsSessionsAndBindingsAndAfterVersionThreeBindsASessionThatNeedsItsEffortsOnlyToAProgramThatSendsThem(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	db := newEmptyPostgreSQLDatabase(t)
	if err := migrateSchema(ctx, db, postgresqlMigrationRegistry()[:2], false); err != nil {
		t.Fatalf("version two: %v", err)
	}
	run := func(statement string) error {
		_, err := db.ExecContext(ctx, statement)
		return err
	}
	const session = `INSERT INTO sessions (workspace_id, id, type, status, metadata_json, agent_id, agent_version_id, agent_version, created_at, updated_at) VALUES ('w', '%s', 'agent', 'idle', '{}', 'a', 'v', 1, now(), now())`
	const binding = `INSERT INTO session_runtime_bindings (workspace_id, session_id, binding_id, binding_generation, runtime_id, runtime_process_id, config_generation, bound_at, updated_at) VALUES ('w', '%s', 'b_%[1]s', 1, 'r', 'p', 1, now(), now())`
	for _, statement := range []string{
		`INSERT INTO workspaces (id, name, created_at) VALUES ('w', 'w', now())`,
		`INSERT INTO agents (workspace_id, id, name, created_at, updated_at) VALUES ('w', 'a', 'agent', now(), now())`,
		`INSERT INTO agent_versions (workspace_id, id, agent_id, version, config_json, created_at) VALUES ('w', 'v', 'a', 1, '{}', now())`,
		`INSERT INTO runtime_identities (runtime_id) VALUES ('r')`,
		`INSERT INTO runtime_processes (runtime_id, runtime_process_id, registration_order, registration_receipt, address, capacity) VALUES ('r', 'p', 1, 'receipt', 'address', 4)`,
		fmt.Sprintf(session, "before"), fmt.Sprintf(binding, "before"),
	} {
		if err := run(statement); err != nil {
			t.Fatalf("%s on version two: %v", statement, err)
		}
	}
	if err := MigrateSchema(ctx, db); err != nil {
		t.Fatalf("version three: %v", err)
	}
	flags := func(session string) string {
		var flags string
		if err := db.QueryRowContext(ctx, `SELECT concat_ws(' ', COALESCE(s.model_efforts_json, 'no record'), s.needs_model_efforts, b.binding_id, b.sends_model_efforts)
			FROM sessions s LEFT JOIN session_runtime_bindings b ON b.workspace_id = s.workspace_id AND b.session_id = s.id WHERE s.id = $1`, session).Scan(&flags); err != nil {
			t.Fatal(err)
		}
		return flags
	}
	if got := flags("before"); got != "no record f b_before f" {
		t.Fatalf("after version three the bound Session of version two reads %q", got)
	}

	if run(`UPDATE sessions SET needs_model_efforts = true WHERE id = 'before'`) == nil {
		t.Fatal("a Session without a record of its efforts is stored as one that needs them")
	}
	if err := run(`UPDATE sessions SET model_efforts_json = '{}', needs_model_efforts = true WHERE id = 'before'`); err != nil {
		t.Fatal(err)
	}
	if got := flags("before"); got != "{} t b_before t" {
		t.Fatalf("a bound Session that begins to need its efforts reads %q; want its binding to follow it", got)
	}
	for _, statement := range []string{fmt.Sprintf(session, "after"), `DELETE FROM session_runtime_bindings`} {
		if err := run(statement); err != nil {
			t.Fatal(err)
		}
	}
	if run(fmt.Sprintf(binding, "before")) == nil {
		t.Fatal("a program that names no efforts bound a Session that needs them")
	}
	if err := run(fmt.Sprintf(binding, "after")); err != nil {
		t.Fatalf("a program that names no efforts cannot bind a Session that needs none: %v", err)
	}
	if err := run(strings.Replace(strings.Replace(fmt.Sprintf(binding, "before"), "updated_at)", "updated_at, sends_model_efforts)", 1), "now(), now())", "now(), now(), true)", 1)); err != nil {
		t.Fatalf("a program that sends efforts cannot bind the Session that needs them: %v", err)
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
