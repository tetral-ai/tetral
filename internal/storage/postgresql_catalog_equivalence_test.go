package storage_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"fmt"
	"net/url"
	"os"
	"strconv"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"

	"github.com/tetral-ai/tetral/internal/storage"
	"github.com/tetral-ai/tetral/internal/storage/catalogtest"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
)

const predecessorChecksum = "d42f4f8936525f02525b621e943d9ad98a91c6d8a76ca11a309c62dee496ade6"

func TestAFreshCatalogIsTheSameInEveryDatabaseAndAMigrationAgainChangesNeitherItNorItsData(t *testing.T) {
	t.Parallel()
	first := migratedCatalogDatabase(t)
	catalog := catalogSnapshot(t, first)
	seedCatalogTenantData(t, first)
	data := catalogTenantData(t, first)
	if err := storage.MigrateSchema(t.Context(), first); err != nil {
		t.Fatal(err)
	}
	if again := catalogSnapshot(t, first); !bytes.Equal(again, catalog) {
		t.Fatalf("a migration again changed the catalog: %s", firstSnapshotDifference(catalog, again))
	}
	if again := catalogTenantData(t, first); again != data {
		t.Fatalf("a migration again changed the tenant data to\n%s\nwant\n%s", again, data)
	}
	if independent := catalogSnapshot(t, migratedCatalogDatabase(t)); !bytes.Equal(independent, catalog) {
		t.Fatalf("the fresh catalog of another database differs: %s", firstSnapshotDifference(catalog, independent))
	}
}

func TestAPredecessorsStampIsRefusedAndLeavesItsCatalogItsDataAndItsStampAsTheyWere(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := migratedCatalogDatabase(t)
	seedCatalogTenantData(t, db)
	if _, err := db.ExecContext(ctx, `UPDATE tetral_schema_migrations SET checksum = $1 WHERE version = 1`, predecessorChecksum); err != nil {
		t.Fatal(err)
	}
	catalog, data, stamps := catalogSnapshot(t, db), catalogTenantData(t, db), migrationStamps(t, db)
	assertSchemaErrorKind(t, storage.VerifySchema(ctx, db), storage.SchemaErrorChecksumDrift)
	for range 2 {
		assertSchemaErrorKind(t, storage.MigrateSchema(ctx, db), storage.SchemaErrorChecksumDrift)
	}
	if after := catalogSnapshot(t, db); !bytes.Equal(after, catalog) {
		t.Fatalf("the refusal changed the catalog: %s", firstSnapshotDifference(catalog, after))
	}
	if after := catalogTenantData(t, db); after != data {
		t.Fatalf("the refusal changed the tenant data to\n%s\nwant\n%s", after, data)
	}
	if after := migrationStamps(t, db); after != stamps {
		t.Fatalf("the refusal changed the stamps to %q; want %q", after, stamps)
	}
}

func migratedCatalogDatabase(t *testing.T) *sql.DB {
	t.Helper()
	controlDSN := os.Getenv(storagetest.EnvTestDatabaseURL)
	if controlDSN == "" {
		t.Fatal("TETRAL_TEST_DATABASE_URL is required for the catalog guards")
	}
	db := openCatalogDatabase(t, freshCatalogDatabase(t.Context(), t, controlDSN))
	t.Cleanup(func() { _ = db.Close() })
	if err := storage.MigrateSchema(t.Context(), db); err != nil {
		t.Fatal(err)
	}
	return db
}

func catalogSnapshot(t *testing.T, db *sql.DB) []byte {
	t.Helper()
	snapshot, err := catalogtest.Snapshot(t.Context(), db)
	if err != nil {
		t.Fatal(err)
	}
	return snapshot
}

func migrationStamps(t *testing.T, db *sql.DB) string {
	t.Helper()
	var stamps string
	if err := db.QueryRowContext(t.Context(), `SELECT string_agg(version::text || ' ' || checksum || ' ' || applied_at::text, ', ' ORDER BY version) FROM tetral_schema_migrations`).Scan(&stamps); err != nil {
		t.Fatal(err)
	}
	return stamps
}

func seedCatalogTenantData(t *testing.T, db *sql.DB) {
	t.Helper()
	statements := []string{
		`INSERT INTO workspaces (id, name, created_at) VALUES ($1, $1, NOW())`,
		`INSERT INTO agents (workspace_id, id, name, created_at, updated_at) VALUES ($1, $1 || '-agent', 'agent', NOW(), NOW())`,
		`INSERT INTO agent_versions (workspace_id, id, agent_id, version, config_json, created_at) VALUES ($1, $1 || '-version', $1 || '-agent', 1, '{}', NOW())`,
		`INSERT INTO sessions (workspace_id, id, type, status, metadata_json, agent_id, agent_version_id, agent_version, created_at, updated_at) VALUES ($1, $1 || '-session', 'agent', 'idle', '{"keep":"original"}', $1 || '-agent', $1 || '-version', 1, NOW(), NOW())`,
		`INSERT INTO computers (workspace_id, session_id, id, kind, isolation, working_directory, networking, drive_exclude, association_state, execution_state) VALUES ($1, $1 || '-session', $1 || '-computer', 'ephemeral', 'permissive', '/workspace', '{"type":"unrestricted"}', '[]', 'attached', 'waiting')`,
	}
	for _, workspace := range []string{"tenant-a", "tenant-b"} {
		for _, statement := range statements {
			if _, err := db.ExecContext(t.Context(), statement, workspace); err != nil {
				t.Fatalf("seed tenant data: %v", err)
			}
		}
	}
}

func catalogTenantData(t *testing.T, db *sql.DB) string {
	t.Helper()
	var snapshot strings.Builder
	for _, table := range []string{"workspaces", "agents", "agent_versions", "sessions", "computers"} {
		var rows string

		//nolint:gosec // Fixed fixture table names, quoted as PostgreSQL identifiers.
		query := fmt.Sprintf(`SELECT COALESCE(jsonb_agg(value ORDER BY value::text), '[]')::text FROM (SELECT to_jsonb(r) AS value FROM %s r) original_rows`, pgx.Identifier{table}.Sanitize())
		if err := db.QueryRowContext(t.Context(), query).Scan(&rows); err != nil {
			t.Fatal(err)
		}
		snapshot.WriteString(table + ":" + rows + "\n")
	}
	return snapshot.String()
}

func firstSnapshotDifference(before, after []byte) string {
	beforeLines := strings.Split(string(before), "\n")
	afterLines := strings.Split(string(after), "\n")
	limit := min(len(beforeLines), len(afterLines))
	for index := 0; index < limit; index++ {
		if beforeLines[index] != afterLines[index] {
			start := max(0, index-3)
			return "line " + strconv.Itoa(index+1) + " before=" + strings.Join(beforeLines[start:index+1], " | ") + " after=" + strings.Join(afterLines[start:index+1], " | ")
		}
	}
	return "line counts before=" + strconv.Itoa(len(beforeLines)) + " after=" + strconv.Itoa(len(afterLines))
}

func freshCatalogDatabase(ctx context.Context, t *testing.T, controlDSN string) string {
	t.Helper()
	config, err := pgx.ParseConfig(controlDSN)
	if err != nil {
		t.Fatal(err)
	}
	control := stdlib.OpenDB(*config)
	suffixBytes := make([]byte, 8)
	if _, err := rand.Read(suffixBytes); err != nil {
		t.Fatal(err)
	}
	name := "tetral_catalog_" + hex.EncodeToString(suffixBytes)
	if _, err := control.ExecContext(ctx, "CREATE DATABASE "+pgx.Identifier{name}.Sanitize()); err != nil {
		_ = control.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = control.ExecContext(context.Background(), `SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname=$1`, name)
		_, _ = control.ExecContext(context.Background(), "DROP DATABASE IF EXISTS "+pgx.Identifier{name}.Sanitize())
		_ = control.Close()
	})

	dsn := controlDSN + " dbname=" + name
	if strings.HasPrefix(controlDSN, "postgres://") || strings.HasPrefix(controlDSN, "postgresql://") {
		databaseURL, err := url.Parse(controlDSN)
		if err != nil {
			t.Fatal(err)
		}
		databaseURL.Path = "/" + name
		databaseURL.RawPath = ""
		query := databaseURL.Query()
		query.Set("dbname", name)
		databaseURL.RawQuery = query.Encode()
		dsn = databaseURL.String()
	}
	probe := openCatalogDatabase(t, dsn)
	var actualDatabase string
	err = probe.QueryRowContext(ctx, "SELECT current_database()").Scan(&actualDatabase)
	_ = probe.Close()
	if err != nil || actualDatabase != name {
		t.Fatalf("catalog DSN selected database %q; want %q (query error: %v)", actualDatabase, name, err)
	}
	return dsn
}

func openCatalogDatabase(t *testing.T, dsn string) *sql.DB {
	t.Helper()
	config, err := pgx.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	return stdlib.OpenDB(*config)
}
