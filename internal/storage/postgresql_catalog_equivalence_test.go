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
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"

	"github.com/tetral-ai/tetral/internal/storage"
	"github.com/tetral-ai/tetral/internal/storage/catalogtest"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
)

const (
	stageABaselineCommit = "0a82afb360959147cb0f6f13e7095d410a612c44"
	stageABaselineTree   = "767408b04eab8e7a11f09814ad2a164a0de2dd47"
)

// Fresh initialization and repeat preparation preserve canonical catalog and data.
// A database produced by actual predecessor source must be rejected without
// changing its catalog, tenant records or original migration stamp.
func TestPostgreSQLFreshCatalogAndPredecessorPreservation(t *testing.T) {
	controlDSN := os.Getenv(storagetest.EnvTestDatabaseURL)
	if controlDSN == "" {
		t.Fatal("TETRAL_TEST_DATABASE_URL is required for canonical catalog proof")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	assertGitObject(ctx, t, stageABaselineCommit+"^{commit}", stageABaselineCommit)
	assertGitObject(ctx, t, stageABaselineCommit+"^{tree}", stageABaselineTree)
	repositoryRootCommand := exec.CommandContext(ctx, "git", "rev-parse", "--show-toplevel")
	var repositoryRootStderr bytes.Buffer
	repositoryRootCommand.Stderr = &repositoryRootStderr
	repositoryRootOutput, err := repositoryRootCommand.Output()
	if err != nil {
		t.Fatalf("git rev-parse --show-toplevel: %v\n%s", err, repositoryRootStderr.String())
	}
	repositoryRoot := strings.TrimSpace(string(repositoryRootOutput))

	baselineRoot := filepath.Join(t.TempDir(), "baseline")
	if err := os.MkdirAll(baselineRoot, 0o755); err != nil {
		t.Fatal(err)
	}
	archivePath := filepath.Join(t.TempDir(), "baseline.tar")
	archiveFile, err := os.Create(archivePath)
	if err != nil {
		t.Fatal(err)
	}
	archive := exec.CommandContext(ctx, "git", "archive", stageABaselineCommit)
	archive.Dir = repositoryRoot
	archive.Stdout = archiveFile
	if err := archive.Run(); err != nil {
		_ = archiveFile.Close()
		t.Fatal(err)
	}
	if err := archiveFile.Close(); err != nil {
		t.Fatal(err)
	}
	tar := exec.CommandContext(ctx, "tar", "-xf", archivePath, "-C", baselineRoot)
	if output, err := tar.CombinedOutput(); err != nil {
		t.Fatalf("extract exact baseline archive: %v\n%s", err, output)
	}
	if _, err := os.Stat(filepath.Join(baselineRoot, "go.mod")); err != nil {
		t.Fatal(err)
	}
	baselineDSN, baselineCleanup := freshCatalogDatabase(ctx, t, controlDSN)
	defer baselineCleanup()
	currentDSN, currentCleanup := freshCatalogDatabase(ctx, t, controlDSN)
	defer currentCleanup()
	writeHistoricalInitializerTest(t, baselineRoot)
	command := exec.CommandContext(ctx, "go", "test", "./internal/storage", "-run", "^TestInitializeHistoricalBaseline$", "-count=1")
	command.Dir = baselineRoot
	command.Env = append(os.Environ(),
		"TETRAL_STAGE_A_CATALOG_DSN="+baselineDSN,
		storagetest.EnvTestDatabaseURL+"="+controlDSN,
	)
	if output, err := command.CombinedOutput(); err != nil {
		t.Fatalf("initialize exact historical baseline: %v\n%s", err, output)
	}

	currentDB := openCatalogDatabase(t, currentDSN)
	defer func() { _ = currentDB.Close() }()
	if err := storage.MigrateSchema(ctx, currentDB); err != nil {
		t.Fatal(err)
	}
	currentSnapshot, err := catalogtest.Snapshot(ctx, currentDB)
	if err != nil {
		t.Fatal(err)
	}
	seedCatalogTenantData(t, currentDB, true)
	currentData := catalogTenantData(t, currentDB)
	if err := storage.MigrateSchema(ctx, currentDB); err != nil {
		t.Fatal(err)
	}
	repeated, err := catalogtest.Snapshot(ctx, currentDB)
	if err != nil {
		t.Fatal(err)
	}
	if string(currentSnapshot) != string(repeated) {
		t.Fatalf("repeat changed canonical catalog: %s", firstSnapshotDifference(currentSnapshot, repeated))
	}
	if currentData != catalogTenantData(t, currentDB) {
		t.Fatal("repeat changed current tenant data")
	}
	baselineDB := openCatalogDatabase(t, baselineDSN)
	defer func() { _ = baselineDB.Close() }()
	seedCatalogTenantData(t, baselineDB, false)
	beforeData := catalogTenantData(t, baselineDB)
	beforeCatalog, err := catalogtest.Snapshot(ctx, baselineDB)
	if err != nil {
		t.Fatal(err)
	}
	var oldChecksum string
	var oldAppliedAt time.Time
	if err := baselineDB.QueryRowContext(ctx, `SELECT checksum,applied_at FROM tetral_schema_migrations WHERE version=1`).Scan(&oldChecksum, &oldAppliedAt); err != nil {
		t.Fatal(err)
	}
	if oldChecksum == storage.PostgreSQLSchemaVersionOneChecksum {
		t.Fatal("historical fixture unexpectedly matches canonical identity")
	}
	assertSchemaErrorKind(t, storage.VerifySchema(ctx, baselineDB), storage.SchemaErrorChecksumDrift)
	for attempt := 0; attempt < 2; attempt++ {
		assertSchemaErrorKind(t, storage.MigrateSchema(ctx, baselineDB), storage.SchemaErrorChecksumDrift)
	}
	afterCatalog, err := catalogtest.Snapshot(ctx, baselineDB)
	if err != nil {
		t.Fatal(err)
	}
	if string(beforeCatalog) != string(afterCatalog) {
		t.Fatalf("predecessor rejection changed catalog: %s", firstSnapshotDifference(beforeCatalog, afterCatalog))
	}
	if beforeData != catalogTenantData(t, baselineDB) {
		t.Fatal("predecessor rejection changed workspace, Session, repository or token data")
	}
	var unchanged bool
	if err := baselineDB.QueryRowContext(ctx, `SELECT count(*)=1 AND bool_and(version=1 AND checksum=$1 AND applied_at=$2) FROM tetral_schema_migrations`, oldChecksum, oldAppliedAt).Scan(&unchanged); err != nil || !unchanged {
		t.Fatalf("predecessor stamp changed=%v/%v", unchanged, err)
	}
	independentDSN, cleanup := freshCatalogDatabase(ctx, t, controlDSN)
	defer cleanup()
	independentDB := openCatalogDatabase(t, independentDSN)
	defer func() { _ = independentDB.Close() }()
	if err := storage.MigrateSchema(ctx, independentDB); err != nil {
		t.Fatal(err)
	}
	independentSnapshot, err := catalogtest.Snapshot(ctx, independentDB)
	if err != nil {
		t.Fatal(err)
	}
	if string(currentSnapshot) != string(independentSnapshot) {
		t.Fatalf("independent fresh catalogs differ: %s", firstSnapshotDifference(currentSnapshot, independentSnapshot))
	}
}

func seedCatalogTenantData(t *testing.T, db *sql.DB, current bool) {
	t.Helper()
	// Two tenants with real foreign keys, metadata, checkout and token bytes.
	// Only fixture values are synthetic; neither constraints nor RLS are removed.
	// current seeds the current schema, whose repositories belong to a computer.
	statements := []string{
		`INSERT INTO workspaces (id, name, created_at) VALUES ($1, $1, NOW())`,
		`INSERT INTO environments (workspace_id, id, name, config_json, created_at, updated_at) VALUES ($1, $1 || '-env', 'environment', '{}', NOW(), NOW())`,
		`INSERT INTO agents (workspace_id, id, name, created_at, updated_at) VALUES ($1, $1 || '-agent', 'agent', NOW(), NOW())`,
		`INSERT INTO agent_versions (workspace_id, id, agent_id, version, config_json, created_at) VALUES ($1, $1 || '-version', $1 || '-agent', 1, '{}', NOW())`,
	}
	if current {
		statements = append(statements,
			`INSERT INTO sessions (workspace_id, id, type, status, metadata_json, agent_id, agent_version_id, agent_version, created_at, updated_at) VALUES ($1, $1 || '-session', 'agent', 'idle', '{"keep":"original"}', $1 || '-agent', $1 || '-version', 1, NOW(), NOW())`,
			`INSERT INTO session_resources (workspace_id, session_id, resource_id, type, created_at, updated_at) VALUES ($1, $1 || '-session', 'repository', 'github_repository', NOW(), NOW())`,
			`INSERT INTO computers (workspace_id, session_id, id, kind, environment_id, working_directory, networking, drive_exclude, association_state, execution_state) VALUES ($1, $1 || '-session', $1 || '-computer', 'cloud', $1 || '-env', '/workspace', '{"type":"unrestricted"}', '[]', 'attached', 'waiting')`,
			`INSERT INTO session_github_repository_resources (workspace_id, session_id, resource_id, url, mount_path, checkout_type, checkout_ref, authorization_token_encrypted, computer_id, path) VALUES ($1, $1 || '-session', 'repository', 'https://github.com/example/repository.git', '/workspace/repository', 'branch', 'main', decode('010203', 'hex'), $1 || '-computer', '/workspace/repository')`)
	} else {
		statements = append(statements,
			`INSERT INTO sessions (workspace_id, id, type, status, metadata_json, agent_id, agent_version_id, agent_version, environment_id, created_at, updated_at) VALUES ($1, $1 || '-session', 'agent', 'idle', '{"keep":"original"}', $1 || '-agent', $1 || '-version', 1, $1 || '-env', NOW(), NOW())`,
			`INSERT INTO session_resources (workspace_id, session_id, resource_id, type, created_at, updated_at) VALUES ($1, $1 || '-session', 'repository', 'github_repository', NOW(), NOW())`,
			`INSERT INTO session_github_repository_resources (workspace_id, session_id, resource_id, url, mount_path, checkout_type, checkout_ref, authorization_token_encrypted) VALUES ($1, $1 || '-session', 'repository', 'https://github.com/example/repository.git', '/workspace/repository', 'branch', 'main', decode('010203', 'hex'))`)
	}
	for _, workspace := range []string{"tenant-a", "tenant-b"} {
		for _, statement := range statements {
			if _, err := db.ExecContext(context.Background(), statement, workspace); err != nil {
				t.Fatalf("seed tenant data: %v", err)
			}
		}
	}
}

func catalogTenantData(t *testing.T, db *sql.DB) string {
	t.Helper()
	var snapshot strings.Builder
	for _, table := range []string{"workspaces", "environments", "agents", "agent_versions", "sessions", "session_resources", "session_github_repository_resources"} {
		var rows string
		// Compare all original columns, including IDs, timestamps and token bytes.
		//nolint:gosec // Fixed fixture table names, quoted as PostgreSQL identifiers.
		query := fmt.Sprintf(`SELECT COALESCE(jsonb_agg(value ORDER BY value::text), '[]')::text FROM (SELECT to_jsonb(r) AS value FROM %s r) original_rows`, pgx.Identifier{table}.Sanitize())
		if err := db.QueryRowContext(context.Background(), query).Scan(&rows); err != nil {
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
			return "line " + strconv.Itoa(index+1) + " baseline=" + strings.Join(beforeLines[start:index+1], " | ") + " current=" + strings.Join(afterLines[start:index+1], " | ")
		}
	}
	return "line counts baseline=" + strconv.Itoa(len(beforeLines)) + " current=" + strconv.Itoa(len(afterLines))
}

func assertGitObject(ctx context.Context, t *testing.T, object, want string) {
	t.Helper()
	command := exec.CommandContext(ctx, "git", "rev-parse", object)
	var stderr bytes.Buffer
	command.Stderr = &stderr
	output, err := command.Output()
	if err != nil {
		t.Fatalf("resolve %s: %v\n%s", object, err, stderr.String())
	}
	if got := strings.TrimSpace(string(output)); got != want {
		t.Fatalf("%s = %s; want %s", object, got, want)
	}
}

// writeHistoricalInitializerTest adds a test to the extracted historical tree
// that initializes its own schema; it imports only that tree's storage package.
func writeHistoricalInitializerTest(t *testing.T, root string) {
	t.Helper()
	const source = `package storage_test
import("context";"database/sql";"os";"testing";_ "github.com/jackc/pgx/v5/stdlib";"github.com/tetral-ai/tetral/internal/storage")
func TestInitializeHistoricalBaseline(t *testing.T){db,err:=sql.Open("pgx",os.Getenv("TETRAL_STAGE_A_CATALOG_DSN"));if err!=nil{t.Fatal(err)};defer db.Close();if err:=storage.MigrateSchema(context.Background(),db);err!=nil{t.Fatal(err)}}
`
	if err := os.WriteFile(filepath.Join(root, "internal", "storage", "historical_baseline_initialize_test.go"), []byte(source), 0600); err != nil {
		t.Fatal(err)
	}
}

func freshCatalogDatabase(ctx context.Context, t *testing.T, controlDSN string) (string, func()) {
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
	// ConnConfig.ConnString returns its original input; changing Database on
	// the parsed config does not change the DSN passed to the baseline process.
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
	cleanup := func() {
		_, _ = control.ExecContext(context.Background(), `SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname=$1`, name)
		_, _ = control.ExecContext(context.Background(), "DROP DATABASE IF EXISTS "+pgx.Identifier{name}.Sanitize())
		_ = control.Close()
	}
	probe := openCatalogDatabase(t, dsn)
	var actualDatabase string
	err = probe.QueryRowContext(ctx, "SELECT current_database()").Scan(&actualDatabase)
	_ = probe.Close()
	if err != nil || actualDatabase != name {
		cleanup()
		t.Fatalf("catalog DSN selected database %q; want %q (query error: %v)", actualDatabase, name, err)
	}
	return dsn, cleanup
}

func openCatalogDatabase(t *testing.T, dsn string) *sql.DB {
	t.Helper()
	config, err := pgx.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	return stdlib.OpenDB(*config)
}
