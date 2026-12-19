package storage_test

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/tetral-ai/tetral/internal/schemaidentity"
	"github.com/tetral-ai/tetral/internal/storage"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
)

func TestADatabaseOfThisVersionIsUpgradedInOrderServedByThisVersionAgainAndRefusedOnceTwoVersionsOn(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := migratedCatalogDatabase(t)
	seedCatalogTenantData(t, db)
	earlier, firstStamp := earlierTenantData(t, db), migrationStamps(t, db)
	next := storagetest.SimulatedNextVersion()

	if err := storage.MigrateSchemaWith(ctx, db, next); err != nil {
		t.Fatalf("the upgrade: %v", err)
	}
	upgradedStamps := migrationStamps(t, db)
	if versions, want := stampedVersions(t, db), versionsThrough(thisVersion()+1); versions != want || !strings.HasPrefix(upgradedStamps, firstStamp+fmt.Sprintf(", %d ", thisVersion()+1)) {
		t.Fatalf("after the upgrade the versions are %q and the stamps %q; want %s with the first stamps %q as they were", versions, upgradedStamps, want, firstStamp)
	}
	if after := earlierTenantData(t, db); after != earlier {
		t.Fatalf("the upgrade changed the rows it found to\n%s\nwant\n%s", after, earlier)
	}
	execAll(t, db,
		`INSERT INTO session_notes (workspace_id, id, session_id, body) VALUES ('tenant-a', 'note-1', 'tenant-a-session', 'written by the next version')`,
		`UPDATE sessions SET note_count = 1 WHERE workspace_id = 'tenant-a' AND id = 'tenant-a-session'`,
		`INSERT INTO release_marks (name) VALUES ('next')`,
	)

	upgraded := catalogSnapshot(t, db)
	for name, serve := range map[string]func(context.Context, *sql.DB) error{"VerifySchema": storage.VerifySchema, "MigrateSchema": storage.MigrateSchema} {
		if err := serve(ctx, db); err != nil {
			t.Fatalf("%s of this version on the database of the next: %v", name, err)
		}
	}
	if after := catalogSnapshot(t, db); !bytes.Equal(after, upgraded) || migrationStamps(t, db) != upgradedStamps {
		t.Fatalf("this version changed the database of the next: %s; stamps %q", firstSnapshotDifference(upgraded, after), migrationStamps(t, db))
	}
	execAll(t, db,
		`UPDATE sessions SET metadata_json = '{"keep":"rewritten by this version"}' WHERE workspace_id = 'tenant-a' AND id = 'tenant-a-session'`,
		`INSERT INTO sessions (workspace_id, id, type, status, metadata_json, agent_id, agent_version_id, agent_version, created_at, updated_at) VALUES ('tenant-a', 'tenant-a-second', 'agent', 'idle', '{}', 'tenant-a-agent', 'tenant-a-version', 1, NOW(), NOW())`,
		`DELETE FROM computers WHERE workspace_id = 'tenant-b'`,
		`DELETE FROM sessions WHERE workspace_id = 'tenant-b'`,
	)
	served := rowsOf(t, db, `SELECT id || ' ' || metadata_json || ' ' || COALESCE(note_count::text, 'none') FROM sessions ORDER BY id`)
	if want := `tenant-a-second {} none; tenant-a-session {"keep":"rewritten by this version"} 1`; served != want {
		t.Fatalf("after this version wrote, the Sessions are %q; want %q", served, want)
	}

	if err := storage.MigrateSchemaWith(ctx, db, next); err != nil {
		t.Fatalf("the upgrade again: %v", err)
	}
	if after := catalogSnapshot(t, db); !bytes.Equal(after, upgraded) || migrationStamps(t, db) != upgradedStamps {
		t.Fatalf("the upgrade again changed the database: %s; stamps %q", firstSnapshotDifference(upgraded, after), migrationStamps(t, db))
	}
	if notes := rowsOf(t, db, `SELECT workspace_id || ' ' || id || ' ' || session_id || ' ' || body FROM session_notes ORDER BY id`); notes != "tenant-a note-1 tenant-a-session written by the next version" {
		t.Fatalf("the next version's rows are %q after this version served the database", notes)
	}
	if again := rowsOf(t, db, `SELECT id || ' ' || metadata_json || ' ' || COALESCE(note_count::text, 'none') FROM sessions ORDER BY id`); again != served {
		t.Fatalf("the Sessions are %q after the upgrade again; want %q", again, served)
	}

	third := storage.SchemaMigration{Statements: []string{`CREATE TABLE release_notes (name TEXT NOT NULL, CONSTRAINT release_notes_pkey PRIMARY KEY (name))`}}
	if err := storage.MigrateSchemaWith(ctx, db, next, third); err != nil {
		t.Fatalf("the upgrade to a third version: %v", err)
	}
	twoOn, twoOnStamps := catalogSnapshot(t, db), migrationStamps(t, db)
	if versions, want := stampedVersions(t, db), versionsThrough(thisVersion()+2); versions != want {
		t.Fatalf("the versions are %q; want %s", versions, want)
	}
	assertSchemaErrorKind(t, storage.VerifySchema(ctx, db), storage.SchemaErrorAhead)
	assertSchemaErrorKind(t, storage.MigrateSchema(ctx, db), storage.SchemaErrorAhead)
	assertSchemaErrorKind(t, storage.MigrateSchemaWith(ctx, db, third), storage.SchemaErrorChecksumDrift)
	if after := catalogSnapshot(t, db); !bytes.Equal(after, twoOn) || migrationStamps(t, db) != twoOnStamps {
		t.Fatalf("a refusal changed the database: %s; stamps %q", firstSnapshotDifference(twoOn, after), migrationStamps(t, db))
	}
}

func TestAnUpgradeThatFailsIsCanceledOrLosesItsConnectionLeavesTheDatabaseAsItWasAndTheNextRunCompletesIt(t *testing.T) {
	t.Parallel()
	next := storagetest.SimulatedNextVersion()
	failing := storage.SchemaMigration{Statements: append(append([]string{}, next.Statements...), `CREATE TABLE sessions (id TEXT)`)}
	for _, test := range []struct {
		name      string
		migration storage.SchemaMigration
		interrupt func(*testing.T, *sql.DB, context.CancelFunc)
		kind      storage.SchemaErrorKind
	}{
		{"its last statement fails", failing, nil, storage.SchemaErrorApply},
		{"it is canceled while a statement waits", next, func(_ *testing.T, _ *sql.DB, cancel context.CancelFunc) { cancel() }, storage.SchemaErrorCanceled},
		{"its connection is ended while a statement waits", next, func(t *testing.T, db *sql.DB, _ context.CancelFunc) {
			var ended int
			if err := db.QueryRowContext(t.Context(), `SELECT count(*) FROM (SELECT pg_terminate_backend(pid) FROM pg_locks WHERE locktype = 'advisory' AND classid = 0 AND objid = $1 AND NOT granted AND database = (SELECT oid FROM pg_database WHERE datname = current_database())) ended`, storagetest.NextVersionBarrierLock).Scan(&ended); err != nil || ended != 1 {
				t.Fatalf("ended %d connections: %v; want the one that migrates", ended, err)
			}
		}, storage.SchemaErrorApply},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			db := migratedCatalogDatabase(t)
			seedCatalogTenantData(t, db)
			catalog, data, stamps := catalogSnapshot(t, db), catalogTenantData(t, db), migrationStamps(t, db)
			barrier, err := db.Conn(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = barrier.Close() }()
			if test.interrupt != nil {
				if _, err := barrier.ExecContext(ctx, `SELECT pg_advisory_lock($1)`, storagetest.NextVersionBarrierLock); err != nil {
					t.Fatal(err)
				}
			}
			migrateCtx, cancel := context.WithCancel(ctx)
			defer cancel()
			result := make(chan error, 1)
			go func() { result <- storage.MigrateSchemaWith(migrateCtx, db, test.migration) }()
			if test.interrupt != nil {
				waitForBarrier(t, db, result)
				test.interrupt(t, db, cancel)
			}
			assertSchemaErrorKind(t, <-result, test.kind)
			if test.interrupt != nil {
				if _, err := barrier.ExecContext(ctx, `SELECT pg_advisory_unlock($1)`, storagetest.NextVersionBarrierLock); err != nil {
					t.Fatal(err)
				}
			}
			if after := catalogSnapshot(t, db); !bytes.Equal(after, catalog) {
				t.Fatalf("the broken upgrade changed the catalog: %s", firstSnapshotDifference(catalog, after))
			}
			if after := catalogTenantData(t, db); after != data || migrationStamps(t, db) != stamps {
				t.Fatalf("the broken upgrade left the stamps %q and the rows\n%s\nwant %q and\n%s", migrationStamps(t, db), after, stamps, data)
			}
			var lockFree bool
			if err := db.QueryRowContext(ctx, `SELECT pg_try_advisory_xact_lock($1)`, storage.PostgreSQLSchemaAdvisoryLockID).Scan(&lockFree); err != nil || !lockFree {
				t.Fatalf("the migration lock is free = %t after the broken upgrade: %v", lockFree, err)
			}
			if err := storage.VerifySchema(ctx, db); err != nil {
				t.Fatalf("this version on the database after the broken upgrade: %v", err)
			}
			if err := storage.MigrateSchemaWith(ctx, db, next); err != nil {
				t.Fatalf("the next run of the upgrade: %v", err)
			}
			if versions, want := stampedVersions(t, db), versionsThrough(thisVersion()+1); versions != want || catalogTenantData(t, db) == data {
				t.Fatalf("after the next run the versions are %q; want %s and the new column in the rows", versions, want)
			}
		})
	}
}

func TestUpgradesStartedTogetherApplyTheVersionOnce(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := storagetest.NewPostgreSQLAdminDB(t)
	config, err := pgx.ParseConfig(storagetest.AdminDatabaseURL(t, db))
	if err != nil {
		t.Fatal(err)
	}
	barrier, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = barrier.Close() }()
	if _, err := barrier.ExecContext(ctx, `SELECT pg_advisory_lock($1)`, storagetest.NextVersionBarrierLock); err != nil {
		t.Fatal(err)
	}
	const replicas = 6
	result := make(chan error, replicas)
	for range replicas {
		replica := openCatalogDatabase(t, config.ConnString())
		t.Cleanup(func() { _ = replica.Close() })
		go func() { result <- storage.MigrateSchemaWith(ctx, replica, storagetest.SimulatedNextVersion()) }()
	}
	waitForBarrier(t, db, result)
	waitFor(t, db, result, `SELECT count(*) = 5 FROM pg_locks WHERE locktype = 'advisory' AND NOT granted AND database = (SELECT oid FROM pg_database WHERE datname = current_database()) AND (classid::bigint << 32 | objid::bigint) = `+strconv.FormatInt(storage.PostgreSQLSchemaAdvisoryLockID, 10))
	if _, err := barrier.ExecContext(ctx, `SELECT pg_advisory_unlock($1)`, storagetest.NextVersionBarrierLock); err != nil {
		t.Fatal(err)
	}
	for range replicas {
		if err := <-result; err != nil {
			t.Fatalf("an upgrade started beside the others: %v", err)
		}
	}
	if versions, want := stampedVersions(t, db), versionsThrough(thisVersion()+1); versions != want {
		t.Fatalf("the versions are %q; want %s", versions, want)
	}
}

func TestThisVersionAndItsGatewayServeTheDatabaseOfTheNextVersionOnlyWhileWhatThisVersionNeedsIsWhole(t *testing.T) {
	t.Parallel()
	workspace := `(workspace_id = current_setting('tetral.workspace_id', true))`
	const ready = storage.SchemaErrorKind("")
	for _, test := range []struct {
		name  string
		later bool
		drift string
		kind  storage.SchemaErrorKind
	}{
		{"this version's database as it was made", false, ``, ready},
		{"the database of the next version as it was made", true, ``, ready},
		{"the next version added a constraint to a table of this version", true, `ALTER TABLE agents ADD CONSTRAINT agents_later_shape CHECK (id <> '')`, ready},
		{"a constraint of this version is gone", true, `ALTER TABLE sessions DROP CONSTRAINT sessions_status_shape`, storage.SchemaErrorConstraintDrift},
		{"a constraint of this version is another rule", true, `ALTER TABLE sessions DROP CONSTRAINT sessions_config_generation_shape; ALTER TABLE sessions ADD CONSTRAINT sessions_config_generation_shape CHECK (config_generation >= 0)`, storage.SchemaErrorConstraintDrift},
		{"a constraint of this version is not validated", true, `ALTER TABLE sessions DROP CONSTRAINT sessions_config_generation_shape; ALTER TABLE sessions ADD CONSTRAINT sessions_config_generation_shape CHECK (config_generation > 0) NOT VALID`, storage.SchemaErrorConstraintDrift},
		{"a column of this version outside every key and policy is gone", true, `ALTER TABLE agents DROP COLUMN description`, storage.SchemaErrorColumnDrift},
		{"a column of this version has another type", true, `ALTER TABLE agents ALTER COLUMN version TYPE bigint`, storage.SchemaErrorColumnDrift},
		{"a column of this version takes a null it never held", true, `ALTER TABLE agents ALTER COLUMN name DROP NOT NULL`, storage.SchemaErrorColumnDrift},
		{"a column of this version lost the default its writes leave to it", true, `ALTER TABLE agents ALTER COLUMN version DROP DEFAULT`, storage.SchemaErrorColumnDrift},
		{"the next version added a column to a table of this version that its writes cannot fill", true, `ALTER TABLE agents ADD COLUMN later_owner TEXT NOT NULL`, storage.SchemaErrorColumnDrift},
		{"the next version added a column to a table of this version that fills itself", true, `ALTER TABLE agents ADD COLUMN later_owner TEXT NOT NULL DEFAULT ''`, ready},
		{"this version's database has one more column", false, `ALTER TABLE agents ADD COLUMN extra TEXT`, storage.SchemaErrorColumnDrift},
		{"a table of this version is gone", true, `DROP TABLE session_event_feed_retention CASCADE`, storage.SchemaErrorRLSDrift},
		{"a table of this version has one more policy", true, `CREATE POLICY wider ON sessions FOR SELECT USING (true)`, storage.SchemaErrorRLSDrift},
		{"a policy of this version is another rule", true, `DROP POLICY workspace_isolation ON sessions; CREATE POLICY workspace_isolation ON sessions USING (true) WITH CHECK ` + workspace, storage.SchemaErrorRLSDrift},
		{"a table of this version does not force its policies", true, `ALTER TABLE sessions NO FORCE ROW LEVEL SECURITY`, storage.SchemaErrorRLSDrift},
		{"a table of the next version holds workspaces and forces no policy", true, `ALTER TABLE session_notes NO FORCE ROW LEVEL SECURITY`, storage.SchemaErrorRLSDrift},
		{"the stamp of this version is another", true, `UPDATE tetral_schema_migrations SET checksum = repeat('b', 64) WHERE version = 1`, storage.SchemaErrorChecksumDrift},
		{"a version is missing between the stamps", true, fmt.Sprintf(`UPDATE tetral_schema_migrations SET version = %d WHERE version = %d`, thisVersion()+2, thisVersion()+1), storage.SchemaErrorGap},
		{"two versions are stamped after this one", true, fmt.Sprintf(`INSERT INTO tetral_schema_migrations (version, checksum) VALUES (%d, repeat('c', 64))`, thisVersion()+2), storage.SchemaErrorAhead},
		{"the tables of the next version are there without its stamp", true, fmt.Sprintf(`DELETE FROM tetral_schema_migrations WHERE version = %d`, thisVersion()+1), storage.SchemaErrorRLSDrift},
		{"this version's database has one more constraint", false, `ALTER TABLE sessions ADD CONSTRAINT sessions_extra CHECK (id <> '')`, storage.SchemaErrorConstraintDrift},
		{"this version's database has a constraint that is not validated", false, `ALTER TABLE sessions DROP CONSTRAINT sessions_config_generation_shape; ALTER TABLE sessions ADD CONSTRAINT sessions_config_generation_shape CHECK (config_generation > 0) NOT VALID`, storage.SchemaErrorConstraintDrift},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
			if test.later {
				if err := storage.MigrateSchemaWith(ctx, admin, storagetest.SimulatedNextVersion()); err != nil {
					t.Fatal(err)
				}
			}
			if test.drift != "" {
				execAll(t, admin, test.drift)
			}
			catalog, stamps := catalogSnapshot(t, admin), migrationStamps(t, admin)
			for name, judged := range map[string]error{"VerifySchema": storage.VerifySchema(ctx, runtime), "MigrateSchema": storage.MigrateSchema(ctx, admin)} {
				if test.kind == ready {
					if judged != nil {
						t.Fatalf("%s = %v; want the database served", name, judged)
					}
					continue
				}
				assertSchemaErrorKind(t, judged, test.kind)
			}
			command := exec.CommandContext(ctx, "bun", "packages/schema/test/verify-database.ts")
			command.Dir = filepath.Join("..", "..", "services", "gateway")
			command.Env = append(os.Environ(), "TETRAL_SCHEMA_VERIFY_URL="+storagetest.RuntimeDatabaseURL(t, runtime))
			output, err := command.Output()
			want := string(test.kind)
			if test.kind == ready {
				want = "ready"
			}
			if got := strings.TrimSpace(string(output)); err != nil || got != want {
				t.Fatalf("the Gateway judged the database %q (%v); want %q", got, err, want)
			}
			if after := catalogSnapshot(t, admin); !bytes.Equal(after, catalog) || migrationStamps(t, admin) != stamps {
				t.Fatalf("judging the database changed it: %s; stamps %q", firstSnapshotDifference(catalog, after), migrationStamps(t, admin))
			}
		})
	}
}

func TestOnTheDatabaseOfTheNextVersionARoleThatBypassesTheRowPoliciesIsRefusedByThisVersionAndItsGatewayUntilItNoLongerDoes(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	if err := storage.MigrateSchemaWith(ctx, admin, storagetest.SimulatedNextVersion()); err != nil {
		t.Fatal(err)
	}
	var role string
	if err := runtime.QueryRowContext(ctx, `SELECT current_user`).Scan(&role); err != nil {
		t.Fatal(err)
	}
	judged := func() (string, string) {
		t.Helper()
		byGo := "ready"
		var unsafe *storage.RuntimeRoleError
		if err := storage.VerifyRuntimeRole(ctx, runtime); errors.As(err, &unsafe) {
			byGo = "runtime_role_invalid"
		} else if err != nil {
			t.Fatal(err)
		}
		command := exec.CommandContext(ctx, "bun", "packages/schema/test/verify-database.ts")
		command.Dir = filepath.Join("..", "..", "services", "gateway")
		command.Env = append(os.Environ(), "TETRAL_SCHEMA_VERIFY_URL="+storagetest.RuntimeDatabaseURL(t, runtime))
		output, err := command.Output()
		if err != nil {
			t.Fatal(err)
		}
		return byGo, strings.TrimSpace(string(output))
	}
	t.Cleanup(func() {
		_, _ = admin.ExecContext(context.Background(), "ALTER ROLE "+pgx.Identifier{role}.Sanitize()+" NOBYPASSRLS")
	})
	for _, step := range []struct{ change, want string }{
		{"", "ready"},
		{"BYPASSRLS", "runtime_role_invalid"},
		{"NOBYPASSRLS", "ready"},
	} {
		if step.change != "" {
			execAll(t, admin, "ALTER ROLE "+pgx.Identifier{role}.Sanitize()+" "+step.change)
		}
		if byGo, byGateway := judged(); byGo != step.want || byGateway != step.want {
			t.Fatalf("after %q this version judged the role %q and its Gateway %q; want %q of both", step.change, byGo, byGateway, step.want)
		}
	}
}

func earlierTenantData(t *testing.T, db *sql.DB) string {
	t.Helper()
	var snapshot strings.Builder
	for _, table := range []string{"workspaces", "agents", "agent_versions", "sessions", "computers"} {
		snapshot.WriteString(table + ":" + rowsOf(t, db, `SELECT (to_jsonb(r) - 'note_count')::text FROM `+pgx.Identifier{table}.Sanitize()+` r ORDER BY 1`) + "\n")
	}
	return snapshot.String()
}

func stampedVersions(t *testing.T, db *sql.DB) string {
	t.Helper()
	return strings.ReplaceAll(rowsOf(t, db, `SELECT version::text FROM tetral_schema_migrations ORDER BY version`), "; ", ",")
}

func rowsOf(t *testing.T, db *sql.DB, query string) string {
	t.Helper()
	rows, err := db.QueryContext(t.Context(), query)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	var all []string
	for rows.Next() {
		var row string
		if err := rows.Scan(&row); err != nil {
			t.Fatal(err)
		}
		all = append(all, row)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return strings.Join(all, "; ")
}

func execAll(t *testing.T, db *sql.DB, statements ...string) {
	t.Helper()
	for _, statement := range statements {
		if _, err := db.ExecContext(t.Context(), statement); err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
	}
}

func waitForBarrier(t *testing.T, db *sql.DB, result <-chan error) {
	t.Helper()
	waitFor(t, db, result, `SELECT EXISTS (SELECT 1 FROM pg_locks WHERE locktype = 'advisory' AND classid = 0 AND objid = `+strconv.FormatInt(storagetest.NextVersionBarrierLock, 10)+` AND NOT granted AND database = (SELECT oid FROM pg_database WHERE datname = current_database()))`)
}

func waitFor(t *testing.T, db *sql.DB, result <-chan error, condition string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	for {
		var reached bool
		if err := db.QueryRowContext(ctx, condition).Scan(&reached); err != nil {
			t.Fatalf("%s: %v", condition, err)
		}
		if reached {
			return
		}
		select {
		case err := <-result:
			t.Fatalf("the upgrade ended before it reached its barrier: %v", err)
		case <-ctx.Done():
			t.Fatalf("the upgrade did not reach its barrier: %s", condition)
		case <-time.After(time.Millisecond):
		}
	}
}

func TestAnUpgradeOverTwoVersionsAppliesBothInTheirOrder(t *testing.T) {
	t.Parallel()
	db := storagetest.NewPostgreSQLDB(t)
	ctx := t.Context()
	second := storage.SchemaMigration{Statements: []string{`CREATE TABLE release_marks (name TEXT NOT NULL, CONSTRAINT release_marks_pkey PRIMARY KEY (name))`}}
	third := storage.SchemaMigration{Statements: []string{`ALTER TABLE release_marks ADD COLUMN noted_at TIMESTAMPTZ`}}
	if err := storage.MigrateSchemaWith(ctx, db, second, third); err != nil {
		t.Fatalf("the upgrade over two versions: %v", err)
	}
	columns := rowsOf(t, db, `SELECT column_name FROM information_schema.columns WHERE table_schema = current_schema() AND table_name = 'release_marks' ORDER BY ordinal_position`)
	if versions, want := stampedVersions(t, db), versionsThrough(thisVersion()+2); versions != want || columns != "name; noted_at" {
		t.Fatalf("after the upgrade over two versions the versions are %q and the first one's table holds %q; want %s and the second one's column on it", versions, columns, want)
	}
}

func thisVersion() int { return len(schemaidentity.History()) }

func versionsThrough(last int) string {
	versions := make([]string, 0, last)
	for version := 1; version <= last; version++ {
		versions = append(versions, strconv.Itoa(version))
	}
	return strings.Join(versions, ",")
}
