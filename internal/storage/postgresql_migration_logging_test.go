package storage_test

import (
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"

	"github.com/tetral-ai/tetral/internal/schemaidentity"
	"github.com/tetral-ai/tetral/internal/storage"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	"github.com/tetral-ai/tetral/internal/workload/workloadtest"
)

func TestMigrationLogsObserveRollbackAndRetryWithTheDriverErrorAsCause(t *testing.T) {
	t.Parallel()
	db := storagetest.NewEmptyPostgreSQLAdminDB(t)
	_, err := db.Exec(`CREATE SCHEMA schema_fault; CREATE FUNCTION schema_fault.reject_migration() RETURNS event_trigger LANGUAGE plpgsql AS $$
BEGIN
 IF EXISTS(SELECT 1 FROM pg_event_trigger_ddl_commands() WHERE object_identity='public.idx_runtime_processes_current') THEN
  RAISE EXCEPTION 'private-migration-message' USING ERRCODE = '42501', DETAIL = 'private-migration-detail';
 END IF;
END $$;
CREATE EVENT TRIGGER reject_migration ON ddl_command_end WHEN TAG IN ('CREATE INDEX') EXECUTE FUNCTION schema_fault.reject_migration()`)
	if err != nil {
		t.Fatal(err)
	}
	var logs bytes.Buffer
	ctx := storage.WithMigrationLogger(context.Background(), workloadtest.Logger(t, &logs, "tetral-server", "../launcher/observability.json"))
	if err := storage.MigrateSchema(ctx, db); err == nil {
		t.Fatal("expected rejected DDL")
	}
	records := migrationLogRecords(t, &logs)
	if len(records) != 2 {
		t.Fatalf("records = %d; want start and failure", len(records))
	}
	failed := records[1]
	if failed["msg"] != "schema.migration.failed" || failed["schema.version"] != float64(1) || failed["schema.step"] != "index_runtime_processes_current" || failed["db.sqlstate"] != "42501" || failed["transaction.outcome"] != "rolled_back" ||
		failed["error.message"] != "ERROR: private-migration-message (SQLSTATE 42501)" {
		t.Fatalf("failure record = %#v", failed)
	}
	var stamps, columns int
	if err := db.QueryRow(`SELECT count(*) FROM pg_class WHERE relnamespace='public'::regnamespace AND relname='tetral_schema_migrations'`).Scan(&stamps); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(`SELECT count(*) FROM information_schema.columns WHERE table_name='sessions' AND column_name LIKE 'agent_%'`).Scan(&columns); err != nil {
		t.Fatal(err)
	}
	if stamps != 0 || columns != 0 {
		t.Fatalf("rollback left stamps=%d columns=%d", stamps, columns)
	}
	if _, err := db.Exec(`DROP EVENT TRIGGER reject_migration; DROP FUNCTION schema_fault.reject_migration()`); err != nil {
		t.Fatal(err)
	}
	if err := storage.MigrateSchema(ctx, db); err != nil {
		t.Fatal(err)
	}
	records = migrationLogRecords(t, &logs)
	if len(records) != 2*len(schemaidentity.History()) {
		t.Fatalf("retry records = %#v; want a start and a completion of each version", records)
	}
	for index, record := range records {
		version, msg := float64(index/2+1), "schema.migration.started"
		if index%2 == 1 {
			msg = "schema.migration.completed"
		}
		if record["msg"] != msg || record["schema.version"] != version || (index%2 == 1 && record["transaction.outcome"] != "committed") {
			t.Fatalf("retry record %d = %#v; want %s of version %v", index, record, msg, version)
		}
	}
	if err := storage.VerifySchema(ctx, db); err != nil {
		t.Fatal(err)
	}
	if err := storage.MigrateSchema(ctx, db); err != nil {
		t.Fatal(err)
	}
	if logs.Len() != 0 {
		t.Fatal("up-to-date database logged another migration")
	}
}

func TestMigrationCommitAcknowledgementLossLogsUnknown(t *testing.T) {
	t.Parallel()
	admin := storagetest.NewEmptyPostgreSQLAdminDB(t)
	config, err := pgx.ParseConfig(storagetest.AdminDatabaseURL(t, admin))
	if err != nil {
		t.Fatal(err)
	}
	db := sql.OpenDB(lostCommitConnector{stdlib.GetConnector(*config)})
	defer func() { _ = db.Close() }()
	var logs bytes.Buffer
	ctx := storage.WithMigrationLogger(context.Background(), workloadtest.Logger(t, &logs, "tetral-server", "../launcher/observability.json"))
	if err := storage.MigrateSchema(ctx, db); err == nil {
		t.Fatal("expected lost acknowledgement")
	}
	records := migrationLogRecords(t, &logs)
	if len(records) != 2 || records[1]["schema.step"] != "commit" || records[1]["transaction.outcome"] != "unknown" || records[1]["error.message"] != "private-commit-response" {
		t.Fatalf("records = %#v", records)
	}
	var stamps int
	if err := admin.QueryRow(`SELECT count(*) FROM tetral_schema_migrations WHERE version = 1`).Scan(&stamps); err != nil {
		t.Fatal(err)
	}
	if stamps != 1 {
		t.Fatal("fixture did not commit V1")
	}
	if err := storage.MigrateSchema(ctx, admin); err != nil {
		t.Fatalf("retry after reconnect: %v", err)
	}
	if err := storage.VerifySchema(ctx, admin); err != nil {
		t.Fatal(err)
	}
}

func migrationLogRecords(t *testing.T, logs *bytes.Buffer) []map[string]any {
	t.Helper()
	var records []map[string]any
	decoder := json.NewDecoder(logs)
	for decoder.More() {
		var record map[string]any
		if err := decoder.Decode(&record); err != nil {
			t.Fatal(err)
		}
		if record["operation"] != "database.migrate" || record["duration_ms"].(float64) < 0 {
			t.Fatalf("invalid migration record: %#v", record)
		}
		records = append(records, record)
	}
	return records
}

type lostCommitConnector struct{ driver.Connector }

func (c lostCommitConnector) Connect(ctx context.Context) (driver.Conn, error) {
	conn, err := c.Connector.Connect(ctx)
	if err != nil {
		return nil, err
	}
	return lostCommitConn{conn}, nil
}

type lostCommitConn struct{ driver.Conn }

func (c lostCommitConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	return c.Conn.(driver.ExecerContext).ExecContext(ctx, query, args)
}

func (c lostCommitConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	return c.Conn.(driver.QueryerContext).QueryContext(ctx, query, args)
}

func (c lostCommitConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	tx, err := c.Conn.(driver.ConnBeginTx).BeginTx(ctx, opts)
	if err != nil {
		return nil, err
	}
	return lostCommitTx{tx}, nil
}

type lostCommitTx struct{ driver.Tx }

func (tx lostCommitTx) Commit() error {
	if err := tx.Tx.Commit(); err != nil {
		return err
	}
	return errors.New("private-commit-response")
}
