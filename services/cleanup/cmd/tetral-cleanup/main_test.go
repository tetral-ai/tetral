package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/tetral-ai/tetral/internal/blob"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	"github.com/tetral-ai/tetral/internal/workload"
	"github.com/tetral-ai/tetral/internal/workload/workloadtest"
	tetralcleanup "github.com/tetral-ai/tetral/services/cleanup"
)

func TestCleanupCommandSuccessLogUsesSharedOperationFields(t *testing.T) {
	var buffer bytes.Buffer
	logger := workload.NewLogger(&buffer, tetralcleanup.ServiceName, "test", "unit")

	logCleanupClaimDue(logger, tetralcleanup.SchedulingResult{Elected: true, Attempted: 3, Claimed: 2}, nil, 10, 25*time.Millisecond)

	var fields map[string]any
	if err := json.Unmarshal(buffer.Bytes(), &fields); err != nil {
		t.Fatalf("decode success log: %v; line=%s", err, buffer.String())
	}
	want := map[string]any{
		"msg":                    "cleanup.claim_due.completed",
		"service.name":           tetralcleanup.ServiceName,
		"deployment.environment": "test",
		"service.version":        "unit",
		"operation":              "cleanup.claim_due",
		"event.kind":             "cleanup.claim_due.completed",
		"component":              tetralcleanup.ServiceName,
		"outcome":                "completed",
		"duration.ms":            float64(25),
		"candidate.count":        float64(3),
		"cleanup.jobs.claimed":   float64(2),
		"failed.count":           float64(0),
		"cleanup.claim.limit":    float64(10),
	}
	for key, value := range want {
		if fields[key] != value {
			t.Fatalf("field %s = %#v; want %#v in %#v", key, fields[key], value, fields)
		}
	}
	for _, forbidden := range []string{"workspace.id", "session.id", "thread.id", "job.id", "cleanup.id", "error.message", "secret"} {
		if _, ok := fields[forbidden]; ok {
			t.Fatalf("success log included forbidden field %s: %#v", forbidden, fields)
		}
	}
}

func TestCleanupMetricsCollectSchedulerSeries(t *testing.T) {
	metrics := tetralcleanup.NewSchedulerMetrics()
	metrics.ObserveClaimDue(3, 40*time.Millisecond, nil)
	samples, err := metrics.Collector()(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	legacy, budget, expired := 0, map[string]bool{}, map[string]bool{}
	for _, sample := range samples {
		switch {
		case sample.Family == "tetral_operation_duration_seconds":
		case sample.Name == "tetral_cleanup_retention_budget_exhausted_total":
			if len(sample.Labels) != 1 || sample.Labels[0].Name != "phase" {
				t.Fatalf("budget sample labels = %#v; want only the fixed phase label", sample.Labels)
			}
			budget[sample.Labels[0].Value] = true
		case sample.Name == "cleanup_controller_requests_expired_total":
			if len(sample.Labels) != 1 || sample.Labels[0].Name != "cause" {
				t.Fatalf("expiry sample labels = %#v; want only the fixed cause label", sample.Labels)
			}
			expired[sample.Labels[0].Value] = true
		default:
			legacy++
			if len(sample.Labels) != 0 {
				t.Fatalf("sample %s labels = %#v; want no workspace/session labels", sample.Name, sample.Labels)
			}
		}
	}
	if legacy != 3 || !budget[tetralcleanup.RetentionPhaseIdempotency] || !budget[tetralcleanup.RetentionPhaseStreamChanges] || len(budget) != 2 {
		t.Fatalf("collected samples = %#v; want three scheduler series and one budget series per retention phase", samples)
	}
	if !expired[tetralcleanup.RequestCauseClaimExpired] || !expired[tetralcleanup.RequestCausePendingExpired] || len(expired) != 2 {
		t.Fatalf("collected samples = %#v; want one request expiry series per cause", samples)
	}
}

func TestCleanupPhasesRunInOrderAndReturnJoinedErrors(t *testing.T) {
	ctx := context.Background()
	admin := storagetest.NewPostgreSQLAdminDB(t)
	w := storagetest.OpenRuntimeRoleDBWithTracer(t, admin, nil)
	for _, statement := range []string{
		`INSERT INTO workspaces (id, type, name, created_at) VALUES ('ws_phases', 'workspace', 'ws_phases', now())`,
		`INSERT INTO agents (workspace_id, id, name, version, created_at, updated_at) VALUES ('ws_phases', 'agent_phases', 'agent', 1, now(), now())`,
		`INSERT INTO agent_versions (workspace_id, id, agent_id, version, config_json, config_hash, created_at) VALUES ('ws_phases', 'agv_phases', 'agent_phases', 1, '{}', 'h', now())`,
		`INSERT INTO sessions (workspace_id, id, main_thread_id, type, status, lifecycle_state, agent_id, agent_version, created_at, updated_at) VALUES ('ws_phases', 'sesn_phases', 'thr_phases', 'session', 'idle', 'active', 'agent_phases', 1, now(), now())`,
		`INSERT INTO session_threads (workspace_id, id, session_id, role, visibility, status, created_at, last_active_at, updated_at) VALUES ('ws_phases', 'thr_phases', 'sesn_phases', 'main', 'public', 'idle', now(), now(), now())`,
		`INSERT INTO session_event_idempotency_keys (workspace_id, session_id, idempotency_key_digest, canonical_request_hash, response_events_json, created_at, updated_at) VALUES ('ws_phases', 'sesn_phases', '\xdead', '\x00', '[]', now() - interval '2 days', now() - interval '2 days')`,
		`INSERT INTO session_events (workspace_id, session_id, session_thread_id, event_id, sequence, type, payload_json, created_at, updated_at) VALUES ('ws_phases', 'sesn_phases', 'thr_phases', 'evt_phases', 1, 'agent.message', '{}', now(), now())`,
		`INSERT INTO session_event_stream_changes (workspace_id, session_id, event_id, session_thread_id, revision, visibility, session_visible, changed_at) VALUES ('ws_phases', 'sesn_phases', 'evt_phases', 'thr_phases', 1, 'public', true, now() - interval '2 days')`,
		`INSERT INTO computers (workspace_id, session_id, id, kind, working_directory, drive_exclude, association_state, execution_state) VALUES ('ws_phases', 'sesn_phases', 'comp_phases', 'cloud', '/workspace', '[]', 'attached', 'waiting')`,
		`INSERT INTO computer_requests (workspace_id, id, session_id, computer_id, kind, state, pending_since) VALUES ('ws_phases', 'creq_phases', 'sesn_phases', 'comp_phases', 'new', 'pending', now() - interval '1 hour')`,
		`CREATE FUNCTION public.fail_marker_receipt() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
			IF OLD.idempotency_key_digest = '\xdead'::bytea THEN RAISE EXCEPTION 'fixture receipt failure' USING ERRCODE = 'P0001'; END IF; RETURN OLD; END $$`,
		`CREATE TRIGGER fail_marker_receipt BEFORE DELETE ON session_event_idempotency_keys FOR EACH ROW EXECUTE FUNCTION public.fail_marker_receipt()`,
	} {
		if _, err := admin.Exec(statement); err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
	}
	tracer := &phaseTracer{}
	client := dbconnect.NewClientForTesting(storagetest.OpenRuntimeRoleDBWithTracer(t, w, tracer))
	cfg, err := tetralcleanup.ConfigFromEnv(cleanupEnvMap{})
	if err != nil {
		t.Fatal(err)
	}
	metrics := tetralcleanup.NewSchedulerMetrics()
	var output bytes.Buffer
	logger := workload.NewLogger(&output, tetralcleanup.ServiceName, "test", "unit")
	err = runPhases(ctx, logger, client, cfg, metrics)
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "P0001" {
		t.Fatalf("run error = %v; want the receipt phase's fixture failure", err)
	}
	if got := strings.Join(tracer.phases(), " "); got != "computers schedule idempotency changes" {
		t.Fatalf("phase order = %q; want computers schedule idempotency changes", got)
	}
	var changes int
	if err := admin.QueryRow(`SELECT count(*) FROM session_event_stream_changes`).Scan(&changes); err != nil || changes != 0 {
		t.Fatalf("change retention after the receipt failure left %d rows (%v)", changes, err)
	}
	samples, err := metrics.Collector()(ctx)
	if err != nil {
		t.Fatal(err)
	}
	expired := map[string]float64{}
	for _, sample := range samples {
		if sample.Name == "cleanup_controller_requests_expired_total" {
			expired[sample.Labels[0].Value] = sample.Value
		}
	}
	if expired[tetralcleanup.RequestCausePendingExpired] != 1 || expired[tetralcleanup.RequestCauseClaimExpired] != 0 {
		t.Fatalf("collected request expiries = %v; want the overdue pending request counted before the joined error returned", expired)
	}

	cancelled, cancel := context.WithCancel(ctx)
	tracer.reset()
	tracer.cancelAt, tracer.cancel = "tetral_prune_event_idempotency", cancel
	output.Reset()
	err = runPhases(cancelled, logger, client, cfg, metrics)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled run error = %v; want cancellation", err)
	}
	if got := strings.Join(tracer.phases(), " "); got != "computers schedule idempotency" {
		t.Fatalf("phases after cancellation = %q; want change retention skipped", got)
	}
	if strings.Contains(output.String(), `"phase":"stream_changes"`) {
		t.Fatalf("change retention ran after cancellation: %s", output.String())
	}
}

func TestCleanupRecordsItsColdStartBeforeItsRun(t *testing.T) {
	admin := storagetest.NewPostgreSQLAdminDB(t)
	w := storagetest.OpenRuntimeRoleDBWithTracer(t, admin, nil)
	scheduled := make(chan struct{})
	var once sync.Once
	tracer := &phaseTracer{onPhase: func(phase string) {
		if phase == "schedule" {
			once.Do(func() { close(scheduled) })
		}
	}}
	previousOpen, previousVerify, previousBlobConfig, previousBlobStore, previousRun := openDatabase, verifySchema, loadBlobConfig, openBlobStore, runWorkload
	openDatabase = func(context.Context) (dbconnect.OpenResult, error) {
		return dbconnect.OpenResult{Client: dbconnect.NewClientForTesting(storagetest.OpenRuntimeRoleDBWithTracer(t, w, tracer))}, nil
	}
	verifySchema = func(context.Context, *dbconnect.Client) error { return nil }
	loadBlobConfig = func() (*blob.Config, error) { return &blob.Config{}, nil }
	openBlobStore = func(context.Context, *blob.Config) (driveBlobStore, error) {
		return closableBlobStore{blob.NewFakeBlobStore()}, nil
	}
	runWorkload = func(ctx context.Context, _ workload.Config) error {
		select {
		case <-scheduled:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	t.Cleanup(func() {
		openDatabase, verifySchema, loadBlobConfig, openBlobStore, runWorkload = previousOpen, previousVerify, previousBlobConfig, previousBlobStore, previousRun
	})

	stderr, finish := captureStderr(t)
	err := run(context.Background(), cleanupEnvMap{}, nil)
	finish()
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	var events []string
	coldStart, firstRunRecord := -1, -1
	for i, line := range strings.Split(strings.TrimSpace(stderr.String()), "\n") {
		var record map[string]any
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			t.Fatalf("record %d is not JSON: %q", i, line)
		}
		event, _ := record["event"].(string)
		events = append(events, event)
		if event == "cold_start.completed" && record["cold_start.kind"] == "service" {
			coldStart = i
		}
		if strings.HasPrefix(event, "cleanup.") && firstRunRecord < 0 {
			firstRunRecord = i
		}
	}
	if coldStart < 0 || firstRunRecord < 0 || coldStart > firstRunRecord {
		t.Fatalf("records %v; want the service cold_start.completed before the run's first cleanup record", events)
	}
}

type phaseTracer struct {
	mu       sync.Mutex
	seen     []string
	cancelAt string
	cancel   context.CancelFunc
	onPhase  func(string)
}

func (p *phaseTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	phase := ""
	switch {
	case strings.Contains(data.SQL, "tetral_cleanup_expired_connections"), strings.Contains(data.SQL, "tetral_cleanup_due_requests"):
		phase = "computers"
	case strings.Contains(data.SQL, "tetral_cleanup_due_sessions"):
		phase = "schedule"
	case strings.Contains(data.SQL, "tetral_prune_event_idempotency"):
		phase = "idempotency"
	case strings.Contains(data.SQL, "tetral_prune_event_changes"):
		phase = "changes"
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if phase != "" && (len(p.seen) == 0 || p.seen[len(p.seen)-1] != phase) {
		p.seen = append(p.seen, phase)
	}
	if phase != "" && p.onPhase != nil {
		p.onPhase(phase)
	}
	if p.cancelAt != "" && strings.Contains(data.SQL, p.cancelAt) && p.cancel != nil {
		p.cancel()
	}
	return ctx
}

func (*phaseTracer) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func (p *phaseTracer) phases() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string(nil), p.seen...)
}

func (p *phaseTracer) reset() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.seen = nil
}

func TestCleanupDrivePassLogsFailuresAndDeletesDueBlobs(t *testing.T) {
	admin := storagetest.NewPostgreSQLAdminDB(t)
	w := storagetest.OpenRuntimeRoleDBWithTracer(t, admin, nil)
	const dueKey = "drives/default/drive_mode_test/due"

	for _, statement := range []string{
		`INSERT INTO drives(workspace_id,drive_id) VALUES ('default','drive_mode_failing')`,
		`INSERT INTO drives(workspace_id,drive_id,deleted_at) VALUES ('default','drive_mode_test',clock_timestamp())`,
		`INSERT INTO drive_blob_cleanup(workspace_id,blob_key,delete_after) VALUES ('default','` + dueKey + `',clock_timestamp())`,
		`CREATE FUNCTION fail_drive_cleanup() RETURNS trigger LANGUAGE plpgsql AS $$BEGIN RAISE EXCEPTION 'injected drive cleanup failure'; END$$`,
		`CREATE TRIGGER fail_drive_cleanup BEFORE UPDATE ON drives FOR EACH ROW WHEN (OLD.drive_id = 'drive_mode_failing') EXECUTE FUNCTION fail_drive_cleanup()`,
	} {
		if _, err := admin.Exec(statement); err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
	}
	blobs := blob.NewFakeBlobStore()
	if err := blobs.Put(context.Background(), dueKey, strings.NewReader("partial"), 7); err != nil {
		t.Fatal(err)
	}
	var output bytes.Buffer
	logger := workload.NewLogger(&output, tetralcleanup.ServiceName, "test", "unit")
	err := tetralcleanup.RunDrives(context.Background(), dbconnect.NewClientForTesting(storagetest.OpenRuntimeRoleDBWithTracer(t, w, nil)), closableBlobStore{blobs}, logger)
	if err == nil {
		t.Fatal("a drive pass with a failed drive succeeded; want an error")
	}
	if !strings.Contains(output.String(), `"drive.cleanup_failed"`) || !strings.Contains(output.String(), "drive_mode_failing") {
		t.Fatalf("drive pass log has no drive.cleanup_failed record for drive_mode_failing: %s", output.String())
	}
	if failed := workloadtest.Find(workloadtest.Records(t, output.Bytes()), "drive.cleanup_failed"); len(failed) != 1 ||
		failed[0]["error.message"] != "ERROR: injected drive cleanup failure (SQLSTATE P0001)" {
		t.Fatalf("drive.cleanup_failed = %v; want the injected failure as its cause", failed)
	}
	var rows int
	if err := admin.QueryRow(`SELECT count(*) FROM drives WHERE drive_id='drive_mode_test'`).Scan(&rows); err != nil || rows != 0 {
		t.Fatalf("deleted drive rows = %d, %v after the drive run; want 0", rows, err)
	}
	if err := admin.QueryRow(`SELECT count(*) FROM drive_blob_cleanup`).Scan(&rows); err != nil || rows != 0 || blobs.Has(dueKey) {
		t.Fatalf("due blob entries = %d, %v, blob kept %v after the drive run; want the due blob deleted", rows, err, blobs.Has(dueKey))
	}
}

type closableBlobStore struct{ *blob.FakeBlobStore }

func (closableBlobStore) Close() error { return nil }

type cleanupEnvMap map[string]string

func (m cleanupEnvMap) Getenv(key string) string { return m[key] }

func captureStderr(t *testing.T) (*bytes.Buffer, func()) {
	t.Helper()
	previous := os.Stderr
	readEnd, writeEnd, err := os.Pipe()
	if err != nil {
		t.Fatalf("pipe: %v", err)
	}
	os.Stderr = writeEnd
	var buffer bytes.Buffer
	done := make(chan struct{})
	go func() {
		_, _ = buffer.ReadFrom(readEnd)
		close(done)
	}()
	finish := func() {
		_ = writeEnd.Close()
		os.Stderr = previous
		<-done
		_ = readEnd.Close()
	}
	t.Cleanup(func() {
		if os.Stderr == writeEnd {
			finish()
		}
	})
	return &buffer, finish
}
