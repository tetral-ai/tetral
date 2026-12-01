package runtimecontrol

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/queue"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	"github.com/tetral-ai/tetral/internal/workspace"
)

func replaceMalformedCustody(client *dbconnect.Client, request ReplaceMalformedRuntimeInputCustodyRequest) (ReplaceMalformedRuntimeInputCustodyResult, error) {
	var outcome ReplaceMalformedRuntimeInputCustodyResult
	err := client.WithWorkspaceTx(context.Background(), string(request.WorkspaceID), "queue.replace_malformed_runtime_input_custody", func(tx *dbconnect.Tx) error {
		var err error
		outcome, err = ReplaceMalformedRuntimeInputCustodyTx(context.Background(), tx, request)
		return err
	})
	return outcome, err
}

func mustEnqueue(t testing.TB, store *queue.PostgreSQLQueueStore, request queue.EnqueueRequest) *queue.Job {
	t.Helper()
	job, err := store.Enqueue(context.Background(), request)
	if err != nil {
		t.Fatalf("Enqueue(%s): %v", request.ID, err)
	}
	return job
}

func mustLeaseOne(t testing.TB, store *queue.PostgreSQLQueueStore, maxJobs int) *queue.Job {
	t.Helper()
	var leased []*queue.Job
	for empty := 0; len(leased) < maxJobs && empty < 2; {
		result, err := store.LeaseJobRunnerJobs(context.Background(), queue.LeaseJobRunnerJobsRequest{LeaseOwner: "job-runner-test", MaxJobs: maxJobs - len(leased), LeaseDuration: time.Minute})
		if err != nil {
			t.Fatalf("LeaseJobRunnerJobs: %v", err)
		}
		if len(result.Jobs) == 0 {
			empty++
		} else {
			empty = 0
		}
		leased = append(leased, result.Jobs...)
	}
	if len(leased) != 1 {
		t.Fatalf("LeaseJobRunnerJobs returned %d jobs; want 1", len(leased))
	}
	return leased[0]
}

func seedQueueRuntimeInbox(
	t testing.TB,
	db *sql.DB,
	sessionID string,
	threadID string,
	runtimeInputID string,
	inputKind string,
	eventIDsJSON string,
	sequenceFrom int64,
	sequenceTo int64,
) {
	t.Helper()
	const now = "2026-01-01T00:00:00Z"
	agentID := "agent_" + sessionID
	agentVersionID := "agv_" + sessionID
	statements := []struct {
		query string
		args  []any
	}{
		{`INSERT INTO workspaces (id, type, name, created_at) VALUES ('default', 'workspace', 'default', $1) ON CONFLICT (id) DO NOTHING`, []any{now}},
		{`INSERT INTO agents (workspace_id, id, name, version, created_at, updated_at) VALUES ('default', $1, $1, 1, $2, $2)`, []any{agentID, now}},
		{`INSERT INTO agent_versions (workspace_id, id, agent_id, version, config_json, config_hash, created_at) VALUES ('default', $1, $2, 1, '{}', $3, $4)`, []any{agentVersionID, agentID, "hash_" + sessionID, now}},
		{`INSERT INTO sessions (workspace_id, id, main_thread_id, type, status, lifecycle_state, agent_id, agent_version, installed_tools_json, created_at, updated_at) VALUES ('default', $1, $2, 'session', 'idle', 'active', $3, 1, '{}', $4, $4)`, []any{sessionID, threadID, agentID, now}},
		{`INSERT INTO session_threads (workspace_id, id, session_id, role, visibility, status, created_at, last_active_at, updated_at) VALUES ('default', $1, $2, 'main', 'public', 'idle', $3, $3, $3)`, []any{threadID, sessionID, now}},
		{`INSERT INTO session_runtime_inbox (workspace_id, session_id, session_thread_id, runtime_input_id, input_kind, event_ids_json, sequence_from, sequence_to, status,
			mail_delivery_id, mail_source_thread_id, mail_cause, created_at, updated_at)
			VALUES ('default', $1, $2, $3, $4, $5, $6, $7, 'queued',
			CASE WHEN $4 = 'agent_mail' THEN 'mail_' || $3 END, CASE WHEN $4 = 'agent_mail' THEN $2 END, CASE WHEN $4 = 'agent_mail' THEN 'send_message' END, $8, $8)`, []any{sessionID, threadID, runtimeInputID, inputKind, eventIDsJSON, sequenceFrom, sequenceTo, now}},
	}
	for _, statement := range statements {
		if _, err := db.ExecContext(context.Background(), statement.query, statement.args...); err != nil {
			t.Fatalf("seed Queue runtime Inbox: %v", err)
		}
	}
}

func runtimeInputPayload(t testing.TB, ws workspace.ID, sessionID string, threadID string, runtimeInputID string, inputKind string, sequenceFrom int64, sequenceTo int64) []byte {
	t.Helper()
	body, err := json.Marshal(map[string]any{
		"workspace_id":      string(ws),
		"session_id":        sessionID,
		"session_thread_id": threadID,
		"runtime_input_id":  runtimeInputID,
		"event_ids":         []string{"ev_" + runtimeInputID},
		"sequence_from":     sequenceFrom,
		"sequence_to":       sequenceTo,
		"input_kind":        inputKind,
	})
	if err != nil {
		t.Fatalf("marshal queue payload: %v", err)
	}
	return body
}

func TestAMalformedRuntimeInputJobIsDeadLetteredAndReplacedOnce(t *testing.T) {
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	client := dbconnect.NewClientForTesting(runtime)
	store := queue.NewPostgreSQLStore(client)
	now := time.Now().UTC()
	const (
		sessionID      = "sesn_queue_replace_malformed"
		threadID       = "thr_queue_replace_malformed"
		runtimeInputID = "rin_queue_replace_malformed"
	)
	seedQueueRuntimeInbox(t, admin, sessionID, threadID, runtimeInputID, "messages", `["evt_canonical"]`, 7, 7)
	queued := mustEnqueue(t, store, queue.EnqueueRequest{
		WorkspaceID: workspace.DefaultID, Kind: queue.KindRuntimeInput,
		PartitionKey: queue.FormatSessionPartitionKey(workspace.DefaultID, sessionID), DedupeKey: queue.FormatRuntimeInputDedupeKey(workspace.DefaultID, sessionID, runtimeInputID),
		PayloadVersion: 1, PayloadJSON: runtimeInputPayload(t, workspace.DefaultID, sessionID, threadID, runtimeInputID, "messages", 9, 9), Now: now,
	})
	leased := mustLeaseOne(t, store, 1)

	outcome, err := replaceMalformedCustody(client, ReplaceMalformedRuntimeInputCustodyRequest{
		WorkspaceID: workspace.DefaultID, SessionID: sessionID, RuntimeInputID: runtimeInputID,
		JobID: leased.ID, LeaseToken: leased.LeaseToken, Now: now.Add(time.Second),
	})
	if err != nil || !outcome.DeadLettered || !outcome.Replaced {
		t.Fatalf("replace malformed custody = (%+v,%v); want dead-lettered replacement", outcome, err)
	}
	var oldStatus, oldError string
	if err := admin.QueryRowContext(context.Background(), `SELECT status, last_error_kind FROM queue_jobs WHERE workspace_id='default' AND id=$1`, queued.ID).Scan(&oldStatus, &oldError); err != nil {
		t.Fatalf("read old malformed job: %v", err)
	}
	var replacements int
	var eventIDs string
	if err := admin.QueryRowContext(context.Background(), `SELECT count(*), COALESCE(max(payload_json::jsonb ->> 'event_ids'), '')
		FROM queue_jobs WHERE workspace_id='default' AND status='pending' AND dedupe_key=$1`, queue.FormatRuntimeInputDedupeKey(workspace.DefaultID, sessionID, runtimeInputID)).Scan(&replacements, &eventIDs); err != nil {
		t.Fatalf("read canonical replacement: %v", err)
	}
	if oldStatus != queue.StatusDeadLettered || oldError != "invalid_runtime_job_payload" || replacements != 1 || eventIDs != `["evt_canonical"]` {
		t.Fatalf("replacement state old=%s/%s pending=%d events=%s", oldStatus, oldError, replacements, eventIDs)
	}

	replayed, err := replaceMalformedCustody(client, ReplaceMalformedRuntimeInputCustodyRequest{
		WorkspaceID: workspace.DefaultID, SessionID: sessionID, RuntimeInputID: runtimeInputID,
		JobID: leased.ID, LeaseToken: leased.LeaseToken, Now: now.Add(2 * time.Second),
	})
	if err != nil || replayed != (ReplaceMalformedRuntimeInputCustodyResult{}) {
		t.Fatalf("replay malformed custody = (%+v,%v); want no-op", replayed, err)
	}
	if err := admin.QueryRowContext(context.Background(), `SELECT count(*) FROM queue_jobs
		WHERE workspace_id='default' AND status='pending' AND dedupe_key=$1`, queue.FormatRuntimeInputDedupeKey(workspace.DefaultID, sessionID, runtimeInputID)).Scan(&replacements); err != nil {
		t.Fatalf("count replay replacements: %v", err)
	}
	if replacements != 1 {
		t.Fatalf("replay replacements = %d; want one", replacements)
	}
}

func TestAMalformedEventlessRuntimeInputJobIsReplacedInItsCanonicalShape(t *testing.T) {
	for _, inputKind := range []string{"agent_mail", "task_notification"} {
		t.Run(inputKind, func(t *testing.T) {
			runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
			client := dbconnect.NewClientForTesting(runtime)
			store := queue.NewPostgreSQLStore(client)
			now := time.Now().UTC()
			sessionID := "sesn_queue_replace_" + inputKind
			threadID := "thr_queue_replace_" + inputKind
			runtimeInputID := inputKind + ":source_1"
			seedQueueRuntimeInbox(t, admin, sessionID, threadID, runtimeInputID, inputKind, `[]`, 0, 0)
			if _, err := admin.ExecContext(context.Background(), `UPDATE session_runtime_inbox
				SET sequence_from=NULL, sequence_to=NULL WHERE workspace_id='default' AND runtime_input_id=$1`, runtimeInputID); err != nil {
				t.Fatalf("clear eventless Inbox sequence: %v", err)
			}
			mustEnqueue(t, store, queue.EnqueueRequest{
				WorkspaceID: workspace.DefaultID, Kind: queue.KindRuntimeInput,
				PartitionKey: queue.FormatSessionPartitionKey(workspace.DefaultID, sessionID), DedupeKey: queue.FormatRuntimeInputDedupeKey(workspace.DefaultID, sessionID, runtimeInputID),
				PayloadVersion: 1, PayloadJSON: runtimeInputPayload(t, workspace.DefaultID, sessionID, threadID, runtimeInputID, "messages", 9, 9), Now: now,
			})
			leased := mustLeaseOne(t, store, 1)

			outcome, err := replaceMalformedCustody(client, ReplaceMalformedRuntimeInputCustodyRequest{
				WorkspaceID: workspace.DefaultID, SessionID: sessionID, RuntimeInputID: runtimeInputID,
				JobID: leased.ID, LeaseToken: leased.LeaseToken, Now: now.Add(time.Second),
			})
			if err != nil || !outcome.DeadLettered || !outcome.Replaced {
				t.Fatalf("replace %s custody = (%+v,%v); want dead-lettered replacement", inputKind, outcome, err)
			}
			var replacementKind, eventIDs string
			var sequenceFrom, sequenceTo int64
			if err := admin.QueryRowContext(context.Background(), `SELECT
				payload_json::jsonb ->> 'input_kind', payload_json::jsonb ->> 'event_ids',
				(payload_json::jsonb ->> 'sequence_from')::bigint, (payload_json::jsonb ->> 'sequence_to')::bigint
				FROM queue_jobs WHERE workspace_id='default' AND status='pending' AND dedupe_key=$1`,
				queue.FormatRuntimeInputDedupeKey(workspace.DefaultID, sessionID, runtimeInputID),
			).Scan(&replacementKind, &eventIDs, &sequenceFrom, &sequenceTo); err != nil {
				t.Fatalf("read %s replacement: %v", inputKind, err)
			}
			if replacementKind != inputKind || eventIDs != "[]" || sequenceFrom != 0 || sequenceTo != 0 {
				t.Fatalf("%s replacement = %s/%s/%d/%d; want canonical eventless shape", inputKind, replacementKind, eventIDs, sequenceFrom, sequenceTo)
			}
		})
	}
}

func TestAMalformedRuntimeInputJobOfADeliveredParkedOrMissingRowIsNotReplaced(t *testing.T) {
	for _, row := range []string{"delivering", "accepted", "delivering taken by a run", "accepted taken by a run", "parked", "missing"} {
		inboxStatus, claimed := strings.CutSuffix(row, " taken by a run")
		t.Run(row, func(t *testing.T) {
			runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
			client := dbconnect.NewClientForTesting(runtime)
			store := queue.NewPostgreSQLStore(client)
			now := time.Now().UTC()
			suffix := strings.ReplaceAll(row, " ", "_")
			sessionID := "sesn_queue_no_replace_" + suffix
			threadID := "thr_queue_no_replace_" + suffix
			runtimeInputID := "rin_queue_no_replace_" + suffix
			var runID sql.NullString
			if claimed {
				runID = sql.NullString{String: "evt_run_" + suffix, Valid: true}
			}
			seedQueueRuntimeInbox(t, admin, sessionID, threadID, runtimeInputID, "messages", `["evt_1"]`, 1, 1)
			if inboxStatus == "missing" {
				if _, err := admin.ExecContext(context.Background(), `DELETE FROM session_runtime_inbox WHERE workspace_id='default' AND runtime_input_id=$1`, runtimeInputID); err != nil {
					t.Fatalf("delete Inbox: %v", err)
				}
			} else if _, err := admin.ExecContext(context.Background(), `UPDATE session_runtime_inbox
				SET status=$2,binding_id='bind_1',binding_generation=1,target_runtime_id='runtime_1',run_id=$3
				WHERE workspace_id='default' AND runtime_input_id=$1`, runtimeInputID, inboxStatus, runID); err != nil {
				t.Fatalf("set Inbox status %s: %v", inboxStatus, err)
			}
			mustEnqueue(t, store, queue.EnqueueRequest{
				WorkspaceID: workspace.DefaultID, Kind: queue.KindRuntimeInput,
				PartitionKey: queue.FormatSessionPartitionKey(workspace.DefaultID, sessionID), DedupeKey: queue.FormatRuntimeInputDedupeKey(workspace.DefaultID, sessionID, runtimeInputID),
				PayloadVersion: 1, PayloadJSON: runtimeInputPayload(t, workspace.DefaultID, sessionID, threadID, runtimeInputID, "messages", 2, 2), Now: now,
			})
			leased := mustLeaseOne(t, store, 1)
			outcome, err := replaceMalformedCustody(client, ReplaceMalformedRuntimeInputCustodyRequest{
				WorkspaceID: workspace.DefaultID, SessionID: sessionID, RuntimeInputID: runtimeInputID,
				JobID: leased.ID, LeaseToken: leased.LeaseToken, Now: now.Add(time.Second),
			})
			if err != nil || !outcome.DeadLettered || outcome.Replaced {
				t.Fatalf("%s malformed disposition = (%+v,%v); want dead-letter/no replacement", inboxStatus, outcome, err)
			}
			if inboxStatus != "missing" {
				var current string
				var currentRun sql.NullString
				if err := admin.QueryRowContext(context.Background(), `SELECT status, run_id FROM session_runtime_inbox WHERE workspace_id='default' AND runtime_input_id=$1`, runtimeInputID).Scan(&current, &currentRun); err != nil {
					t.Fatalf("read Inbox status: %v", err)
				}
				want := inboxStatus
				if !claimed && (inboxStatus == "delivering" || inboxStatus == "accepted") {
					want = "dead_lettered"
				}
				if current != want || currentRun != runID {
					t.Fatalf("Inbox = %s run %v; want %s run %v", current, currentRun, want, runID)
				}
			}
		})
	}
}

func TestAMalformedRuntimeInputJobWhoseRowCannotBeReplacedKeepsItsLease(t *testing.T) {
	for _, test := range []struct {
		name         string
		eventIDsJSON string
		sequenceFrom int64
		sequenceTo   int64
	}{
		{name: "invalid event json", eventIDsJSON: `not-json`, sequenceFrom: 1, sequenceTo: 1},
		{name: "invalid event range", eventIDsJSON: `["evt_1"]`, sequenceFrom: 0, sequenceTo: 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
			client := dbconnect.NewClientForTesting(runtime)
			store := queue.NewPostgreSQLStore(client)
			now := time.Now().UTC()
			sessionID := "sesn_queue_integrity_" + strings.ReplaceAll(test.name, " ", "_")
			threadID := "thr_queue_integrity_" + strings.ReplaceAll(test.name, " ", "_")
			runtimeInputID := "rin_queue_integrity_" + strings.ReplaceAll(test.name, " ", "_")
			seedQueueRuntimeInbox(t, admin, sessionID, threadID, runtimeInputID, "messages", test.eventIDsJSON, test.sequenceFrom, test.sequenceTo)
			mustEnqueue(t, store, queue.EnqueueRequest{
				WorkspaceID: workspace.DefaultID, Kind: queue.KindRuntimeInput,
				PartitionKey: queue.FormatSessionPartitionKey(workspace.DefaultID, sessionID), DedupeKey: queue.FormatRuntimeInputDedupeKey(workspace.DefaultID, sessionID, runtimeInputID),
				PayloadVersion: 1, PayloadJSON: runtimeInputPayload(t, workspace.DefaultID, sessionID, threadID, runtimeInputID, "messages", 2, 2), Now: now,
			})
			leased := mustLeaseOne(t, store, 1)
			if _, err := replaceMalformedCustody(client, ReplaceMalformedRuntimeInputCustodyRequest{
				WorkspaceID: workspace.DefaultID, SessionID: sessionID, RuntimeInputID: runtimeInputID,
				JobID: leased.ID, LeaseToken: leased.LeaseToken, Now: now.Add(time.Second),
			}); !errors.As(err, new(*queue.IntegrityError)) {
				t.Fatalf("integrity replacement err = %v; want queue.IntegrityError", err)
			}
			var queueStatus, leaseToken string
			if err := admin.QueryRowContext(context.Background(), `SELECT status, COALESCE(lease_token, '') FROM queue_jobs WHERE workspace_id='default' AND id=$1`, leased.ID).Scan(&queueStatus, &leaseToken); err != nil {
				t.Fatalf("read preserved lease: %v", err)
			}
			if queueStatus != queue.StatusLeased || leaseToken != leased.LeaseToken {
				t.Fatalf("preserved lease = %s/%s; want leased/%s", queueStatus, leaseToken, leased.LeaseToken)
			}
		})
	}
}

func TestAFailedMalformedRuntimeInputReplacementRollsBackTheDeadLetter(t *testing.T) {
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	client := dbconnect.NewClientForTesting(runtime)
	store := queue.NewPostgreSQLStore(client)
	now := time.Now().UTC()
	const (
		sessionID      = "sesn_queue_replace_rollback"
		threadID       = "thr_queue_replace_rollback"
		runtimeInputID = "rin_queue_replace_rollback"
	)
	seedQueueRuntimeInbox(t, admin, sessionID, threadID, runtimeInputID, "messages", `["evt_rollback"]`, 1, 1)
	queued := mustEnqueue(t, store, queue.EnqueueRequest{
		WorkspaceID: workspace.DefaultID, Kind: queue.KindRuntimeInput,
		PartitionKey: queue.FormatSessionPartitionKey(workspace.DefaultID, sessionID), DedupeKey: queue.FormatRuntimeInputDedupeKey(workspace.DefaultID, sessionID, runtimeInputID),
		PayloadVersion: 1, PayloadJSON: runtimeInputPayload(t, workspace.DefaultID, sessionID, threadID, runtimeInputID, "messages", 2, 2), Now: now,
	})
	leased := mustLeaseOne(t, store, 1)
	if _, err := admin.ExecContext(context.Background(), `CREATE FUNCTION queue_fail_replacement_insert() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN IF NEW.id <> '`+queued.ID+`' THEN RAISE EXCEPTION 'synthetic replacement insert failure'; END IF; RETURN NEW; END $$;
		CREATE TRIGGER queue_fail_replacement_insert BEFORE INSERT ON queue_jobs FOR EACH ROW EXECUTE FUNCTION queue_fail_replacement_insert()`); err != nil {
		t.Fatalf("install replacement failure trigger: %v", err)
	}

	if _, err := replaceMalformedCustody(client, ReplaceMalformedRuntimeInputCustodyRequest{
		WorkspaceID: workspace.DefaultID, SessionID: sessionID, RuntimeInputID: runtimeInputID,
		JobID: leased.ID, LeaseToken: leased.LeaseToken, Now: now.Add(time.Second),
	}); err == nil {
		t.Fatal("replace malformed custody succeeded despite injected enqueue failure")
	}
	var status, token string
	var pending int
	if err := admin.QueryRowContext(context.Background(), `SELECT status, COALESCE(lease_token, '') FROM queue_jobs WHERE workspace_id='default' AND id=$1`, leased.ID).Scan(&status, &token); err != nil {
		t.Fatalf("read rolled-back old job: %v", err)
	}
	if err := admin.QueryRowContext(context.Background(), `SELECT count(*) FROM queue_jobs WHERE workspace_id='default' AND status='pending' AND dedupe_key=$1`, queue.FormatRuntimeInputDedupeKey(workspace.DefaultID, sessionID, runtimeInputID)).Scan(&pending); err != nil {
		t.Fatalf("count rolled-back replacements: %v", err)
	}
	if status != queue.StatusLeased || token != leased.LeaseToken || pending != 0 {
		t.Fatalf("rolled-back custody status=%s token=%s pending=%d; want original lease and no replacement", status, token, pending)
	}
}

func TestAMalformedRuntimeInputReplacementUnderAStaleLeaseChangesNothing(t *testing.T) {
	for _, test := range []struct {
		name   string
		mutate func(*testing.T, *sql.DB, *queue.Job) string
	}{
		{name: "wrong token", mutate: func(_ *testing.T, _ *sql.DB, _ *queue.Job) string { return "qlt_wrong" }},
		{name: "expired lease", mutate: func(t *testing.T, db *sql.DB, leased *queue.Job) string {
			t.Helper()
			if _, err := db.ExecContext(context.Background(), `UPDATE queue_jobs SET leased_until=clock_timestamp()-interval '1 second' WHERE workspace_id='default' AND id=$1`, leased.ID); err != nil {
				t.Fatalf("expire malformed lease: %v", err)
			}
			return leased.LeaseToken
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
			client := dbconnect.NewClientForTesting(runtime)
			store := queue.NewPostgreSQLStore(client)
			now := time.Now().UTC()
			sessionID := "sesn_queue_stale_" + strings.ReplaceAll(test.name, " ", "_")
			threadID := "thr_queue_stale_" + strings.ReplaceAll(test.name, " ", "_")
			runtimeInputID := "rin_queue_stale_" + strings.ReplaceAll(test.name, " ", "_")
			seedQueueRuntimeInbox(t, admin, sessionID, threadID, runtimeInputID, "messages", `["evt_stale"]`, 1, 1)
			queued := mustEnqueue(t, store, queue.EnqueueRequest{
				WorkspaceID: workspace.DefaultID, Kind: queue.KindRuntimeInput,
				PartitionKey: queue.FormatSessionPartitionKey(workspace.DefaultID, sessionID), DedupeKey: queue.FormatRuntimeInputDedupeKey(workspace.DefaultID, sessionID, runtimeInputID),
				PayloadVersion: 1, PayloadJSON: runtimeInputPayload(t, workspace.DefaultID, sessionID, threadID, runtimeInputID, "messages", 2, 2), Now: now,
			})
			leased := mustLeaseOne(t, store, 1)
			token := test.mutate(t, admin, leased)
			outcome, err := replaceMalformedCustody(client, ReplaceMalformedRuntimeInputCustodyRequest{
				WorkspaceID: workspace.DefaultID, SessionID: sessionID, RuntimeInputID: runtimeInputID,
				JobID: leased.ID, LeaseToken: token, Now: now.Add(time.Second),
			})
			if err != nil || outcome != (ReplaceMalformedRuntimeInputCustodyResult{}) {
				t.Fatalf("stale replacement = (%+v,%v); want no-op", outcome, err)
			}
			var status string
			var replacements int
			if err := admin.QueryRowContext(context.Background(), `SELECT status FROM queue_jobs WHERE workspace_id='default' AND id=$1`, queued.ID).Scan(&status); err != nil {
				t.Fatalf("read stale old job: %v", err)
			}
			if err := admin.QueryRowContext(context.Background(), `SELECT count(*) FROM queue_jobs WHERE workspace_id='default' AND status='pending' AND dedupe_key=$1`, queue.FormatRuntimeInputDedupeKey(workspace.DefaultID, sessionID, runtimeInputID)).Scan(&replacements); err != nil {
				t.Fatalf("count stale replacements: %v", err)
			}
			if status != queue.StatusLeased || replacements != 0 {
				t.Fatalf("stale custody status=%s replacements=%d; want leased/0", status, replacements)
			}
		})
	}
}
