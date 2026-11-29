package agentruntimebridge

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/queue"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/sessionfixture"
	"github.com/tetral-ai/tetral/internal/workspace"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
)

func TestDriveSyncInputLeavesAClosingChildForTheMainThread(t *testing.T) {
	closed, terminated := []string{"session.thread_status_idle"}, []string{"session.thread_status_terminated"}
	for _, tc := range []struct {
		name      string
		status    string
		leave     func(t *testing.T, f driveSyncChild)
		processed []string
	}{
		{"child close", "queued", closeDriveSyncChild, closed},
		{"child termination", "queued", terminateDriveSyncChild, terminated},
		{"child close of a delivering input", "delivering", closeDriveSyncChild, closed},
		{"child termination of an accepted input", "accepted", terminateDriveSyncChild, terminated},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newDriveSyncChild(t)
			if tc.status != "queued" {
				if _, err := f.admin.ExecContext(f.ctx, `UPDATE session_runtime_inbox SET status=$2,binding_id=$3,binding_generation=1,target_pod_uid=$4
					WHERE workspace_id='default' AND runtime_input_id=$1`, f.inputID, tc.status, f.bindingID, f.podUID); err != nil {
					t.Fatal(err)
				}
			}
			before := f.jobs(t)
			if len(before) != 1 || before[0].status != queue.StatusPending || before[0].thread != f.childID {
				t.Fatalf("jobs before the child leaves = %+v; want one pending job of the child", before)
			}
			tc.leave(t, f)
			sessionfixture.RequireEventsProcessedForTest(t, f.admin, f.sessionID, true, tc.processed...)
			var thread, inboxStatus string
			var bound bool
			if err := f.admin.QueryRowContext(f.ctx, `SELECT session_thread_id,status,binding_id IS NOT NULL FROM session_runtime_inbox
				WHERE workspace_id='default' AND runtime_input_id=$1`, f.inputID).Scan(&thread, &inboxStatus, &bound); err != nil {
				t.Fatal(err)
			}
			if thread != f.mainID || inboxStatus != "queued" || bound {
				t.Fatalf("drive_sync input = thread %s, %s, bound %v; want queued on the main thread %s with no binding", thread, inboxStatus, bound, f.mainID)
			}
			after := f.jobs(t)
			if len(after) != 2 || after[0].status != queue.StatusCancelled || after[1].status != queue.StatusPending || after[1].thread != f.mainID {
				t.Fatalf("jobs after the child leaves = %+v; want the child's cancelled and one pending job of the main thread", after)
			}
		})
	}
}

type driveSyncChild struct {
	ctx                                 context.Context
	runtime, admin                      *sql.DB
	sessionID, mainID, childID, inputID string
	bindingID, podUID                   string
	store                               *PostgreSQLBridgeAPIStore
}

type driveSyncJob struct{ status, thread string }

func newDriveSyncChild(t *testing.T) driveSyncChild {
	t.Helper()
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	f := driveSyncChild{ctx: context.Background(), runtime: runtime, admin: admin, sessionID: "sesn_dsync_close", mainID: "thr_dsync_close_main",
		childID: "thr_dsync_close_child", bindingID: "bind_dsync_close", podUID: "pod_dsync_close"}
	sessionfixture.SeedBridgeAPISession(t, admin, "default", f.sessionID, f.mainID)
	sessionfixture.SeedBridgeAPIChildThread(t, admin, "default", f.sessionID, f.mainID, f.childID)
	seedBridgeAPIEvent(t, admin, "default", f.sessionID, f.childID, "evt_dsync_close_child_created",
		sessionfixture.NextBridgeAPIEventSequenceForTest(t, admin, f.sessionID, f.childID), "session.thread_created",
		`{"type":"session.thread_created"}`)
	sessionfixture.SeedChildLineageForTest(t, admin, "default", f.sessionID, f.childID, "sevt_dsync_close_spawn")
	seedBridgeAPIRuntimeBinding(t, admin, "default", f.sessionID, f.bindingID, 1, f.podUID)
	for _, statement := range []string{
		`INSERT INTO computers (workspace_id,session_id,id,kind,environment_id,working_directory,networking,drive_exclude,association_state,execution_state)
			VALUES ('default','sesn_dsync_close','comp_dsync_close','cloud','env_sesn_dsync_close','/workspace','{"type":"unrestricted"}','[]','attached','waiting')`,
		`INSERT INTO instances (workspace_id,id,kind,name,registration_state) VALUES ('default','inst_dsync_close','user','dsync','active')`,
		`INSERT INTO instance_credentials (workspace_id,instance_id,id,state,key_digest,expires_at,delivery)
			VALUES ('default','inst_dsync_close','ccred_dsync_close','active',sha256('ccred_dsync_close'::bytea),clock_timestamp()+interval '1 day','response')`,
		`INSERT INTO instance_connections (workspace_id,instance_id,id,credential_id,hub_pod,connected_at,lease_expires_at,stream_count)
			VALUES ('default','inst_dsync_close','conn_0000000000000000000000000000d5c1','ccred_dsync_close','pod',clock_timestamp(),clock_timestamp()+interval '45 seconds',1)`,
	} {
		if _, err := admin.ExecContext(f.ctx, statement); err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
	}
	if err := dbconnect.NewClientForTesting(admin).WithWorkspaceTx(f.ctx, "default", "test.drive_sync_report", func(tx *dbconnect.Tx) error {
		return runtimecontrol.StoreDriveSyncReportTx(f.ctx, tx, workspace.DefaultID, runtimecontrol.DriveSyncReport{
			SessionID: f.sessionID, ConnectionID: "conn_0000000000000000000000000000d5c1", MessageID: "msg_dsync_close", BindingID: "bind_cli_dsync_close",
			ComputerID: "comp_dsync_close", DriveSyncJSON: `{"committed":0,"deleted":0,"rejected":[],"not_synced":[]}`,
		}, f.childID, time.Now().UTC())
	}); err != nil {
		t.Fatalf("store the drive sync report: %v", err)
	}
	if err := admin.QueryRowContext(f.ctx, `SELECT runtime_input_id FROM session_drive_sync_reports WHERE workspace_id='default' AND session_id=$1`,
		f.sessionID).Scan(&f.inputID); err != nil {
		t.Fatal(err)
	}
	f.store = NewPostgreSQLBridgeAPIStore(dbconnect.NewClientForTesting(runtime))
	return f
}

func (f driveSyncChild) jobs(t *testing.T) []driveSyncJob {
	t.Helper()
	rows, err := f.admin.QueryContext(f.ctx, `SELECT status,payload_json FROM queue_jobs WHERE workspace_id='default' AND kind='runtime_input'
		AND dedupe_key=$1 ORDER BY created_at,id`, queue.FormatRuntimeInputDedupeKey(workspace.DefaultID, f.sessionID, f.inputID))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	var jobs []driveSyncJob
	for rows.Next() {
		var job driveSyncJob
		var payload string
		if err := rows.Scan(&job.status, &payload); err != nil {
			t.Fatal(err)
		}
		var decoded struct {
			Thread string `json:"session_thread_id"`
		}
		if err := json.Unmarshal([]byte(payload), &decoded); err != nil {
			t.Fatal(err)
		}
		job.thread = decoded.Thread
		jobs = append(jobs, job)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return jobs
}

func closeDriveSyncChild(t *testing.T, f driveSyncChild) {
	t.Helper()
	parentScope := sessionfixture.BridgeAPIScope(f.sessionID, f.mainID, f.bindingID, 1, f.podUID)
	controlID := awaitDriveSyncChildClose(t, f)
	if closed, err := f.store.CloseChildControl(f.ctx, &bridgev1.CloseChildControlRequest{Scope: parentScope, ControlOperationId: controlID}); err != nil || closed.GetCommitted() == nil {
		t.Fatalf("close the child = %+v, %v; want committed", closed, err)
	}
}

func awaitDriveSyncChildClose(t *testing.T, f driveSyncChild) string {
	t.Helper()
	parentScope := sessionfixture.BridgeAPIScope(f.sessionID, f.mainID, f.bindingID, 1, f.podUID)
	source := seedBridgeAPIChildLifecycleToolSource(t, f.admin, f.sessionID, f.mainID, "evt_dsync_close")
	admitted, err := f.store.AdmitChildInterrupt(f.ctx, &bridgev1.AdmitChildInterruptRequest{
		Scope: parentScope, SourceToolUseEventId: source, TargetChildThreadId: f.childID, Action: bridgev1.ChildControlAction_CHILD_CONTROL_ACTION_CLOSE,
	})
	if err != nil {
		t.Fatalf("admit the child close: %v", err)
	}
	controlID := admitted.GetCommitted().GetControlOperationId()
	var controlInputID string
	if err := f.admin.QueryRowContext(f.ctx, `SELECT payload_json::jsonb ->> 'runtime_input_id' FROM session_events
		WHERE workspace_id='default' AND session_id=$1 AND session_thread_id=$2 AND type=$3 AND payload_json::jsonb ->> 'control_operation_id'=$4`,
		f.sessionID, f.childID, runtimecontrol.ChildInterruptRequestedEventType, controlID).Scan(&controlInputID); err != nil {
		t.Fatalf("read the child's interrupt control: %v", err)
	}
	queueStore := queue.NewPostgreSQLStore(dbconnect.NewClientForTesting(f.runtime))
	leased := mustLeaseBridgeQueueJob(t, queueStore, "drive-sync-close")
	if leased.DedupeKey != queue.FormatRuntimeInputDedupeKey(workspace.DefaultID, f.sessionID, controlInputID) {
		t.Fatalf("lease = %+v; want the interrupt control's job", leased)
	}
	if _, err := f.admin.ExecContext(f.ctx, `UPDATE session_runtime_inbox SET status='accepted',binding_id=$2,binding_generation=1,target_pod_uid=$3
		WHERE workspace_id='default' AND runtime_input_id=$1`, controlInputID, f.bindingID, f.podUID); err != nil {
		t.Fatal(err)
	}
	childScope := runtimecontrol.ScopeForThread(parentScope, f.childID)
	if response, err := f.store.CommitInputs(f.ctx, &bridgev1.CommitInputsRequest{Scope: childScope, RuntimeInputId: controlInputID,
		InterruptLeaseRef: &bridgev1.InterruptLeaseRef{JobId: leased.ID, LeaseToken: leased.LeaseToken, PartitionKey: leased.PartitionKey, DedupeKey: leased.DedupeKey},
	}); err != nil || response.GetCommitted() == nil {
		t.Fatalf("commit the interrupt control = %+v, %v; want committed", response, err)
	}
	if acked, err := queueStore.Ack(f.ctx, queue.AckRequest{WorkspaceID: workspace.DefaultID, JobID: leased.ID, LeaseToken: leased.LeaseToken,
		Now: time.Now().UTC().Add(time.Hour)}); err != nil || !acked {
		t.Fatalf("ACK the interrupt control = %v, %v", acked, err)
	}
	if _, err := f.store.AwaitChildInterrupt(f.ctx, &bridgev1.AwaitChildInterruptRequest{Scope: parentScope, ControlOperationId: controlID}); err != nil {
		t.Fatalf("await the child close: %v", err)
	}
	return controlID
}

func terminateDriveSyncChild(t *testing.T, f driveSyncChild) {
	t.Helper()
	childScope := sessionfixture.BridgeAPIScope(f.sessionID, f.childID, f.bindingID, 1, f.podUID)
	seedBridgeAPIOpenDurableTurn(t, f.admin, childScope, "rwrite_dsync_close")
	if _, err := f.store.CommitRuntimeTermination(f.ctx, &bridgev1.CommitRuntimeTerminationRequest{Scope: childScope, RuntimeWriteId: "rwrite_dsync_close",
		Failure: &bridgev1.RuntimeFailure{Type: "runtime", Code: "runtime_invalid_sequence", Message: "Runtime operation failed.", Reason: "runtime_contract_validation"},
	}); err != nil {
		t.Fatalf("terminate the child: %v", err)
	}
}

func (f driveSyncChild) addChild(t *testing.T, childID string) driveSyncChild {
	t.Helper()
	sessionfixture.SeedBridgeAPIChildThread(t, f.admin, "default", f.sessionID, f.mainID, childID)
	seedBridgeAPIEvent(t, f.admin, "default", f.sessionID, childID, "evt_created_"+childID,
		sessionfixture.NextBridgeAPIEventSequenceForTest(t, f.admin, f.sessionID, childID), "session.thread_created", `{"type":"session.thread_created"}`)
	sessionfixture.SeedChildLineageForTest(t, f.admin, "default", f.sessionID, childID, "sevt_spawn_"+childID)
	f.childID = childID
	return f
}

func (f driveSyncChild) addReport(t *testing.T, threadID, messageID string) string {
	t.Helper()
	if err := dbconnect.NewClientForTesting(f.admin).WithWorkspaceTx(f.ctx, "default", "test.drive_sync_report", func(tx *dbconnect.Tx) error {
		return runtimecontrol.StoreDriveSyncReportTx(f.ctx, tx, workspace.DefaultID, runtimecontrol.DriveSyncReport{
			SessionID: f.sessionID, ConnectionID: "conn_0000000000000000000000000000d5c1", MessageID: messageID, BindingID: "bind_cli_dsync_close",
			ComputerID: "comp_dsync_close", DriveSyncJSON: `{"committed":0,"deleted":0,"rejected":[],"not_synced":[]}`,
		}, threadID, time.Now().UTC())
	}); err != nil {
		t.Fatalf("store the drive sync report %s: %v", messageID, err)
	}
	var inputID string
	if err := f.admin.QueryRowContext(f.ctx, `SELECT runtime_input_id FROM session_drive_sync_reports WHERE workspace_id='default' AND session_id=$1 AND message_id=$2`,
		f.sessionID, messageID).Scan(&inputID); err != nil {
		t.Fatal(err)
	}
	return inputID
}

func (f driveSyncChild) acceptPending(t *testing.T, inputIDs ...string) {
	t.Helper()
	client := dbconnect.NewClientForTesting(f.runtime)
	queueStore := queue.NewPostgreSQLStore(client)
	binding := runtimecontrol.Binding{BindingID: f.bindingID, BindingGeneration: 1, PodUID: f.podUID}
	for range inputIDs {
		job := mustLeaseBridgeQueueJob(t, queueStore, "drive-sync-delivery")
		var claim runtimecontrol.InputDeliveryClaim
		if err := f.admin.QueryRowContext(f.ctx, `SELECT session_thread_id, runtime_input_id, input_kind FROM session_runtime_inbox
			WHERE workspace_id='default' AND 'runtime_input:default:' || session_id || ':' || runtime_input_id = $1`, job.DedupeKey,
		).Scan(&claim.SessionThreadID, &claim.RuntimeInputID, &claim.InputKind); err != nil {
			t.Fatalf("read the row of the job %s: %v", job.DedupeKey, err)
		}
		claim.WorkspaceID, claim.SessionID, claim.EventIDsJSON = "default", f.sessionID, "[]"
		now := time.Now().UTC()
		if err := client.WithWorkspaceTx(f.ctx, "default", "test.accept_drive_sync", func(tx *dbconnect.Tx) error {
			if claimed, err := runtimecontrol.ClaimInputDeliveryTx(f.ctx, tx, claim, binding, now); err != nil || !claimed {
				return fmt.Errorf("claim %s = %t, %v", claim.RuntimeInputID, claimed, err)
			}
			if accepted, err := runtimecontrol.AcceptDeliveredInputTx(f.ctx, tx, "default", f.sessionID, claim.RuntimeInputID, binding, now); err != nil || !accepted {
				return fmt.Errorf("accept %s = %t, %v", claim.RuntimeInputID, accepted, err)
			}
			return nil
		}); err != nil {
			t.Fatalf("deliver the drive sync report: %v", err)
		}
		if acked, err := queueStore.Ack(f.ctx, queue.AckRequest{WorkspaceID: job.WorkspaceID, JobID: job.ID, LeaseToken: job.LeaseToken, Now: now}); err != nil || !acked {
			t.Fatalf("acknowledge the drive sync job = %t, %v", acked, err)
		}
	}
}

func (f driveSyncChild) reportState(t *testing.T, inputID string) string {
	t.Helper()
	var state string
	if err := f.admin.QueryRowContext(f.ctx, `SELECT i.status || ' on ' || i.session_thread_id || ' bound=' || (i.binding_id IS NOT NULL)::text
		|| ' report of ' || r.session_thread_id || ' jobs=' || (SELECT string_agg(j.status || ':' || (j.payload_json::jsonb->>'session_thread_id'), ',' ORDER BY j.created_at, j.id)
		     FROM queue_jobs j WHERE j.workspace_id = i.workspace_id AND j.dedupe_key = 'runtime_input:' || i.workspace_id || ':' || i.session_id || ':' || i.runtime_input_id)
		FROM session_runtime_inbox i JOIN session_drive_sync_reports r ON r.workspace_id = i.workspace_id AND r.runtime_input_id = i.runtime_input_id
		WHERE i.workspace_id='default' AND i.runtime_input_id=$1`, inputID).Scan(&state); err != nil {
		t.Fatalf("read the report %s: %v", inputID, err)
	}
	return state
}

func TestAReportOfAChildThatLeavesMovesToTheMainThreadAndTheMainThreadsTerminationCancelsEveryReport(t *testing.T) {
	f := newDriveSyncChild(t)
	first := f
	second := f.addChild(t, "thr_dsync_close_second")
	firstReport := f.inputID
	secondReport := f.addReport(t, second.childID, "msg_dsync_second")
	mainReport := f.addReport(t, f.mainID, "msg_dsync_main")
	f.acceptPending(t, firstReport, secondReport, mainReport)
	for inputID, thread := range map[string]string{firstReport: first.childID, secondReport: second.childID, mainReport: f.mainID} {
		if got, want := f.reportState(t, inputID), "accepted on "+thread+" bound=true report of "+thread+" jobs=acknowledged:"+thread; got != want {
			t.Fatalf("the report %s before any thread leaves is %s; want %s", inputID, got, want)
		}
	}

	moved := func(report, child string) string {
		return "queued on " + f.mainID + " bound=false report of " + child + " jobs=acknowledged:" + child + ",pending:" + f.mainID
	}
	closeDriveSyncChild(t, first)
	if got := f.reportState(t, firstReport); got != moved(firstReport, first.childID) {
		t.Fatalf("the first child's report after its close is %s; want %s", got, moved(firstReport, first.childID))
	}
	terminateDriveSyncChild(t, second)
	if got := f.reportState(t, secondReport); got != moved(secondReport, second.childID) {
		t.Fatalf("the second child's report after its termination is %s; want %s", got, moved(secondReport, second.childID))
	}
	if got, want := f.reportState(t, mainReport), "accepted on "+f.mainID+" bound=true report of "+f.mainID+" jobs=acknowledged:"+f.mainID; got != want {
		t.Fatalf("the main thread's report after the children left is %s; want it unchanged: %s", got, want)
	}

	mainScope := sessionfixture.BridgeAPIScope(f.sessionID, f.mainID, f.bindingID, 1, f.podUID)
	sessionfixture.SeedBridgeAPIDurableToolMessage(t, f.admin, "default", f.sessionID, f.mainID, "mreq_evt_dsync_close", "evt_dsync_close", "call_evt_dsync_close", "close_agent")
	seedBridgeAPIOpenDurableTurn(t, f.admin, mainScope, "rwrite_dsync_main")
	if _, err := f.store.CommitRuntimeTermination(f.ctx, &bridgev1.CommitRuntimeTerminationRequest{Scope: mainScope, RuntimeWriteId: "rwrite_dsync_main",
		Failure: &bridgev1.RuntimeFailure{Type: "runtime", Code: "runtime_invalid_sequence", Message: "Runtime operation failed.", Reason: "runtime_contract_validation"},
	}); err != nil {
		t.Fatalf("terminate the main thread: %v", err)
	}
	for inputID, thread := range map[string]string{firstReport: first.childID, secondReport: second.childID, mainReport: f.mainID} {
		if got := f.reportState(t, inputID); !strings.HasPrefix(got, "cancelled on ") || !strings.Contains(got, " report of "+thread+" ") || strings.Contains(got, "pending") {
			t.Fatalf("the report %s after the main thread's termination is %s; want cancelled with no pending job and its report row naming %s", inputID, got, thread)
		}
	}
}
