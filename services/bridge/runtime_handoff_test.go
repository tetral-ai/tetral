package agentruntimebridge

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"reflect"
	"testing"
	"time"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/queue"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/sessionfixture"
	"github.com/tetral-ai/tetral/internal/workload"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
)

func handoffFixture(t *testing.T) (*PostgreSQLBridgeAPIStore, *sql.DB, bridgev1.AgentRuntimeBridgeServiceClient, *bridgev1.ReleaseRuntimeBindingRequest) {
	t.Helper()
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	sessionfixture.SeedBridgeAPISession(t, admin, "default", "sesn_handoff", "thr_handoff")
	seedBridgeAPIRuntimeBinding(t, admin, "default", "sesn_handoff", "bind_handoff", 1, "pod_handoff")
	store := NewPostgreSQLBridgeAPIStore(dbconnect.NewClientForTesting(runtime))
	rpc := processRegistryRPCWithStore(t, store, "pod_handoff", nil)
	return store, admin, rpc, &bridgev1.ReleaseRuntimeBindingRequest{WorkspaceId: "default", SessionId: "sesn_handoff", BindingId: "bind_handoff", BindingGeneration: 1, RuntimeProcessId: "process_pod_handoff", OperationId: "release-handoff"}
}
func acknowledgeHandoffDrain(t *testing.T, admin *sql.DB, rpc bridgev1.AgentRuntimeBridgeServiceClient, request *bridgev1.ReleaseRuntimeBindingRequest) {
	t.Helper()
	var receipt string
	if err := admin.QueryRow(`SELECT registration_receipt FROM runtime_processes WHERE runtime_process_id=$1`, request.RuntimeProcessId).Scan(&receipt); err != nil {
		t.Fatal(err)
	}
	if _, err := rpc.ReportRuntimeProcess(context.Background(), &bridgev1.ReportRuntimeProcessRequest{RuntimeProcessId: request.RuntimeProcessId, RegistrationReceipt: receipt, Phase: bridgev1.RuntimeProcessPhase_RUNTIME_PROCESS_PHASE_DRAINING}); err != nil {
		t.Fatal(err)
	}
}
func assertHandoffUnchanged(t *testing.T, admin *sql.DB) {
	t.Helper()
	var bindings, receipts, wakes int
	if err := admin.QueryRow(`SELECT (SELECT count(*) FROM session_runtime_bindings WHERE session_id='sesn_handoff'),(SELECT count(*) FROM session_runtime_handoffs WHERE session_id='sesn_handoff'),(SELECT count(*) FROM queue_jobs WHERE kind='runtime_recovery')`).Scan(&bindings, &receipts, &wakes); err != nil {
		t.Fatal(err)
	}
	if bindings != 1 || receipts != 0 || wakes != 0 {
		t.Fatalf("rejected release changed state: binding=%d receipt=%d wakes=%d", bindings, receipts, wakes)
	}
}
func TestPostgreSQLRuntimeHandoffCheckpoint(t *testing.T) {
	t.Run("draining acknowledgement required", func(t *testing.T) {
		_, admin, rpc, request := handoffFixture(t)
		if _, err := rpc.ReleaseRuntimeBinding(context.Background(), request); status.Code(err) != codes.FailedPrecondition {
			t.Fatalf("release accepting process: %v", err)
		}
		assertHandoffUnchanged(t, admin)
	})
	for _, kind := range []string{"open provider", "unowned tool", "uncommitted reviewer"} {
		t.Run(kind, func(t *testing.T) {
			_, admin, rpc, request := handoffFixture(t)
			sessionfixture.SeedBridgeAPIInternalReviewerThread(t, admin, "default", "sesn_handoff", "thr_handoff", "thr_review")
			switch kind {
			case "open provider":
				seedBridgeAPIEvent(t, admin, "default", "sesn_handoff", "thr_review", "evt_open", 1, "span.model_request_start", "{}")
				sessionfixture.SeedRunningRequestForTest(t, admin, "default", "sesn_handoff", "thr_review", "request-open", "agent_provider_request", "evt_open", 1)
			case "unowned tool":
				seedBridgeAPIEvent(t, admin, "default", "sesn_handoff", "thr_review", "evt_tool", 1, "agent.tool_use", "{}")
				sessionfixture.SeedBridgeAPIDurableToolMessage(t, admin, "default", "sesn_handoff", "thr_review", "request-tool", "evt_tool", "call_tool", "Read")
				if _, err := admin.Exec(`UPDATE session_model_requests SET state='completed', ended_at=now() WHERE model_request_id='request-tool'`); err != nil {
					t.Fatal(err)
				}
			case "uncommitted reviewer":
				if _, err := admin.Exec(`INSERT INTO session_runtime_inbox(workspace_id,session_id,session_thread_id,runtime_input_id,input_kind,status,binding_id,binding_generation,target_pod_uid,created_at,updated_at) VALUES('default','sesn_handoff','thr_review','review-input','approval_review','accepted','bind_handoff',1,'pod_handoff',clock_timestamp(),clock_timestamp())`); err != nil {
					t.Fatal(err)
				}
			}
			acknowledgeHandoffDrain(t, admin, rpc, request)
			if _, err := rpc.ReleaseRuntimeBinding(context.Background(), request); status.Code(err) != codes.FailedPrecondition {
				t.Fatalf("checkpoint %s accepted: %v", kind, err)
			}
			assertHandoffUnchanged(t, admin)
		})
	}
	t.Run("all threads immutable continuation", func(t *testing.T) {
		_, admin, rpc, request := handoffFixture(t)
		sessionfixture.SeedBridgeAPIChildThread(t, admin, "default", "sesn_handoff", "thr_handoff", "thr_child")
		if _, err := admin.Exec(`UPDATE session_threads SET status='running' WHERE id='thr_child'`); err != nil {
			t.Fatal(err)
		}
		acknowledgeHandoffDrain(t, admin, rpc, request)
		first, err := rpc.ReleaseRuntimeBinding(context.Background(), request)
		if err != nil {
			t.Fatal(err)
		}
		if len(first.Threads) != 2 || first.Threads[0].SessionThreadId != "thr_child" || first.Threads[0].Disposition != bridgev1.RuntimeHandoffDisposition_RUNTIME_HANDOFF_DISPOSITION_RECOVER || first.Threads[0].QueueJobId == "" || first.Threads[1].Disposition != bridgev1.RuntimeHandoffDisposition_RUNTIME_HANDOFF_DISPOSITION_IDLE || first.Threads[1].QueueJobId != "" {
			t.Fatalf("all-thread dispositions: %v", first)
		}
		var payload, kind, dedupe string
		if err := admin.QueryRow(`SELECT payload_json,kind,dedupe_key FROM queue_jobs WHERE id=$1`, first.Threads[0].QueueJobId).Scan(&payload, &kind, &dedupe); err != nil {
			t.Fatal(err)
		}
		if kind != queue.KindRuntimeRecovery || dedupe != queue.FormatRuntimeHandoffDedupeKey("default", "sesn_handoff", "thr_child", first.HandoffId) {
			t.Fatalf("handoff Queue identity %s/%s/%s", kind, dedupe, payload)
		}
		replay, err := rpc.ReleaseRuntimeBinding(context.Background(), request)
		if err != nil || !proto.Equal(first, replay) {
			t.Fatalf("receipt replay=%v error=%v", replay, err)
		}
	})
}
func TestPostgreSQLRuntimeHandoffResponseLossReplacementReplay(t *testing.T) {
	store, admin, _, request := handoffFixture(t)
	committed := make(chan *bridgev1.ReleaseRuntimeBindingResponse, 1)
	rpc := processRegistryRPCWithStore(t, store, "pod_handoff", func(ctx context.Context, method string, response any) error {
		if method == bridgev1.AgentRuntimeBridgeService_ReleaseRuntimeBinding_FullMethodName {
			committed <- proto.Clone(response.(*bridgev1.ReleaseRuntimeBindingResponse)).(*bridgev1.ReleaseRuntimeBindingResponse)
			<-ctx.Done()
			return ctx.Err()
		}
		return nil
	})
	acknowledgeHandoffDrain(t, admin, rpc, request)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { _, err := rpc.ReleaseRuntimeBinding(ctx, request); done <- err }()
	var original *bridgev1.ReleaseRuntimeBindingResponse
	select {
	case original = <-committed:
	case <-time.After(5 * time.Second):
		t.Fatal("release commit not reached")
	}
	var persisted string
	var bindings int
	if err := admin.QueryRow(`SELECT handoff_id,(SELECT count(*) FROM session_runtime_bindings WHERE session_id='sesn_handoff') FROM session_runtime_handoffs WHERE operation_id=$1`, request.OperationId).Scan(&persisted, &bindings); err != nil || persisted != original.HandoffId || bindings != 0 {
		t.Fatalf("independent committed receipt=%s bindings=%d error=%v", persisted, bindings, err)
	}
	cancel()
	if err := <-done; status.Code(err) != codes.Canceled {
		t.Fatalf("lost ACK status: %v", err)
	}
	seedBridgeAPIRuntimeBinding(t, admin, "default", "sesn_handoff", "bind_replacement", 2, "pod_replacement")
	other := processRegistryRPCWithStore(t, store, "pod_handoff", nil)
	replay, err := other.ReleaseRuntimeBinding(context.Background(), request)
	if err != nil || !proto.Equal(original, replay) {
		t.Fatalf("replacement receipt replay=%v error=%v", replay, err)
	}
	for _, change := range []func(*bridgev1.ReleaseRuntimeBindingRequest){func(r *bridgev1.ReleaseRuntimeBindingRequest) { r.RuntimeProcessId = "different-boot" }, func(r *bridgev1.ReleaseRuntimeBindingRequest) { r.BindingGeneration++ }, func(r *bridgev1.ReleaseRuntimeBindingRequest) { r.BindingId = "wrong-binding" }} {
		conflicting := proto.Clone(request).(*bridgev1.ReleaseRuntimeBindingRequest)
		change(conflicting)
		if _, err := other.ReleaseRuntimeBinding(context.Background(), conflicting); status.Code(err) != codes.AlreadyExists {
			t.Fatalf("mismatched release proof: %v", err)
		}
	}
	var bindingID string
	if err := admin.QueryRow(`SELECT binding_id FROM session_runtime_bindings WHERE session_id='sesn_handoff'`).Scan(&bindingID); err != nil || bindingID != "bind_replacement" {
		t.Fatalf("replay changed replacement: %s %v", bindingID, err)
	}
}

func TestPostgreSQLRuntimeRetiredProcessReceiptFence(t *testing.T) {
	store, admin, rpc, _ := handoffFixture(t)
	scope := sessionfixture.BridgeAPIScope("sesn_handoff", "thr_handoff", "bind_handoff", 1, "pod_handoff")
	request := &bridgev1.WriteEventRequest{Scope: scope, RuntimeWriteId: "write-running", EventType: "session.status_running", PayloadJson: `{"type":"session.status_running"}`}
	first, err := store.WriteEvent(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	candidate, err := rpc.RegisterRuntimeProcess(context.Background(), &bridgev1.RegisterRuntimeProcessRequest{RuntimeProcessId: "new-boot"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rpc.ReportRuntimeProcess(context.Background(), &bridgev1.ReportRuntimeProcessRequest{RuntimeProcessId: candidate.RuntimeProcessId, RegistrationReceipt: candidate.RegistrationReceipt, Phase: bridgev1.RuntimeProcessPhase_RUNTIME_PROCESS_PHASE_ACCEPTING}); err != nil {
		t.Fatal(err)
	}
	replay, err := store.WriteEvent(context.Background(), request)
	if err != nil || replay.GetDuplicate() == nil || first.GetCommitted().GetEventId() != replay.GetDuplicate().GetEventId() {
		t.Fatalf("exact retired receipt=%v error=%v", replay, err)
	}
	unseen := proto.Clone(request).(*bridgev1.WriteEventRequest)
	unseen.RuntimeWriteId = "write-unseen"
	if _, err := store.WriteEvent(context.Background(), unseen); !runtimecontrol.IsScopeSupersededError(err) {
		t.Fatalf("retired new mutation=%v", err)
	}
	if _, err := admin.Exec(`UPDATE session_runtime_bindings SET binding_id='new-binding',binding_generation=2,runtime_process_id='new-boot' WHERE session_id='sesn_handoff'`); err != nil {
		t.Fatal(err)
	}
	if _, err := store.WriteEvent(context.Background(), request); !runtimecontrol.IsScopeSupersededError(err) {
		t.Fatalf("receipt crossed replacement fence=%v", err)
	}
}

func TestPostgreSQLRuntimeHandoffOrdinaryInputCustody(t *testing.T) {
	for _, rollback := range []bool{false, true} {
		t.Run(fmt.Sprintf("rollback_%t", rollback), func(t *testing.T) {
			_, admin, rpc, request := handoffFixture(t)
			q := queue.NewPostgreSQLStore(dbconnect.NewClientForTesting(admin))
			type fact struct {
				id, job, payload string
				attempts         int
			}
			var facts []fact
			for _, kind := range []string{"messages", "interrupt_control", "tool_confirmation", "task_notification", "agent_mail", "rejection"} {
				for _, custody := range []string{"accepted", "delivering"} {
					inputID := kind + ":" + custody
					threadID := "thread_" + kind + "_" + custody
					sessionfixture.SeedBridgeAPIChildThread(t, admin, "default", "sesn_handoff", "thr_handoff", threadID)
					eventIDs, _ := json.Marshal([]string{"event_" + inputID})
					input := runtimecontrol.AcceptedRuntimeInput{SessionThreadID: threadID, RuntimeInputID: inputID, InputKind: kind, EventIDsJSON: string(eventIDs), SequenceFrom: sql.NullInt64{Int64: 1, Valid: true}, SequenceTo: sql.NullInt64{Int64: 1, Valid: true}}
					enqueue, err := runtimecontrol.RuntimeInputEnqueueRequest("default", "sesn_handoff", input, time.Now())
					if err != nil {
						t.Fatal(err)
					}
					job, err := q.Enqueue(context.Background(), enqueue)
					if err != nil {
						t.Fatal(err)
					}
					if _, err := admin.Exec(`UPDATE queue_jobs SET status='leased',attempt_count=3,lease_token=$2,leased_by='old-runner',leased_at=clock_timestamp(),leased_until=clock_timestamp()+interval '1 hour' WHERE id=$1`, job.ID, "old_"+inputID); err != nil {
						t.Fatal(err)
					}
					if _, err := admin.Exec(`INSERT INTO session_runtime_inbox(workspace_id,session_id,session_thread_id,runtime_input_id,input_kind,status,event_ids_json,sequence_from,sequence_to,binding_id,binding_generation,target_pod_uid,mail_delivery_id,mail_source_thread_id,mail_cause,created_at,updated_at) VALUES('default','sesn_handoff',$5,$1,$2,$3,$4,1,1,'bind_handoff',1,'pod_handoff',CASE WHEN $2='agent_mail' THEN 'delivery_'||$1 END,CASE WHEN $2='agent_mail' THEN 'thr_handoff' END,CASE WHEN $2='agent_mail' THEN 'send_message' END,clock_timestamp(),clock_timestamp())`, inputID, kind, custody, string(eventIDs), threadID); err != nil {
						t.Fatal(err)
					}
					var payload string
					if err := admin.QueryRow(`SELECT payload_json FROM queue_jobs WHERE id=$1`, job.ID).Scan(&payload); err != nil {
						t.Fatal(err)
					}
					facts = append(facts, fact{inputID, job.ID, payload, 3})
				}
			}
			if _, err := admin.Exec(`INSERT INTO session_runtime_inbox(workspace_id,session_id,session_thread_id,runtime_input_id,input_kind,status,event_ids_json,sequence_from,sequence_to,binding_id,binding_generation,target_pod_uid,committed_at,created_at,updated_at) VALUES('default','sesn_handoff','thr_handoff','committed_message','messages','committed','["committed_event"]',1,1,'bind_handoff',1,'pod_handoff',clock_timestamp(),clock_timestamp(),clock_timestamp())`); err != nil {
				t.Fatal(err)
			}
			if rollback {
				if _, err := admin.Exec(`INSERT INTO session_runtime_inbox(workspace_id,session_id,session_thread_id,runtime_input_id,input_kind,status,event_ids_json,sequence_from,sequence_to,binding_id,binding_generation,target_pod_uid,created_at,updated_at) VALUES('default','sesn_handoff','thr_handoff','zz_missing_queue','messages','delivering','["event_missing"]',1,1,'bind_handoff',1,'pod_handoff',clock_timestamp(),clock_timestamp())`); err != nil {
					t.Fatal(err)
				}
			}
			acknowledgeHandoffDrain(t, admin, rpc, request)
			before := receiptTenantSnapshot(t, admin)
			response, err := rpc.ReleaseRuntimeBinding(context.Background(), request)
			if rollback {
				if err == nil {
					t.Fatalf("missing delivering Queue custody released: %v", response)
				}
				if !reflect.DeepEqual(before, receiptTenantSnapshot(t, admin)) {
					t.Fatal("failed transfer changed tenant data")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			for _, f := range facts {
				var inbox, status, payload string
				var token sql.NullString
				var attempts int
				if err := admin.QueryRow(`SELECT status FROM session_runtime_inbox WHERE runtime_input_id=$1`, f.id).Scan(&inbox); err != nil {
					t.Fatal(err)
				}
				if err := admin.QueryRow(`SELECT status,payload_json,attempt_count,lease_token FROM queue_jobs WHERE id=$1`, f.job).Scan(&status, &payload, &attempts, &token); err != nil {
					t.Fatal(err)
				}
				if inbox != "queued" || status != "pending" || attempts != f.attempts || payload != f.payload || token.Valid {
					t.Fatalf("custody %s inbox=%s queue=%s attempts=%d lease=%v payload unchanged=%v", f.id, inbox, status, attempts, token, payload == f.payload)
				}
				stale, err := q.Ack(context.Background(), queue.AckRequest{WorkspaceID: "default", JobID: f.job, LeaseToken: "old_" + f.id})
				if err != nil || stale {
					t.Fatalf("old Queue capability %s=%v/%v", f.id, stale, err)
				}
			}
			var committed string
			if err := admin.QueryRow(`SELECT to_jsonb(inbox)::text FROM session_runtime_inbox inbox WHERE runtime_input_id='committed_message'`).Scan(&committed); err != nil {
				t.Fatal(err)
			}
			var beforeCommitted []map[string]any
			if err := json.Unmarshal([]byte(before["session_runtime_inbox"]), &beforeCommitted); err != nil {
				t.Fatal(err)
			}
			var afterCommitted map[string]any
			if err := json.Unmarshal([]byte(committed), &afterCommitted); err != nil {
				t.Fatal(err)
			}
			for _, row := range beforeCommitted {
				if row["runtime_input_id"] == "committed_message" && !reflect.DeepEqual(row, afterCommitted) {
					t.Fatal("committed input changed during handoff")
				}
			}
		})
	}
}

func TestPostgreSQLRuntimeHandoffDiagnosticsReachProcessSink(t *testing.T) {
	store, admin, rpc, request := handoffFixture(t)
	var buffer bytes.Buffer
	owner := workload.NewProcessLogger(&buffer, "bridge", "test", "unit", workload.DefaultDiagnosticConfig())
	defer owner.CloseWithBudget()
	store.Logger = owner.Logger
	if _, err := rpc.ReleaseRuntimeBinding(context.Background(), request); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("accepting release=%v", err)
	}
	sessionfixture.SeedBridgeAPIChildThread(t, admin, "default", "sesn_handoff", "thr_handoff", "thr_diagnostic_child")
	if _, err := admin.Exec(`INSERT INTO session_runtime_inbox(workspace_id,session_id,session_thread_id,runtime_input_id,input_kind,status,event_ids_json,sequence_from,sequence_to,binding_id,binding_generation,target_pod_uid,created_at,updated_at) VALUES('default','sesn_handoff','thr_handoff','input_diagnostic','messages','accepted','["event_diagnostic"]',1,1,'bind_handoff',1,'pod_handoff',clock_timestamp(),clock_timestamp())`); err != nil {
		t.Fatal(err)
	}
	acknowledgeHandoffDrain(t, admin, rpc, request)
	released, err := rpc.ReleaseRuntimeBinding(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	owner.CloseWithBudget()
	decoder := json.NewDecoder(&buffer)
	var failure, success map[string]any
	for decoder.More() {
		var record map[string]any
		if err := decoder.Decode(&record); err != nil {
			t.Fatal(err)
		}
		switch record["msg"] {
		case "runtime.binding.release_rejected":
			failure = record
		case "runtime.binding.released":
			success = record
		}
	}
	if failure == nil || success == nil {
		t.Fatalf("release records omitted failure=%v success=%v", failure, success)
	}
	for _, record := range []map[string]any{failure, success} {
		for key, want := range map[string]any{"service.name": "bridge", "operation": "release_runtime_binding", "operation.id": request.OperationId, "workspace.id": request.WorkspaceId, "session.id": request.SessionId, "binding.id": request.BindingId, "binding.generation": float64(request.BindingGeneration), "runtime.process.id": request.RuntimeProcessId} {
			if record[key] != want {
				t.Errorf("safe sink lost %s=%v want=%v", key, record[key], want)
			}
		}
	}
	if failure["grpc.code"] != codes.FailedPrecondition.String() ||
		failure["error.message"] != "rpc error: code = FailedPrecondition desc = runtime process has not acknowledged draining" {
		t.Fatalf("release failure status missing=%v", failure)
	}
	for key, want := range map[string]any{"handoff.id": released.HandoffId, "target.count": float64(2), "input.count": float64(1)} {
		if success[key] != want {
			t.Errorf("safe sink lost release %s=%v want=%v", key, success[key], want)
		}
	}
	for _, record := range []map[string]any{failure, success} {
		for _, unsupported := range []string{"rpc.code", "handoff.threads", "custody.handed_back"} {
			if _, ok := record[unsupported]; ok {
				t.Errorf("release used unsupported diagnostic alias %s", unsupported)
			}
		}
	}
}

func databaseRows(t *testing.T, admin *sql.DB) map[string]string {
	t.Helper()
	tables, err := admin.Query(`SELECT tablename FROM pg_tables WHERE schemaname='public' ORDER BY tablename`)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for tables.Next() {
		var name string
		if err := tables.Scan(&name); err != nil {
			t.Fatal(err)
		}
		names = append(names, name)
	}
	if err := tables.Close(); err != nil {
		t.Fatal(err)
	}
	rows := map[string]string{}
	for _, name := range names {
		var digest string
		if err := admin.QueryRow(fmt.Sprintf(`SELECT coalesce(md5(string_agg(row::text, '|' ORDER BY row::text)), '') FROM public.%q AS row`, name)).Scan(&digest); err != nil {
			t.Fatal(err)
		}
		rows[name] = digest
	}
	return rows
}

func TestPostgreSQLRuntimeNewerProcessTakesThePodAtItsFirstAcceptingReport(t *testing.T) {
	_, admin, rpc, _ := handoffFixture(t)
	ctx := context.Background()
	older := sessionfixture.BridgeAPIScope("sesn_handoff", "thr_handoff", "bind_handoff", 1, "pod_handoff")
	var olderReceipt string
	if err := admin.QueryRow(`SELECT registration_receipt FROM runtime_processes WHERE runtime_process_id=$1`, older.Binding.RuntimeProcessId).Scan(&olderReceipt); err != nil {
		t.Fatal(err)
	}
	write := func(id string, scope *bridgev1.RuntimeScope) *bridgev1.WriteEventRequest {
		return &bridgev1.WriteEventRequest{Scope: scope, RuntimeWriteId: id, EventType: "session.status_running", PayloadJson: `{"type":"session.status_running"}`}
	}
	report := func(processID, receipt string) (*bridgev1.ReportRuntimeProcessResponse, error) {
		return rpc.ReportRuntimeProcess(ctx, &bridgev1.ReportRuntimeProcessRequest{RuntimeProcessId: processID, RegistrationReceipt: receipt, Phase: bridgev1.RuntimeProcessPhase_RUNTIME_PROCESS_PHASE_ACCEPTING})
	}
	accepting := func(processID string) *bridgev1.ReportRuntimeProcessResponse {
		return &bridgev1.ReportRuntimeProcessResponse{RuntimeProcessId: processID, Phase: bridgev1.RuntimeProcessPhase_RUNTIME_PROCESS_PHASE_ACCEPTING, Current: true}
	}
	answered := write("write-answered", older)
	first, err := rpc.WriteEvent(ctx, answered)
	if err != nil || first.GetCommitted().GetEventId() == "" {
		t.Fatalf("the older process's first write was answered %v, %v; want committed", first, err)
	}

	newer, err := rpc.RegisterRuntimeProcess(ctx, &bridgev1.RegisterRuntimeProcessRequest{RuntimeProcessId: "process_pod_handoff_newer"})
	if err != nil {
		t.Fatal(err)
	}
	if got, err := report(older.Binding.RuntimeProcessId, olderReceipt); err != nil || !proto.Equal(got, accepting(older.Binding.RuntimeProcessId)) {
		t.Fatalf("before the newer process reports, the older one's report was answered %v, %v; want it committed", got, err)
	}
	if got, err := rpc.WriteEvent(ctx, write("write-before-takeover", older)); err != nil || got.GetCommitted().GetEventId() == "" {
		t.Fatalf("before the newer process reports, the older one's new write was answered %v, %v; want committed", got, err)
	}

	if got, err := report(newer.RuntimeProcessId, newer.RegistrationReceipt); err != nil || !proto.Equal(got, accepting(newer.RuntimeProcessId)) {
		t.Fatalf("the newer process's first report was answered %v, %v; want it committed", got, err)
	}
	_, err = report(older.Binding.RuntimeProcessId, olderReceipt)
	var reasons []string
	for _, detail := range status.Convert(err).Details() {
		if info, ok := detail.(*errdetails.ErrorInfo); ok {
			reasons = append(reasons, info.GetReason())
		}
	}
	if got, want := fmt.Sprintf("%s %q %v", status.Code(err), status.Convert(err).Message(), reasons), fmt.Sprintf("%s %q %v", codes.FailedPrecondition, "runtime process is stale", []string{"RUNTIME_PROCESS_STALE"}); got != want {
		t.Fatalf("after the takeover the older process's report was answered %s; want %s", got, want)
	}

	before := databaseRows(t, admin)
	underNewer := proto.Clone(older).(*bridgev1.RuntimeScope)
	underNewer.Binding.RuntimeProcessId = newer.RuntimeProcessId
	stale := &bridgev1.WriteEventResponse{Outcome: &bridgev1.WriteEventResponse_Stale{Stale: &bridgev1.WriteEventStale{}}}
	for name, request := range map[string]*bridgev1.WriteEventRequest{
		"the older process's new write":          write("write-after-takeover", older),
		"the same write under the newer process": write("write-after-takeover", underNewer),
	} {
		if got, err := rpc.WriteEvent(ctx, request); err != nil || !proto.Equal(got, stale) {
			t.Fatalf("after the takeover %s was answered %v, %v; want stale", name, got, err)
		}
	}
	if after := databaseRows(t, admin); !reflect.DeepEqual(after, before) {
		for table, digest := range after {
			if before[table] != digest {
				t.Errorf("a stale write changed the rows of %s", table)
			}
		}
		t.FailNow()
	}

	replay, err := rpc.WriteEvent(ctx, answered)
	want := &bridgev1.WriteEventResponse{Outcome: &bridgev1.WriteEventResponse_Duplicate{Duplicate: &bridgev1.WriteEventDuplicate{EventId: first.GetCommitted().GetEventId(), AssignedMessageSequence: first.GetCommitted().AssignedMessageSequence}}}
	if err != nil || !proto.Equal(replay, want) {
		t.Fatalf("the answered write sent again was answered %v, %v; want %v", replay, err, want)
	}
}
