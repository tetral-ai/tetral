package agentruntimebridge

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/metadata"

	"github.com/tetral-ai/tetral/internal/agent"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/environment"
	"github.com/tetral-ai/tetral/internal/id"
	"github.com/tetral-ai/tetral/internal/kubernetes"
	"github.com/tetral-ai/tetral/internal/queue"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/session"
	"github.com/tetral-ai/tetral/internal/sessionevent"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/sessionfixture"
	"github.com/tetral-ai/tetral/internal/workspace"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
	jobrunner "github.com/tetral-ai/tetral/services/job-runner"
	"github.com/tetral-ai/tetral/services/job-runner/jobrunnertest"
	queuev1 "github.com/tetral-ai/tetral/services/queue/gen/tetral/queue/v1"
)

type stateFixture struct {
	t        *testing.T
	ctx      context.Context
	admin    *sql.DB
	workload *storagetest.WorkloadDB
	store    *PostgreSQLBridgeAPIStore
	client   bridgev1.AgentRuntimeBridgeServiceClient
	scope    *bridgev1.RuntimeScope
	api      *sessionevent.Service
	queue    *queue.PostgreSQLQueueStore
	runner   *jobrunner.PostgreSQLRuntimeDeliveryStore
	leased   map[string]*queue.Job
	writes   int
}

func newStateFixture(t *testing.T) *stateFixture {
	t.Helper()
	if strings.TrimSpace(os.Getenv(storagetest.EnvTestDatabaseURL)) == "" {
		t.Fatal("stored state requires its declared PostgreSQL dependency")
	}
	_, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	workload := storagetest.OpenWorkloadDB(t, admin, "bridge")
	sessionID, threadID := createStateSession(t, admin, dbconnect.NewClientForTesting(workload.OpenWorkload(t, "api", nil)))
	podUID := id.New("pod_")
	store := newStateBridgeStore(workload)
	client, _ := startSandboxProductionBoundaryBridgeClient(t, NewBridgeAPIServer(store), podUID)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	t.Cleanup(cancel)
	ctx = metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer sandbox-production-runtime-token")
	processID := "process_" + podUID
	registered, err := client.RegisterRuntimeProcess(ctx, &bridgev1.RegisterRuntimeProcessRequest{RuntimeProcessId: processID})
	if err != nil {
		t.Fatalf("the Runtime process registers: %v", err)
	}
	if _, err := client.ReportRuntimeProcess(ctx, &bridgev1.ReportRuntimeProcessRequest{RuntimeProcessId: processID, RegistrationReceipt: registered.GetRegistrationReceipt(), Phase: bridgev1.RuntimeProcessPhase_RUNTIME_PROCESS_PHASE_ACCEPTING}); err != nil {
		t.Fatalf("the Runtime process reports accepting: %v", err)
	}
	runnerClient := dbconnect.NewClientForTesting(workload.OpenWorkload(t, "job_runner", nil))
	visibility := jobrunnertest.NewBindingVisibility(admin)
	pod := kubernetes.BindingCandidate{Namespace: "tetral-agent-runtime", PodName: "runtime-" + podUID, PodUID: podUID, PodIP: "10.0.0.10"}
	return &stateFixture{
		t: t, ctx: ctx, admin: admin, workload: workload, store: store, client: client,
		scope: sessionfixture.BridgeAPIScope(sessionID, threadID, "", 0, podUID),
		api:   sessionevent.NewService(sessionevent.NewPostgreSQLStore(dbconnect.NewClientForTesting(workload.OpenWorkload(t, "api", nil)))),
		queue: queue.NewPostgreSQLStore(runnerClient),
		runner: jobrunner.NewPostgreSQLRuntimeDeliveryStore(runnerClient, 9090, jobrunner.KubernetesRuntimeTargetResolver{
			Snapshot: func() kubernetes.BindingVisibilitySnapshot {
				bound := visibility.Snapshot()
				if !bound.Ready {
					return bound
				}
				return kubernetes.NewBindingVisibilitySnapshotForTest(true, []kubernetes.BindingCandidate{pod})
			},
			GetPod: visibility.GetPod, LoadClient: jobrunnertest.PlacementLoadClient(t),
		}),
		leased: map[string]*queue.Job{},
	}
}

func createStateSession(t *testing.T, admin *sql.DB, client *dbconnect.Client) (sessionID, mainID string) {
	t.Helper()
	ctx := context.Background()
	if _, err := workspace.NewSeeder(admin).Seed(ctx, workspace.DefaultID, "default"); err != nil {
		t.Fatal(err)
	}
	agents := agent.NewService(agent.NewPostgreSQLAgentStore(client))
	created, err := agents.Create(ctx, workspace.DefaultID, agent.CreateAgentRequest{AgentConfig: agent.AgentConfig{
		Name: "stored state", Model: "openai/gpt-6.2-astra", Tools: agent.RawArray{json.RawMessage(`{"type":"tetral_agent_toolset"}`)},
	}})
	if err != nil {
		t.Fatalf("the API creates the Agent: %v", err)
	}
	environment, err := environment.NewService(environment.NewPostgreSQLEnvironmentStore(client)).Create(ctx, workspace.DefaultID, environment.CreateEnvironmentRequest{Name: id.New("stored_state_")})
	if err != nil {
		t.Fatalf("the API creates the Environment: %v", err)
	}
	version := 1
	response, err := session.NewService(agents, nil, session.NewPostgreSQLSessionStore(client), nil).Create(ctx, workspace.DefaultID, session.CreateRequest{
		Agent: session.AgentReference{ID: created.ID, Version: &version}, EnvironmentID: environment.ID,
	})
	if err != nil {
		t.Fatalf("the API creates the Session: %v", err)
	}
	if err := admin.QueryRowContext(ctx, `SELECT main_thread_id FROM sessions WHERE workspace_id='default' AND id=$1`, response.ID).Scan(&mainID); err != nil {
		t.Fatal(err)
	}
	return response.ID, mainID
}

func newStateBridgeStore(workload *storagetest.WorkloadDB) *PostgreSQLBridgeAPIStore {
	store := NewPostgreSQLBridgeAPIStore(dbconnect.NewClientForTesting(workload.DB))
	store.RuntimeBindingTokenHMACKey = []byte("stored-state-test-signing-key")
	return store
}

func (f *stateFixture) writeID(name string) string {
	f.writes++
	return fmt.Sprintf("%s-%d", name, f.writes)
}

func (f *stateFixture) accept(events ...sessionevent.IncomingEvent) []string {
	f.t.Helper()
	appended, err := f.api.AppendClientEvents(context.Background(), workspace.DefaultID, f.scope.SessionId, id.New("idem_"), sessionevent.AppendRequest{Events: events})
	if err != nil {
		f.t.Fatalf("the API accepts %d events: %v", len(events), err)
	}
	eventIDs := make([]string, 0, len(appended.Data))
	for _, event := range appended.Data {
		eventIDs = append(eventIDs, event.ID)
	}
	rows, err := f.admin.QueryContext(f.ctx, `SELECT runtime_input_id FROM session_runtime_inbox
		WHERE workspace_id='default' AND session_id=$1 AND EXISTS (
		  SELECT 1 FROM jsonb_array_elements_text(event_ids_json::jsonb) e WHERE e = ANY($2::text[]))
		ORDER BY accept_order`, f.scope.SessionId, eventIDs)
	if err != nil {
		f.t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	var inputIDs []string
	for rows.Next() {
		var inputID string
		if err := rows.Scan(&inputID); err != nil {
			f.t.Fatal(err)
		}
		inputIDs = append(inputIDs, inputID)
	}
	if err := rows.Err(); err != nil || len(inputIDs) == 0 {
		f.t.Fatalf("mailbox rows of the accepted events = %v, %v", inputIDs, err)
	}
	return inputIDs
}

func userMessage(text string) sessionevent.IncomingEvent {
	return sessionevent.IncomingEvent{Type: sessionevent.EventTypeUserMessage, Content: []sessionevent.ContentBlock{{Type: "text", Text: text}}}
}

func toolConfirmation(toolUseID string, result string) sessionevent.IncomingEvent {
	return sessionevent.IncomingEvent{Type: sessionevent.EventTypeUserToolConfirmation, ToolUseID: toolUseID, Result: result}
}

func (f *stateFixture) message(text string) string {
	f.t.Helper()
	return f.accept(userMessage(text))[0]
}

func (f *stateFixture) deliver(inputIDs ...string) {
	f.t.Helper()
	for _, inputID := range inputIDs {
		leased := f.leaseInput(inputID)
		job := f.runtimeJob(leased)
		plan, err := f.runner.PrepareRuntimeCommand(f.ctx, job)
		if err != nil || plan.AttemptedBinding.BindingID == "" {
			f.t.Fatalf("Job Runner's delivery of %s = %+v, %v", inputID, plan, err)
		}
		f.scope.Binding.BindingId, f.scope.Binding.BindingGeneration = plan.AttemptedBinding.BindingID, plan.AttemptedBinding.Generation
		if plan.Interrupt != nil {
			f.leased[inputID] = leased
			continue
		}
		settled, err := f.runner.MarkRuntimeInputAccepted(f.ctx, job, plan.AttemptedBinding)
		if err != nil {
			f.t.Fatalf("the Runtime's acceptance of %s: %v", inputID, err)
		}
		if !settled {
			if acked, err := f.queue.Ack(f.ctx, queue.AckRequest{WorkspaceID: leased.WorkspaceID, JobID: leased.ID, LeaseToken: leased.LeaseToken, Now: time.Now().UTC()}); err != nil || !acked {
				f.t.Fatalf("ACK of the delivery of %s = %t, %v", inputID, acked, err)
			}
		}
	}
}

func (f *stateFixture) leaseInput(inputID string) *queue.Job {
	f.t.Helper()
	dedupe := queue.FormatRuntimeInputDedupeKey(workspace.DefaultID, f.scope.SessionId, inputID)
	deadline := time.Now().Add(10 * time.Second)
	for {
		result, err := f.queue.LeaseJobRunnerJobs(f.ctx, queue.LeaseJobRunnerJobsRequest{LeaseOwner: "stored-state", MaxJobs: 10, LeaseDuration: time.Minute})
		if err != nil {
			f.t.Fatal(err)
		}
		var found *queue.Job
		for _, job := range result.Jobs {
			if found == nil && job.DedupeKey == dedupe {
				found = job
				continue
			}
			if _, err := f.queue.ReleaseUnstartedJob(f.ctx, queue.ReleaseUnstartedJobRequest{WorkspaceID: job.WorkspaceID, JobID: job.ID, LeaseToken: job.LeaseToken}); err != nil {
				f.t.Fatal(err)
			}
		}
		if found != nil {
			return found
		}
		if time.Now().After(deadline) {
			f.t.Fatalf("no lease of the job of %s", inputID)
		}
		time.Sleep(result.RetryAfter)
	}
}

func (f *stateFixture) runtimeJob(job *queue.Job) jobrunner.RuntimeJob {
	f.t.Helper()
	decoded, err := jobrunner.DecodeRuntimeJob(&queuev1.QueueJob{
		Id: job.ID, WorkspaceId: string(job.WorkspaceID), Kind: job.Kind, PartitionKey: job.PartitionKey, DedupeKey: job.DedupeKey,
		PayloadVersion: int32(job.PayloadVersion), PayloadJson: string(job.PayloadJSON), LeaseToken: job.LeaseToken,
		AttemptCount: int32(job.AttemptCount), MaxAttempts: int32(job.MaxAttempts),
	})
	if err != nil {
		f.t.Fatal(err)
	}
	return decoded
}

func (f *stateFixture) running(inputIDs ...string) string {
	f.t.Helper()
	response, err := f.client.WriteEvent(f.ctx, &bridgev1.WriteEventRequest{
		Scope: f.scope, RuntimeWriteId: f.writeID("running"), EventType: "session.status_running",
		PayloadJson: `{"type":"session.status_running"}`, RunInputIds: inputIDs,
	})
	if err != nil || response.GetCommitted() == nil {
		f.t.Fatalf("the running event = %v, %v", response, err)
	}
	return response.GetCommitted().GetEventId()
}

func (f *stateFixture) commit(inputID string) *bridgev1.CommitInputsResponse {
	f.t.Helper()
	response, err := f.client.CommitInputs(f.ctx, &bridgev1.CommitInputsRequest{Scope: f.scope, RuntimeInputId: inputID})
	if err != nil {
		f.t.Fatalf("commit %s: %v", inputID, err)
	}
	return response
}

func (f *stateFixture) leaseInterrupt(inputID string) *bridgev1.InterruptLeaseRef {
	f.t.Helper()
	job := f.leased[inputID]
	if job == nil {
		f.t.Fatalf("the interrupt %s was not delivered", inputID)
	}
	return &bridgev1.InterruptLeaseRef{JobId: job.ID, LeaseToken: job.LeaseToken, PartitionKey: job.PartitionKey, DedupeKey: job.DedupeKey}
}

func (f *stateFixture) finishDelivery(inputID string) {
	f.t.Helper()
	job := f.leased[inputID]
	if acked, err := f.queue.Ack(f.ctx, queue.AckRequest{WorkspaceID: job.WorkspaceID, JobID: job.ID, LeaseToken: job.LeaseToken, Now: time.Now().UTC()}); err != nil || !acked {
		f.t.Fatalf("ACK of the delivery of %s = %t, %v", inputID, acked, err)
	}
	delete(f.leased, inputID)
}

func (f *stateFixture) interrupt() (string, *bridgev1.InterruptLeaseRef) {
	f.t.Helper()
	inputID := f.accept(sessionevent.IncomingEvent{Type: sessionevent.EventTypeUserInterrupt})[0]
	f.deliver(inputID)
	return inputID, f.leaseInterrupt(inputID)
}

func (f *stateFixture) commitInterrupt(inputID string, lease *bridgev1.InterruptLeaseRef) *bridgev1.CommitInputsResponse {
	f.t.Helper()
	response, err := f.client.CommitInputs(f.ctx, &bridgev1.CommitInputsRequest{Scope: f.scope, RuntimeInputId: inputID, InterruptLeaseRef: lease})
	if err != nil {
		f.t.Fatalf("commit the interrupt %s: %v", inputID, err)
	}
	return response
}

func (f *stateFixture) start(requestID string, through int64) string {
	f.t.Helper()
	return f.startKind(requestID, runtimecontrol.RequestKindAgentProviderRequest, through)
}

func (f *stateFixture) startKind(requestID, kind string, through int64) string {
	f.t.Helper()
	response, err := f.client.WriteEvent(f.ctx, &bridgev1.WriteEventRequest{
		Scope: f.scope, RuntimeWriteId: f.writeID("start"), ModelRequestId: requestID, EventType: "span.model_request_start",
		PayloadJson:                   `{"type":"span.model_request_start"}`,
		ContextThroughMessageSequence: &through, RequestKind: kind,
	})
	if err != nil || response.GetCommitted() == nil {
		f.t.Fatalf("start %s = %v, %v", requestID, response, err)
	}
	return response.GetCommitted().GetEventId()
}

func textPart(text string) *bridgev1.RuntimeContextPart {
	return &bridgev1.RuntimeContextPart{Content: &bridgev1.RuntimeContextPart_Text{Text: &bridgev1.RuntimeContextText{Text: text}}}
}

func signedReasoningPart(text string) *bridgev1.RuntimeContextPart {
	return &bridgev1.RuntimeContextPart{Content: &bridgev1.RuntimeContextPart_Reasoning{Reasoning: &bridgev1.RuntimeContextReasoning{
		Text: text, ProviderMetadataJson: bridgeString(`{"anthropic":{"signature":"sig_` + text + `"}}`),
	}}}
}

func (f *stateFixture) text(requestID, text string) int64 {
	f.t.Helper()
	return f.parts(requestID, textPart(text))
}

func (f *stateFixture) parts(requestID string, parts ...*bridgev1.RuntimeContextPart) int64 {
	f.t.Helper()
	payload, err := json.Marshal(map[string]any{"type": "agent.message", "content": []map[string]string{{"type": "text", "text": "reply"}}})
	if err != nil {
		f.t.Fatal(err)
	}
	response, err := f.client.WriteEvent(f.ctx, &bridgev1.WriteEventRequest{
		Scope: f.scope, RuntimeWriteId: f.writeID("message"), ModelRequestId: requestID, EventType: "agent.message",
		PayloadJson: string(payload), AssistantContextDelta: &bridgev1.RuntimeContextDelta{Parts: parts},
		PreallocatedEventId: bridgeString(fmt.Sprintf("evt_%032x", f.writes)),
	})
	if err != nil || response.GetCommitted() == nil {
		f.t.Fatalf("reply parts of %s = %v, %v", requestID, response, err)
	}
	return response.GetCommitted().GetAssignedMessageSequence()
}

func (f *stateFixture) declare(requestID string, declaration *bridgev1.RuntimeToolDeclaration) string {
	f.t.Helper()
	response, err := f.client.WriteEvent(f.ctx, &bridgev1.WriteEventRequest{
		Scope: f.scope, RuntimeWriteId: f.writeID("tool"), ModelRequestId: requestID, ToolDeclaration: declaration,
	})
	if err != nil || response.GetCommitted() == nil {
		f.t.Fatalf("declare %s = %v, %v", declaration.GetModelToolCallId(), response, err)
	}
	return response.GetCommitted().GetEventId()
}

func (f *stateFixture) call(requestID, callID, toolName, inputJSON, permission string) string {
	f.t.Helper()
	return f.declare(requestID, sessionfixture.BridgeToolDeclarationWithRouteForTest(callID, toolName, inputJSON, permission))
}

func stateUsage() *bridgev1.RequestUsage {
	return &bridgev1.RequestUsage{InputTokens: 10, OutputTokens: 4}
}

func (f *stateFixture) end(request *bridgev1.WriteRequestEndRequest) *bridgev1.WriteRequestEndResponse {
	f.t.Helper()
	request.Scope = f.scope
	if request.RuntimeWriteId == "" {
		request.RuntimeWriteId = f.writeID("end")
	}
	if request.Usage == nil {
		request.Usage = stateUsage()
	}
	response, err := f.client.WriteRequestEnd(f.ctx, request)
	if err != nil {
		f.t.Fatalf("end %s = %v", request.GetModelRequestId(), err)
	}
	return response
}

func (f *stateFixture) complete(requestID string) {
	f.t.Helper()
	if response := f.end(&bridgev1.WriteRequestEndRequest{ModelRequestId: requestID, FinishReason: "stop"}); response.GetCommitted() == nil {
		f.t.Fatalf("end %s = %v; want committed", requestID, response)
	}
}

func (f *stateFixture) fail(requestID, errorKind string, reschedule *bridgev1.RequestEndReschedule, turnError *bridgev1.TurnError) *bridgev1.WriteRequestEndResponse {
	f.t.Helper()
	return f.end(&bridgev1.WriteRequestEndRequest{
		ModelRequestId: requestID, FinishReason: "error", IsError: true, ErrorKind: errorKind,
		Reschedule: reschedule, TurnError: turnError,
	})
}

func (f *stateFixture) result(toolUseEventID, outputJSON string) {
	f.t.Helper()
	response, err := f.client.SettleToolResult(f.ctx, &bridgev1.SettleToolResultRequest{Scope: f.scope, Settlement: &bridgev1.RuntimeToolSettlement{
		ToolUseEventId: toolUseEventID,
		Outcome:        &bridgev1.RuntimeToolSettlement_Completed{Completed: &bridgev1.RuntimeToolCompleted{OutputJson: outputJSON}},
	}})
	if err != nil || response.GetCommitted() == nil {
		f.t.Fatalf("result of %s = %v, %v", toolUseEventID, response, err)
	}
}

func (f *stateFixture) idle(runID, stopReason string, eventIDs ...string) *bridgev1.FinishIdleResponse {
	f.t.Helper()
	response, err := f.client.FinishIdle(f.ctx, &bridgev1.FinishIdleRequest{
		Scope: f.scope, RunId: runID, StopReason: &bridgev1.IdleStopReason{Type: stopReason, EventIds: eventIDs},
	})
	if err != nil {
		f.t.Fatalf("idle of %s = %v", runID, err)
	}
	return response
}

func (f *stateFixture) load() *bridgev1.LoadContextResponse {
	f.t.Helper()
	fresh, _ := startSandboxProductionBoundaryBridgeClient(f.t, NewBridgeAPIServer(newStateBridgeStore(f.workload)), f.scope.GetBinding().GetTargetPodUid())
	response, err := fresh.LoadContext(f.ctx, &bridgev1.LoadContextRequest{Scope: f.scope})
	if err != nil {
		f.t.Fatalf("cold load: %v", err)
	}
	return response
}

func (f *stateFixture) mailbox(inputID string) (status string, runID sql.NullString) {
	f.t.Helper()
	if err := f.admin.QueryRowContext(f.ctx, `SELECT status, run_id FROM session_runtime_inbox WHERE workspace_id='default' AND runtime_input_id=$1`, inputID).Scan(&status, &runID); err != nil {
		f.t.Fatal(err)
	}
	return status, runID
}

func (f *stateFixture) count(query string, args ...any) int {
	f.t.Helper()
	var n int
	if err := f.admin.QueryRowContext(f.ctx, query, append([]any{f.scope.SessionId}, args...)...).Scan(&n); err != nil {
		f.t.Fatalf("%s: %v", query, err)
	}
	return n
}

func loadedParts(t *testing.T, entry *bridgev1.LoadedEntry) []map[string]any {
	t.Helper()
	parts := make([]map[string]any, 0, len(entry.GetPartsJson()))
	for _, raw := range entry.GetPartsJson() {
		var part map[string]any
		if err := json.Unmarshal([]byte(raw), &part); err != nil {
			t.Fatalf("entry part %s: %v", raw, err)
		}
		parts = append(parts, part)
	}
	return parts
}

func partKinds(t *testing.T, entry *bridgev1.LoadedEntry) string {
	t.Helper()
	kinds := make([]string, 0)
	for _, part := range loadedParts(t, entry) {
		kinds = append(kinds, fmt.Sprint(part["type"]))
	}
	return strings.Join(kinds, ",")
}

func entryKinds(response *bridgev1.LoadContextResponse) string {
	kinds := make([]string, 0, len(response.GetEntries()))
	for _, entry := range response.GetEntries() {
		kind := entry.GetKind()
		if entry.Source != nil {
			kind += "/" + entry.GetSource()
		}
		kinds = append(kinds, kind)
	}
	return strings.Join(kinds, ",")
}

func requestStates(response *bridgev1.LoadContextResponse) string {
	states := make([]string, 0)
	for _, request := range response.GetOpenRequests() {
		states = append(states, request.GetModelRequestId()+"="+request.GetState())
	}
	if ended := response.GetLatestEndedRequest(); ended != nil {
		states = append(states, "ended:"+ended.GetModelRequestId()+"="+ended.GetState())
	}
	return strings.Join(states, ",")
}

func waitingCalls(response *bridgev1.LoadContextResponse) string {
	calls := make([]string, 0)
	for _, call := range response.GetWaitingCalls() {
		calls = append(calls, call.GetModelToolCallId()+"="+call.GetStatus()+"@"+call.GetModelRequestId())
	}
	return strings.Join(calls, ",")
}

func (f *stateFixture) openRun(text string) (runID, inputID string) {
	f.t.Helper()
	inputID = f.message(text)
	f.deliver(inputID)
	runID = f.running(inputID)
	f.commit(inputID)
	return runID, inputID
}

func (f *stateFixture) plainEntries() []string {
	f.t.Helper()
	rows, err := f.admin.QueryContext(f.ctx, `SELECT m.sequence, m.kind, COALESCE(m.source, ''), COALESCE(m.input_key, ''), COALESCE(m.model_request_id, ''),
		COALESCE((SELECT string_agg(p.data_json, '|' ORDER BY p.part_index) FROM session_message_parts p
		  WHERE p.workspace_id = m.workspace_id AND p.message_id = m.message_id), '')
		FROM session_messages m
		WHERE m.workspace_id = 'default' AND m.session_id = $1 AND m.session_thread_id = $2
		  AND m.sequence >= COALESCE((SELECT MAX(c.sequence) FROM session_messages c
		    WHERE c.workspace_id = m.workspace_id AND c.session_id = m.session_id AND c.session_thread_id = m.session_thread_id AND c.kind = 'compaction'), 0)
		ORDER BY m.sequence`, f.scope.SessionId, f.scope.SessionThreadId)
	if err != nil {
		f.t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	var entries []string
	for rows.Next() {
		var sequence int64
		var kind, source, key, request, parts string
		if err := rows.Scan(&sequence, &kind, &source, &key, &request, &parts); err != nil {
			f.t.Fatal(err)
		}
		entries = append(entries, fmt.Sprintf("%d %s %s %s %s %s", sequence, kind, source, key, request, parts))
	}
	if err := rows.Err(); err != nil {
		f.t.Fatal(err)
	}
	return entries
}

func loadedEntries(loaded *bridgev1.LoadContextResponse) []string {
	var entries []string
	for _, entry := range loaded.GetEntries() {
		entries = append(entries, fmt.Sprintf("%d %s %s %s %s %s", entry.GetSequence(), entry.GetKind(), entry.GetSource(), entry.GetInputKey(), entry.GetModelRequestId(), strings.Join(entry.GetPartsJson(), "|")))
	}
	return entries
}

func (f *stateFixture) requestRow(requestID string) (state string, errorKind sql.NullString, runID sql.NullString) {
	f.t.Helper()
	if err := f.admin.QueryRowContext(f.ctx, `SELECT state, error_kind, run_id FROM session_model_requests WHERE workspace_id='default' AND session_id=$1 AND model_request_id=$2`,
		f.scope.SessionId, requestID).Scan(&state, &errorKind, &runID); err != nil {
		f.t.Fatal(err)
	}
	return state, errorKind, runID
}
