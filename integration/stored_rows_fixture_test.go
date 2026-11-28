package integration

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/integration/transporttest"
	"github.com/tetral-ai/tetral/internal/agent"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/environment"
	"github.com/tetral-ai/tetral/internal/id"
	internalgrpcauth "github.com/tetral-ai/tetral/internal/internalgrpc/auth"
	"github.com/tetral-ai/tetral/internal/kubernetes"
	"github.com/tetral-ai/tetral/internal/queue"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/session"
	"github.com/tetral-ai/tetral/internal/sessionevent"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/sessionfixture"
	"github.com/tetral-ai/tetral/internal/workspace"
	agentruntimev1 "github.com/tetral-ai/tetral/services/agent-runtime/gen/tetral/agent_runtime/v1"
	agentruntimebridge "github.com/tetral-ai/tetral/services/bridge"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
	jobrunner "github.com/tetral-ai/tetral/services/job-runner"
	"github.com/tetral-ai/tetral/services/job-runner/jobrunnertest"
)

type rowsSession struct {
	boundBy    string
	t          *testing.T
	ctx        context.Context
	admin      *sql.DB
	workloads  *storagetest.WorkloadDB
	store      *agentruntimebridge.PostgreSQLBridgeAPIStore
	bridge     agentruntimebridge.BridgeAPIServer
	api        *sessionevent.Service
	sessions   *session.Service
	queue      *queue.PostgreSQLQueueStore
	runner     *jobrunner.PostgreSQLRuntimeDeliveryStore
	sessionID  string
	mainID     string
	bindingID  string
	podUID     string
	nextPod    string
	children   int
	generation int64
	writes     int
	pod        *fakeRuntimePod
	sender     *jobrunner.RuntimePodDirectDeliverer
}

func newRowsSession(t *testing.T) *rowsSession {
	t.Helper()
	_, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	return newRowsSessionIn(t, admin, storagetest.OpenWorkloadDB(t, admin, "bridge"))
}

func newRowsSessionIn(t *testing.T, admin *sql.DB, workloads *storagetest.WorkloadDB) *rowsSession {
	t.Helper()
	return newRowsSessionOn(t, admin, workloads, id.New("pod_"))
}

func newRowsSessionOn(t *testing.T, admin *sql.DB, workloads *storagetest.WorkloadDB, podUID string) *rowsSession {
	t.Helper()
	s := &rowsSession{t: t, ctx: context.Background(), admin: admin, workloads: workloads}
	s.sessions, s.sessionID, s.mainID = createRowsSession(s.ctx, t, admin, dbconnect.NewClientForTesting(workloads.OpenWorkload(t, "api", nil)))
	s.store = agentruntimebridge.NewPostgreSQLBridgeAPIStore(dbconnect.NewClientForTesting(workloads.DB))
	s.store.RuntimeBindingTokenHMACKey = []byte("stored-rows-integration-signing-key")
	s.bridge = agentruntimebridge.NewBridgeAPIServer(s.store)
	s.api = sessionevent.NewService(sessionevent.NewPostgreSQLStore(dbconnect.NewClientForTesting(workloads.OpenWorkload(t, "api", nil))))
	runnerDB := workloads.OpenWorkload(t, "job_runner", nil)
	s.queue = queue.NewPostgreSQLStore(dbconnect.NewClientForTesting(runnerDB))
	s.runner = jobrunner.NewPostgreSQLRuntimeDeliveryStore(dbconnect.NewClientForTesting(runnerDB), 9090, s.placement())
	s.startPod(podUID)
	return s
}

func createRowsSession(ctx context.Context, t *testing.T, admin *sql.DB, client *dbconnect.Client) (sessions *session.Service, sessionID, mainID string) {
	t.Helper()
	if _, err := workspace.NewSeeder(admin).Seed(ctx, workspace.DefaultID, "default"); err != nil {
		t.Fatal(err)
	}
	agents := agent.NewService(agent.NewPostgreSQLAgentStore(client))
	created, err := agents.Create(ctx, workspace.DefaultID, agent.CreateAgentRequest{AgentConfig: agent.AgentConfig{
		Name: "stored rows", Model: "openai/gpt-6.2-astra", Tools: agent.RawArray{json.RawMessage(`{"type":"tetral_agent_toolset"}`)},
	}})
	if err != nil {
		t.Fatalf("the API creates the Agent: %v", err)
	}
	environment, err := environment.NewService(environment.NewPostgreSQLEnvironmentStore(client)).Create(ctx, workspace.DefaultID, environment.CreateEnvironmentRequest{Name: id.New("stored_rows_")})
	if err != nil {
		t.Fatalf("the API creates the Environment: %v", err)
	}
	version := 1
	sessions = session.NewService(agents, nil, session.NewPostgreSQLSessionStore(client), nil)
	response, err := sessions.Create(ctx, workspace.DefaultID, session.CreateRequest{
		Agent: session.AgentReference{ID: created.ID, Version: &version}, EnvironmentID: environment.ID,
	})
	if err != nil {
		t.Fatalf("the API creates the Session: %v", err)
	}
	if err := admin.QueryRowContext(ctx, `SELECT main_thread_id FROM sessions WHERE workspace_id='default' AND id=$1`, response.ID).Scan(&mainID); err != nil {
		t.Fatal(err)
	}
	return sessions, response.ID, mainID
}

func (s *rowsSession) placement() jobrunner.KubernetesRuntimeTargetResolver {
	visibility := jobrunnertest.NewBindingVisibility(s.admin)
	return jobrunner.KubernetesRuntimeTargetResolver{
		Snapshot: func() kubernetes.BindingVisibilitySnapshot {
			bound := visibility.Snapshot()
			if !bound.Ready {
				return bound
			}
			pods := []kubernetes.BindingCandidate{rowsPod(s.nextPod)}
			for _, pod := range bound.Candidates {
				if pod.PodUID == s.podUID && pod.PodUID != s.nextPod {
					pods = append(pods, pod)
				}
			}
			return kubernetes.NewBindingVisibilitySnapshotForTest(true, pods)
		},
		GetPod:      visibility.GetPod,
		LoadClient:  jobrunnertest.PlacementLoadClient(s.t),
		RandomIndex: func(n int) int { return n - 1 },
	}
}

func rowsPod(podUID string) kubernetes.BindingCandidate {
	return kubernetes.BindingCandidate{Namespace: "tetral-agent-runtime", PodName: "runtime-" + podUID, PodUID: podUID, PodIP: "10.0.0.10"}
}

func (s *rowsSession) startNewPod() {
	s.t.Helper()
	s.startPod(id.New("pod_"))
}

func (s *rowsSession) startPod(podUID string) {
	s.t.Helper()
	ctx := s.runtimeContext(podUID)
	processID := "process_" + podUID
	registered, err := s.bridge.RegisterRuntimeProcess(ctx, &bridgev1.RegisterRuntimeProcessRequest{RuntimeProcessId: processID})
	if err != nil {
		s.t.Fatalf("the Runtime process of %s registers: %v", podUID, err)
	}
	if _, err := s.bridge.ReportRuntimeProcess(ctx, &bridgev1.ReportRuntimeProcessRequest{RuntimeProcessId: processID, RegistrationReceipt: registered.GetRegistrationReceipt(), Phase: bridgev1.RuntimeProcessPhase_RUNTIME_PROCESS_PHASE_ACCEPTING}); err != nil {
		s.t.Fatalf("the Runtime process of %s reports accepting: %v", podUID, err)
	}
	s.nextPod, s.podUID, s.bindingID, s.generation = podUID, podUID, "", 0
}

func (s *rowsSession) runtimeContext(podUID string) context.Context {
	return internalgrpcauth.ContextWithIdentity(s.ctx, internalgrpcauth.Identity{ServiceAccount: internalgrpcauth.ServiceAccount{Namespace: "tetral-agent-runtime", Name: "agent-runtime"}, KubernetesPodUID: podUID})
}

func (s *rowsSession) waitingStatus(inputID string) string {
	if inputID == s.boundBy {
		return "delivering"
	}
	return "queued"
}

func (s *rowsSession) observeBinding() {
	s.t.Helper()
	read := func() error {
		return s.admin.QueryRowContext(s.ctx, `SELECT binding_id, binding_generation, agent_runtime_pod_uid FROM session_runtime_bindings WHERE workspace_id='default' AND session_id=$1`, s.sessionID).
			Scan(&s.bindingID, &s.generation, &s.podUID)
	}
	err := read()
	if dbconnect.IsNoRows(err) {
		partition := queue.FormatSessionPartitionKey(workspace.DefaultID, s.sessionID)
		leased := s.leaseJob("the Session's first queued job, whose delivery binds it", func(job *queue.Job) bool { return job.PartitionKey == partition })
		s.boundBy = s.runtimeJob(leased).RuntimeInputID
		s.deliverUnanswered(leased)
		err = read()
	}
	if err != nil {
		s.t.Fatalf("the Session's binding: %v", err)
	}
}

func (s *rowsSession) configure() {
	s.t.Helper()
	tools := agent.RawArray{json.RawMessage(`{"type":"tetral_agent_toolset"}`), json.RawMessage(`{"type":"custom","name":"lookup","description":"looks something up","input_schema":{"type":"object"}}`)}
	if _, err := s.sessions.Update(s.ctx, workspace.DefaultID, s.sessionID, session.UpdateRequest{ToolsPatch: &tools}); err != nil {
		s.t.Fatalf("the API changes the Session's tools: %v", err)
	}
	partition := queue.FormatSessionPartitionKey(workspace.DefaultID, s.sessionID)
	leased := s.leaseJob("the configuration's delivery", func(job *queue.Job) bool {
		return job.Kind == queue.KindRuntimeConfigUpdate && job.PartitionKey == partition
	})
	if s.bindingID == "" {
		plan, err := s.runner.PrepareRuntimeCommand(s.ctx, s.runtimeJob(leased))
		if err != nil || !plan.StaleAccepted || plan.RuntimeConfig != nil || plan.AttemptedBinding.BindingID != "" {
			s.t.Fatalf("Job Runner's delivery of the unbound Session's configuration = %+v, %v; want it completed with no request", plan, err)
		}
		if bindings := s.count(`SELECT count(*) FROM session_runtime_bindings WHERE workspace_id='default' AND session_id=$1`); bindings != 0 {
			s.t.Fatalf("the configuration's delivery left %d bindings; want none", bindings)
		}
		s.ack(leased)
		return
	}
	if plan := s.prepare(leased); plan.RuntimeConfig == nil {
		s.t.Fatalf("Job Runner's delivery of the configuration = %+v", plan)
	}
	s.ack(leased)
}

func (s *rowsSession) prepare(leased *queue.Job) jobrunner.RuntimeCommandPlan {
	s.t.Helper()
	job := s.runtimeJob(leased)
	plan, err := s.runner.PrepareRuntimeCommand(s.ctx, job)
	if err == nil && plan.RecoveryPrepared {
		plan, err = s.runner.ActivateRuntimeRecovery(s.ctx, job)
	}
	if err != nil || plan.AttemptedBinding.BindingID == "" {
		s.t.Fatalf("Job Runner's delivery of %s = %+v, %v", leased.ID, plan, err)
	}
	s.bindingID, s.generation, s.podUID = plan.AttemptedBinding.BindingID, plan.AttemptedBinding.Generation, plan.AttemptedBinding.TargetPodUID
	return plan
}

func (s *rowsSession) leaseRecovery() *queue.Job {
	s.t.Helper()
	partition := queue.FormatSessionPartitionKey(workspace.DefaultID, s.sessionID)
	return s.leaseJob("a recovery", func(job *queue.Job) bool {
		return job.Kind == queue.KindRuntimeRecovery && job.PartitionKey == partition
	})
}

func (s *rowsSession) deliverUnanswered(leased *queue.Job) jobrunner.RuntimeCommandPlan {
	s.t.Helper()
	plan := s.prepare(leased)
	if retried, err := s.queue.Retry(s.ctx, queue.RetryRequest{WorkspaceID: leased.WorkspaceID, JobID: leased.ID, LeaseToken: leased.LeaseToken,
		ErrorKind: "runtime_transport_error", ErrorMessage: "runtime command delivery failed", Now: time.Now().Add(-time.Hour)}); err != nil || !retried {
		s.t.Fatalf("the Queue's retry of %s = %t, %v", leased.ID, retried, err)
	}
	return plan
}

func (s *rowsSession) unbind() {
	s.t.Helper()
	s.release()
}

func (s *rowsSession) release() *bridgev1.ReleaseRuntimeBindingResponse {
	s.t.Helper()
	released, err := s.tryRelease()
	if err != nil || released.GetHandoffId() == "" {
		s.t.Fatalf("the Runtime releases its binding: %v, %v", released, err)
	}
	return released
}

func (s *rowsSession) tryRelease() (*bridgev1.ReleaseRuntimeBindingResponse, error) {
	s.t.Helper()
	if s.bindingID == "" {
		s.observeBinding()
	}
	ctx := s.runtimeContext(s.podUID)
	processID := "process_" + s.podUID
	registered, err := s.bridge.RegisterRuntimeProcess(ctx, &bridgev1.RegisterRuntimeProcessRequest{RuntimeProcessId: processID})
	if err != nil {
		s.t.Fatalf("the Runtime process registers again: %v", err)
	}
	if _, err := s.bridge.ReportRuntimeProcess(ctx, &bridgev1.ReportRuntimeProcessRequest{RuntimeProcessId: processID, RegistrationReceipt: registered.GetRegistrationReceipt(), Phase: bridgev1.RuntimeProcessPhase_RUNTIME_PROCESS_PHASE_DRAINING}); err != nil {
		s.t.Fatalf("the Runtime process reports draining: %v", err)
	}
	released, err := s.bridge.ReleaseRuntimeBinding(ctx, &bridgev1.ReleaseRuntimeBindingRequest{WorkspaceId: "default", SessionId: s.sessionID, BindingId: s.bindingID, BindingGeneration: s.generation, RuntimeProcessId: processID, OperationId: id.New("release_")})
	if err == nil {
		s.bindingID = ""
	}
	return released, err
}

func (s *rowsSession) exec(query string, args ...any) {
	s.t.Helper()
	if _, err := s.admin.ExecContext(s.ctx, query, args...); err != nil {
		s.t.Fatalf("%s: %v", query, err)
	}
}

func (s *rowsSession) child() string {
	s.t.Helper()
	s.children++
	requestID := id.New("mreq_")
	s.start(s.mainID, requestID, s.through(s.mainID))
	childID, toolUseEventID := s.spawn(requestID, fmt.Sprintf("worker_%d", s.children), "do the task")
	s.settle(s.mainID, toolUseEventID, "spawned")
	if response := s.end(s.mainID, &bridgev1.WriteRequestEndRequest{ModelRequestId: requestID, FinishReason: "tool_calls"}); response.GetCommitted() == nil {
		s.t.Fatalf("the end of the request that spawns = %v", response)
	}
	return childID
}

func (s *rowsSession) seedChildOfAMainThreadThatNeverRan(threadID string) string {
	s.t.Helper()
	sessionfixture.SeedBridgeAPIChildThread(s.t, s.admin, "default", s.sessionID, s.mainID, threadID)
	return threadID
}

func (s *rowsSession) queuedInputs(threadID string) []string {
	s.t.Helper()
	rows, err := s.admin.QueryContext(s.ctx, `SELECT runtime_input_id FROM session_runtime_inbox
		WHERE workspace_id='default' AND session_id=$1 AND session_thread_id=$2 AND status='queued' ORDER BY accept_order`, s.sessionID, threadID)
	if err != nil {
		s.t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	var inputIDs []string
	for rows.Next() {
		var inputID string
		if err := rows.Scan(&inputID); err != nil {
			s.t.Fatal(err)
		}
		inputIDs = append(inputIDs, inputID)
	}
	if err := rows.Err(); err != nil {
		s.t.Fatal(err)
	}
	return inputIDs
}

func (s *rowsSession) scope(threadID string) *bridgev1.RuntimeScope {
	s.t.Helper()
	if s.bindingID == "" {
		s.observeBinding()
	}
	return sessionfixture.BridgeAPIScope(s.sessionID, threadID, s.bindingID, s.generation, s.podUID)
}

func (s *rowsSession) writeID(name string) string {
	s.writes++
	return fmt.Sprintf("%s-%d", name, s.writes)
}

func (s *rowsSession) accept(events ...sessionevent.IncomingEvent) []string {
	s.t.Helper()
	appended, err := s.api.AppendClientEvents(s.ctx, workspace.DefaultID, s.sessionID, id.New("idem_"), sessionevent.AppendRequest{Events: events})
	if err != nil {
		s.t.Fatalf("the API accepts %d events: %v", len(events), err)
	}
	eventIDs := make([]string, 0, len(appended.Data))
	for _, event := range appended.Data {
		eventIDs = append(eventIDs, event.ID)
	}
	rows, err := s.admin.QueryContext(s.ctx, `SELECT runtime_input_id FROM session_runtime_inbox
		WHERE workspace_id='default' AND session_id=$1 AND EXISTS (
		  SELECT 1 FROM jsonb_array_elements_text(event_ids_json::jsonb) e WHERE e = ANY($2::text[]))
		ORDER BY accept_order`, s.sessionID, eventIDs)
	if err != nil {
		s.t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	var inputIDs []string
	for rows.Next() {
		var inputID string
		if err := rows.Scan(&inputID); err != nil {
			s.t.Fatal(err)
		}
		inputIDs = append(inputIDs, inputID)
	}
	if err := rows.Err(); err != nil || len(inputIDs) == 0 {
		s.t.Fatalf("mailbox rows of the accepted events = %v, %v", inputIDs, err)
	}
	return inputIDs
}

func (s *rowsSession) message(text string) string {
	s.t.Helper()
	return s.accept(sessionevent.IncomingEvent{Type: sessionevent.EventTypeUserMessage, Content: []sessionevent.ContentBlock{{Type: "text", Text: text}}})[0]
}

func (s *rowsSession) running(threadID string, inputIDs ...string) string {
	s.t.Helper()
	response, err := s.bridge.WriteEvent(s.ctx, &bridgev1.WriteEventRequest{
		Scope: s.scope(threadID), RuntimeWriteId: s.writeID("running"), EventType: "session.status_running",
		PayloadJson: `{"type":"session.status_running"}`, RunInputIds: inputIDs,
	})
	if err != nil || response.GetCommitted() == nil {
		s.t.Fatalf("the running event of %s = %v, %v", threadID, response, err)
	}
	return response.GetCommitted().GetEventId()
}

func (s *rowsSession) commit(threadID, inputID string) *bridgev1.CommitInputsResponse {
	s.t.Helper()
	response, err := s.bridge.CommitInputs(s.ctx, &bridgev1.CommitInputsRequest{Scope: s.scope(threadID), RuntimeInputId: inputID})
	if err != nil {
		s.t.Fatalf("commit %s: %v", inputID, err)
	}
	return response
}

func (s *rowsSession) openRun(threadID, text string) (runID, inputID string) {
	s.t.Helper()
	if threadID == s.mainID {
		inputID = s.message(text)
		s.acceptByTheRuntime(inputID)
		runID = s.running(threadID, inputID)
		s.commit(threadID, inputID)
		return runID, inputID
	}
	inputIDs := s.queuedInputs(threadID)
	for _, queued := range inputIDs {
		s.acceptByTheRuntime(queued)
	}
	runID = s.running(threadID, inputIDs...)
	for _, queued := range inputIDs {
		s.commit(threadID, queued)
	}
	if len(inputIDs) > 0 {
		inputID = inputIDs[0]
	}
	return runID, inputID
}

func (s *rowsSession) start(threadID, requestID string, through int64) string {
	s.t.Helper()
	return s.startKind(threadID, requestID, runtimecontrol.RequestKindAgentProviderRequest, through)
}

func (s *rowsSession) startKind(threadID, requestID, kind string, through int64) string {
	s.t.Helper()
	response, err := s.bridge.WriteEvent(s.ctx, &bridgev1.WriteEventRequest{
		Scope: s.scope(threadID), RuntimeWriteId: s.writeID("start"), ModelRequestId: requestID, EventType: "span.model_request_start",
		PayloadJson:                   `{"type":"span.model_request_start"}`,
		ContextThroughMessageSequence: &through, RequestKind: kind,
	})
	if err != nil || response.GetCommitted() == nil {
		s.t.Fatalf("start %s = %v, %v", requestID, response, err)
	}
	return response.GetCommitted().GetEventId()
}

func (s *rowsSession) call(threadID, requestID, callID, toolName, inputJSON, permission string) string {
	s.t.Helper()
	response, err := s.bridge.WriteEvent(s.ctx, &bridgev1.WriteEventRequest{
		Scope: s.scope(threadID), RuntimeWriteId: s.writeID("tool"), ModelRequestId: requestID,
		ToolDeclaration: sessionfixture.BridgeToolDeclarationWithRouteForTest(callID, toolName, inputJSON, permission),
	})
	if err != nil || response.GetCommitted() == nil {
		s.t.Fatalf("declare %s = %v, %v", callID, response, err)
	}
	return response.GetCommitted().GetEventId()
}

func (s *rowsSession) end(threadID string, request *bridgev1.WriteRequestEndRequest) *bridgev1.WriteRequestEndResponse {
	s.t.Helper()
	request.Scope = s.scope(threadID)
	if request.RuntimeWriteId == "" {
		request.RuntimeWriteId = s.writeID("end")
	}
	if request.Usage == nil {
		request.Usage = &bridgev1.RequestUsage{InputTokens: 10, OutputTokens: 4}
	}
	response, err := s.bridge.WriteRequestEnd(s.ctx, request)
	if err != nil {
		s.t.Fatalf("end %s = %v", request.GetModelRequestId(), err)
	}
	return response
}

func (s *rowsSession) idle(threadID, runID, stopReason string, eventIDs ...string) *bridgev1.FinishIdleResponse {
	s.t.Helper()
	response, err := s.bridge.FinishIdle(s.ctx, &bridgev1.FinishIdleRequest{
		Scope: s.scope(threadID), RunId: runID, StopReason: &bridgev1.IdleStopReason{Type: stopReason, EventIds: eventIDs},
	})
	if err != nil {
		s.t.Fatalf("idle of %s = %v", runID, err)
	}
	return response
}

func (s *rowsSession) load(threadID string) *bridgev1.LoadContextResponse {
	s.t.Helper()
	response, err := s.bridge.LoadContext(s.ctx, &bridgev1.LoadContextRequest{Scope: s.scope(threadID)})
	if err != nil {
		s.t.Fatalf("cold load of %s: %v", threadID, err)
	}
	return response
}

func (s *rowsSession) waitForApproval(threadID, text string) (runID, toolUseEventID string) {
	s.t.Helper()
	runID, _ = s.openRun(threadID, text)
	requestID := id.New("mreq_")
	s.start(threadID, requestID, 1)
	toolUseEventID = s.call(threadID, requestID, id.New("call_"), "Read", `{"file_path":"a.txt"}`, "ask")
	if response := s.end(threadID, &bridgev1.WriteRequestEndRequest{ModelRequestId: requestID, FinishReason: "tool_calls"}); response.GetCommitted() == nil {
		s.t.Fatalf("end of the request that asks = %v", response)
	}
	if response := s.idle(threadID, runID, "requires_action", toolUseEventID); response.GetCommitted() == nil {
		s.t.Fatalf("the idle that waits for the approval = %v", response)
	}
	return runID, toolUseEventID
}

func (s *rowsSession) interrupt(threadID string) string {
	s.t.Helper()
	event := sessionevent.IncomingEvent{Type: sessionevent.EventTypeUserInterrupt}
	if threadID != s.mainID {
		event.SessionThreadID = threadID
	}
	return s.accept(event)[0]
}

type deliveredCommand struct {
	AcceptInput      *agentruntimev1.AcceptInputRequest
	ToolConfirmation *agentruntimev1.ResolveToolConfirmationRequest
	AttemptedBinding jobrunner.RuntimeAttemptedBinding
}

func (s *rowsSession) acceptByTheRuntime(inputID string) deliveredCommand {
	s.t.Helper()
	return s.acceptLeasedByTheRuntime(inputID, s.leaseInput(inputID))
}

func (s *rowsSession) acceptLeasedByTheRuntime(inputID string, leased *queue.Job) deliveredCommand {
	s.t.Helper()
	if s.sender == nil {
		pod, deliverer := s.podBehindTheCommandClient()
		s.pod, s.sender = pod, &deliverer
	}
	before := len(s.pod.received())
	result, err := s.sender.DeliverRuntimeJob(s.ctx, s.runtimeJob(leased))
	if err != nil {
		s.t.Fatalf("Job Runner's delivery of %s = %+v, %v", inputID, result, err)
	}
	if !result.QueueLeaseSettled {
		s.ack(leased)
	}
	received := s.pod.received()
	state := s.rowState(inputID)
	if result.Status != jobrunner.RuntimeDeliveryAccepted || len(received) != before+1 || received[before].inputID != inputID || received[before].kind == "rejection" || !strings.HasSuffix(state, " accepted -") {
		kinds := make([]string, 0, len(received)-before)
		for _, command := range received[before:] {
			kinds = append(kinds, fmt.Sprintf("%s of %s, %d bytes", command.kind, command.inputID, command.bytes))
		}
		s.t.Fatalf("Job Runner's delivery of %s = %s, the pod received %v, the row is %s; want its own command accepted by the Runtime", inputID, result.Status, kinds, state)
	}
	attempt := jobrunner.RuntimeAttemptedBinding{BindingID: result.AttemptedBindingID, Generation: result.AttemptedBindingGeneration,
		TargetPodUID: result.AttemptedTargetPodUID, RuntimeProcessID: result.AttemptedRuntimeProcessID}
	if attempt.BindingID == "" {
		s.t.Fatalf("Job Runner's delivery of %s names no binding", inputID)
	}
	if attempt.BindingID != s.bindingID {
		s.bindingID, s.generation, s.podUID = attempt.BindingID, attempt.Generation, attempt.TargetPodUID
	}
	delivered := deliveredCommand{AttemptedBinding: attempt}
	switch request := received[before].request.(type) {
	case *agentruntimev1.AcceptInputRequest:
		delivered.AcceptInput = request
	case *agentruntimev1.ResolveToolConfirmationRequest:
		delivered.ToolConfirmation = request
	}
	return delivered
}

func requireACommandTheSenderSends(t *testing.T, plan jobrunner.RuntimeCommandPlan) {
	t.Helper()
	if err := transporttest.RuntimeCommandsTheSenderSends(plan.AcceptInput, plan.AcceptAgentMail, plan.AcceptTask, plan.AcceptNonStarting, plan.ToolConfirmation); err != nil {
		t.Fatalf("the prepared command %v", err)
	}
}

func (s *rowsSession) leaseInput(inputID string) *queue.Job {
	s.t.Helper()
	dedupe := queue.FormatRuntimeInputDedupeKey(workspace.DefaultID, s.sessionID, inputID)
	return s.leaseJob("the job of "+inputID, func(job *queue.Job) bool { return job.DedupeKey == dedupe })
}

func (s *rowsSession) leaseJob(name string, wanted func(*queue.Job) bool) *queue.Job {
	s.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		result, err := s.queue.LeaseJobRunnerJobs(s.ctx, queue.LeaseJobRunnerJobsRequest{LeaseOwner: "stored-rows", MaxJobs: 10, LeaseDuration: time.Minute})
		if err != nil {
			s.t.Fatal(err)
		}
		var found *queue.Job
		for _, job := range result.Jobs {
			if found == nil && wanted(job) {
				found = job
				continue
			}
			if _, err := s.queue.ReleaseUnstartedJob(s.ctx, queue.ReleaseUnstartedJobRequest{WorkspaceID: job.WorkspaceID, JobID: job.ID, LeaseToken: job.LeaseToken}); err != nil {
				s.t.Fatal(err)
			}
		}
		if found != nil {
			return found
		}
		if time.Now().After(deadline) {
			s.t.Fatalf("no lease of %s", name)
		}
		time.Sleep(result.RetryAfter)
	}
}

func interruptLease(job *queue.Job) *bridgev1.InterruptLeaseRef {
	return &bridgev1.InterruptLeaseRef{JobId: job.ID, LeaseToken: job.LeaseToken, PartitionKey: job.PartitionKey, DedupeKey: job.DedupeKey}
}

func (s *rowsSession) runtimeJob(job *queue.Job) jobrunner.RuntimeJob {
	s.t.Helper()
	decoded, err := jobrunner.DecodeRuntimeJob(queueJobProto(job))
	if err != nil {
		s.t.Fatal(err)
	}
	return decoded
}

func (s *rowsSession) mailbox(inputID string) string {
	s.t.Helper()
	var status string
	if err := s.admin.QueryRowContext(s.ctx, `SELECT status FROM session_runtime_inbox WHERE workspace_id='default' AND session_id=$1 AND runtime_input_id=$2`, s.sessionID, inputID).Scan(&status); err != nil {
		s.t.Fatal(err)
	}
	return status
}

func (s *rowsSession) count(query string, args ...any) int {
	s.t.Helper()
	var n int
	if err := s.admin.QueryRowContext(s.ctx, query, append([]any{s.sessionID}, args...)...).Scan(&n); err != nil {
		s.t.Fatalf("%s: %v", query, err)
	}
	return n
}

type threadRowView struct {
	Status         string
	RunID          sql.NullString
	RunInterrupted bool
	StopReason     sql.NullString
	StopEventIDs   string
	TurnError      sql.NullString
	Attempts       string
	RetryAt        bool
}

func (s *rowsSession) threadRow(threadID string) threadRowView {
	s.t.Helper()
	var row threadRowView
	if err := s.admin.QueryRowContext(s.ctx, `SELECT status, run_id, run_interrupted, stop_reason, array_to_string(stop_reason_event_ids, ','),
		turn_error, provider_attempts || '/' || compaction_attempts, retry_at IS NOT NULL
		FROM session_threads WHERE workspace_id='default' AND session_id=$1 AND id=$2`, s.sessionID, threadID).
		Scan(&row.Status, &row.RunID, &row.RunInterrupted, &row.StopReason, &row.StopEventIDs, &row.TurnError, &row.Attempts, &row.RetryAt); err != nil {
		s.t.Fatal(err)
	}
	return row
}

type callRowView struct {
	Status   string
	Decision sql.NullString
	Result   string
}

func (s *rowsSession) callRow(toolUseEventID string) callRowView {
	s.t.Helper()
	var row callRowView
	var resultEventID sql.NullString
	if err := s.admin.QueryRowContext(s.ctx, `SELECT status, decision, result_event_id FROM session_tool_calls
		WHERE workspace_id='default' AND session_id=$1 AND tool_use_event_id=$2`, s.sessionID, toolUseEventID).
		Scan(&row.Status, &row.Decision, &resultEventID); err != nil {
		s.t.Fatal(err)
	}
	if resultEventID.Valid {
		var payload string
		if err := s.admin.QueryRowContext(s.ctx, `SELECT payload_json FROM session_events WHERE workspace_id='default' AND event_id=$1`, resultEventID.String).Scan(&payload); err != nil {
			s.t.Fatal(err)
		}
		row.Result = resultText(s.t, payload)
	}
	return row
}

func resultText(t *testing.T, payload string) string {
	t.Helper()
	var result struct {
		IsError bool `json:"is_error"`
		Content []struct {
			Text string `json:"text"`
		} `json:"content"`
	}
	if err := json.Unmarshal([]byte(payload), &result); err != nil {
		t.Fatalf("result payload %s: %v", payload, err)
	}
	texts := make([]string, 0, len(result.Content))
	for _, block := range result.Content {
		texts = append(texts, block.Text)
	}
	return fmt.Sprintf("error=%t %s", result.IsError, strings.Join(texts, "|"))
}

func commitInterruptRequest(s *rowsSession, inputID string, lease *bridgev1.InterruptLeaseRef) *bridgev1.CommitInputsRequest {
	return &bridgev1.CommitInputsRequest{Scope: s.scope(s.mainID), RuntimeInputId: inputID, InterruptLeaseRef: lease}
}
