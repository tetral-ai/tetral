package runtimeapistore

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/tetral-ai/tetral/internal/agent"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/deliverystore"
	"github.com/tetral-ai/tetral/internal/id"
	"github.com/tetral-ai/tetral/internal/internalgrpc/auth"
	"github.com/tetral-ai/tetral/internal/protocol"
	"github.com/tetral-ai/tetral/internal/roletoken"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/runtimeinput"
	"github.com/tetral-ai/tetral/internal/session"
	"github.com/tetral-ai/tetral/internal/sessionevent"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/runtimefixture"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/sessionfixture"
	"github.com/tetral-ai/tetral/internal/workspace"
	"github.com/tetral-ai/tetral/services/agent-controller/delivery"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
	agentruntimev1 "github.com/tetral-ai/tetral/services/agent-runtime/gen/tetral/agent_runtime/v1"
)

const benchRuntime, benchProcess = "runtime-1", "process-1"

const benchProcessFreshness = time.Hour

type engineBench struct {
	t          *testing.T
	ctx        context.Context
	caller     context.Context
	admin      *sql.DB
	client     *dbconnect.Client
	pool       *sql.DB
	machines   *dbconnect.Client
	store      *PostgreSQLStore
	events     *sessionevent.Service
	sessions   *session.Service
	deliveries *deliverystore.PostgreSQLStore
	process    runtimecontrol.Process
}

func newEngineBench(t *testing.T, tracers ...pgx.QueryTracer) *engineBench {
	t.Helper()
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	pool := runtime
	if len(tracers) > 0 {
		pool = storagetest.OpenRuntimeRoleDBWithTracer(t, runtime, tracers[0])
	}
	client := dbconnect.NewClientForTesting(pool)
	ctx, controller := runtimefixture.RegisterController(context.Background(), t, client)
	authority := runtimecontrol.AuthorityFrom(ctx)
	authority.Freshness = controller.Limit(benchProcessFreshness)
	ctx = runtimecontrol.ContextWithAuthority(ctx, authority)
	process := runtimefixture.AcceptingProcess(ctx, t, client, runtimecontrol.ProcessIdentity{RuntimeID: benchRuntime, ID: benchProcess}, 256)
	store := NewPostgreSQLStore(client)
	store.RuntimeBindingTokenHMACKey = []byte("0123456789abcdef0123456789abcdef")
	return &engineBench{
		t: t, ctx: ctx, admin: admin, client: client, pool: pool, machines: dbconnect.NewClientForTesting(runtime), store: store, process: process,
		caller:     auth.ContextWithIdentity(ctx, auth.Identity{Role: roletoken.RoleRuntime, RuntimeID: benchRuntime}),
		events:     sessionevent.NewService(sessionevent.NewPostgreSQLStore(client)),
		sessions:   session.NewService(agent.NewService(agent.NewPostgreSQLAgentStore(client)), nil, session.NewPostgreSQLSessionStore(client)),
		deliveries: deliverystore.NewPostgreSQLStore(controller.Database(client)),
	}
}

type heldThread struct {
	*engineBench
	session  string
	thread   string
	scope    *agentcontrollerv1.RuntimeScope
	laptop   sessionfixture.PersistentComputer
	run      string
	request  string
	requests int
	through  int64
	kept     *agentruntimev1.InterruptRequest
	mail     *agentruntimev1.AcceptAgentMailRequest
	endsRun  func()
	binding  runtimecontrol.Binding
	keeps    bool
	taking   func()
	custom   *agentruntimev1.ResolveCustomToolResultRequest
	refuses  bool
}

func (b *engineBench) reportsItsProcess() {
	b.t.Helper()
	identity := runtimecontrol.ProcessIdentity{RuntimeID: benchRuntime, ID: benchProcess}
	if _, _, err := runtimecontrol.ReportProcess(b.ctx, b.client, identity, b.process.RegistrationReceipt, runtimecontrol.ProcessAccepting, runtimecontrol.AuthorityFrom(b.ctx)); err != nil {
		b.t.Fatalf("the report of the Runtime process: %v", err)
	}
}

func (b *engineBench) threadOf(name string) *heldThread {
	b.t.Helper()
	b.reportsItsProcess()
	h := &heldThread{engineBench: b, session: "sesn_" + name, thread: "sthr_" + name}
	sessionfixture.SeedRuntimeAPISession(b.t, b.admin, "default", h.session, h.thread)
	h.laptop = sessionfixture.SeedPersistentComputer(b.t, b.admin, "default", h.session, "laptop", "prepared")
	h.binding = runtimefixture.Bind(b.ctx, b.t, b.client, "default", h.session)
	binding := h.binding
	h.scope = &agentcontrollerv1.RuntimeScope{WorkspaceId: "default", SessionId: h.session, SessionThreadId: h.thread,
		Binding: &agentcontrollerv1.RuntimeBindingRef{BindingId: binding.BindingID, BindingGeneration: binding.BindingGeneration, TargetRuntimeId: benchRuntime, RuntimeProcessId: benchProcess}}
	return h
}

type playedRuntime struct{ thread *heldThread }

func (playedRuntime) AcceptInput(context.Context, runtimecontrol.RuntimeTarget, *agentruntimev1.AcceptInputRequest) (*agentruntimev1.AcceptInputResponse, error) {
	return &agentruntimev1.AcceptInputResponse{Outcome: &agentruntimev1.AcceptInputResponse_Accepted{Accepted: &agentruntimev1.AcceptInputAccepted{}}}, nil
}

func (r playedRuntime) AcceptAgentMail(_ context.Context, _ runtimecontrol.RuntimeTarget, request *agentruntimev1.AcceptAgentMailRequest) (*agentruntimev1.AcceptAgentMailResponse, error) {
	r.thread.mail = request
	return &agentruntimev1.AcceptAgentMailResponse{Outcome: &agentruntimev1.AcceptAgentMailResponse_Accepted{Accepted: &agentruntimev1.AcceptAgentMailAccepted{}}}, nil
}

func (r playedRuntime) AcceptTaskNotification(context.Context, runtimecontrol.RuntimeTarget, *agentruntimev1.AcceptTaskNotificationRequest) (*agentruntimev1.AcceptTaskNotificationResponse, error) {
	if taking := r.thread.taking; taking != nil {
		r.thread.taking = nil
		taking()
	}
	return &agentruntimev1.AcceptTaskNotificationResponse{Outcome: &agentruntimev1.AcceptTaskNotificationResponse_Accepted{Accepted: &agentruntimev1.AcceptTaskNotificationAccepted{}}}, nil
}

func (playedRuntime) AcceptNonStartingInput(context.Context, runtimecontrol.RuntimeTarget, *agentruntimev1.AcceptNonStartingInputRequest) (*agentruntimev1.AcceptNonStartingInputResponse, error) {
	return nil, fmt.Errorf("the bench plays no input that starts no run")
}

func (r playedRuntime) Interrupt(_ context.Context, _ runtimecontrol.RuntimeTarget, request *agentruntimev1.InterruptRequest) (*agentruntimev1.InterruptResponse, error) {
	h := r.thread
	if h.keeps {
		h.kept = request
		return &agentruntimev1.InterruptResponse{Outcome: &agentruntimev1.InterruptResponse_Accepted{Accepted: &agentruntimev1.InterruptAccepted{}}}, nil
	}
	if err := h.commitsTheInterrupt(request); err != nil {
		return nil, err
	}
	return &agentruntimev1.InterruptResponse{Outcome: &agentruntimev1.InterruptResponse_Accepted{Accepted: &agentruntimev1.InterruptAccepted{}}}, nil
}

func (h *heldThread) commitsTheInterrupt(request *agentruntimev1.InterruptRequest) error {
	committed, err := h.store.CommitInputs(h.caller, &agentcontrollerv1.CommitInputsRequest{Scope: h.scope, RuntimeInputId: request.GetRuntimeInputId(),
		InterruptRef: &agentcontrollerv1.InterruptRef{CallId: request.GetInterruptRef().GetCallId()}})
	if err != nil {
		return err
	}
	if committed.GetCommitted().GetInterrupt() == nil {
		return fmt.Errorf("the commit of the interrupt answered %v", committed)
	}
	if h.endsRun != nil {
		h.endsRun()
	} else if h.run != "" {
		h.rest("end_turn")
	}
	return nil
}

func (playedRuntime) ResolveToolConfirmation(context.Context, runtimecontrol.RuntimeTarget, *agentruntimev1.ResolveToolConfirmationRequest) (*agentruntimev1.ResolveToolConfirmationResponse, error) {
	return &agentruntimev1.ResolveToolConfirmationResponse{Outcome: &agentruntimev1.ResolveToolConfirmationResponse_Accepted{Accepted: &agentruntimev1.ResolveToolConfirmationAccepted{}}}, nil
}

func (r playedRuntime) ResolveCustomToolResult(_ context.Context, _ runtimecontrol.RuntimeTarget, request *agentruntimev1.ResolveCustomToolResultRequest) (*agentruntimev1.ResolveCustomToolResultResponse, error) {
	r.thread.custom = request
	if r.thread.refuses {
		return &agentruntimev1.ResolveCustomToolResultResponse{Outcome: &agentruntimev1.ResolveCustomToolResultResponse_Rejected{Rejected: &agentruntimev1.ResolveToolConfirmationRejected{
			Reason: agentruntimev1.ResolveToolConfirmationFailure_RESOLVE_TOOL_CONFIRMATION_FAILURE_DURABLE_COMMIT_REJECTED,
		}}}, nil
	}
	return &agentruntimev1.ResolveCustomToolResultResponse{Outcome: &agentruntimev1.ResolveCustomToolResultResponse_Accepted{Accepted: &agentruntimev1.ResolveToolConfirmationAccepted{}}}, nil
}

func (playedRuntime) ApplyRuntimeConfig(context.Context, runtimecontrol.RuntimeTarget, *agentruntimev1.ApplyRuntimeConfigRequest) (*agentruntimev1.ApplyRuntimeConfigResponse, error) {
	return nil, fmt.Errorf("the bench plays no configuration")
}

func (playedRuntime) CleanupSession(context.Context, runtimecontrol.RuntimeTarget, *agentruntimev1.CleanupSessionRequest) (*agentruntimev1.CleanupSessionResponse, error) {
	return nil, fmt.Errorf("the bench plays no cleanup")
}

func (h *heldThread) post(events ...sessionevent.IncomingEvent) error {
	_, err := h.events.AppendClientEvents(h.ctx, workspace.DefaultID, h.session, sessionevent.NoIdempotencyKey, sessionevent.AppendRequest{Events: events})
	return err
}

func (h *heldThread) owed() []deliverystore.OwedWork {
	h.t.Helper()
	all, err := h.deliveries.ReadOwedWork(h.ctx, "default", h.session)
	if err != nil {
		h.t.Fatalf("read what is owed to %s: %v", h.session, err)
	}
	var inputs []deliverystore.OwedWork
	for _, one := range all {
		if one.Kind == deliverystore.KindRuntimeInput {
			inputs = append(inputs, one)
		}
	}
	return inputs
}

func (h *heldThread) carry(owed deliverystore.OwedWork) deliverystore.RuntimeDeliveryResult {
	h.t.Helper()
	owed.CallID = id.New("call_")
	result, err := delivery.RuntimeDirectDeliverer{Store: h.deliveries, Sender: playedRuntime{h}}.Deliver(h.ctx, owed)
	if err != nil {
		h.t.Fatalf("deliver the %s %s: %v", owed.InputKind, owed.RuntimeInputID, err)
	}
	if !result.Settled && (result.Status == deliverystore.RuntimeDeliveryAccepted || result.Status == deliverystore.RuntimeDeliveryDuplicate) {
		if err := h.deliveries.SettleOwedWork(h.ctx, owed); err != nil {
			h.t.Fatalf("settle the delivery of %s: %v", owed.RuntimeInputID, err)
		}
	}
	return result
}

func (h *heldThread) deliver() []string {
	h.t.Helper()
	var delivered []string
	for range 16 {
		owed := h.owed()
		if len(owed) == 0 {
			return delivered
		}
		next := owed[0]
		if result := h.carry(next); !result.Settled && result.Status != deliverystore.RuntimeDeliveryAuthorityLost &&
			result.Status != deliverystore.RuntimeDeliveryAccepted && result.Status != deliverystore.RuntimeDeliveryDuplicate {
			h.t.Fatalf("the delivery of the %s %s ended %+v", next.InputKind, next.RuntimeInputID, result)
		}
		delivered = append(delivered, next.InputKind+" "+next.RuntimeInputID)
	}
	h.t.Fatalf("deliveries to %s did not end: %q", h.session, delivered)
	return nil
}

func (h *heldThread) delivered(kind string) string {
	h.t.Helper()
	inputs := h.deliver()
	if len(inputs) != 1 || !strings.HasPrefix(inputs[0], kind+" ") {
		h.t.Fatalf("delivered %q; want one %s", inputs, kind)
	}
	return strings.TrimPrefix(inputs[0], kind+" ")
}

func (h *heldThread) say(text string) string {
	h.t.Helper()
	if err := h.post(sessionevent.IncomingEvent{Type: "user.message", Content: []sessionevent.ContentBlock{{Type: sessionevent.ContentBlockTypeText, Text: text}}}); err != nil {
		h.t.Fatalf("the message %q: %v", text, err)
	}
	return h.delivered("messages")
}

func (h *heldThread) startRun(inputs ...string) {
	h.t.Helper()
	running, err := h.store.WriteEvent(h.caller, &agentcontrollerv1.WriteEventRequest{Scope: h.scope, RuntimeWriteId: "run:" + inputs[0],
		EventType: "session.status_running", PayloadJson: `{"type":"session.status_running"}`, RunInputIds: inputs})
	if err != nil || running.GetCommitted() == nil {
		h.t.Fatalf("the start of the run: %v, %v", running, err)
	}
	h.run = running.GetCommitted().GetEventId()
	for _, input := range inputs {
		committed, err := h.store.CommitInputs(h.caller, &agentcontrollerv1.CommitInputsRequest{Scope: h.scope, RuntimeInputId: input})
		if err != nil || committed.GetCommitted().GetContext() == nil {
			h.t.Fatalf("the commit of %s: %v, %v", input, committed, err)
		}
		for _, sequence := range committed.GetCommitted().GetContext().GetAssignedContextSequences() {
			h.through = max(h.through, sequence)
		}
	}
}

func (h *heldThread) openRequest() {
	h.t.Helper()
	h.requests++
	h.request = fmt.Sprintf("mreq_%s_%d", strings.TrimPrefix(h.run, "evt_"), h.requests)
	through := h.through
	started, err := h.store.WriteEvent(h.caller, &agentcontrollerv1.WriteEventRequest{Scope: h.scope, RuntimeWriteId: h.request + ":start", ModelRequestId: h.request,
		EventType: "span.model_request_start", PayloadJson: `{"type":"span.model_request_start"}`, ContextThroughMessageSequence: &through, RequestKind: "agent_provider_request"})
	if err != nil || started.GetCommitted() == nil {
		h.t.Fatalf("the start of the model request: %v, %v", started, err)
	}
}

type declared struct {
	Model      string
	Tool       string
	Input      string
	Permission string
	Route      string
	Refusal    string
	Provider   string
	Evaluation string
}

func (d declared) message(request string) *agentcontrollerv1.WriteEventRequest {
	declaration := &agentcontrollerv1.RuntimeToolDeclaration{EventKind: agentcontrollerv1.RuntimeToolEventKind_RUNTIME_TOOL_EVENT_KIND_TOOL,
		ModelToolCallId: d.Model, ToolName: d.Tool, PublicExecutionInputJson: d.Input, EvaluatedPermission: d.Permission, RouteCapability: d.Route}
	switch {
	case d.Evaluation != "":
		declaration.EvaluationJson = new(d.Evaluation)
	case d.Permission == "allow":
		declaration.EvaluationJson = new(`{"type":"always_allow"}`)
	case d.Permission == "ask":
		declaration.EvaluationJson = new(`{"type":"always_ask"}`)
	}
	if d.Permission == "deny" {
		declaration.DenyMessage = new(d.Refusal)
	}
	if d.Provider != "" {
		declaration.DistinctProviderInputJson = new(d.Provider)
	}
	return &agentcontrollerv1.WriteEventRequest{RuntimeWriteId: request + ":tool:" + d.Model, ModelRequestId: request, ToolDeclaration: declaration}
}

func (h *heldThread) declare(call declared) string {
	h.t.Helper()
	write := call.message(h.request)
	write.Scope = h.scope
	written, err := h.store.WriteEvent(h.caller, write)
	if err != nil || written.GetCommitted() == nil {
		h.t.Fatalf("the declaration of %s: %v, %v", call.Model, written, err)
	}
	return written.GetCommitted().GetEventId()
}

func (h *heldThread) endRequest(finish string) {
	h.t.Helper()
	ended, err := h.store.WriteRequestEnd(h.caller, &agentcontrollerv1.WriteRequestEndRequest{Scope: h.scope, RuntimeWriteId: h.request + ":end", ModelRequestId: h.request,
		FinishReason: finish, Usage: &agentcontrollerv1.RequestUsage{InputTokens: 10, InputUncachedTokens: new(int64(10)), OutputTokens: 2, TotalTokens: new(int64(12)), ProviderUsageJson: new(`{"inputTokens":10,"outputTokens":2,"totalTokens":12}`)}})
	if err != nil || ended.GetCommitted() == nil {
		h.t.Fatalf("the end of the model request: %v, %v", ended, err)
	}
	h.through = max(h.through, ended.GetCommitted().GetOrdinary().GetSealedMessageSequence())
	h.request = ""
}

func (h *heldThread) rest(stop string, waiting ...string) {
	h.t.Helper()
	idle, err := h.store.FinishIdle(h.caller, &agentcontrollerv1.FinishIdleRequest{Scope: h.scope, RunId: h.run, StopReason: &agentcontrollerv1.IdleStopReason{Type: stop, EventIds: waiting}})
	if err != nil || idle.GetCommitted() == nil {
		h.t.Fatalf("the idle %s: %v, %v", stop, idle, err)
	}
	h.run = ""
}

func (h *heldThread) askedWith(calls ...declared) []string {
	h.t.Helper()
	h.openRequest()
	uses := make([]string, len(calls))
	for i, call := range calls {
		h.reportsItsProcess()
		uses[i] = h.declare(call)
	}
	h.endRequest("tool_calls")
	return uses
}

func (h *heldThread) answer(toolUse, result, words string) {
	h.t.Helper()
	if err := h.post(sessionevent.IncomingEvent{Type: "user.tool_confirmation", ToolUseID: toolUse, Result: result, DenyMessage: words}); err != nil {
		h.t.Fatalf("the answer %s for %s: %v", result, toolUse, err)
	}
}

func commandOn(computer, model, cmd, permission string) declared {
	return declared{Model: model, Tool: "exec_command", Input: `{"cmd":"` + cmd + `","computer_id":"` + computer + `"}`, Permission: permission, Route: "machine_tool"}
}

const sandboxOfTheProject = `{"schema_version":1,"filesystem":{"rules":[{"path":"/","access":"read"},{"path":"/home/dev/project","access":"read_write"}]},"network":{"mode":"disabled"}}`

func commandFor(toolUse, computer, cmd string) *agentcontrollerv1.AdmitToolCallRequest {
	return &agentcontrollerv1.AdmitToolCallRequest{ToolUseEventId: toolUse, ComputerId: computer, Tool: "exec_command",
		InputJson: `{"cmd":"` + cmd + `","cwd":"/home/dev/project","on_wait_expiry":"detach"}`, SandboxPolicyJson: sandboxOfTheProject}
}

func (h *heldThread) admit(toolUse, computer, cmd string) string {
	h.t.Helper()
	return h.admitted(commandFor(toolUse, computer, cmd))
}

func (h *heldThread) admitted(call *agentcontrollerv1.AdmitToolCallRequest) string {
	h.t.Helper()
	call.Scope = h.scope
	toolUse := call.GetToolUseEventId()
	admitted, err := h.store.AdmitToolCall(h.caller, call)
	if err != nil || admitted.GetAdmitted() == nil {
		h.t.Fatalf("the admission of %s: %v, %v", toolUse, admitted, err)
	}
	return admitted.GetAdmitted().GetTaskId()
}

type sentInstruction struct {
	MessageID  string
	Type       string
	State      string
	TaskID     string
	Connection string
	Binding    string
}

func (h *heldThread) instructions(toolUse string) []sentInstruction {
	h.t.Helper()
	rows, err := h.admin.QueryContext(h.ctx, `SELECT message_id, type, state, task_id, COALESCE(connection_id, ''), COALESCE(binding_id, '')
		FROM session_tool_dispatches WHERE session_id = $1 AND tool_use_event_id = $2 ORDER BY created_at, message_id`, h.session, toolUse)
	if err != nil {
		h.t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	var sent []sentInstruction
	for rows.Next() {
		var one sentInstruction
		if err := rows.Scan(&one.MessageID, &one.Type, &one.State, &one.TaskID, &one.Connection, &one.Binding); err != nil {
			h.t.Fatal(err)
		}
		sent = append(sent, one)
	}
	if err := rows.Err(); err != nil {
		h.t.Fatal(err)
	}
	return sent
}

type storedAs func(protocol.ReceivedToolStatus) (protocol.ReceivedToolStatus, error)

func (h *heldThread) reports(body map[string]any, answered sentInstruction, toolUse string, saved ...storedAs) runtimecontrol.StoredReport {
	h.t.Helper()
	stored, taken := h.sends(body, answered, toolUse, saved...)
	if !taken {
		h.t.Fatalf("the machine's report for %s answers no instruction that was sent", toolUse)
	}
	return stored
}

func (h *heldThread) sends(body map[string]any, answered sentInstruction, toolUse string, saved ...storedAs) (runtimecontrol.StoredReport, bool) {
	h.t.Helper()
	if body["message_id"] == nil {
		body["message_id"] = id.New("msg_")
	}
	body["connection_id"], body["protocol_version"] = answered.Connection, 1
	body["session_id"], body["binding_id"], body["tool_use_event_id"] = h.session, answered.Binding, toolUse
	body["task_id"], body["request_message_id"] = answered.TaskID, answered.MessageID
	received := h.received(body)
	kept := received
	for _, save := range saved {
		var err error
		if kept, err = save(kept); err != nil {
			h.t.Fatal(err)
		}
	}
	var stored runtimecontrol.StoredReport
	taken := false
	if err := h.machines.WithWorkspaceTx(h.ctx, "default", "test.machine_report", func(tx *dbconnect.Tx) error {
		record, found, err := runtimecontrol.ReportedDispatchTx(h.ctx, tx, workspace.DefaultID, received.Status)
		if err != nil || !found {
			return err
		}
		taken = true
		var now time.Time
		if err := tx.QueryRow(h.ctx, `SELECT clock_timestamp()`).Scan(&now); err != nil {
			return err
		}
		stored, err = runtimecontrol.StoreToolReportTx(h.ctx, tx, runtimecontrol.ToolReport{Status: received.Status, Body: string(kept.Body()), Result: string(kept.ResultJSON())}, record, now)
		return err
	}); err != nil {
		h.t.Fatalf("the machine's report for %s: %v", toolUse, err)
	}
	return stored, taken
}

func (h *heldThread) received(body map[string]any) protocol.ReceivedToolStatus {
	h.t.Helper()
	encoded, err := json.Marshal(body)
	if err != nil {
		h.t.Fatal(err)
	}
	received, err := protocol.DecodeReceivedToolStatus(encoded)
	if err != nil {
		h.t.Fatalf("the report %s is none the contract takes: %v", encoded, err)
	}
	return received
}

func outputOf(text string) map[string]any {
	return map[string]any{"text": text, "total_bytes": len(text), "total_lines": strings.Count(text, "\n"), "returned_bytes": len(text), "truncated": false}
}

func commandReport(phase, task string, seq int, exit any, stdout string) map[string]any {
	status := "success"
	if phase == "running" {
		status = "running"
	}
	envelope := map[string]any{
		"schema_version": 1, "tool": "exec_command", "status": status, "truncated": false, "error": nil,
		"result": map[string]any{"task_id": task, "exit_code": exit, "signal": nil, "timed_out": false, "stdout": outputOf(stdout), "stderr": outputOf(""), "duration_ms": 12},
	}
	if phase == "terminal" {
		envelope["metrics"] = map[string]any{"wall_time_ms": 1250, "queued_ms": 3, "drive_wait_ms": 40, "run_ms": 1180, "sync_ms": 20}
	}
	return map[string]any{"kind": "execution", "phase": phase, "report_seq": seq, "result": envelope}
}

type callRows struct {
	Call      string
	Machine   string
	Record    bool
	Consumed  bool
	Parts     int
	Results   []string
	ResultIDs []string
	Task      string
}

func (h *heldThread) rowsOf(toolUse string) callRows {
	h.t.Helper()
	var rows callRows
	var decision sql.NullString
	var status string
	if err := h.admin.QueryRowContext(h.ctx, `SELECT status, decision FROM session_tool_calls WHERE session_id = $1 AND tool_use_event_id = $2`, h.session, toolUse).Scan(&status, &decision); err != nil {
		h.t.Fatalf("the call row of %s: %v", toolUse, err)
	}
	rows.Call = strings.TrimSpace(status + " " + decision.String)
	var state sql.NullString
	var record sql.NullBool
	var consumer sql.NullString
	if err := h.admin.QueryRowContext(h.ctx, `SELECT execution_state, result_json IS NOT NULL, consumed_by_terminal_event_id FROM session_runtime_tool_results WHERE session_id = $1 AND tool_use_event_id = $2`,
		h.session, toolUse).Scan(&state, &record, &consumer); err != nil && err != sql.ErrNoRows {
		h.t.Fatal(err)
	}
	if err := h.admin.QueryRowContext(h.ctx, `SELECT count(*) FROM session_message_parts part JOIN session_tool_calls call
		  ON call.workspace_id = part.workspace_id AND call.model_tool_call_id = part.model_tool_call_id
		 JOIN session_messages message ON message.workspace_id = part.workspace_id AND message.message_id = part.message_id AND message.session_id = call.session_id
		WHERE call.session_id = $1 AND call.tool_use_event_id = $2 AND part.part_kind = 'tool_result'`, h.session, toolUse).Scan(&rows.Parts); err != nil {
		h.t.Fatal(err)
	}
	rows.Machine, rows.Record = state.String, record.Bool
	var task, taskStatus, notification sql.NullString
	if err := h.admin.QueryRowContext(h.ctx, `SELECT task_id, status FROM session_background_tasks WHERE session_id = $1 AND source_tool_use_event_id = $2`,
		h.session, toolUse).Scan(&task, &taskStatus); err != nil && err != sql.ErrNoRows {
		h.t.Fatal(err)
	}
	if err := h.admin.QueryRowContext(h.ctx, `SELECT status FROM session_runtime_inbox WHERE session_id = $1 AND input_kind = 'task_notification' AND runtime_input_id = $2`,
		h.session, runtimeinput.TaskNotificationID(task.String)).Scan(&notification); err != nil && err != sql.ErrNoRows {
		h.t.Fatal(err)
	}
	rows.Task = strings.TrimSpace(taskStatus.String + " " + notification.String)
	results, err := h.admin.QueryContext(h.ctx, `SELECT event_id, payload_json FROM session_events
		WHERE session_id = $1 AND type = 'agent.tool_result' AND tool_use_event_id = $2 ORDER BY sequence`, h.session, toolUse)
	if err != nil {
		h.t.Fatal(err)
	}
	defer func() { _ = results.Close() }()
	for results.Next() {
		var eventID, payload string
		if err := results.Scan(&eventID, &payload); err != nil {
			h.t.Fatal(err)
		}
		var event struct {
			Content []struct {
				Type string `json:"type"`
				Text string `json:"text"`
			} `json:"content"`
			IsError bool `json:"is_error"`
		}
		if err := json.Unmarshal([]byte(payload), &event); err != nil {
			h.t.Fatal(err)
		}
		text := "ok"
		if event.IsError {
			text = "error"
		}
		for _, part := range event.Content {
			text += " " + part.Type + ":" + part.Text
		}
		rows.Results, rows.ResultIDs = append(rows.Results, text), append(rows.ResultIDs, eventID)
	}
	if err := results.Err(); err != nil {
		h.t.Fatal(err)
	}
	rows.Consumed = consumer.Valid && len(rows.ResultIDs) == 1 && consumer.String == rows.ResultIDs[0]
	return rows
}
