package integration

import (
	"fmt"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/tetral-ai/tetral/integration/enginetest"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/id"
	"github.com/tetral-ai/tetral/internal/protocol"
	"github.com/tetral-ai/tetral/internal/queue"
	"github.com/tetral-ai/tetral/internal/sessionevent"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/sessionfixture"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
	jobrunner "github.com/tetral-ai/tetral/services/job-runner"
)

func (s *toolSession) declare(tool, capability, permission string) string {
	s.f.t.Helper()
	s.calls++
	callID := fmt.Sprintf("call_%s_%d", s.thread, s.calls)
	input := `{"cmd":"true"}`
	if tool == "write_stdin" {
		input = `{"session_id":1,"chars":""}`
	}
	eventID, err := s.f.runtime.DeclareToolUse(s.f.ctx, s.scope, enginetest.ToolUse{WriteID: "rwrite_" + callID, ModelRequestID: s.request,
		ModelToolCallID: callID, Tool: tool, InputJSON: input, RouteCapability: capability, Permission: permission})
	if err != nil {
		s.f.t.Fatal(err)
	}
	return eventID
}

func (s *toolSession) deniedWithResult(tool, capability string) string {
	s.f.t.Helper()
	return s.withResult(tool, capability, "deny")
}

func (s *toolSession) withResult(tool, capability, permission string) string {
	s.f.t.Helper()
	use := s.declare(tool, capability, permission)
	settled, err := s.f.runtime.Bridge.SettleToolResult(s.f.ctx, sessionfixture.BridgeToolSettlementRequestForTest(s.scope,
		sessionfixture.BridgeErrorToolSettlementForTest(use, "The call ended.")))
	if err != nil || settled.GetCommitted() == nil {
		s.f.t.Fatalf("the denial's result of %s = %v, %v", use, settled, err)
	}
	return use
}

func TestAnAnsweredCallIsAdmittedFromItsStoredDecisionBeforeItsCommit(t *testing.T) {
	f := newMachineTools(t)
	s := f.session()
	computerID, _ := s.preparedUserComputer("laptop")
	api := sessionevent.NewService(sessionevent.NewPostgreSQLStore(dbconnect.NewClientForTesting(storagetest.OpenRuntimeRoleDBWithTracer(t, f.workloads, nil))))
	jobs := queue.NewPostgreSQLStore(dbconnect.NewClientForTesting(f.workloads))
	machineRows := func(use string) int {
		return f.count(`SELECT count(*) FROM session_runtime_tool_results WHERE session_id=$1 AND tool_use_event_id=$2`, s.id, use) +
			f.count(`SELECT count(*) FROM session_tool_dispatches WHERE session_id=$1 AND tool_use_event_id=$2`, s.id, use)
	}
	callRow := func(use string) string {
		row := f.row(`SELECT status, COALESCE(decision,'') AS decision FROM session_tool_calls WHERE session_id=$1 AND tool_use_event_id=$2`, s.id, use)
		return fmt.Sprintf("%s/%s", row["status"], row["decision"])
	}

	answered := s.declare(protocol.ToolExecCommand, "machine_tool", "ask")
	if end, err := f.runtime.Bridge.WriteRequestEnd(f.ctx, &bridgev1.WriteRequestEndRequest{Scope: s.scope, RuntimeWriteId: "rwrite_end_" + s.request,
		ModelRequestId: s.request, FinishReason: "tool_calls", Usage: &bridgev1.RequestUsage{InputTokens: 1, OutputTokens: 1}}); err != nil || end.GetCommitted() == nil {
		t.Fatalf("the end of the request that asks = %v, %v", end, err)
	}
	if idle, err := f.runtime.Bridge.FinishIdle(f.ctx, &bridgev1.FinishIdleRequest{Scope: s.scope, RunId: s.turn,
		StopReason: &bridgev1.IdleStopReason{Type: "requires_action", EventIds: []string{answered}}}); err != nil || idle.GetCommitted() == nil {
		t.Fatalf("the idle that waits = %v, %v", idle, err)
	}
	if _, err := api.AppendClientEvents(f.ctx, f.ws, s.id, id.New("idem_"), sessionevent.AppendRequest{Events: []sessionevent.IncomingEvent{
		{Type: sessionevent.EventTypeUserToolConfirmation, ToolUseID: answered, Result: "allow"},
	}}); err != nil {
		t.Fatalf("the API's acceptance of the answer: %v", err)
	}
	if got := callRow(answered); got != "resolving/allow" {
		t.Fatalf("the answered call = %s; want resolving/allow", got)
	}
	inputID := f.row(`SELECT runtime_input_id FROM session_runtime_inbox WHERE session_id=$1 AND input_kind='tool_confirmation'`, s.id)["runtime_input_id"].(string)
	dedupe := queue.FormatRuntimeInputDedupeKey(f.ws, s.id, inputID)
	var leased *queue.Job
	for deadline := time.Now().Add(10 * time.Second); leased == nil; {
		result, err := jobs.LeaseJobRunnerJobs(f.ctx, queue.LeaseJobRunnerJobsRequest{LeaseOwner: "admission", MaxJobs: 10, LeaseDuration: time.Minute})
		if err != nil {
			t.Fatal(err)
		}
		for _, job := range result.Jobs {
			if job.DedupeKey == dedupe {
				leased = job
				continue
			}
			if _, err := jobs.ReleaseUnstartedJob(f.ctx, queue.ReleaseUnstartedJobRequest{WorkspaceID: job.WorkspaceID, JobID: job.ID, LeaseToken: job.LeaseToken}); err != nil {
				t.Fatal(err)
			}
		}
		if leased == nil && time.Now().After(deadline) {
			t.Fatal("no lease of the answer's job")
		}
		time.Sleep(result.RetryAfter)
	}
	job, err := jobrunner.DecodeRuntimeJob(queueJobProto(leased))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.runtime.AcceptToolConfirmation(f.ctx, job); err != nil {
		t.Fatalf("the Runtime's acceptance of the answer: %v", err)
	}

	running, err := f.runtime.Bridge.WriteEvent(f.ctx, &bridgev1.WriteEventRequest{Scope: s.scope, RuntimeWriteId: "rwrite_running_answer",
		EventType: "session.status_running", PayloadJson: `{"type":"session.status_running"}`, RunInputIds: []string{inputID}})
	if err != nil || running.GetCommitted() == nil {
		t.Fatalf("the running event of the answer's run = %v, %v", running, err)
	}
	s.turn = running.GetCommitted().GetEventId()
	loaded, err := f.runtime.Bridge.LoadContext(f.ctx, &bridgev1.LoadContextRequest{Scope: s.scope})
	if err != nil {
		t.Fatalf("the cold load: %v", err)
	}
	if calls := loaded.GetWaitingCalls(); len(calls) != 1 || calls[0].GetToolUseEventId() != answered || calls[0].GetDecision() != "allow" {
		t.Fatalf("the cold load's waiting calls = %v; want the answered call with allow", calls)
	}
	admitted, err := f.runtime.AdmitToolCall(f.ctx, &bridgev1.AdmitToolCallRequest{Scope: s.scope, ToolUseEventId: answered, ComputerId: computerID,
		Tool: protocol.ToolExecCommand, InputJson: `{"cmd":"true"}`, SandboxPolicyJson: disabledNetworkPolicy})
	if err != nil || admitted.GetAdmitted() == nil {
		t.Fatalf("the admission before the commit = %v, %v", admitted, err)
	}
	if status := f.row(`SELECT status FROM session_runtime_inbox WHERE session_id=$1 AND runtime_input_id=$2`, s.id, inputID)["status"]; status != "accepted" {
		t.Fatalf("the answer's row after the admission = %v; want accepted", status)
	}
	committed, err := f.runtime.Bridge.CommitInputs(f.ctx, &bridgev1.CommitInputsRequest{Scope: s.scope, RuntimeInputId: inputID})
	if err != nil || committed.GetCommitted() == nil {
		t.Fatalf("the commit after the admission = %v, %v", committed, err)
	}
	if status := f.row(`SELECT status FROM session_runtime_inbox WHERE session_id=$1 AND runtime_input_id=$2`, s.id, inputID)["status"]; status != "committed" {
		t.Fatalf("the answer's row after the commit = %v; want committed", status)
	}

	s.startRequest(s.scope)
	refused := map[string]string{
		"pending":                 s.declare(protocol.ToolExecCommand, "machine_tool", "ask"),
		"denied":                  s.declare(protocol.ToolExecCommand, "machine_tool", "deny"),
		"with its result":         s.deniedWithResult(protocol.ToolExecCommand, "machine_tool"),
		"allowed with its result": s.withResult(protocol.ToolExecCommand, "machine_tool", "allow"),
		"another route":           s.declare(protocol.ToolExecCommand, "mcp_execute", "allow"),
	}
	want := map[string]string{"pending": "pending/", "denied": "resolving/deny", "with its result": "resolved/deny", "allowed with its result": "resolved/allow", "another route": "resolving/allow"}
	for name, use := range refused {
		if got := callRow(use); got != want[name] {
			t.Fatalf("the %s call = %s; want %s", name, got, want[name])
		}
		_, err := f.runtime.AdmitToolCall(f.ctx, &bridgev1.AdmitToolCallRequest{Scope: s.scope, ToolUseEventId: use, ComputerId: computerID,
			Tool: protocol.ToolExecCommand, InputJson: `{"cmd":"true"}`, SandboxPolicyJson: disabledNetworkPolicy})
		if status.Code(err) != codes.FailedPrecondition || machineRows(use) != 0 {
			t.Fatalf("the admission of the %s call: %v with %d machine rows; want FailedPrecondition and none", name, err, machineRows(use))
		}
	}
	for _, permission := range []string{"deny", "allow"} {
		control := s.withResult("write_stdin", "machine_control", permission)
		_, err = f.runtime.AdmitToolControl(f.ctx, &bridgev1.AdmitToolControlRequest{Scope: s.scope, ToolUseEventId: control,
			TaskId: admitted.GetAdmitted().GetTaskId(), Chars: ""})
		if status.Code(err) != codes.FailedPrecondition || machineRows(control) != 0 {
			t.Fatalf("the admission of the %s write_stdin with its result: %v with %d machine rows; want FailedPrecondition and none", permission, err, machineRows(control))
		}
	}
}
