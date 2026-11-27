package integration

import (
	"fmt"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/id"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
)

var storedIdentity = regexp.MustCompile(`\b(evt|sthr|sesn|mreq|bind|task|msg|pod)_[0-9a-zA-Z_]+`)

func (s *rowsSession) openRequestWithCalls() {
	s.t.Helper()
	computerID := id.New("comp_")
	s.exec(`INSERT INTO computers (workspace_id,session_id,id,kind,environment_id,working_directory,networking,drive_exclude,association_state,execution_state)
		SELECT 'default',$1,$2,'cloud',environment_id,'/workspace','{"type":"unrestricted"}','[]','attached','waiting' FROM computers WHERE workspace_id='default' AND session_id=$1 LIMIT 1`, s.sessionID, computerID)
	s.openRun(s.mainID, "run a command")
	requestID := id.New("mreq_")
	s.start(s.mainID, requestID, s.through(s.mainID))
	machine := s.call(s.mainID, requestID, "call_machine", "exec_command", `{"cmd":"true"}`, "allow")
	admitted, err := s.bridge.AdmitToolCall(s.ctx, &bridgev1.AdmitToolCallRequest{Scope: s.scope(s.mainID), ToolUseEventId: machine, ComputerId: computerID,
		Tool: "exec_command", InputJson: `{"cmd":"true"}`, SandboxPolicyJson: disabledNetworkPolicy})
	if err != nil || admitted.GetAdmitted() == nil {
		s.t.Fatalf("the admission of the machine call = %v, %v", admitted, err)
	}
	s.call(s.mainID, requestID, "call_ask", "Read", `{"file_path":"a.txt"}`, "ask")
}

func (s *rowsSession) closedRequestView() string {
	s.t.Helper()
	loaded := s.load(s.mainID)
	thread := loaded.GetThread()
	ended := loaded.GetLatestEndedRequest()
	lines := []string{
		fmt.Sprintf("thread %s run=%t interrupted=%t attempts=%d/%d retry=%t error=%v", thread.GetStatus(), thread.RunId != nil,
			thread.GetRunInterrupted(), thread.GetProviderAttempts(), thread.GetCompactionAttempts(), thread.RetryAt != nil, thread.GetTurnError()),
		fmt.Sprintf("open requests %d; ended %s %s %s same-run=%t", len(loaded.GetOpenRequests()), ended.GetRequestKind(), ended.GetState(),
			ended.GetErrorKind(), ended.GetRunId() == thread.GetRunId()),
	}
	for _, call := range loaded.GetWaitingCalls() {
		lines = append(lines, fmt.Sprintf("call %s %s %s %s decision=%s %s", call.GetModelToolCallId(), call.GetToolName(), call.GetRouteCapability(),
			call.GetEvaluatedPermission(), call.GetDecision(), call.GetStatus()))
	}
	for _, call := range loaded.GetMachineCalls() {
		lines = append(lines, fmt.Sprintf("machine %s %s %s task=%t %s", call.GetModelToolCallId(), call.GetToolKind(), call.GetToolName(), call.TaskId != nil, call.GetExecutionState()))
	}
	for _, entry := range loaded.GetEntries() {
		lines = append(lines, fmt.Sprintf("entry %d %s %s %s", entry.GetSequence(), entry.GetKind(), entry.GetSource(), strings.Join(entry.GetPartsJson(), "|")))
	}
	row := s.threadRow(s.mainID)
	lines = append(lines, fmt.Sprintf("row %s run=%t stop=%s attempts=%s retry=%t error=%t", row.Status, row.RunID.Valid, row.StopReason.String, row.Attempts, row.RetryAt, row.TurnError.Valid))
	var results int
	if err := s.admin.QueryRowContext(s.ctx, `SELECT count(*) FROM session_tool_calls WHERE workspace_id='default' AND session_id=$1 AND result_event_id IS NOT NULL`, s.sessionID).Scan(&results); err != nil {
		s.t.Fatal(err)
	}
	lines = append(lines, fmt.Sprintf("calls with a result %d", results))
	return storedIdentity.ReplaceAllString(strings.Join(lines, "\n"), "<id>")
}

func TestThePodLossRepairAndAReloadingRuntimeCloseAnOpenRequestAlike(t *testing.T) {
	repaired := newRowsSession(t)
	repaired.openRequestWithCalls()
	repaired.loseThePod()

	reloaded := newRowsSession(t)
	reloaded.openRequestWithCalls()
	requestID := reloaded.load(reloaded.mainID).GetOpenRequests()[0].GetModelRequestId()
	if response := reloaded.end(reloaded.mainID, &bridgev1.WriteRequestEndRequest{
		ModelRequestId: requestID, FinishReason: "error", IsError: true, ErrorKind: "runtime_pod_lost",
		Reschedule: &bridgev1.RequestEndReschedule{Attempt: 1, Deadline: time.Now().Add(time.Minute).UTC().Format(time.RFC3339Nano), BackoffMs: 1000},
	}); response.GetCommitted().GetRescheduled() == nil {
		t.Fatalf("the reloading Runtime's end = %v; want rescheduled", response)
	}

	want, got := repaired.closedRequestView(), reloaded.closedRequestView()
	if got != want {
		t.Fatalf("the reloading Runtime's close:\n%s\nthe repair's:\n%s", got, want)
	}
	for _, line := range []string{"thread rescheduling run=true interrupted=false attempts=1/0 retry=true", "ended agent_provider_request failed runtime_pod_lost same-run=true",
		"call call_ask Read", "machine call_machine machine_tool exec_command task=true pending", "calls with a result 0"} {
		if !strings.Contains(want, line) {
			t.Fatalf("the repair's rows lack %q:\n%s", line, want)
		}
	}
}
