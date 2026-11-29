package integration

import (
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/tetral-ai/tetral/internal/id"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/sessionfixture"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
	jobrunner "github.com/tetral-ai/tetral/services/job-runner"
)

const storedDenialBound = 524_288

func denialOfStoredSize(t *testing.T, size int) string {
	t.Helper()
	empty, err := json.Marshal(map[string]any{"error": map[string]any{"type": "tool_denied", "message": ""}})
	if err != nil {
		t.Fatal(err)
	}
	return strings.Repeat("d", size-len(empty))
}

func (a *publicAPI) answer(toolUseEventID, result, denyMessage string) (int, string) {
	a.s.t.Helper()
	body, err := json.Marshal(map[string]any{"events": []map[string]any{{"type": "user.tool_confirmation", "tool_use_id": toolUseEventID, "result": result, "deny_message": denyMessage}}})
	if err != nil {
		a.s.t.Fatal(err)
	}
	code, answer := a.do(http.MethodPost, "/v1/sessions/"+a.s.sessionID+"/events", body)
	return code, string(answer)
}

type rowCounts struct {
	events, inbox, jobs int
}

func (s *rowsSession) rowCounts() rowCounts {
	s.t.Helper()
	return rowCounts{
		events: s.count(`SELECT count(*) FROM session_events WHERE workspace_id='default' AND session_id=$1`),
		inbox:  s.count(`SELECT count(*) FROM session_runtime_inbox WHERE workspace_id='default' AND session_id=$1`),
		jobs:   s.count(`SELECT count(*) FROM queue_jobs WHERE workspace_id='default' AND payload_json::jsonb->>'session_id'=$1`),
	}
}

func (s *rowsSession) answerRow(toolUseEventID string) string {
	s.t.Helper()
	return s.queryString(`SELECT runtime_input_id FROM session_runtime_inbox WHERE workspace_id='default' AND session_id=$1
		AND input_kind='tool_confirmation' AND content_json LIKE '%' || $2 || '%' ORDER BY accept_order DESC LIMIT 1`, toolUseEventID)
}

func (s *rowsSession) interruptAndCommit(bound bool) (deliverAgain func()) {
	s.t.Helper()
	interrupt := s.interrupt(s.mainID)
	leased := s.leaseInput(interrupt)
	job := s.runtimeJob(leased)
	deliver := func() {
		s.t.Helper()
		replayed, found, err := s.runner.ReplayRuntimeDeliveryFinalization(s.ctx, job)
		if err != nil {
			s.t.Fatalf("Job Runner's replay of the interrupt's job: %v", err)
		}
		if found {
			if want := map[bool]jobrunner.RuntimeDeliveryStatus{true: jobrunner.RuntimeDeliveryDuplicate, false: jobrunner.RuntimeDeliveryAuthorityLost}[bound]; replayed.Status != want {
				s.t.Fatalf("the replay of the delivered interrupt = %+v; want %s", replayed, want)
			}
			return
		}
		plan, err := s.runner.PrepareRuntimeCommand(s.ctx, job)
		if err != nil {
			s.t.Fatalf("Job Runner's delivery of the interrupt: %v", err)
		}
		if bound != (plan.Interrupt != nil) {
			s.t.Fatalf("the delivery of the interrupt = %+v; want a command only while a Runtime holds the Session", plan)
		}
		if bound {
			if committed, err := s.bridge.CommitInputs(s.ctx, commitInterruptRequest(s, interrupt, interruptLease(leased))); err != nil || committed.GetCommitted() == nil {
				s.t.Fatalf("the interrupt's commit = %v, %v", committed, err)
			}
		}
	}
	deliver()
	return deliver
}

type closedDenial struct {
	call    callRowView
	results []string
	thread  threadRowView
	answer  string
}

func (s *rowsSession) closedDenial(api *publicAPI, call, answer string) closedDenial {
	s.t.Helper()
	out := closedDenial{call: s.callRow(call), thread: s.threadRow(s.mainID), answer: s.inputRows(answer)}
	for _, event := range api.list() {
		if event.Type == "agent.tool_result" && event.ToolUseID == call {
			var text string
			for _, block := range event.Content {
				text += block.Text
			}
			out.results = append(out.results, text)
		}
	}
	return out
}

func (s *rowsSession) requireDenialClosed(api *publicAPI, call, answer, text string, deliverAgain func()) closedDenial {
	s.t.Helper()
	closed := s.closedDenial(api, call, answer)
	if closed.call.Status != "resolved" || closed.call.Decision.String != "deny" || closed.call.Result != "error=true "+text {
		s.t.Fatalf("the denied call after the interrupt's commit is %s with %s and a result of %d bytes; want resolved, deny, the denial's text whole",
			closed.call.Status, closed.call.Decision.String, len(closed.call.Result))
	}
	if len(closed.results) != 1 || closed.results[0] != text {
		s.t.Fatalf("the event list holds %d results of the call; want one with the denial's text whole", len(closed.results))
	}
	if closed.answer != "[cancelled run=false job=cancelled]" || closed.thread.Status != "idle" || closed.thread.StopReason.String != "end_turn" {
		s.t.Fatalf("after the interrupt's commit the answer is %s and the thread %+v; want the answer cancelled and the thread idle with end_turn", closed.answer, closed.thread)
	}
	deliverAgain()
	if again := s.closedDenial(api, call, answer); fmt.Sprint(again) != fmt.Sprint(closed) {
		s.t.Fatal("the second delivery of the interrupt's job changed the closed denial")
	}
	return closed
}

func TestAClientsDenialIsBoundedWhereTheAPIAcceptsItAndWrittenWholeOnceByTheInterruptsCommit(t *testing.T) {
	for _, bound := range []bool{true, false} {
		held := map[bool]string{true: "a Runtime holds the Session", false: "no Runtime holds the Session"}[bound]
		setUp := func(t *testing.T) (*rowsSession, *publicAPI, string) {
			s := newRowsSession(t)
			_, call := s.waitForApproval(s.mainID, "read the file")
			if !bound {
				s.unbind()
			}
			return s, s.publicAPI(), call
		}

		t.Run("exactly at the bound, "+held, func(t *testing.T) {
			s, api, call := setUp(t)
			text := denialOfStoredSize(t, storedDenialBound)
			if code, answer := api.answer(call, "deny", text); code != http.StatusOK {
				t.Fatalf("the denial at the bound = %d %.256s; want it accepted", code, answer)
			}
			answer := s.answerRow(call)
			s.requireDenialClosed(api, call, answer, text, s.interruptAndCommit(bound))
		})

		t.Run("one byte over the bound, then a short denial, "+held, func(t *testing.T) {
			s, api, call := setUp(t)
			before := s.rowCounts()
			code, answer := api.answer(call, "deny", denialOfStoredSize(t, storedDenialBound+1))
			var refusal struct {
				Error struct {
					Type    string `json:"type"`
					Message string `json:"message"`
				} `json:"error"`
			}
			if err := json.Unmarshal([]byte(answer), &refusal); err != nil || code != http.StatusBadRequest ||
				refusal.Error.Type != "invalid_request_error" || refusal.Error.Message != "deny_message is too long; shorten the denial reason" {
				t.Fatalf("the denial one byte over the bound = %d %.256s; want 400 invalid_request_error with the message to shorten it", code, answer)
			}
			if row := s.callRow(call); row.Status != "pending" || row.Decision.Valid || s.rowCounts() != before {
				t.Fatalf("after the refusal the call is %+v and the rows %+v; want the call pending with no decision and the rows %+v", row, s.rowCounts(), before)
			}
			if code, answer := api.answer(call, "deny", "not this file"); code != http.StatusOK {
				t.Fatalf("the short denial after the refusal = %d %.256s; want it accepted as the call's first answer", code, answer)
			}
			s.requireDenialClosed(api, call, s.answerRow(call), "not this file", s.interruptAndCommit(bound))
		})

		t.Run("a reason with a URL, "+held, func(t *testing.T) {
			s, api, call := setUp(t)
			const reason = "do not fetch https://example.com/page"
			if code, answer := api.answer(call, "deny", reason); code != http.StatusOK {
				t.Fatalf("the denial with a URL = %d %.256s; want it accepted", code, answer)
			}
			s.requireDenialClosed(api, call, s.answerRow(call), reason, s.interruptAndCommit(bound))
		})

		t.Run("a denial accepted earlier over the bound, "+held, func(t *testing.T) {
			s, api, call := setUp(t)
			const marker = "earlier-denial-marker"
			if code, answer := api.answer(call, "deny", marker); code != http.StatusOK {
				t.Fatalf("the earlier denial = %d %.256s", code, answer)
			}
			text := denialOfStoredSize(t, storedDenialBound+1)
			for _, stored := range []string{
				`UPDATE session_tool_calls SET deny_message=$2 WHERE workspace_id='default' AND session_id=$1 AND deny_message=$3`,
				`UPDATE session_events SET payload_json=replace(payload_json, $3, $2) WHERE workspace_id='default' AND session_id=$1 AND type='user.tool_confirmation' AND payload_json LIKE '%' || $3 || '%'`,
				`UPDATE session_runtime_inbox SET content_json=replace(content_json, $3, $2) WHERE workspace_id='default' AND session_id=$1 AND content_json LIKE '%' || $3 || '%'`,
			} {
				s.exec(stored, s.sessionID, text, marker)
			}
			if left := s.count(`SELECT (SELECT count(*) FROM session_tool_calls WHERE session_id=$1 AND deny_message LIKE '%' || $2 || '%')
				+ (SELECT count(*) FROM session_events WHERE session_id=$1 AND payload_json LIKE '%' || $2 || '%')
				+ (SELECT count(*) FROM session_runtime_inbox WHERE session_id=$1 AND content_json LIKE '%' || $2 || '%')
				+ (SELECT count(*) FROM queue_jobs WHERE payload_json::jsonb->>'session_id'=$1 AND payload_json LIKE '%' || $2 || '%')`, marker); left != 0 {
				t.Fatalf("the earlier denial's short text is still stored in %d rows", left)
			}
			answer := s.answerRow(call)
			if row := s.callRow(call); row.Status != "resolving" || row.Decision.String != "deny" || s.inputRows(answer) != "[queued run=false job=pending]" {
				t.Fatalf("the earlier denial starts as %+v with the answer %s; want the rows of an accepted denial", row, s.inputRows(answer))
			}
			s.requireDenialClosed(api, call, answer, text, s.interruptAndCommit(bound))
			listed := api.list()
			var confirmations []string
			for _, event := range listed {
				if event.Type == "user.tool_confirmation" && event.ToolUseID == call && event.DenyMessage != nil {
					confirmations = append(confirmations, *event.DenyMessage)
				}
			}
			if len(confirmations) != 1 || confirmations[0] != text {
				t.Fatalf("the event list holds %d confirmations of the call; want one with the earlier denial's text whole", len(confirmations))
			}
		})
	}

	t.Run("a Runtime's tool error of the type tool_denied is checked as any other", func(t *testing.T) {
		s := newRowsSession(t)
		s.openRun(s.mainID, "fetch the page")
		request := id.New("mreq_")
		s.start(s.mainID, request, s.through(s.mainID))
		call := s.call(s.mainID, request, id.New("call_"), "Bash", `{"command":"curl"}`, "allow")
		settlement := sessionfixture.BridgeErrorToolSettlementForTest(call, "do not fetch https://example.com/page")
		settlement.GetError().ErrorJson = `{"type":"tool_denied","message":"do not fetch https://example.com/page"}`
		_, err := s.bridge.SettleToolResult(s.ctx, sessionfixture.BridgeToolSettlementRequestForTest(s.scope(s.mainID), settlement))
		if status.Code(err) != codes.InvalidArgument {
			t.Fatalf("Bridge's answer to the Runtime's tool_denied error = %v; want InvalidArgument", err)
		}
		if row := s.callRow(call); row.Result != "" {
			t.Fatalf("the call after the refused settlement has the result %q; want none", row.Result)
		}
	})
}

func TestTwentyTwoDenialsOfAngleBracketsReachTheRuntimeWholeInTheInterruptsCommitAndItsReplayThroughGRPC(t *testing.T) {
	s := newRowsSession(t)
	run, _ := s.openRun(s.mainID, "read the files")
	request := id.New("mreq_")
	s.start(s.mainID, request, s.through(s.mainID))
	calls := make([]string, 22)
	for index := range calls {
		calls[index] = s.call(s.mainID, request, id.New("call_"), "Read", fmt.Sprintf(`{"file_path":"file%d"}`, index), "ask")
	}
	if s.end(s.mainID, &bridgev1.WriteRequestEndRequest{ModelRequestId: request, FinishReason: "tool_calls"}).GetCommitted() == nil ||
		s.idle(s.mainID, run, "requires_action", calls...).GetCommitted() == nil {
		t.Fatal("the run does not wait for the 22 approvals")
	}
	api := s.publicAPI()
	text := strings.Repeat("<", 520_000)
	want := make([]string, 0, len(calls))
	for _, call := range calls {
		if code, answer := api.answer(call, "deny", text); code != http.StatusOK {
			t.Fatalf("the denial of %s = %d %.256s; want it accepted", call, code, answer)
		}
		want = append(want, call+" tool_denied whole")
	}
	slices.Sort(want)
	endpoint := serveContentBridge(t, s.store, map[string]string{"denials-runtime-token": s.scope(s.mainID).GetBinding().GetTargetPodUid()}, nil)
	ctx := metadata.AppendToOutgoingContext(s.ctx, "authorization", "Bearer denials-runtime-token")
	interrupt := s.interrupt(s.mainID)
	leased := s.leaseInput(interrupt)
	if plan, err := s.runner.PrepareRuntimeCommand(s.ctx, s.runtimeJob(leased)); err != nil || plan.Interrupt == nil {
		t.Fatalf("the interrupt's preparation = %+v, %v", plan, err)
	}
	for _, attempt := range []string{"commit", "replay"} {
		reply, err := endpoint.Client.CommitInputs(ctx, commitInterruptRequest(s, interrupt, interruptLease(leased)))
		if err != nil {
			t.Fatalf("the interrupt's %s through gRPC: %v", attempt, err)
		}
		var got []string
		for _, result := range reply.GetCommitted().GetInterrupt().GetInterruptToolResults() {
			var stored struct {
				Type    string `json:"type"`
				Message string `json:"message"`
			}
			if err := json.Unmarshal([]byte(result.GetError().GetErrorJson()), &stored); err != nil {
				t.Fatalf("the %s's result of %s: %v", attempt, result.GetToolUseEventId(), err)
			}
			got = append(got, fmt.Sprintf("%s %s %s", result.GetToolUseEventId(), stored.Type, map[bool]string{true: "whole", false: "changed"}[stored.Message == text]))
		}
		slices.Sort(got)
		if !slices.Equal(got, want) {
			t.Fatalf("the interrupt's %s gives the results %v; want %v", attempt, got, want)
		}
	}
}
