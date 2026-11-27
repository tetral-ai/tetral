package integration

import (
	"errors"
	"fmt"
	"testing"

	"github.com/tetral-ai/tetral/internal/id"
	"github.com/tetral-ai/tetral/internal/sessionevent"
	"github.com/tetral-ai/tetral/internal/workspace"
	jobrunner "github.com/tetral-ai/tetral/services/job-runner"
)

func TestAnInterruptAfterAnAcceptedAnswerLeavesTheCallOneResult(t *testing.T) {
	type outcome struct {
		call     callRowView
		answer   string
		thread   threadRowView
		idles    string
		messages int
	}
	for _, decision := range []string{"allow", "deny"} {
		var results []outcome
		for _, bound := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s with a Runtime=%t", decision, bound), func(t *testing.T) {
				s := newRowsSession(t)
				mainRun, _ := s.openRun(s.mainID, "read the file")
				sibling := s.child()
				call := s.waitInRun(s.mainID, mainRun)
				siblingRun, _ := s.openRun(sibling, "")
				siblingCall := s.waitInRun(sibling, siblingRun)
				if !bound {
					s.unbind()
				}
				answer := s.accept(sessionevent.IncomingEvent{Type: sessionevent.EventTypeUserToolConfirmation, ToolUseID: call, Result: decision})[0]
				if row := s.callRow(call); row.Status != "resolving" || row.Decision.String != decision {
					t.Fatalf("the answered call = %+v; want resolving with %s", row, decision)
				}
				interrupt := s.interrupt(s.mainID)

				leased := s.leaseInput(interrupt)
				job := s.runtimeJob(leased)
				deliver := func() {
					t.Helper()
					replayed, found, err := s.runner.ReplayRuntimeDeliveryFinalization(s.ctx, job)
					if err != nil {
						t.Fatalf("Job Runner's replay of the interrupt's job: %v", err)
					}
					if found {
						if want := map[bool]jobrunner.RuntimeDeliveryStatus{true: jobrunner.RuntimeDeliveryDuplicate, false: jobrunner.RuntimeDeliveryAuthorityLost}[bound]; replayed.Status != want {
							t.Fatalf("the replay of the delivered interrupt = %+v; want %s", replayed, want)
						}
						return
					}
					plan, err := s.runner.PrepareRuntimeCommand(s.ctx, job)
					if err != nil {
						t.Fatalf("Job Runner's delivery of the interrupt: %v", err)
					}
					if plan.ToolConfirmation != nil {
						t.Fatalf("the delivery issued %v for the call", plan.ToolConfirmation)
					}
					if bound && plan.Interrupt != nil {
						if committed, err := s.bridge.CommitInputs(s.ctx, commitInterruptRequest(s, interrupt, interruptLease(leased))); err != nil || committed.GetCommitted() == nil {
							t.Fatalf("the interrupt's commit = %v, %v", committed, err)
						}
					}
				}
				read := func() outcome {
					return outcome{
						call: s.callRow(call), answer: s.inputRows(answer) + fmt.Sprintf(" processed=%d", s.count(`SELECT count(*) FROM session_events e
							JOIN session_runtime_inbox inbox ON inbox.workspace_id=e.workspace_id AND inbox.session_id=e.session_id AND inbox.runtime_input_id=$2
							WHERE e.workspace_id='default' AND e.session_id=$1 AND inbox.event_ids_json::jsonb ? e.event_id AND e.processed_at IS NOT NULL`, answer)),
						thread: s.threadRow(s.mainID), idles: fmt.Sprint(s.sessionIdles()),
						messages: s.count(`SELECT count(*) FROM session_messages WHERE workspace_id='default' AND session_id=$1`),
					}
				}

				deliver()
				got := read()
				wantResult := "error=true Tool execution was cancelled; the call took no effect."
				if decision == "deny" {
					wantResult = "error=true The user denied this tool call."
				}
				if got.call.Result != wantResult || s.count(`SELECT count(*) FROM session_events WHERE workspace_id='default' AND session_id=$1 AND type='agent.tool_result' AND tool_use_event_id=$2`, call) != 1 {
					t.Fatalf("the call after the interrupt = %+v; want one result %q", got.call, wantResult)
				}
				if got.answer != "[cancelled run=false job=cancelled] processed=1" {
					t.Fatalf("the answer after the interrupt = %s; want its row and job cancelled and its event processed", got.answer)
				}
				if dispatches := s.count(`SELECT count(*) FROM session_tool_dispatches WHERE workspace_id='default' AND session_id=$1 AND tool_use_event_id=$2`, call); dispatches != 0 {
					t.Fatalf("the call has %d dispatches; want none", dispatches)
				}
				if got.thread.Status != "idle" || got.thread.StopReason.String != "end_turn" || got.thread.RunID.Valid {
					t.Fatalf("the thread after the interrupt = %+v; want idle with end_turn", got.thread)
				}
				idles := s.sessionIdles()
				if len(idles) == 0 || idles[len(idles)-1] != "requires_action "+siblingCall {
					t.Fatalf("the Session's idles = %v; want the last to name %s alone", idles, siblingCall)
				}
				_, err := s.api.AppendClientEvents(s.ctx, workspace.DefaultID, s.sessionID, id.New("idem_"), sessionevent.AppendRequest{Events: []sessionevent.IncomingEvent{
					{Type: sessionevent.EventTypeUserToolConfirmation, ToolUseID: call, Result: decision},
				}})
				var conflict *sessionevent.ConflictError
				if !errors.As(err, &conflict) {
					t.Fatalf("the later answer: %v; want a conflict", err)
				}

				deliver()
				if again := read(); again != got {
					t.Fatalf("the second delivery changed the rows from %+v to %+v", got, again)
				}
				results = append(results, got)
			})
		}
		if len(results) == 2 && (results[0].call != results[1].call || results[0].answer != results[1].answer || results[0].messages != results[1].messages) {
			t.Fatalf("%s: the Runtime's outcome %+v differs from Job Runner's %+v", decision, results[0], results[1])
		}
	}
}
