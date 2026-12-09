package runtimeapistore

import (
	"fmt"
	"reflect"
	"regexp"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/deliverystore"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/sessionevent"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/sessionfixture"
	"github.com/tetral-ai/tetral/internal/workspace"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

type placedCall struct {
	use     string
	task    string
	machine bool
	late    func() bool
}

func (h *heldThread) lateReport(body map[string]any, answered sentInstruction, toolUse string) func() bool {
	return func() bool {
		h.t.Helper()
		_, taken := h.sends(body, answered, toolUse)
		return taken
	}
}

func (h *heldThread) commandAt(computer sessionfixture.PersistentComputer, permission string) (string, string, sentInstruction) {
	h.t.Helper()
	h.startRun(h.say("build it"))
	use := h.askedWith(commandOn(computer.ComputerID, "toolu_1", "make", permission))[0]
	task := h.admit(use, computer.ComputerID, "make")
	sent := h.instructions(use)
	if len(sent) != 1 {
		h.t.Fatalf("the admitted command has the instructions %+v; want one", sent)
	}
	return use, task, sent[0]
}

func (h *heldThread) endConnection(connection string) {
	h.t.Helper()
	if err := h.client.WithWorkspaceTx(h.ctx, "default", "test.connection_end", func(tx *dbconnect.Tx) error {
		var now time.Time
		if err := tx.QueryRow(h.ctx, `SELECT clock_timestamp()`).Scan(&now); err != nil {
			return err
		}
		return runtimecontrol.EndConnectionCallsTx(h.ctx, tx, workspace.DefaultID, connection, now)
	}); err != nil {
		h.t.Fatalf("the end of the connection %s: %v", connection, err)
	}
}

func (h *heldThread) settled(toolUse string) *agentcontrollerv1.MachineCallResultSettled {
	h.t.Helper()
	settled, err := h.store.SettleMachineCallResult(h.caller, &agentcontrollerv1.SettleMachineCallResultRequest{Scope: h.scope, ToolUseEventId: toolUse})
	if err != nil || settled.GetSettled() == nil {
		h.t.Fatalf("the result of %s: %v, %v", toolUse, settled, err)
	}
	return settled.GetSettled()
}

func (h *heldThread) writeTo(task string) (string, sentInstruction) {
	h.t.Helper()
	write := h.askedWith(declared{Model: "toolu_2", Tool: "write_stdin", Input: `{"chars":"y\n","session_id":1000}`, Permission: "allow", Route: "machine_control"})[0]
	admitted, err := h.store.AdmitToolControl(h.caller, &agentcontrollerv1.AdmitToolControlRequest{Scope: h.scope, ToolUseEventId: write, TaskId: task, Chars: "y\n"})
	if err != nil || admitted.GetAdmitted() == nil {
		h.t.Fatalf("the admission of the write: %v, %v", admitted, err)
	}
	sent := h.instructions(write)
	if len(sent) != 1 || sent[0].Type != "tool.stdin" {
		h.t.Fatalf("the admitted write has the instructions %+v; want one tool.stdin", sent)
	}
	return write, sent[0]
}

func (h *heldThread) commandThatKeepsRunning() string {
	h.t.Helper()
	use, task, sent := h.commandAt(h.laptop, "allow")
	h.reports(commandReport("running", task, 1, nil, "started\n"), sent, use)
	if session := h.settled(use).GetModelSessionId(); session != 1000 {
		h.t.Fatalf("the command that keeps running is the model's session %d; want 1000", session)
	}
	return task
}

func replyOfTheWrite(task string) map[string]any {
	return map[string]any{"kind": "control", "result": map[string]any{
		"schema_version": 1, "tool": "stdin", "status": "success", "truncated": false, "error": nil,
		"result": map[string]any{"task_id": task, "exit_code": 0, "signal": nil, "timed_out": false, "stdout": outputOf("done\n"), "stderr": outputOf(""), "duration_ms": 12},
	}}
}

type callState struct {
	name    string
	place   func(h *heldThread) placedCall
	result  func(unknown string) string
	cancels int
	call    string
	job     string
	unread  bool
}

const (
	noEffect   = "error text:Tool execution was cancelled; the call took no effect."
	mayHaveRun = ": the call may have run; check effects before retrying."
)

func always(text string) func(string) string { return func(string) string { return text } }

func unknownOutcome(unknown string) string { return "error text:" + unknown + mayHaveRun }

var callStates = []callState{
	{name: "waits for the developer's answer", result: always(noEffect), call: "cancelled", place: func(h *heldThread) placedCall {
		h.startRun(h.say("build it"))
		return placedCall{use: h.askedWith(commandOn(h.laptop.ComputerID, "toolu_1", "make", "ask"))[0]}
	}},
	{name: "was denied when it was declared", result: always("error text:The tool exec_command is disabled."), call: "resolved deny", place: func(h *heldThread) placedCall {
		h.startRun(h.say("build it"))
		call := commandOn(h.laptop.ComputerID, "toolu_1", "make", "deny")
		call.Refusal = "The tool exec_command is disabled."
		return placedCall{use: h.askedWith(call)[0]}
	}},
	{name: "may run and was not admitted", result: always(noEffect), call: "cancelled allow", place: func(h *heldThread) placedCall {
		h.startRun(h.say("build it"))
		return placedCall{use: h.askedWith(commandOn(h.laptop.ComputerID, "toolu_1", "make", "allow"))[0]}
	}},
	{name: "was admitted and waits for its computer's preparation", call: "cancelled allow",
		result: always("error text:The tool call was not executed: Tool execution was cancelled before it started."), place: func(h *heldThread) placedCall {
			desktop := sessionfixture.SeedPersistentComputer(h.t, h.admin, "default", h.session, "desktop", "preparing")
			use, task, sent := h.commandAt(desktop, "allow")
			if sent.State != "waiting_preparation" {
				h.t.Fatalf("the instruction of a computer that is not prepared is %+v; want it to wait for the preparation", sent)
			}
			return placedCall{use: use, task: task, machine: true}
		}},
	{name: "had its instruction sent", result: unknownOutcome, cancels: 1, call: "cancelled allow", place: func(h *heldThread) placedCall {
		use, task, sent := h.commandAt(h.laptop, "allow")
		return placedCall{use: use, task: task, machine: true, late: h.lateReport(commandReport("terminal", task, 1, 0, "late\n"), sent, use)}
	}},
	{name: "is a write whose instruction was sent", result: unknownOutcome, call: "cancelled allow", place: func(h *heldThread) placedCall {
		task := h.commandThatKeepsRunning()
		write, sent := h.writeTo(task)
		return placedCall{use: write, task: task, machine: true, late: h.lateReport(replyOfTheWrite(task), sent, write)}
	}},
	{name: "reported that its command runs", result: unknownOutcome, cancels: 1, call: "cancelled allow", job: "cancelled", place: func(h *heldThread) placedCall {
		use, task, sent := h.commandAt(h.laptop, "allow")
		h.reports(commandReport("running", task, 1, nil, "started\n"), sent, use)
		return placedCall{use: use, task: task, machine: true, late: h.lateReport(commandReport("terminal", task, 2, 0, "late\n"), sent, use)}
	}},
	{name: "reported that its command runs and then that it ended", call: "resolved allow", job: "completed cancelled",
		result: always("ok text:Wall time: N seconds\nProcess exited with code 0\nStdout:\nstarted\nended\n"), place: func(h *heldThread) placedCall {
			use, task, sent := h.commandAt(h.laptop, "allow")
			h.reports(commandReport("running", task, 1, nil, "started\n"), sent, use)
			h.reports(commandReport("terminal", task, 2, 0, "started\nended\n"), sent, use)
			return placedCall{use: use, task: task, machine: true, late: h.lateReport(commandReport("terminal", task, 3, 1, "late\n"), sent, use)}
		}},
	{name: "reported its end", call: "resolved allow",
		result: always("ok text:Wall time: N seconds\nProcess exited with code 0\nStdout:\nbuilt\n"), place: func(h *heldThread) placedCall {
			use, task, sent := h.commandAt(h.laptop, "allow")
			h.reports(commandReport("terminal", task, 1, 0, "built\n"), sent, use)
			return placedCall{use: use, task: task, machine: true, late: h.lateReport(commandReport("terminal", task, 2, 1, "late\n"), sent, use)}
		}},
	{name: "is a write whose reply is stored", call: "resolved allow",
		result: always("ok text:Wall time: N seconds\nProcess exited with code 0\nStdout:\ndone\n"), place: func(h *heldThread) placedCall {
			task := h.commandThatKeepsRunning()
			write, sent := h.writeTo(task)
			h.reports(replyOfTheWrite(task), sent, write)
			return placedCall{use: write, task: task, machine: true, late: h.lateReport(replyOfTheWrite(task), sent, write)}
		}},
	{name: "was rejected by its machine", call: "resolved allow",
		result: always("error text:The tool call was not executed: invalid input"), place: func(h *heldThread) placedCall {
			use, task, sent := h.commandAt(h.laptop, "allow")
			h.reports(map[string]any{"kind": "execution", "phase": "rejected", "error": map[string]any{"code": "invalid_input", "message": "invalid input"}}, sent, use)
			return placedCall{use: use, task: task, machine: true, late: h.lateReport(commandReport("terminal", task, 1, 0, "late\n"), sent, use)}
		}},
	{name: "was not executed because its computer is offline", call: "resolved allow",
		result: always("error text:The tool call was not executed: computer offline"), place: func(h *heldThread) placedCall {
			if _, err := h.admin.ExecContext(h.ctx, `UPDATE instance_connections SET ended_at = clock_timestamp(), end_cause = 'disconnected' WHERE id = $1`, h.laptop.ConnectionID); err != nil {
				h.t.Fatal(err)
			}
			h.startRun(h.say("build it"))
			use := h.askedWith(commandOn(h.laptop.ComputerID, "toolu_1", "make", "allow"))[0]
			task := h.admit(use, h.laptop.ComputerID, "make")
			if sent := h.instructions(use); len(sent) != 0 {
				h.t.Fatalf("a command for a computer that is offline has the instructions %+v; want none", sent)
			}
			return placedCall{use: use, task: task, machine: true}
		}},
	{name: "lost its machine's connection after its instruction was sent", call: "resolved allow", unread: true,
		result: always("error text:computer offline, result unknown" + mayHaveRun), place: func(h *heldThread) placedCall {
			use, task, sent := h.commandAt(h.laptop, "allow")
			h.endConnection(sent.Connection)
			return placedCall{use: use, task: task, machine: true, late: h.lateReport(commandReport("terminal", task, 1, 0, "late\n"), sent, use)}
		}},
}

var wallTime = regexp.MustCompile(`Wall time: [0-9.]+ seconds`)

func (h *heldThread) closedCall(placed placedCall) (callRows, int) {
	h.t.Helper()
	rows := h.rowsOf(placed.use)
	for i, result := range rows.Results {
		rows.Results[i] = wallTime.ReplaceAllString(result, "Wall time: N seconds")
	}
	cancels := 0
	if placed.task != "" {
		if err := h.admin.QueryRowContext(h.ctx, `SELECT count(*) FROM session_tool_dispatches WHERE session_id = $1 AND task_id = $2 AND type = 'tool.cancel'`, h.session, placed.task).Scan(&cancels); err != nil {
			h.t.Fatal(err)
		}
	}
	return rows, cancels
}

func (h *heldThread) interrupt() {
	h.t.Helper()
	if err := h.post(sessionevent.IncomingEvent{Type: "user.interrupt"}); err != nil {
		h.t.Fatalf("the interrupt: %v", err)
	}
	for _, owed := range h.owedHere() {
		if owed.InputKind == "interrupt_control" {
			result := h.carry(owed)
			if h.keeps && result.ErrorKind == "interrupt_closeout_pending" {
				return
			}
			if result.Status != deliverystore.RuntimeDeliveryAccepted && result.Status != deliverystore.RuntimeDeliveryDuplicate && result.Status != deliverystore.RuntimeDeliveryAuthorityLost {
				h.t.Fatalf("the delivery of the interrupt ended %+v", result)
			}
			return
		}
	}
	h.t.Fatalf("the Session is owed %+v; want the interrupt", h.owed())
}

func (h *heldThread) terminate() {
	h.t.Helper()
	terminated, err := h.store.CommitRuntimeTermination(h.caller, &agentcontrollerv1.CommitRuntimeTerminationRequest{Scope: h.scope, RuntimeWriteId: "termination:" + h.run,
		Failure: &agentcontrollerv1.RuntimeFailure{Type: "runtime", Code: "runtime_invalid_sequence", Message: "The turn cannot go on.", Reason: "runtime_contract_validation"}})
	if err != nil || terminated.GetCommitted() == nil {
		h.t.Fatalf("the termination: %v, %v", terminated, err)
	}
}

func TestACloseoutGivesACallTheResultOfItsStateByAnInterruptAndByATerminationAndNothingAfterItChangesTheCall(t *testing.T) {
	t.Parallel()
	const byInterrupt, byTurnEnd = "Tool execution outcome is unknown because the Thread was interrupted", "Tool execution outcome is unknown because the turn ended"
	orders := []struct {
		name    string
		unknown string
		events  func(h *heldThread)
	}{
		{"an interrupt", byInterrupt, func(h *heldThread) { h.interrupt() }},
		{"a termination", byTurnEnd, func(h *heldThread) { h.terminate() }},
		{"an interrupt and then a termination", byInterrupt, func(h *heldThread) { h.endsRun = h.terminate; h.interrupt() }},
		{"a termination and then the interrupt that was accepted before it", byTurnEnd, func(h *heldThread) {
			if err := h.post(sessionevent.IncomingEvent{Type: "user.interrupt"}); err != nil {
				h.t.Fatalf("the interrupt: %v", err)
			}
			h.terminate()
			h.deliver()
		}},
	}
	bench := newEngineBench(t)
	for s, state := range callStates {
		for o, order := range orders {
			t.Run(state.name+"/"+order.name, func(t *testing.T) {
				h := bench.threadOf(fmt.Sprintf("closeout_%d_%d", s, o))
				h.t = t
				placed := state.place(h)
				if before, _ := h.closedCall(placed); len(before.Results) != 0 || (placed.machine != (before.Machine != "")) {
					t.Fatalf("before the closeout the call's rows are %+v; want no result, and a machine call row: %v", before, placed.machine)
				}
				order.events(h)
				want := callRows{Call: state.call, Results: []string{state.result(order.unknown)}, Parts: 1, Task: state.job}
				if placed.machine {
					want.Machine, want.Consumed = "consumed", true
				}
				closed, cancels := h.closedCall(placed)
				ids := closed.ResultIDs
				closed.ResultIDs = nil
				if !reflect.DeepEqual(closed, want) || cancels != state.cancels {
					t.Fatalf("the closeout left the call as %+v with %d cancel instructions; want %+v with %d", closed, cancels, want, state.cancels)
				}
				if placed.late == nil {
					return
				}
				taken := placed.late()
				if taken == state.unread {
					t.Fatalf("the machine's late report reached the writer of reports: %v; want %v", taken, !state.unread)
				}
				after, cancelsAfter := h.closedCall(placed)
				if !reflect.DeepEqual(after.ResultIDs, ids) || after.Call != want.Call || after.Machine != want.Machine || after.Record || after.Parts != 1 || after.Task != want.Task || cancelsAfter != cancels {
					t.Fatalf("after the machine's late report (taken: %v) the call is %+v with %d cancel instructions; want it as the closeout left it: %q, %d", taken, after, cancelsAfter, ids, cancels)
				}
			})
		}
	}
}
