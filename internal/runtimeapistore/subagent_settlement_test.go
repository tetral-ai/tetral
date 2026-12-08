package runtimeapistore

import (
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
)

func (h *heldThread) losesItsRuntime() {
	h.t.Helper()
	h.losesTheProcess(benchProcess)
}

func (h *heldThread) losesTheProcess(process string) {
	h.t.Helper()
	if err := h.client.WithTx(h.ctx, "test.runtime_lost", nil, func(tx *dbconnect.Tx) error {
		var now time.Time
		if err := tx.QueryRow(h.ctx, `SELECT clock_timestamp()`).Scan(&now); err != nil {
			return err
		}
		retired, err := runtimecontrol.RetireProcessTx(h.ctx, tx, runtimecontrol.ProcessIdentity{RuntimeID: benchRuntime, ID: process}, runtimecontrol.AuthorityFrom(h.ctx), now)
		if err == nil && retired.Sessions == 0 {
			return fmt.Errorf("the retired process held no Session")
		}
		return err
	}); err != nil {
		h.t.Fatalf("the loss of the Runtime: %v", err)
	}
}

type subAgentCalls struct {
	spawn, send, wait, list                    string
	interrupted, closed, resumed               string
	interruptRefused, closeRefused, resumeLost string
	invalid                                    string
	toInterrupt, toClose, toResume             *heldThread
}

func (h *heldThread) callsEverySubAgentTool() subAgentCalls {
	h.t.Helper()
	children := h.parentOf("interrupted", "closed", "resumed")
	calls := subAgentCalls{toInterrupt: children[0], toClose: children[1], toResume: children[2]}
	h.closed(calls.toResume)
	tools := []struct {
		use         *string
		tool, route string
	}{
		{&calls.spawn, "spawn_agent", "child_create"}, {&calls.send, "send_message", "child_message"},
		{&calls.wait, "wait_agent", "child_wait"}, {&calls.list, "list_agents", "child_list"},
		{&calls.interrupted, "interrupt_agent", "child_interrupt"}, {&calls.closed, "close_agent", "child_close"}, {&calls.resumed, "resume_agent", "child_resume"},
		{&calls.interruptRefused, "interrupt_agent", "child_interrupt"}, {&calls.closeRefused, "close_agent", "child_close"}, {&calls.resumeLost, "resume_agent", "child_resume"},
		{&calls.invalid, "resume_agent", "child_resume"},
	}
	declarations := make([]declared, len(tools))
	for i, tool := range tools {
		declarations[i] = declared{Model: fmt.Sprintf("toolu_%d_%s", i, tool.tool), Tool: tool.tool, Input: `{"task_name":"worker"}`, Permission: "allow", Route: tool.route}
	}
	for i, use := range h.askedWith(declarations...) {
		*tools[i].use = use
	}
	if admitted, err := h.commands(calls.interrupted, calls.toInterrupt, interruptOf); err != nil || admitted.GetCommitted() == nil {
		h.t.Fatalf("the admission of the interrupt: %v, %v", admitted, err)
	}
	if admitted, err := h.commands(calls.closed, calls.toClose, closeOf); err != nil || admitted.GetCommitted() == nil {
		h.t.Fatalf("the admission of the close: %v, %v", admitted, err)
	}
	if answer := resumeAnswer(h.resumes(calls.resumed, calls.toResume)); answer != "committed RESUMED" {
		h.t.Fatalf("the resume answered %q", answer)
	}
	if _, err := h.admin.ExecContext(h.ctx, `INSERT INTO session_runtime_inbox (workspace_id, session_id, session_thread_id, runtime_input_id, input_kind, event_ids_json,
		control_operation_id, control_action, control_disposition, control_source_tool_use_event_id, status, created_at, updated_at, committed_at)
		VALUES ('default', $1, $2, 'rin_of_no_child', 'resume_control', '[]', 'ctrl_of_no_child', 'resume', 'resumed', $3, 'committed', now(), now(), now())`,
		h.session, h.thread, calls.invalid); err != nil {
		h.t.Fatalf("the control row that names no child: %v", err)
	}
	return calls
}

func TestASubAgentCallThatAStopFindsWithoutAResultGetsTheResultThatItsEffectGives(t *testing.T) {
	t.Parallel()
	const unknown = "error text:The call's outcome is unknown: the call may have run; check effects before retrying."
	stops := []struct {
		name     string
		stop     func(h *heldThread, calls subAgentCalls)
		accepted string
		reads    []string
	}{
		{"an interrupt of the caller", func(h *heldThread, _ subAgentCalls) { h.interrupt() }, " was accepted before the turn stopped.", []string{noEffect}},
		{"a termination of the caller", func(h *heldThread, _ subAgentCalls) { h.terminate() }, " was accepted before the turn stopped.", []string{noEffect}},
		{"the loss of the caller's Runtime", func(h *heldThread, _ subAgentCalls) { h.losesItsRuntime() }, " was accepted.", nil},
		{"the loaded caller that asks for each settlement", func(h *heldThread, calls subAgentCalls) {
			for _, use := range []string{calls.spawn, calls.send, calls.wait, calls.list, calls.interrupted, calls.closed, calls.resumed, calls.interruptRefused, calls.closeRefused, calls.resumeLost, calls.invalid} {
				h.settledAsItsEffectSays(use)
			}
		}, " was accepted.", []string{noEffect}},
	}
	for s, stop := range stops {
		t.Run(stop.name, func(t *testing.T) {
			bench := newEngineBench(t)
			h := bench.threadOf(fmt.Sprintf("settles_%d", s))
			calls := h.callsEverySubAgentTool()
			stop.stop(h, calls)
			ordinary := func(tool string, child *heldThread, task string) []string {
				return []string{"ok text:task_name: " + task + "\nsession_thread_id: " + child.thread + "\n" + tool + stop.accepted + " Use list_agents to read the sub-agent's current status."}
			}
			want := map[string][]string{
				"spawn_agent without its child": {noEffect}, "send_message without its mail": {noEffect},
				"wait_agent": stop.reads, "list_agents": stop.reads,
				"interrupt_agent that was accepted": ordinary("interrupt_agent", calls.toInterrupt, "interrupted"),
				"close_agent that was accepted":     ordinary("close_agent", calls.toClose, "closed"),
				"resume_agent that was accepted":    ordinary("resume_agent", calls.toResume, "resumed"),
				"interrupt_agent that was not":      {noEffect}, "close_agent that was not": {noEffect}, "resume_agent that was not": {noEffect},
				"resume_agent whose rows name no child": {unknown},
			}
			read := func() map[string][]string {
				return map[string][]string{
					"spawn_agent without its child": h.rowsOf(calls.spawn).Results, "send_message without its mail": h.rowsOf(calls.send).Results,
					"wait_agent": h.rowsOf(calls.wait).Results, "list_agents": h.rowsOf(calls.list).Results,
					"interrupt_agent that was accepted": h.rowsOf(calls.interrupted).Results,
					"close_agent that was accepted":     h.rowsOf(calls.closed).Results,
					"resume_agent that was accepted":    h.rowsOf(calls.resumed).Results,
					"interrupt_agent that was not":      h.rowsOf(calls.interruptRefused).Results, "close_agent that was not": h.rowsOf(calls.closeRefused).Results,
					"resume_agent that was not":             h.rowsOf(calls.resumeLost).Results,
					"resume_agent whose rows name no child": h.rowsOf(calls.invalid).Results,
				}
			}
			got := read()
			if !reflect.DeepEqual(got, want) {
				for name := range want {
					if !reflect.DeepEqual(got[name], want[name]) {
						t.Errorf("%s has the results %q; want %q", name, got[name], want[name])
					}
				}
				t.FailNow()
			}
			if routes := []string{h.rowsOf(calls.closed).Call, h.rowsOf(calls.closeRefused).Call}; !reflect.DeepEqual(routes, []string{"resolved allow", "cancelled allow"}) {
				t.Fatalf("the accepted and the refused close have the routes %q; want the first resolved and the second cancelled", routes)
			}
		})
	}
}

func TestAnAcceptedCommandIsRefusedNothingAfterItsCallWasClosedOutAndAnAcceptedCloseStillClosesItsChild(t *testing.T) {
	t.Parallel()
	bench := newEngineBench(t)
	h := bench.threadOf("closed_out_first")
	children := h.parentOf("first", "second", "third")
	late := h.calls("close_agent", "child_close", "toolu_late_close")
	_, operation := h.closes(children[0])
	h.interrupt()
	before := h.everything()
	if admitted, err := h.commands(late, children[1], closeOf); err == nil || h.everything() != before {
		t.Fatalf("a close whose call the interrupt closed out answered %v, %v and left\n%s\nwant it refused and the rows as the interrupt left them\n%s", admitted, err, h.everything(), before)
	}
	if row := children[0].row(); row.Status != "running" || h.open() != 3 {
		t.Fatalf("before its interrupt is committed the child of the accepted close is %+v and %d children are open; want it running and three open", row, h.open())
	}
	children[0].holdsItsInterrupt()
	if committed, err := children[0].commitsTheHeldInterrupt(); err != nil || !committed.GetInterrupt().GetThreadClosed() {
		t.Fatalf("the commit of the close's interrupt after its caller stopped: %v, %v", committed, err)
	}
	if row := children[0].row(); row.Status != "closed_for_runtime" || h.open() != 2 {
		t.Fatalf("the commit left the child %+v and %d children open; want it closed and two open", row, h.open())
	}
	var unfinished int
	if err := h.admin.QueryRowContext(h.ctx, `SELECT count(*) FROM session_runtime_inbox WHERE session_id = $1 AND control_operation_id = $2 AND status NOT IN ('committed', 'cancelled')`, h.session, operation).Scan(&unfinished); err != nil || unfinished != 0 {
		t.Fatalf("the close has %d control rows that are not done (%v); want none", unfinished, err)
	}
	h.startRun(h.say("go on"))
	if created, err := h.creates(h.calls("spawn_agent", "child_create", "toolu_spawn_fourth"), inlineAgent("fourth")); err != nil || created.GetCommitted() == nil {
		t.Fatalf("a creation in the place of the closed child: %v, %v", created, err)
	}
}

func TestAnInterruptOfTheMainThreadLeavesEveryRowOfAChildAsItWas(t *testing.T) {
	t.Parallel()
	bench := newEngineBench(t)
	h := bench.threadOf("main_interrupt")
	child := h.parentOf("worker")[0]
	use := child.askedWith(commandOn(child.laptop.ComputerID, "toolu_child_asks", "make", "ask"))[0]
	child.openRequest()
	picture := func() string {
		t.Helper()
		var rows string
		if err := h.admin.QueryRowContext(h.ctx, `SELECT concat_ws(E'\n',
			(SELECT to_jsonb(thread)::text FROM session_threads thread WHERE session_id = $1 AND id = $2),
			(SELECT string_agg(to_jsonb(request)::text, ' ' ORDER BY model_request_id) FROM session_model_requests request WHERE session_id = $1 AND session_thread_id = $2),
			(SELECT string_agg(to_jsonb(call)::text, ' ' ORDER BY tool_use_event_id) FROM session_tool_calls call WHERE session_id = $1 AND session_thread_id = $2),
			(SELECT string_agg(to_jsonb(inbox)::text, ' ' ORDER BY accept_order) FROM session_runtime_inbox inbox WHERE session_id = $1 AND session_thread_id = $2))`,
			h.session, child.thread).Scan(&rows); err != nil {
			t.Fatal(err)
		}
		return rows
	}
	before := picture()
	h.interrupt()
	if h.row().Run || len(child.rowsOf(use).Results) != 0 || picture() != before {
		t.Fatalf("the interrupt of the main thread left the main thread %+v and the child's rows\n%s\nwant the main thread's run ended and the child's rows as they were\n%s", h.row(), picture(), before)
	}
}
