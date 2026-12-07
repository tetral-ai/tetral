package runtimeapistore

import (
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/tetral-ai/tetral/internal/deliverystore"
	"github.com/tetral-ai/tetral/internal/session"
	"github.com/tetral-ai/tetral/internal/sessionevent"
	"github.com/tetral-ai/tetral/internal/workspace"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

const (
	archivedNoEffect = "error text:Tool execution was cancelled because the session was archived; the call took no effect."
	deniedNoWords    = "error text:The user denied this tool call."
)

type approval struct {
	use    string
	result string
	call   string
}

func (h *heldThread) asksFor(commands ...string) []string {
	h.t.Helper()
	h.startRun(h.say("do it"))
	calls := make([]declared, len(commands))
	for i, command := range commands {
		calls[i] = commandOn(h.laptop.ComputerID, fmt.Sprintf("toolu_%d", i+1), command, "ask")
	}
	uses := h.askedWith(calls...)
	h.rest("requires_action", uses...)
	return uses
}

var approvalsAtRest = []struct {
	name  string
	owed  int
	place func(h *heldThread) []approval
}{
	{"an approval that has no answer", 0, func(h *heldThread) []approval {
		return []approval{{h.asksFor("make")[0], archivedNoEffect, "cancelled"}}
	}},
	{"an approval that was allowed and whose answer no Runtime has", 1, func(h *heldThread) []approval {
		use := h.asksFor("make")[0]
		h.answer(use, "allow", "")
		return []approval{{use, archivedNoEffect, "cancelled allow"}}
	}},
	{"an approval that was denied with words", 1, func(h *heldThread) []approval {
		use := h.asksFor("make")[0]
		h.answer(use, "deny", "Not on a Friday.")
		return []approval{{use, "error text:Not on a Friday.", "resolved deny"}}
	}},
	{"an approval that was denied without words", 1, func(h *heldThread) []approval {
		use := h.asksFor("make")[0]
		h.answer(use, "deny", "")
		return []approval{{use, deniedNoWords, "resolved deny"}}
	}},
	{"one approval with no answer, one allowed and one denied", 1, func(h *heldThread) []approval {
		uses := h.asksFor("make", "make test", "make lint")
		h.answer(uses[1], "allow", "")
		h.answer(uses[2], "deny", "Not the linter.")
		return []approval{{uses[0], archivedNoEffect, "cancelled"}, {uses[1], archivedNoEffect, "cancelled allow"}, {uses[2], "error text:Not the linter.", "resolved deny"}}
	}},
	{"an approval whose thread has an interrupt that a Runtime took and has not committed", 1, func(h *heldThread) []approval {
		use := h.asksFor("make")[0]
		if err := h.post(sessionevent.IncomingEvent{Type: "user.interrupt"}); err != nil {
			h.t.Fatal(err)
		}
		h.keeps = true
		owed := h.owed()
		if len(owed) != 1 || owed[0].InputKind != "interrupt_control" {
			h.t.Fatalf("after the interrupt the Session is owed %+v; want the interrupt", owed)
		}
		if result := h.carry(owed[0]); result.ErrorKind != "interrupt_closeout_pending" {
			h.t.Fatalf("the delivery of an interrupt that the Runtime took and did not commit ended %+v; want it to wait for the commit", result)
		}
		if inbox := h.inbox(); !reflect.DeepEqual(inbox, []string{"interrupt_control delivering", "messages committed"}) {
			h.t.Fatalf("the inputs are %q; want the interrupt with the Runtime and not committed", inbox)
		}
		return []approval{{use, archivedNoEffect, "cancelled"}}
	}},
	{"an approval beside a command in the background that ended and whose notice no Runtime has", 1, func(h *heldThread) []approval {
		task := h.commandThatKeepsRunning()
		command := h.askedWith(commandOn(h.laptop.ComputerID, "toolu_ask", "make test", "ask"))[0]
		h.rest("requires_action", command)
		var started string
		if err := h.admin.QueryRowContext(h.ctx, `SELECT source_tool_use_event_id FROM session_background_tasks WHERE session_id = $1 AND task_id = $2`, h.session, task).Scan(&started); err != nil {
			h.t.Fatal(err)
		}
		h.reports(commandReport("terminal", task, 2, 0, "started\nended\n"), h.instructions(started)[0], started)
		if inbox := h.inbox(); !reflect.DeepEqual(inbox, []string{"messages committed", "task_notification queued"}) {
			h.t.Fatalf("the inputs are %q; want the notice of the ended command queued", inbox)
		}
		return []approval{{command, archivedNoEffect, "cancelled"}}
	}},
}

func (h *heldThread) inbox() []string {
	h.t.Helper()
	rows, err := h.admin.QueryContext(h.ctx, `SELECT input_kind || ' ' || status FROM session_runtime_inbox WHERE session_id = $1 ORDER BY 1`, h.session)
	if err != nil {
		h.t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	var inbox []string
	for rows.Next() {
		var row string
		if err := rows.Scan(&row); err != nil {
			h.t.Fatal(err)
		}
		inbox = append(inbox, row)
	}
	return inbox
}

func (h *heldThread) picture() string {
	h.t.Helper()
	var picture string
	if err := h.admin.QueryRowContext(h.ctx, `SELECT concat_ws(E'\n',
		(SELECT lifecycle_state || ' ' || status FROM sessions WHERE id = $1),
		(SELECT 'thread ' || status || ' ' || COALESCE(stop_reason, '') || ' ' || array_to_string(stop_reason_event_ids, ',') || ' archived ' || (archived_at IS NOT NULL)::text FROM session_threads WHERE session_id = $1),
		(SELECT 'events ' || count(*) || ' last ' || max(sequence) FROM session_events WHERE session_id = $1),
		(SELECT 'calls ' || string_agg(tool_use_event_id || ':' || status || ':' || COALESCE(decision, '') || ':' || COALESCE(result_event_id, ''), ' ' ORDER BY tool_use_event_id) FROM session_tool_calls WHERE session_id = $1),
		(SELECT 'inputs ' || string_agg(runtime_input_id || ':' || status, ' ' ORDER BY runtime_input_id) FROM session_runtime_inbox WHERE session_id = $1),
		(SELECT 'instructions ' || count(*) FROM session_tool_dispatches WHERE session_id = $1),
		(SELECT 'parts ' || count(*) FROM session_message_parts part JOIN session_messages message ON message.message_id = part.message_id WHERE message.session_id = $1))`,
		h.session).Scan(&picture); err != nil {
		h.t.Fatal(err)
	}
	return picture
}

type archiver struct {
	name    string
	archive func(h *heldThread) error
}

var archivers = []archiver{
	{"the Session", func(h *heldThread) error {
		_, err := h.sessions.Archive(h.ctx, workspace.DefaultID, h.session)
		return err
	}},
	{"the thread", func(h *heldThread) error {
		_, err := h.sessions.ArchiveThread(h.ctx, workspace.DefaultID, h.session, h.thread)
		return err
	}},
}

func TestAnArchiveClosesEachApprovalAtRestWithOneResultAndSendsNoInstructionWhateverArrivesAfterIt(t *testing.T) {
	t.Parallel()
	bench := newEngineBench(t)
	for a, archiver := range archivers {
		for c, placed := range approvalsAtRest {
			t.Run(archiver.name+"/"+placed.name, func(t *testing.T) {
				h := bench.threadOf(fmt.Sprintf("archive_%d_%d", a, c))
				h.t = t
				approvals := placed.place(h)
				owedBefore := h.owed()
				if len(owedBefore) != placed.owed {
					t.Fatalf("before the archive the Session is owed %+v; want %d inputs", owedBefore, placed.owed)
				}
				var instructions int
				if err := h.admin.QueryRowContext(h.ctx, `SELECT count(*) FROM session_tool_dispatches WHERE session_id = $1`, h.session).Scan(&instructions); err != nil {
					t.Fatal(err)
				}
				for _, approval := range approvals {
					if rows := h.rowsOf(approval.use); len(rows.Results) != 0 || !strings.HasPrefix(rows.Call, "pending") && !strings.HasPrefix(rows.Call, "resolving") {
						t.Fatalf("before the archive the approval %s is %+v; want it open with no result", approval.use, rows)
					}
				}
				if err := archiver.archive(h); err != nil {
					t.Fatalf("the archive of %s: %v", archiver.name, err)
				}
				check := func(when string) {
					t.Helper()
					for _, approval := range approvals {
						rows := h.rowsOf(approval.use)
						rows.ResultIDs = nil
						if want := (callRows{Call: approval.call, Parts: 1, Results: []string{approval.result}}); !reflect.DeepEqual(rows, want) {
							t.Fatalf("%s the approval %s is %+v; want %+v", when, approval.use, rows, want)
						}
					}
					var now int
					if err := h.admin.QueryRowContext(h.ctx, `SELECT count(*) FROM session_tool_dispatches WHERE session_id = $1`, h.session).Scan(&now); err != nil {
						t.Fatal(err)
					}
					if now != instructions {
						t.Fatalf("%s the Session has %d instructions to machines; want the %d it had", when, now, instructions)
					}
					for _, input := range h.inbox() {
						if !strings.HasSuffix(input, " committed") && !strings.HasSuffix(input, " cancelled") {
							t.Fatalf("%s the inputs are %q; want each committed or cancelled", when, h.inbox())
						}
					}
				}
				check("after the archive")
				archived := h.picture()
				for _, late := range owedBefore {
					for range 2 {
						if result := h.carry(late); result.Status == deliverystore.RuntimeDeliveryAccepted {
							t.Fatalf("the late delivery of the %s %s ended %+v; want it not accepted", late.InputKind, late.RuntimeInputID, result)
						}
					}
					started, err := h.store.WriteEvent(h.caller, &agentcontrollerv1.WriteEventRequest{Scope: h.scope, RuntimeWriteId: "run:" + late.RuntimeInputID,
						EventType: "session.status_running", PayloadJson: `{"type":"session.status_running"}`, RunInputIds: []string{late.RuntimeInputID}})
					if err == nil && started.GetCommitted() != nil {
						t.Fatalf("a run started on the voided %s %s: %v", late.InputKind, late.RuntimeInputID, started)
					}
				}
				check("after the late deliveries")
				if now := h.picture(); now != archived {
					t.Fatalf("after the late deliveries the Session is\n%s\nwant it as the archive left it\n%s", now, archived)
				}
				if err := archiver.archive(h); err != nil {
					t.Fatalf("the archive asked again: %v", err)
				}
				if now := h.picture(); now != archived {
					t.Fatalf("after the archive asked again the Session is\n%s\nwant it as the archive left it\n%s", now, archived)
				}
			})
		}
	}
}

func TestAnArchiveOfASessionWhoseRunHasStartedIsRefusedAndChangesNothing(t *testing.T) {
	t.Parallel()
	bench := newEngineBench(t)
	for a, archiver := range archivers {
		t.Run(archiver.name, func(t *testing.T) {
			h := bench.threadOf(fmt.Sprintf("running_%d", a))
			h.t = t
			uses := h.asksFor("make", "make test")
			h.answer(uses[0], "allow", "")
			h.startRun(h.delivered("tool_confirmation"))
			running := h.picture()
			err := archiver.archive(h)
			var conflict *session.ConflictError
			if !errors.As(err, &conflict) {
				t.Fatalf("the archive of %s whose run has started answered %v; want a conflict", archiver.name, err)
			}
			if now := h.picture(); now != running {
				t.Fatalf("the refused archive left the Session as\n%s\nwant\n%s", now, running)
			}
		})
	}
}
