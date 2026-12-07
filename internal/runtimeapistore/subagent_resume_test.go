package runtimeapistore

import (
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"

	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

func resumeAnswer(answer *agentcontrollerv1.MarkChildThreadActiveResponse, err error) string {
	disposition := func(value agentcontrollerv1.ChildLifecycleDisposition) string {
		return strings.TrimPrefix(value.String(), "CHILD_LIFECYCLE_DISPOSITION_")
	}
	switch {
	case err != nil:
		return "error: " + err.Error()
	case answer.GetCommitted() != nil:
		return "committed " + disposition(answer.GetCommitted().GetDisposition())
	case answer.GetDuplicate() != nil:
		return "repeated " + disposition(answer.GetDuplicate().GetDisposition())
	case answer.GetLimitReached() != nil:
		return fmt.Sprintf("limit of %d reached", answer.GetLimitReached().GetLimit())
	case answer.GetClosing() != nil:
		return "closing"
	}
	return fmt.Sprint(answer)
}

const accepted = `ok "task_name: %s\nsession_thread_id: %s\n%s was accepted. Use list_agents to read the sub-agent's current status."`

func TestAResumeStoresWhatItDidAndOnlyTheReopeningOfAClosedChildCountsAgainstTheLimit(t *testing.T) {
	t.Parallel()
	states := []struct {
		name   string
		reach  func(parent, child *heldThread)
		answer string
		row    string
		status string
	}{
		{"closed", func(parent, child *heldThread) { parent.closed(child) }, "limit of 3 reached", "", "closed_for_runtime"},
		{"open", func(*heldThread, *heldThread) {}, "committed ALREADY_ACTIVE", "resume_control committed resume already_active", "running"},
		{"failed", func(_, child *heldThread) { child.terminate() }, "committed PRESERVED_FAILED", "resume_control committed resume preserved_failed", "failed"},
		{"terminated", func(_, child *heldThread) { child.stored("terminated") }, "committed PRESERVED_TERMINATED", "resume_control committed resume preserved_terminated", "terminated"},
	}
	bench := newEngineBench(t)
	for s, state := range states {
		t.Run(state.name+" at the limit", func(t *testing.T) {
			h := bench.threadOf(fmt.Sprintf("resume_at_limit_%d", s))
			h.t = t
			child := h.parentOf("worker")[0]
			state.reach(h, child)
			for open := h.open(); open < 3; open++ {
				h.spawns(fmt.Sprintf("other_%d", open))
			}
			use := h.calls("resume_agent", "child_resume", "toolu_resumes")
			before, row, rows := h.everything(), child.row(), child.mailbox()
			first := resumeAnswer(h.resumes(use, child))
			if first != state.answer || child.row() != row || row.Status != state.status || h.open() != 3 {
				t.Fatalf("the resume answered %q and left the child %+v with %d children open; want %q, the child as it was, %+v with the status %s, and three open", first, child.row(), h.open(), state.answer, row, state.status)
			}
			if state.row == "" {
				if h.everything() != before {
					t.Fatalf("the refused resume left\n%s\nwant the rows as they were\n%s", h.everything(), before)
				}
				if settled := h.settledAsItsEffectSays(use); settled != "error "+fmt.Sprintf("%q", "Tool execution was cancelled; the call took no effect.") {
					t.Fatalf("the call of the refused resume is settled as %s; want the no-effect result", settled)
				}
				return
			}
			if now := child.mailbox(); !reflect.DeepEqual(now, append(rows, state.row)) {
				t.Fatalf("the resume left the child's rows as %q; want one more row, %q", now, state.row)
			}
			stored := h.everything()
			if again, want := resumeAnswer(h.resumes(use, child)), strings.Replace(state.answer, "committed", "repeated", 1); again != want || h.everything() != stored {
				t.Fatalf("the repeated resume answered %q and left\n%s\nwant %q and the rows as they were\n%s", again, h.everything(), want, stored)
			}
			if settled, want := h.settledAsItsEffectSays(use), fmt.Sprintf(accepted, "worker", child.thread, "resume_agent"); settled != want {
				t.Fatalf("the call of a resume whose answer was lost is settled as %s; want %s", settled, want)
			}
		})
	}
	t.Run("closed under the limit", func(t *testing.T) {
		h := bench.threadOf("resume_under_limit")
		h.t = t
		children := h.parentOf("worker", "second")
		child := children[0]
		h.closed(child)
		use := h.calls("resume_agent", "child_resume", "toolu_resumes")
		rows := child.mailbox()
		first := resumeAnswer(h.resumes(use, child))
		want := threadRow{Status: "idle", Interrupted: "false by a row: false", Stop: "end_turn"}
		if first != "committed RESUMED" || child.row() != want || !reflect.DeepEqual(child.mailbox(), append(rows, "resume_control committed resume resumed")) {
			t.Fatalf("the resume answered %q and left the child %+v with the rows %q; want it reopened as %+v with one more row", first, child.row(), child.mailbox(), want)
		}
		h.spawns("third")
		stored := h.everything()
		if again := resumeAnswer(h.resumes(use, child)); again != "repeated RESUMED" || h.everything() != stored || h.open() != 3 {
			t.Fatalf("at the limit the repeated resume answered %q with %d children open and left\n%s\nwant the stored answer, three open and the rows as they were\n%s", again, h.open(), h.everything(), stored)
		}
		if settled, want := h.settledAsItsEffectSays(use), fmt.Sprintf(accepted, "worker", child.thread, "resume_agent"); settled != want {
			t.Fatalf("the call of a resume whose answer was lost is settled as %s; want %s", settled, want)
		}
	})
	t.Run("closed, after the interrupt of the caller", func(t *testing.T) {
		h := bench.threadOf("resume_after_interrupt")
		h.t = t
		child := h.parentOf("worker")[0]
		h.closed(child)
		use := h.calls("resume_agent", "child_resume", "toolu_resumes")
		h.interrupt()
		before := h.everything()
		if answer := resumeAnswer(h.resumes(use, child)); !strings.HasPrefix(answer, "error: ") || h.everything() != before || child.row().Status != "closed_for_runtime" {
			t.Fatalf("after the interrupt the resume answered %q and left the child %+v and\n%s\nwant it refused, the child closed and the rows as the interrupt left them\n%s", answer, child.row(), h.everything(), before)
		}
		if call := h.rowsOf(use); !reflect.DeepEqual(call.Results, []string{noEffect}) {
			t.Fatalf("the call of the resume is %+v; want the no-effect result of the interrupt", call)
		}
	})
	t.Run("while the child is being closed", func(t *testing.T) {
		h := bench.threadOf("resume_in_close")
		h.t = t
		child := h.parentOf("worker")[0]
		h.closes(child)
		use := h.calls("resume_agent", "child_resume", "toolu_resumes")
		before := h.everything()
		if answer := resumeAnswer(h.resumes(use, child)); answer != "closing" || h.everything() != before {
			t.Fatalf("a resume of a child whose close is accepted and not done answered %q and left\n%s\nwant the answer closing and the rows as they were\n%s", answer, h.everything(), before)
		}
	})
}

func (h *heldThread) orderOf(kind string) int64 {
	h.t.Helper()
	var order int64
	if err := h.admin.QueryRowContext(h.ctx, `SELECT max(accept_order) FROM session_runtime_inbox WHERE session_id = $1 AND session_thread_id = $2 AND input_kind = $3`, h.session, h.thread, kind).Scan(&order); err != nil {
		h.t.Fatalf("the order of the %s row of %s: %v", kind, h.thread, err)
	}
	return order
}

func TestAResumeIsNoInterruptForTheBarrierOfItsThread(t *testing.T) {
	t.Parallel()
	bench := newEngineBench(t)
	h := bench.threadOf("resume_barrier")
	child := h.parentOf("worker")[0]
	h.accepted("interrupt_agent", "child_interrupt", child, interruptOf)
	child.holdsItsInterrupt()
	if committed, err := child.commitsTheHeldInterrupt(); err != nil || committed.GetInterrupt() == nil {
		t.Fatalf("the commit of the interrupt: %v, %v", committed, err)
	}
	if sent, err := h.sendsTo(h.calls("send_message", "child_message", "toolu_sends"), child, "go on"); err != nil || sent.GetCommitted() == nil {
		t.Fatalf("mail for the interrupted child: %v, %v", sent, err)
	}
	if answer := resumeAnswer(h.resumes(h.calls("resume_agent", "child_resume", "toolu_resumes"), child)); answer != "committed ALREADY_ACTIVE" {
		t.Fatalf("the resume of the open child answered %q", answer)
	}
	interrupt, mail, resume := child.orderOf("interrupt_control"), child.orderOf("agent_mail"), child.orderOf("resume_control")
	if interrupt >= mail || mail >= resume {
		t.Fatalf("the child's interrupt, mail and resume rows have the orders %d, %d and %d; the test needs them in this order", interrupt, mail, resume)
	}
	loaded, err := h.store.LoadContext(child.caller, &agentcontrollerv1.LoadContextRequest{Scope: child.scope})
	if err != nil || loaded.GetThread().GetSettledInterruptOrder() != interrupt {
		t.Fatalf("the child loads with the last committed interrupt at the order %d (%v); want %d, the interrupt's own, so that the mail at %d stands after it", loaded.GetThread().GetSettledInterruptOrder(), err, interrupt, mail)
	}
}

func TestAnApprovalGivenBeforeTheResumeOfItsOpenChildIsLoadedBehindNoInterrupt(t *testing.T) {
	t.Parallel()
	bench := newEngineBench(t)
	h := bench.threadOf("resume_after_approval")
	child := h.parentOf("worker")[0]
	asked := child.askedWith(commandOn(child.laptop.ComputerID, "toolu_ask", "make", "ask"))[0]
	child.rest("requires_action", asked)
	child.answer(asked, "allow", "")
	if answer := resumeAnswer(h.resumes(h.calls("resume_agent", "child_resume", "toolu_resumes"), child)); answer != "committed ALREADY_ACTIVE" {
		t.Fatalf("the resume of the open child answered %q", answer)
	}
	approval, resume := child.orderOf("tool_confirmation"), child.orderOf("resume_control")
	if approval == 0 || approval >= resume {
		t.Fatalf("the child's approval and resume rows have the orders %d and %d; the test needs the approval before the resume", approval, resume)
	}
	loaded, err := h.store.LoadContext(child.caller, &agentcontrollerv1.LoadContextRequest{Scope: child.scope})
	if err != nil {
		t.Fatalf("the load of the child: %v", err)
	}
	got := []string{fmt.Sprintf("last committed interrupt at %d", loaded.GetThread().GetSettledInterruptOrder())}
	for _, input := range loaded.GetInputs() {
		got = append(got, fmt.Sprintf("%s %s at %d", input.GetInputKind(), input.GetStatus(), input.GetAcceptOrder()))
	}
	if want := []string{"last committed interrupt at 0", fmt.Sprintf("tool_confirmation queued at %d", approval)}; !slices.Equal(got, want) {
		t.Fatalf("the child loads with\n%q\nwant no interrupt and the approval\n%q\na resume at %d is no interrupt that the approval stands behind", got, want, resume)
	}
}
