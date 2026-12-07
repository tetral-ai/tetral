package runtimeapistore

import (
	"fmt"
	"reflect"
	"strings"
	"testing"

	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

func sendAnswer(answer *agentcontrollerv1.DeliverInterAgentMailResponse, err error) string {
	switch {
	case err != nil:
		return "error: " + err.Error()
	case answer.GetCommitted() != nil:
		return "accepted " + textOf(answer.GetCommitted().GetResult())
	case answer.GetDuplicate() != nil:
		return "repeated " + textOf(answer.GetDuplicate().GetResult())
	case answer.GetClosing() != nil:
		return "closing"
	case answer.GetNotReceivable() != nil:
		return "not receivable in status " + answer.GetNotReceivable().GetStatus()
	}
	return fmt.Sprint(answer)
}

func TestMailReachesAnOpenChildAndIsRefusedWithItsCauseForEveryOtherOne(t *testing.T) {
	t.Parallel()
	states := []struct {
		name   string
		reach  func(parent, child *heldThread)
		answer string
	}{
		{"in a turn", func(*heldThread, *heldThread) {}, "agent_mail delivering"},
		{"at rest", func(_, child *heldThread) { child.rest("end_turn") }, "agent_mail delivering"},
		{"with an interrupt of the main agent that is not committed", func(parent, child *heldThread) {
			parent.accepted("interrupt_agent", "child_interrupt", child, interruptOf)
		}, "agent_mail queued"},
		{"with a close that is accepted and not done", func(parent, child *heldThread) { parent.closes(child) }, "closing"},
		{"closed", func(parent, child *heldThread) { parent.closed(child) }, "not receivable in status closed_for_runtime"},
		{"failed", func(_, child *heldThread) { child.terminate() }, "not receivable in status failed"},
		{"terminated", func(_, child *heldThread) { child.stored("terminated") }, "not receivable in status terminated"},
	}
	bench := newEngineBench(t)
	for s, state := range states {
		t.Run(state.name, func(t *testing.T) {
			h := bench.threadOf(fmt.Sprintf("mail_%d", s))
			h.t = t
			child := h.parentOf("worker")[0]
			state.reach(h, child)
			use := h.calls("send_message", "child_message", "toolu_sends")
			before, rows := h.everything(), child.mailbox()
			answer := sendAnswer(h.sendsTo(use, child, "one more thing"))
			if !strings.HasPrefix(state.answer, "agent_mail ") {
				if answer != state.answer || h.everything() != before {
					t.Fatalf("mail for a child %s answered %q and left\n%s\nwant %q and the rows as they were\n%s", state.name, answer, h.everything(), state.answer, before)
				}
				return
			}
			if want := "accepted " + fmt.Sprintf(delivered, "worker", child.thread); answer != want || !reflect.DeepEqual(child.mailbox(), append(rows, state.answer)) {
				t.Fatalf("mail for a child %s answered %q and left its rows as %q; want %q and one more row, %q", state.name, answer, child.mailbox(), want, state.answer)
			}
			if call := h.rowsOf(use); call.Call != "resolved allow" || len(call.Results) != 1 {
				t.Fatalf("the call of the accepted mail is %+v; want one result and a resolved route", call)
			}
		})
	}
	t.Run("an interrupt of the child that is committed after the mail leaves the mail queued", func(t *testing.T) {
		h := bench.threadOf("mail_and_interrupt")
		h.t = t
		child := h.parentOf("worker")[0]
		h.accepted("interrupt_agent", "child_interrupt", child, interruptOf)
		if answer := sendAnswer(h.sendsTo(h.calls("send_message", "child_message", "toolu_sends"), child, "one more thing")); answer != "accepted "+fmt.Sprintf(delivered, "worker", child.thread) {
			t.Fatalf("mail for a child with an interrupt that is not committed answered %q", answer)
		}
		child.holdsItsInterrupt()
		if committed, err := child.commitsTheHeldInterrupt(); err != nil || committed.GetInterrupt() == nil {
			t.Fatalf("the commit of the interrupt: %v, %v", committed, err)
		}
		if rows, want := child.mailbox(), []string{"agent_mail committed", "interrupt_control committed interrupt pending_control", "agent_mail queued"}; !reflect.DeepEqual(rows, want) {
			t.Fatalf("after the commit of the interrupt the child's rows are %q; want %q", rows, want)
		}
		child.rest("end_turn")
		child.takesItsMail()
	})
	t.Run("a thread that is no child of the caller", func(t *testing.T) {
		h := bench.threadOf("mail_for_a_stranger")
		h.t = t
		children := h.parentOf("worker", "sibling")
		sibling := children[1]
		use := sibling.askedWith(declared{Model: "toolu_sibling_sends", Tool: "send_message", Input: `{"task_name":"worker"}`, Permission: "allow", Route: "child_message"})[0]
		before := h.everything()
		if answer := sendAnswer(sibling.sendsTo(use, children[0], "hello")); !strings.HasPrefix(answer, "error: ") || h.everything() != before {
			t.Fatalf("mail from a child for its sibling answered %q and left\n%s\nwant it refused and the rows as they were\n%s", answer, h.everything(), before)
		}
	})
}
