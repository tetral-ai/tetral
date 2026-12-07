package runtimeapistore

import (
	"fmt"
	"reflect"
	"testing"
)

func TestTheReviewerThreadsOfAChildAreMadeWhileItsInterruptOrItsCloseIsStoredAndNotDone(t *testing.T) {
	t.Parallel()
	states := []struct {
		name  string
		reach func(parent, child *heldThread)
		waits string
	}{
		{"with an interrupt that is not committed", func(parent, child *heldThread) {
			parent.accepted("interrupt_agent", "child_interrupt", child, interruptOf)
		}, "interrupt_control queued interrupt pending_control"},
		{"with a close that is accepted and not done", func(parent, child *heldThread) { parent.closes(child) }, "interrupt_control queued close pending_control"},
	}
	bench := newEngineBench(t)
	for s, state := range states {
		t.Run(state.name, func(t *testing.T) {
			h := bench.threadOf(fmt.Sprintf("review_beside_a_stop_%d", s))
			h.t = t
			child := h.parentOf("worker")[0]
			state.reach(h, child)
			rows := child.mailbox()
			if len(rows) == 0 || rows[len(rows)-1] != state.waits {
				t.Fatalf("the child's rows are %q; want the last to be %q", rows, state.waits)
			}
			first, beside := child.reviewerTrunk(), child.reviewerBeside("review_beside_a_stop")
			if first.thread == beside.thread {
				t.Fatalf("the reviewer thread of the child and the one of a review beside it are both %s; want two threads", first.thread)
			}
			if after := child.mailbox(); !reflect.DeepEqual(after, rows) {
				t.Fatalf("after its reviewer threads were made the child's rows are %q; want them as they were, %q", after, rows)
			}
		})
	}
}
