package runtimeapistore

import (
	"reflect"
	"testing"
)

func (h *heldThread) ephemeralComputerThatIsOffline() string {
	h.t.Helper()
	ephemeral := "comp_" + h.session
	changed, err := h.admin.ExecContext(h.ctx, `UPDATE computers SET association_state = 'attached', execution_state = 'waiting', detached_at = NULL
		WHERE session_id = $1 AND id = $2 AND kind = 'ephemeral'`, h.session, ephemeral)
	if err != nil {
		h.t.Fatalf("the ephemeral computer of %s: %v", h.session, err)
	}
	if rows, err := changed.RowsAffected(); err != nil || rows != 1 {
		h.t.Fatalf("the ephemeral computer of %s is %d rows: %v; want one", h.session, rows, err)
	}
	return ephemeral
}

func (h *heldThread) instanceRequests() int {
	h.t.Helper()
	var requests int
	if err := h.admin.QueryRowContext(h.ctx, `SELECT count(*) FROM computer_requests WHERE session_id = $1`, h.session).Scan(&requests); err != nil {
		h.t.Fatal(err)
	}
	return requests
}

func TestAReviewersCommandForAnEphemeralComputerThatIsOfflineIsNotExecutedAndAsksForNoInstanceWhileAnOrdinaryThreadsCommandAsksForOne(t *testing.T) {
	t.Parallel()
	bench := newEngineBench(t)
	h := bench.threadOf("offline_ephemeral")
	ephemeral := h.ephemeralComputerThatIsOffline()
	h.startRun(h.say("build it"))
	review := h.review("review_1").opens().asks()
	read := review.declare(readOnlyCommand("toolu_read", "git status"))
	review.admitted(readOnlyCommandFor(read, ephemeral, "git status"))
	if sent, requests := review.instructions(read), h.instanceRequests(); len(sent) != 0 || requests != 0 {
		t.Fatalf("the reviewer's command for the ephemeral computer that is offline has the instructions %+v and the Session %d instance requests; want none of either", sent, requests)
	}
	settled, err := review.settles(read)
	if err != nil || settled.GetSettled() == nil {
		t.Fatalf("the result of the reviewer's command: %v, %v", settled, err)
	}
	if results := review.rowsOf(read).Results; !reflect.DeepEqual(results, []string{"error text:The tool call was not executed: computer offline"}) {
		t.Fatalf("the reviewer's command for the ephemeral computer that is offline has the results %q; want the one that it was not executed because the computer is offline", results)
	}
	if requests := h.instanceRequests(); requests != 0 {
		t.Fatalf("after the reviewer's command the Session has %d instance requests; want none", requests)
	}

	build := h.askedWith(commandOn(ephemeral, "toolu_build", "make", "allow"))[0]
	h.admit(build, ephemeral, "make")
	sent := h.instructions(build)
	if len(sent) != 1 || sent[0].State != "waiting_instance" || h.instanceRequests() != 1 {
		t.Fatalf("the ordinary thread's command for the same computer has the instructions %+v and the Session %d instance requests; want one that waits for an instance, and one request", sent, h.instanceRequests())
	}
}
