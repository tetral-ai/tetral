package runtimeapistore

import (
	"fmt"
	"reflect"
	"testing"

	"github.com/tetral-ai/tetral/internal/runtimeinput"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

func (h *heldThread) noticeOf(command backgroundCommand) string {
	h.t.Helper()
	var notice string
	var entries int
	input := runtimeinput.TaskNotificationID(command.task)
	if err := h.admin.QueryRowContext(h.ctx, `SELECT COALESCE((SELECT status || CASE WHEN run_id IS NULL THEN '' ELSE ' in a run' END FROM session_runtime_inbox WHERE session_id = $1 AND runtime_input_id = $2), 'none'),
		(SELECT count(*) FROM session_messages WHERE session_id = $1 AND session_thread_id = $3 AND input_key = $2)`, h.session, input, h.thread).Scan(&notice, &entries); err != nil {
		h.t.Fatalf("the notice of %s: %v", command.task, err)
	}
	return notice + ", " + map[int]string{0: "no entry", 1: "one entry"}[entries]
}

func TestTheNoticesOfAClosedChildsCommandsWaitForItsResumeAndEachEntersItsHistoryOnce(t *testing.T) {
	t.Parallel()
	bench := newEngineBench(t)
	h := bench.threadOf("notices")
	child := h.parentOf("worker")[0]
	commands := map[string]backgroundCommand{}
	for i, name := range []string{"taken into the run", "waiting", "ending in the close", "ending after the close"} {
		commands[name] = child.runsInTheBackground(fmt.Sprintf("toolu_announced_%d", i))
	}
	child.rest("end_turn")
	taken := commands["taken into the run"]
	child.processEnds(taken)
	child.takes(taken)
	running, err := h.store.WriteEvent(child.caller, &agentcontrollerv1.WriteEventRequest{Scope: child.scope, RuntimeWriteId: "run:of the notice",
		EventType: "session.status_running", PayloadJson: `{"type":"session.status_running"}`, RunInputIds: []string{runtimeinput.TaskNotificationID(taken.task)}})
	if err != nil || running.GetCommitted() == nil {
		t.Fatalf("the start of the run of the notice: %v, %v", running, err)
	}
	child.run = running.GetCommitted().GetEventId()
	use := child.askedWith(commandOn(child.laptop.ComputerID, "toolu_unannounced", "make", "allow"))[0]
	task := child.admit(use, child.laptop.ComputerID, "make")
	unannounced := backgroundCommand{use, task, child.instructions(use)[0]}
	commands["never announced"] = unannounced
	child.reports(commandReport("running", task, 1, nil, "started\n"), unannounced.sent, use)
	child.processEnds(unannounced)
	child.processEnds(commands["waiting"])
	picture := func() map[string]string {
		t.Helper()
		notices := map[string]string{}
		for name, command := range commands {
			notices[name] = child.noticeOf(command)
		}
		return notices
	}
	expect := func(when string, want map[string]string) {
		t.Helper()
		if got := picture(); !reflect.DeepEqual(got, want) {
			t.Fatalf("%s the notices are %v; want %v", when, got, want)
		}
	}
	expect("before the close", map[string]string{"taken into the run": "accepted in a run, no entry", "waiting": "queued, no entry", "never announced": "queued, no entry",
		"ending in the close": "none, no entry", "ending after the close": "none, no entry"})

	h.closes(child)
	child.processEnds(commands["ending in the close"])
	child.holdsItsInterrupt()
	if committed, err := child.commitsTheHeldInterrupt(); err != nil || !committed.GetInterrupt().GetThreadClosed() {
		t.Fatalf("the commit of the close's interrupt: %v, %v", committed, err)
	}
	child.run = ""
	child.processEnds(commands["ending after the close"])
	closed := map[string]string{"taken into the run": "committed in a run, one entry", "waiting": "parked, no entry", "never announced": "cancelled, no entry",
		"ending in the close": "parked, no entry", "ending after the close": "parked, no entry"}
	expect("after the close", closed)
	if owed := child.owedHere(); len(owed) != 0 {
		t.Fatalf("the closed child is owed %+v; want nothing", owed)
	}
	if results := child.rowsOf(unannounced.use).Results; len(results) != 1 {
		t.Fatalf("the call of the command that was never announced has the results %q; want the one that the interrupt's closeout wrote", results)
	}

	if answer := resumeAnswer(h.resumes(h.calls("resume_agent", "child_resume", "toolu_resumes"), child)); answer != "committed RESUMED" {
		t.Fatalf("the resume answered %q", answer)
	}
	expect("after the resume", map[string]string{"taken into the run": "committed in a run, one entry", "waiting": "queued, no entry", "never announced": "cancelled, no entry",
		"ending in the close": "queued, no entry", "ending after the close": "queued, no entry"})
	for _, name := range []string{"waiting", "ending in the close", "ending after the close"} {
		child.takes(commands[name])
		if told, err := child.tells(commands[name]); err != nil || told.GetCommitted() == nil {
			t.Fatalf("the commit of the notice of the command %s: %v, %v", name, told, err)
		}
	}
	entered := map[string]string{"taken into the run": "committed in a run, one entry", "waiting": "committed in a run, one entry", "never announced": "cancelled, no entry",
		"ending in the close": "committed in a run, one entry", "ending after the close": "committed in a run, one entry"}
	expect("after the resumed child took its notices", entered)
	h.closed(child)
	if answer := resumeAnswer(h.resumes(h.calls("resume_agent", "child_resume", "toolu_resumes_again"), child)); answer != "committed RESUMED" {
		t.Fatalf("the second resume answered %q", answer)
	}
	expect("after a second close and resume", entered)
	if owed := child.owedHere(); len(owed) != 0 {
		t.Fatalf("after the second resume the child is owed %+v; want nothing", owed)
	}
}
