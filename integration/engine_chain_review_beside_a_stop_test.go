package integration

import (
	"testing"
	"time"
)

type firstReviewOfAChild struct {
	r         *reviewedCommands
	toRuntime *relay
	trunk     *heldCall
	command   map[string]any
	child     string
}

func aChildWhoseFirstReviewWaitsForItsReviewerThread(t *testing.T) *firstReviewOfAChild {
	t.Helper()
	v := newRelayedConversation(t)
	c := v.c
	toRuntime := v.reachTheRuntimeThroughARelay()
	laptop := c.connectMachine(v.key, "laptop")
	session, computers := c.createSessionOn(v.key, c.createAgentAs(v.key, withToolsAndSubAgents("lead", "auto")), onTheLaptop(laptop))
	r := &reviewedCommands{v: v, laptop: laptop, session: session, computer: computers[0]}
	f := &firstReviewOfAChild{r: r, toRuntime: toRuntime, command: r.reviewed("sudo make")}
	r.asThread("main", "opens fresh", "first message", calls(spawn("fresh", map[string]any{"fork_turns": "none"})))
	r.asThread("main", "opened", "do the part of fresh", textReply("Opened."))
	v.provider.expect(providerExpectation{ID: "fresh asks for the command", Thread: "fresh", Contains: "do the part of fresh", Held: true, Answer: calls(callOf("exec_command", f.command))})
	c.sendMessage(v.key, session, "first message")
	v.provider.reached("opened", "finished", 60*time.Second)
	v.provider.reached("fresh asks for the command", "arrived", 60*time.Second)
	if err := c.admin.QueryRow(`SELECT id FROM session_threads WHERE session_id = $1 AND role = 'subagent'`, session).Scan(&f.child); err != nil {
		t.Fatal(err)
	}
	f.trunk = v.controller.hold("EnsureApprovalReviewerTrunk", beforeTheCall, nil)
	t.Cleanup(f.trunk.release)
	return f
}

func (f *firstReviewOfAChild) stopsNotYetGivenToTheRuntime(action string) int {
	f.r.v.c.t.Helper()
	return f.r.v.c.count(`SELECT count(*) FROM session_runtime_inbox WHERE session_id = $1 AND session_thread_id = $2 AND input_kind = 'interrupt_control'
		AND control_disposition = 'pending_control' AND control_action = $3 AND status IN ('queued', 'delivering')`, f.r.session, f.child, action)
}

func (f *firstReviewOfAChild) noThreadEndedOnAFailure() {
	c := f.r.v.c
	c.t.Helper()
	if errors := c.sessionErrors(f.r.v.key, f.r.session); len(errors) != 0 {
		c.t.Fatalf("the Session shows the errors %q; want none", errors)
	}
	if ended := c.count(`SELECT count(*) FROM session_threads WHERE session_id = $1 AND status IN ('terminated', 'failed')`, f.r.session); ended != 0 {
		c.t.Fatalf("%d threads of the Session are stored as terminated or failed; want none", ended)
	}
	for _, record := range c.logRecords("agent-controller") {
		if record["msg"] == "session.internal_error" {
			c.t.Fatalf("Agent Controller recorded the internal error %v; want none", record)
		}
	}
}

type stopOfAChild struct {
	name, call, asks, answered, leaves string
	reportsToTheMainThread             bool
}

func TestTheFirstReviewOfAChildThatBeginsWhileItsInterruptOrItsCloseIsNotYetGivenToTheRuntimeIsCutByItAndNoThreadEndsOnAFailure(t *testing.T) {
	t.Parallel()
	for _, stop := range []stopOfAChild{
		{"its interrupt", "interrupt_agent", "interrupt", "interrupted: true", "fresh idle", true},
		{"its close", "close_agent", "close", "status: closed_for_runtime", "fresh closed_for_runtime", false},
	} {
		t.Run(stop.name, func(t *testing.T) {
			besideOtherTests(t)
			f := aChildWhoseFirstReviewWaitsForItsReviewerThread(t)
			r, v, c := f.r, f.r.v, f.r.v.c
			review := r.willBeJudged(f.command, denying(denials[0]))
			v.provider.release("fresh asks for the command")
			f.trunk.await(60 * time.Second)

			given := f.toRuntime.hold("Interrupt", beforeTheCall, nil)
			t.Cleanup(given.release)
			r.asThread("main", "stops", "stop it", calls(about(stop.call, "fresh")))
			r.asThread("main", "stopped", stop.answered, textReply("Stopped."))
			last := "stopped"
			if stop.reportsToTheMainThread {
				last = "hears of the stopped child"
				r.asThread("main", last, "Stopped.", textReply("Noted."))
			}
			c.sendMessage(v.key, r.session, "stop it")
			given.await(60 * time.Second)
			if waiting := f.stopsNotYetGivenToTheRuntime(stop.asks); waiting != 1 {
				t.Fatalf("%d stops of the child are stored and not yet given to the Runtime; want the one the main thread asked for", waiting)
			}
			f.trunk.release()
			v.provider.reached(review.id, "arrived", 60*time.Second)
			if waiting := f.stopsNotYetGivenToTheRuntime(stop.asks); waiting != 1 {
				t.Fatalf("when the reviewer was asked %d stops of the child were not yet given to the Runtime; want the one, so that the review began beside it", waiting)
			}

			given.release()
			if ended := v.provider.reached(review.id, "disconnected", 30*time.Second); ended.Finished {
				t.Fatal("the reviewer's request was answered; want it ended by the stop with no answer sent")
			}
			v.provider.reached(last, "finished", 60*time.Second)
			c.awaitRest(v.key, r.session)
			if children := c.storedChildren(r.session); children != stop.leaves {
				t.Fatalf("the children are stored as %q; want %q", children, stop.leaves)
			}
			if got, want := r.requestsOfReviewers(), "interrupted runtime_interrupted"; got != want {
				t.Fatalf("the reviewer's request is stored as %q; want %q", got, want)
			}
			if open := c.count(`SELECT count(*) FROM session_model_requests WHERE session_id = $1 AND state = 'open'`, r.session); open != 0 {
				t.Fatalf("%d model requests of the Session are still open; want none", open)
			}
			if calls := r.reviewerCalls(); len(calls) != 0 {
				t.Fatalf("the reviewer's calls are stored as %q; want none", calls)
			}
			r.laptop.wasSentNoOtherTool()
			r.nothingOfAReviewIsLeftOpen()
			f.noThreadEndedOnAFailure()
		})
	}
}
