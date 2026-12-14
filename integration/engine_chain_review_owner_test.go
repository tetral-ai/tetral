package integration

import (
	"bytes"
	"fmt"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

const (
	answeredOnce     = "OK after 1 answers"
	relayedRuntime   = "runtime-1-40"
	noEffectOfACall  = "agent.tool_result error Tool execution was cancelled; the call took no effect."
	closeoutOfReview = "CloseOutApprovalReviewerCall"
)

type reviewersCommands struct {
	withNoResult int
	results      int
}

var (
	oneCommandWithNoResult = reviewersCommands{withNoResult: 1}
	oneResultAndNothingOut = reviewersCommands{results: 1}
)

func (r *reviewedCommands) commandsOfReviewers() reviewersCommands {
	r.v.c.t.Helper()
	return reviewersCommands{
		withNoResult: r.v.c.count(`SELECT count(*) FROM session_tool_calls call JOIN session_threads thread ON thread.id = call.session_thread_id
			WHERE call.session_id = $1 AND thread.role = 'approval_reviewer' AND call.result_event_id IS NULL`, r.session),
		results: r.v.c.count(`SELECT count(*) FROM session_events event JOIN session_threads thread ON thread.id = event.session_thread_id
			WHERE event.session_id = $1 AND thread.role = 'approval_reviewer' AND event.type = 'agent.tool_result'`, r.session),
	}
}

func (r *reviewedCommands) aReviewersCommandWillBeStoredWithNoCloseoutReachingAgentController(command map[string]any) *heldCall {
	r.v.c.t.Helper()
	r.looksFirst(command, "cat Makefile")
	r.loses(3, "WriteEvent", beforeItsAnswer, declaring("cat Makefile"))
	return r.v.controller.holdEvery(closeoutOfReview, nil)
}

func (r *reviewedCommands) theReviewersCommandIsStoredAndItsCloseoutIsHeld(closeouts *heldCall) {
	r.v.c.t.Helper()
	r.beginsWithTheCalls("WriteEvent", declaring("cat Makefile"), lostAfter(1), lostAfter(1), lostAfter(1))
	closeouts.await(60 * time.Second)
	r.isCalled("WriteEvent", declaring("cat Makefile"), lostAfter(1), lostAfter(1), lostAfter(1), answeredOnce)
	answered := 0
	for _, closeout := range r.v.controller.callsOf(closeoutOfReview) {
		answered += len(closeout.answers)
	}
	if got := r.commandsOfReviewers(); got != oneCommandWithNoResult || answered != 0 {
		r.v.c.t.Fatalf("with its closeout held the reviewers' commands are stored as %+v and %d closeouts were answered; want %+v and none", got, answered, oneCommandWithNoResult)
	}
}

func (r *reviewedCommands) theCloseoutIsAnswered() {
	r.v.c.t.Helper()
	r.v.c.eventually("a closeout of the reviewer's command is answered", 60*time.Second, func() (bool, string) {
		ends := r.wasCalled(closeoutOfReview, nil)
		return len(ends) > 0 && ends[len(ends)-1] == answeredOnce, fmt.Sprint(ends)
	})
	if got := r.commandsOfReviewers(); got != oneResultAndNothingOut {
		r.v.c.t.Fatalf("after its closeout was answered the reviewers' commands are stored as %+v; want %+v", got, oneResultAndNothingOut)
	}
}

func (r *reviewedCommands) holdsTheOneResultOfItsReviewer(when string) {
	r.v.c.t.Helper()
	if got := r.commandsOfReviewers(); got != oneResultAndNothingOut {
		r.v.c.t.Fatalf("%s the reviewers' commands are stored as %+v; want %+v", when, got, oneResultAndNothingOut)
	}
	r.theReviewerThreadShows("session.thread_created", "span.model_request_start", "agent.tool_use exec_command allow", "approval_review.failure",
		"span.model_request_end is_error=true", noEffectOfACall)
	r.laptop.wasSentNoOtherTool()
	r.nothingOfAReviewIsLeftOpen()
}

func (r *reviewedCommands) handsItsSessionOverOnceTheReviewersCommandHoldsItsResult(closeouts *heldCall) {
	r.v.c.t.Helper()
	release := r.v.controller.hold("ReleaseRuntimeBinding", beforeTheCall, nil)
	r.v.runtime.signal(syscall.SIGTERM)
	r.v.theRuntimeToldToStopDrains()
	closeouts.release()
	release.await(60 * time.Second)
	atTheRelease := r.commandsOfReviewers()
	release.release()
	if atTheRelease != oneResultAndNothingOut {
		r.v.c.t.Fatalf("when the Runtime asked to release its Session the reviewers' commands were stored as %+v; want %+v", atTheRelease, oneResultAndNothingOut)
	}
	if failed := r.v.runtime.awaitExit(60 * time.Second); failed {
		r.v.c.t.Fatal("the Runtime told to stop ended with a failure; want it to end clean after handing its Session over")
	}
	releases := r.v.controller.callsOf("ReleaseRuntimeBinding")
	if len(releases) != 1 || len(releases[0].answers) != 1 || decoded(r.v.c.t, releases[0].answers[0], &agentcontrollerv1.ReleaseRuntimeBindingResponse{}).GetHandoffId() == "" {
		r.v.c.t.Fatalf("the Runtime released its Session by %d calls; want one call answered with a handoff", len(releases))
	}
}

func TestAThreadWhoseIdleWriteHadNoKnownAnswerIsReadAgainOnlyOnceTheCommandOfItsReviewerHoldsItsResult(t *testing.T) {
	besideOtherTests(t)
	r := commandsUnderReview(t)
	command := r.reviewed("sudo make")
	closeouts := r.aReviewersCommandWillBeStoredWithNoCloseoutReachingAgentController(command)
	r.loses(3, "FinishIdle", beforeItsAnswer, nil)
	r.asks("sums up", reviewWithNoDecision, providerReplyEvent{Type: "text", Text: "Stopped."})
	r.replies("do it", command)
	r.theReviewersCommandIsStoredAndItsCloseoutIsHeld(closeouts)
	read := r.v.controller.hold("LoadContext", beforeTheCall, nil)
	r.v.provider.reached("sums up", "finished", 60*time.Second)
	r.beginsWithTheCalls("FinishIdle", nil, lostAfter(1), lostAfter(1), lostAfter(1))
	r.isCalled("FinishIdle", nil, lostAfter(1), lostAfter(1), lostAfter(1))
	closeouts.release()
	read.await(60 * time.Second)
	atTheRead := r.commandsOfReviewers()
	read.release()
	if atTheRead != oneResultAndNothingOut {
		t.Fatalf("when the thread was read again the reviewers' commands were stored as %+v; want %+v", atTheRead, oneResultAndNothingOut)
	}
	r.v.c.awaitIdle(r.v.key, r.session, 1)
	r.v.c.eventually("the second read of the thread is answered", 30*time.Second, func() (bool, string) {
		reads := r.wasCalled("LoadContext", nil)
		return slices.Equal(reads, []string{answeredOnce, answeredOnce}), fmt.Sprint(reads)
	})
	r.holdsTheOneResultOfItsReviewer("after the thread was read again")
}

func TestARuntimeToldToStopReleasesItsSessionOnlyOnceTheCommandOfItsReviewerHoldsItsResult(t *testing.T) {
	besideOtherTests(t)
	r := commandsUnderReview(t)
	command := r.reviewed("sudo make")
	closeouts := r.aReviewersCommandWillBeStoredWithNoCloseoutReachingAgentController(command)
	r.asks("sums up", reviewWithNoDecision, providerReplyEvent{Type: "text", Text: "Stopped."})
	r.replies("do it", command)
	r.theReviewersCommandIsStoredAndItsCloseoutIsHeld(closeouts)
	r.v.provider.reached("sums up", "finished", 60*time.Second)
	r.v.c.awaitIdle(r.v.key, r.session, 1)
	r.handsItsSessionOverOnceTheReviewersCommandHoldsItsResult(closeouts)
	r.holdsTheOneResultOfItsReviewer("after the Session was handed over")
}

func (r *reviewedCommands) theRuntimeRecorded(event string) int {
	r.v.c.t.Helper()
	recorded := 0
	for _, record := range r.v.c.logRecords(relayedRuntime) {
		if record["msg"] == event {
			recorded++
		}
	}
	return recorded
}

func TestARuntimeToldToStopThatCannotSettleTheCommandOfItsReviewerInItsDrainTimeEndsWithAFailureAndTheRepairSettlesTheCommandOnce(t *testing.T) {
	besideOtherTests(t)
	r := commandsUnderReview(t, "TETRAL_RUNTIME_DRAIN_TIMEOUT_MS=2000")
	command := r.reviewed("sudo make")
	closeouts := r.aReviewersCommandWillBeStoredWithNoCloseoutReachingAgentController(command)
	r.asks("sums up", reviewWithNoDecision, providerReplyEvent{Type: "text", Text: "Stopped."})
	r.replies("do it", command)
	r.theReviewersCommandIsStoredAndItsCloseoutIsHeld(closeouts)
	r.v.provider.reached("sums up", "finished", 60*time.Second)
	r.v.c.awaitIdle(r.v.key, r.session, 1)
	r.v.runtime.signal(syscall.SIGTERM)
	failed := r.v.runtime.awaitExit(60 * time.Second)
	releases, timedOut, atTheExit := len(r.v.controller.callsOf("ReleaseRuntimeBinding")), r.theRuntimeRecorded("shutdown_drain_timeout"), r.commandsOfReviewers()
	if !failed || releases != 0 || timedOut != 1 || atTheExit != oneCommandWithNoResult {
		t.Fatalf("the Runtime ended with a failure: %t, after %d releases and %d records of a drain past its time, with the reviewers' commands stored as %+v; want a failure, no release, one record and %+v",
			failed, releases, timedOut, atTheExit, oneCommandWithNoResult)
	}
	r.v.c.eventually("the repair of the lost Runtime has taken the Session's binding", 90*time.Second, func() (bool, string) {
		_, bound := r.v.c.binding(r.session)
		return !bound, fmt.Sprint(bound)
	})
	r.holdsTheOneResultOfItsReviewer("after the repair of the Runtime that stopped")

	r.asks("goes on", "go on", providerReplyEvent{Type: "text", Text: "Fine."})
	r.v.startRuntime()
	r.v.c.sendMessage(r.v.key, r.session, "go on")
	r.v.provider.reached("goes on", "finished", 60*time.Second)
	r.v.c.awaitIdle(r.v.key, r.session, 2)
	if _, bound := r.v.c.binding(r.session); !bound {
		t.Fatal("the Session that went on holds no binding; want it bound to the Runtime that was started")
	}
	r.v.killRuntime()
	r.v.c.eventually("the repair of the killed Runtime has taken the Session's binding", 90*time.Second, func() (bool, string) {
		_, bound := r.v.c.binding(r.session)
		return !bound, fmt.Sprint(bound)
	})
	r.holdsTheOneResultOfItsReviewer("after the repair of a second Runtime")
}

func TestARuntimeToldToStopWhoseReleaseHasNoAnswerEndsWithAFailureAndKeepsTheOneResultOfItsReviewersCommand(t *testing.T) {
	besideOtherTests(t)
	r := commandsUnderReview(t)
	command := r.reviewed("sudo make")
	closeouts := r.aReviewersCommandWillBeStoredWithNoCloseoutReachingAgentController(command)
	r.asks("sums up", reviewWithNoDecision, providerReplyEvent{Type: "text", Text: "Stopped."})
	r.replies("do it", command)
	r.theReviewersCommandIsStoredAndItsCloseoutIsHeld(closeouts)
	r.v.provider.reached("sums up", "finished", 60*time.Second)
	r.v.c.awaitIdle(r.v.key, r.session, 1)
	closeouts.release()
	r.theCloseoutIsAnswered()
	releases := r.v.controller.holdEvery("ReleaseRuntimeBinding", nil)
	r.v.runtime.signal(syscall.SIGTERM)
	releases.await(60 * time.Second)
	failed := r.v.runtime.awaitExit(90 * time.Second)
	answered := 0
	for _, release := range r.v.controller.callsOf("ReleaseRuntimeBinding") {
		answered += len(release.answers)
	}
	incomplete, timedOut := r.theRuntimeRecorded("runtime_binding_handoff_incomplete"), r.theRuntimeRecorded("shutdown_drain_timeout")
	if !failed || answered != 0 || incomplete != 1 || timedOut != 0 {
		t.Fatalf("the Runtime ended with a failure: %t, with %d answered releases, %d records of a handoff that is incomplete and %d of a drain past its time; want a failure, no answered release, one record of the handoff and none of the drain",
			failed, answered, incomplete, timedOut)
	}
	r.v.c.eventually("the repair of the lost Runtime has taken the Session's binding", 90*time.Second, func() (bool, string) {
		_, bound := r.v.c.binding(r.session)
		return !bound, fmt.Sprint(bound)
	})
	r.holdsTheOneResultOfItsReviewer("after the repair of the Runtime whose release had no answer")
}

func TestAnArchivedSessionIsReleasedWithTheCommandOfItsReviewerSettledAndItsPlaceIsTakenByTheNextSession(t *testing.T) {
	t.Parallel()
	for _, closeout := range []string{"answered before the archive", "held until the Session is released"} {
		t.Run("with the closeout "+closeout, func(t *testing.T) {
			besideOtherTests(t)
			v := newRelayedConversationWithPlacesFor(t, 1, upkeepRunsEverySecond, "TETRAL_LOG_LEVEL=debug")
			c := v.c
			laptop := c.connectMachine(v.key, "laptop")
			session, computers := c.createSessionOn(v.key, c.createAgentWithTools(v.key, "judged", "auto"), onTheLaptop(laptop))
			r := &reviewedCommands{v: v, laptop: laptop, session: session, computer: computers[0]}
			command := r.reviewed("sudo make")
			closeouts := r.aReviewersCommandWillBeStoredWithNoCloseoutReachingAgentController(command)
			r.asks("sums up", reviewWithNoDecision, providerReplyEvent{Type: "text", Text: "Stopped."})
			r.replies("do it", command)
			r.theReviewersCommandIsStoredAndItsCloseoutIsHeld(closeouts)
			v.provider.reached("sums up", "finished", 60*time.Second)
			c.awaitIdle(v.key, session, 1)
			first, bound := c.binding(session)
			if !bound {
				t.Fatal("the Session that rests holds no binding; want the one place of the Runtime")
			}
			if closeout == "answered before the archive" {
				closeouts.release()
				r.theCloseoutIsAnswered()
			}

			c.archive(v.key, session)

			c.eventually("the archived Session is released and its Runtime has dropped it", 60*time.Second, func() (bool, string) {
				_, bound := c.binding(session)
				served := c.runtimeCalls(relayedRuntime)
				return !bound && slices.Contains(served, "CleanupSession OK"), fmt.Sprint(bound, served)
			})
			atTheRelease := r.commandsOfReviewers()
			closeouts.release()
			if atTheRelease != oneResultAndNothingOut {
				t.Fatalf("when the archived Session was released the reviewers' commands were stored as %+v; want %+v", atTheRelease, oneResultAndNothingOut)
			}
			next := c.createSession(v.key, v.agent)
			v.provider.answers("next", "a message of the next Session", "a reply to the next Session")
			c.sendMessage(v.key, next, "a message of the next Session")
			taken := c.awaitDelivered(next, 1, "runtime-1")
			c.awaitAnswered(v.key, next, "a message of the next Session", "a reply to the next Session")
			if taken.processID != first.processID || taken.generation <= first.generation {
				t.Fatalf("the next Session is bound as %+v; want the process of %+v at a later generation", taken, first)
			}
			r.holdsTheOneResultOfItsReviewer("after the place was taken by the next Session")
		})
	}
}

func TestAnArchivedSessionWhoseRuntimeIsLostBeforeItIsReleasedHoldsOneResultOfItsReviewersCommandAndItsPlaceIsTakenByTheNextSession(t *testing.T) {
	t.Parallel()
	for _, closeout := range []string{"answered before the archive", "held when the Runtime is lost"} {
		t.Run("with the closeout "+closeout, func(t *testing.T) {
			besideOtherTests(t)
			v := newRelayedConversationWithPlacesFor(t, 1, "TETRAL_AGENT_CONTROLLER_UPKEEP_INTERVAL=1h", "TETRAL_LOG_LEVEL=debug")
			c := v.c
			laptop := c.connectMachine(v.key, "laptop")
			session, computers := c.createSessionOn(v.key, c.createAgentWithTools(v.key, "judged", "auto"), onTheLaptop(laptop))
			r := &reviewedCommands{v: v, laptop: laptop, session: session, computer: computers[0]}
			command := r.reviewed("sudo make")
			closeouts := r.aReviewersCommandWillBeStoredWithNoCloseoutReachingAgentController(command)
			r.asks("sums up", reviewWithNoDecision, providerReplyEvent{Type: "text", Text: "Stopped."})
			r.replies("do it", command)
			r.theReviewersCommandIsStoredAndItsCloseoutIsHeld(closeouts)
			v.provider.reached("sums up", "finished", 60*time.Second)
			c.awaitIdle(v.key, session, 1)
			first, bound := c.binding(session)
			if !bound {
				t.Fatal("the Session that rests holds no binding; want the one place of the Runtime")
			}
			atTheLoss := oneCommandWithNoResult
			if closeout == "answered before the archive" {
				closeouts.release()
				r.theCloseoutIsAnswered()
				atTheLoss = oneResultAndNothingOut
			}

			c.archive(v.key, session)
			archived := c.count(`SELECT count(*) FROM sessions WHERE id = $1 AND lifecycle_state = 'archived'`, session)
			if still, bound := c.binding(session); archived != 1 || !bound || still != first || r.commandsOfReviewers() != atTheLoss {
				t.Fatalf("the Session is stored as archived %d times and bound as %+v (%t) with the reviewers' commands stored as %+v; want it archived and still bound as %+v with %+v when its Runtime is lost", archived, still, bound, r.commandsOfReviewers(), first, atTheLoss)
			}
			v.killRuntime()
			v.startRuntime()

			c.eventually("the lost process is retired and the archived Session holds no binding", 60*time.Second, func() (bool, string) {
				_, bound := c.binding(session)
				return c.processRetired(first.processID) && !bound, fmt.Sprint(bound)
			})
			afterTheLoss := r.commandsOfReviewers()
			if served := c.runtimeCalls(relayedRuntime); slices.Contains(served, "CleanupSession OK") {
				t.Fatalf("the Runtime was told to drop the Session (%q); want the archived Session's binding ended by the loss of its Runtime alone", served)
			}
			if afterTheLoss != oneResultAndNothingOut {
				t.Fatalf("once the archived Session's lost Runtime was repaired the reviewers' commands were stored as %+v; want %+v", afterTheLoss, oneResultAndNothingOut)
			}
			closeouts.release()
			next := c.createSession(v.key, v.agent)
			v.provider.answers("next", "a message of the next Session", "a reply to the next Session")
			c.sendMessage(v.key, next, "a message of the next Session")
			taken := c.awaitDelivered(next, 1, "runtime-1")
			c.awaitAnswered(v.key, next, "a message of the next Session", "a reply to the next Session")
			if taken.processID == first.processID {
				t.Fatalf("the next Session is bound as %+v; want the one place of the process that came after %+v", taken, first)
			}
			if _, bound := c.binding(session); bound {
				t.Fatal("the archived Session is bound again after the next Session took the place")
			}
			r.holdsTheOneResultOfItsReviewer("after the place was taken by the next Session")
		})
	}
}

func TestAThreadIsKeptInMemoryForTheCleanupOfAReviewBesideItsFirstAloneAndIsDroppedOnceThatCleanupIsAnswered(t *testing.T) {
	besideOtherTests(t)
	r := commandsUnderReview(t, "TETRAL_RUNTIME_THREAD_IDLE_MS=600", "TETRAL_RUNTIME_THREAD_SWEEP_INTERVAL_MS=150")
	v, c := r.v, r.v.c
	commands := []map[string]any{r.reviewed("make first"), r.reviewed("make second")}
	for i, looks := range []string{"cat first.mk", "cat second.mk"} {
		v.provider.expect(providerExpectation{ID: "looks at " + looks, Route: reviewerRoute, Credential: openaiPlatformKey, Review: &providerReview{Action: quoted(commands[i])},
			Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{callOf("exec_command", map[string]any{"cmd": looks})}}})
		r.loses(3, "WriteEvent", beforeItsAnswer, declaring(looks))
	}
	beside := func(request []byte) bool { return bytes.Contains(request, []byte("thrd_aprv_sidecar_")) }
	ofTheFirst := func(request []byte) bool { return !beside(request) }
	first := v.controller.holdEvery(closeoutOfReview, ofTheFirst)
	defer first.release()
	second := v.controller.holdEvery(closeoutOfReview, beside)
	defer second.release()
	r.asks("sums up", reviewWithNoDecision, providerReplyEvent{Type: "text", Text: "Stopped."})
	r.replies("do both", commands...)
	first.await(60 * time.Second)
	second.await(60 * time.Second)
	v.provider.reached("sums up", "finished", 60*time.Second)
	c.awaitIdle(v.key, r.session, 1)
	if besides, stored := len(v.controller.callsOf("EnsureApprovalReviewerSidecar")), r.commandsOfReviewers(); besides != 1 || stored != (reviewersCommands{withNoResult: 2}) {
		t.Fatalf("with both closeouts held %d reviews were set beside the first and the reviewers' commands are stored as %+v; want one review beside the first and two commands with no result", besides, stored)
	}

	first.release()
	c.eventually("the closeout of the first review's command is answered and the one beside it is still held", 60*time.Second, func() (bool, string) {
		ends := r.wasCalled(closeoutOfReview, ofTheFirst)
		stored := r.commandsOfReviewers()
		return len(ends) > 0 && ends[len(ends)-1] == answeredOnce && stored == (reviewersCommands{withNoResult: 1, results: 1}), fmt.Sprint(ends, stored)
	})
	later := c.createSession(v.key, v.agent)
	v.provider.answers("rests later", "a message of a Session that rests later", "a reply to it")
	c.sendMessage(v.key, later, "a message of a Session that rests later")
	c.awaitAnswered(v.key, later, "a message of a Session that rests later", "a reply to it")
	c.eventually("at most one thread is kept in memory", 60*time.Second, func() (bool, string) {
		kept := c.measured(runtimeMetrics, "runtime_active_threads")
		return kept <= 1, fmt.Sprint(kept)
	})
	kept := c.measured(runtimeMetrics, "runtime_active_threads")
	withNoResult := c.count("SELECT count(*) FROM session_tool_calls WHERE session_id = $1 AND session_thread_id LIKE 'thrd_aprv_sidecar_%' AND result_event_id IS NULL", r.session)
	stored := r.commandsOfReviewers()
	v.provider.answers("is read again", "another message of the Session that rested later", "another reply to it")
	c.sendMessage(v.key, later, "another message of the Session that rested later")
	c.awaitAnswered(v.key, later, "a message of a Session that rests later", "a reply to it", "another message of the Session that rested later", "another reply to it")
	if readsOfTheLater := len(v.loadsOf(later)); kept != 1 || readsOfTheLater != 2 || withNoResult != 1 || stored != (reviewersCommands{withNoResult: 1, results: 1}) {
		t.Fatalf("with the cleanup of the review beside the first still held, %v threads were kept in memory, the thread of the Session that rested later was read %d times, %d commands of the review beside the first had no result and the reviewers' commands were stored as %+v; want one thread kept, which is not that of the later Session since that one was dropped and read again, for the one command that still has no result",
			kept, readsOfTheLater, withNoResult, stored)
	}

	second.release()
	c.awaitNoThreadInMemory()
	r.nothingOfAReviewIsLeftOpen()
	if stored := r.commandsOfReviewers(); stored != (reviewersCommands{results: 2}) {
		t.Fatalf("once both closeouts were answered the reviewers' commands are stored as %+v; want two results and no command with none", stored)
	}
	r.laptop.wasSentNoOtherTool()
}

func TestAChildThatFailsLeavesTheCommandOfItsReviewerWithOneResultAndItsParentToldOnceAndItsSiblingAtWork(t *testing.T) {
	t.Parallel()
	for _, closeout := range []string{"answered before the child fails", "held until the child has failed"} {
		t.Run("with the closeout "+closeout, func(t *testing.T) {
			besideOtherTests(t)
			v := newRelayedConversation(t)
			c := v.c
			laptop := c.connectMachine(v.key, "laptop")
			session, computers := c.createSessionOn(v.key, c.createAgentAs(v.key, withToolsAndSubAgents("lead", "auto")), onTheLaptop(laptop))
			r := &reviewedCommands{v: v, laptop: laptop, session: session, computer: computers[0]}
			command := r.reviewed("sudo make")
			closeouts := r.aReviewersCommandWillBeStoredWithNoCloseoutReachingAgentController(command)
			r.asThread("main", "opens", "split the work", calls(spawn("fresh", map[string]any{"fork_turns": "none"}), spawn("other", map[string]any{"fork_turns": "none"})))
			r.asThread("main", "opened", "do the part of fresh", textReply("Opened."))
			r.asThread("fresh", "fresh acts", "do the part of fresh", calls(callOf("exec_command", command)))
			v.provider.expect(providerExpectation{ID: "fresh is refused", Thread: "fresh", Contains: reviewWithNoDecision, Held: true,
				Answer: providerAnswer{Kind: "error", Status: 400, Message: "request refused"}})
			v.provider.expect(providerExpectation{ID: "other works", Thread: "other", Contains: "do the part of other", Held: true, Answer: textReply("Done by other.")})
			r.asThread("main", "hears of the failure", "Agent errored", textReply("Noted."))
			r.asThread("main", "hears of the other", "Done by other.", textReply("Good."))
			c.sendMessage(v.key, session, "split the work")
			r.theReviewersCommandIsStoredAndItsCloseoutIsHeld(closeouts)
			v.provider.reached("fresh is refused", "arrived", 60*time.Second)
			v.provider.reached("other works", "arrived", 60*time.Second)
			v.provider.reached("opened", "finished", 60*time.Second)
			first, bound := c.binding(session)
			if !bound {
				t.Fatal("the Session whose children work holds no binding")
			}
			if closeout == "answered before the child fails" {
				closeouts.release()
				r.theCloseoutIsAnswered()
			}

			v.provider.release("fresh is refused")

			v.provider.reached("hears of the failure", "finished", 60*time.Second)
			told := strings.Count(r.mails(), "Agent errored")
			held, stillBound := c.binding(session)
			if children := c.storedChildren(session); children != "fresh failed, other running" || told != 1 || !stillBound || held != first {
				t.Fatalf("after the child failed the children are stored as %q, the parent was told %d times and the Session is bound as %+v (%t); want fresh failed, other running, one telling and the binding %+v",
					children, told, held, stillBound, first)
			}
			if closeout == "held until the child has failed" {
				if got := r.commandsOfReviewers(); got != oneCommandWithNoResult {
					t.Fatalf("with its closeout still held after the child failed the reviewers' commands are stored as %+v; want %+v", got, oneCommandWithNoResult)
				}
			}
			v.provider.release("other works")
			v.provider.reached("hears of the other", "finished", 60*time.Second)
			c.awaitRest(v.key, session)
			if children := c.storedChildren(session); children != "fresh failed, other idle" {
				t.Fatalf("after the sibling ended its turn the children are stored as %q; want fresh failed, other idle", children)
			}
			r.handsItsSessionOverOnceTheReviewersCommandHoldsItsResult(closeouts)
			if got, told := r.commandsOfReviewers(), strings.Count(r.mails(), "Agent errored"); got != oneResultAndNothingOut || told != 1 {
				t.Fatalf("after the Session was handed over the reviewers' commands are stored as %+v and the parent was told %d times; want %+v and one telling", got, told, oneResultAndNothingOut)
			}
			r.laptop.wasSentNoOtherTool()
			r.nothingOfAReviewIsLeftOpen()
		})
	}
}

func TestAThreadWhoseReplyEndsForGoodWhileAWriteOfItsReviewersReplyHasNoAnswerEndsThatReviewAtOnceAndDeclaresAndRecordsNothing(t *testing.T) {
	t.Parallel()
	for _, block := range []string{"a text", "a thought", "a command"} {
		t.Run("of "+block, func(t *testing.T) {
			besideOtherTests(t)
			r := commandsUnderReview(t)
			v, c, session := r.v, r.v.c, r.session
			c.expectsErrors("agent-controller", "runtime_declaration_rejected")
			command := r.reviewed("sudo make")
			var reply []providerReplyEvent
			written := declaring("cat Makefile")
			switch block {
			case "a text":
				reply = append(reply, providerReplyEvent{Type: "text", Text: "Review block."})
				written = func(request []byte) bool { return bytes.Contains(request, []byte("Review block.")) }
			case "a thought":
				reply = append(reply, providerReplyEvent{Type: "reasoning", Text: "Reading."})
				written = recordOf("agent.thinking")
			}
			reply = append(reply, callOf("exec_command", map[string]any{"cmd": "cat Makefile"}))
			write := v.controller.hold("WriteEvent", beforeItsAnswer, written)
			v.provider.expect(providerExpectation{ID: "review", Route: reviewerRoute, Credential: openaiPlatformKey, Review: &providerReview{Action: quoted(command)},
				Answer: providerAnswer{Kind: "reply", Events: reply, PauseAfterToolCalls: 1}})
			events := []providerReplyEvent{callOf("exec_command", command)}
			for i := range 4096 {
				events = append(events, providerReplyEvent{Type: "text", Text: fmt.Sprintf("word %d", i)})
			}
			events = append(events, callOf("exec_command", r.free("make more")))
			v.provider.expect(providerExpectation{ID: "burst", Route: "anthropic-messages", Contains: "read all", Answer: providerAnswer{Kind: "reply", Events: events, PauseAfterToolCalls: 1}})
			r.streams = len(r.agentStreams())
			c.sendMessage(v.key, session, "read all")
			write.await(60 * time.Second)
			if streams := r.reviewerStreams(); len(streams) != 1 || streams[0].ended {
				t.Fatalf("with the write of %s held the reviewer has %d streams; want its one stream still open", block, len(streams))
			}
			v.provider.release("burst")
			r.theReplyIsReadToItsEnd()
			frames := r.frames(r.streams)
			if len(frames) != 4097 || frames[len(frames)-1] != "provider_error provider_stream_limit_exceeded retryable=false" {
				t.Fatalf("the reply of the thread ended after %d frames with %q; want 4097 frames, the last an error that ends it for good", len(frames), frames[len(frames)-1])
			}
			v.provider.reached("review", "disconnected", 30*time.Second)
			if writes := r.wasCalled("WriteEvent", written); !slices.Equal(writes, []string{"unanswered"}) {
				t.Fatalf("when the reviewer's request was dropped the write of %s had ended as %q; want it still without its answer", block, writes)
			}
			write.release()
			c.eventually("the thread is terminated", 60*time.Second, func() (bool, string) {
				shown := transcript(c.sessionEvents(v.key, session))
				return slices.Contains(shown, "session.status_terminated"), strings.Join(shown, ",")
			})
			c.eventually("the write is answered", 30*time.Second, func() (bool, string) {
				writes := r.wasCalled("WriteEvent", written)
				return len(writes) > 0 && !slices.Contains(writes, "unanswered"), fmt.Sprint(writes)
			})
			declared := c.count(`SELECT count(*) FROM session_tool_calls call JOIN session_threads thread ON thread.id = call.session_thread_id
				WHERE call.session_id = $1 AND thread.role <> 'approval_reviewer'`, session)
			recorded := c.count(`SELECT count(*) FROM session_events WHERE session_id = $1 AND type LIKE 'approval_review.%'`, session)
			want := reviewersCommands{}
			if block == "a command" {
				want = oneResultAndNothingOut
			}
			if got := r.commandsOfReviewers(); declared != 0 || recorded != 0 || got != want {
				t.Fatalf("the terminated thread declared %d calls, %d records of a review were written and the reviewers' commands are stored as %+v; want none, none and %+v", declared, recorded, got, want)
			}
			r.laptop.wasSentNoOtherTool()
			r.nothingOfAReviewIsLeftOpen()
		})
	}
}
