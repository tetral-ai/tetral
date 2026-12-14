package integration

import (
	"fmt"
	"reflect"
	"strings"
	"syscall"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

func denial(rationale string) map[string]any {
	return map[string]any{"type": "approval_review.decision", "outcome": "deny", "risk_level": "high", "user_authorization": "unknown", "rationale": rationale}
}

func allowedAndNeverDeclared() map[string]any {
	return map[string]any{"type": "approval_review.decision", "outcome": "allow", "risk_level": "low", "user_authorization": "unknown", "rationale": "Builds what the user asked for.", neverDeclared: true}
}

func limitReached() map[string]any {
	return map[string]any{"type": "approval_review.failure", "failure_kind": "runtime_failure", "message": denialLimitReached}
}

func (r *reviewedCommands) hasTheResults(want ...string) {
	r.v.c.t.Helper()
	if got := r.results(); !reflect.DeepEqual(got, want) {
		r.v.c.t.Fatalf("the commands have the results\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

func (r *reviewedCommands) isJudged(want ...string) {
	r.v.c.t.Helper()
	if got := r.evaluations(); !reflect.DeepEqual(got, want) {
		r.v.c.t.Fatalf("the commands were judged %q; want %q", got, want)
	}
}

func (r *reviewedCommands) theRuntimeIsKilledAndStartedAgain() {
	r.v.c.t.Helper()
	r.v.killRuntime()
	r.v.startRuntime()
}

func TestTheDenialsOfARunAreCountedAcrossAKilledRuntime(t *testing.T) {
	besideOtherTests(t)
	r := commandsUnderReview(t)
	first, second, third, fourth, fifth := r.reviewed("sudo make first"), r.reviewed("sudo make second"), r.reviewed("sudo make third"), r.reviewed("sudo make fourth"), r.reviewed("sudo make fifth")
	r.willBeAnswered(first, denying("First."))
	r.willBeAnswered(second, denying("Second."))
	awaited := r.willBeJudged(third, allowing())
	r.replies("do it", first, second, third)
	r.v.provider.reached(awaited.id, "arrived", 30*time.Second)
	r.hasTheRecords(denial("First."), denial("Second."))

	r.asks("asked again", "Second.", callOf("exec_command", fourth))
	r.willBeAnswered(fourth, denying("Third."))
	r.asks("after the third denial", "Third.", callOf("exec_command", fifth))
	r.asks("at the end of the run", denialLimitReached, providerReplyEvent{Type: "text", Text: "Stopped."})
	r.theRuntimeIsKilledAndStartedAgain()
	r.v.provider.reached("at the end of the run", "finished", 90*time.Second)
	r.v.c.awaitIdle(r.v.key, r.session, 1)
	r.laptop.wasSentNoOtherTool()
	r.reviewerIsAsked(4)
	r.hasTheResults("error "+deniedBecause("exec_command", "First."), "error "+deniedBecause("exec_command", "Second."), "error "+deniedBecause("exec_command", "Third."), "error "+failedReview(denialLimitReached))
	r.isJudged(judgedTooRisky, judgedTooRisky, judgedTooRisky, judgedWithNoVerdict)
	r.hasTheRecords(denial("First."), denial("Second."), denial("Third."), limitReached())
}

func TestADenialDeclaredBeforeTheRuntimeIsKilledKeepsItsTextAndCountsInTheRun(t *testing.T) {
	besideOtherTests(t)
	r := commandsUnderReview(t)
	first, second, third, fourth := r.reviewed("sudo make first"), r.reviewed("sudo make second"), r.reviewed("sudo make third"), r.reviewed("sudo make fourth")
	r.willBeAnswered(first, denying("First."))
	r.willBeAnswered(second, denying("Second."))
	r.willBeAnswered(third, denying("Third."))
	settled := 0
	owed := r.v.controller.hold("SettleToolResult", beforeTheCall, func([]byte) bool {
		settled++
		return settled == 3
	})
	r.replies("do it", first, second, third)
	owed.await(30 * time.Second)
	r.isJudged(judgedTooRisky, judgedTooRisky, judgedTooRisky)
	r.hasTheResults("error "+deniedBecause("exec_command", "First."), "error "+deniedBecause("exec_command", "Second."))
	r.asks("asked again", "Third.", callOf("exec_command", fourth))
	r.asks("at the end of the run", denialLimitReached, providerReplyEvent{Type: "text", Text: "Stopped."})
	r.v.killRuntime()
	owed.lose()
	r.v.startRuntime()
	r.v.provider.reached("at the end of the run", "finished", 90*time.Second)
	r.v.c.awaitIdle(r.v.key, r.session, 1)
	r.laptop.wasSentNoOtherTool()
	r.reviewerIsAsked(3)
	r.hasTheResults("error "+deniedBecause("exec_command", "First."), "error "+deniedBecause("exec_command", "Second."), "error "+deniedBecause("exec_command", "Third."), "error "+failedReview(denialLimitReached))
	r.isJudged(judgedTooRisky, judgedTooRisky, judgedTooRisky, judgedWithNoVerdict)
	r.hasTheRecords(denial("First."), denial("Second."), denial("Third."), limitReached())
}

func TestARecordOfADenialWhoseCallWasNeverDeclaredDoesNotCountInTheRunAndTheCallIsReviewedAgain(t *testing.T) {
	besideOtherTests(t)
	r := commandsUnderReview(t, "TETRAL_RUNTIME_APPROVAL_REVIEW_MAX_DENIALS_PER_TURN=1")
	first, second := r.reviewed("sudo make first"), r.reviewed("sudo make second")
	r.willBeAnswered(first, denying("Before the loss."))
	declaration := r.v.controller.hold("WriteEvent", beforeTheCall, func(request []byte) bool {
		return decoded(t, request, &agentcontrollerv1.WriteEventRequest{}).GetToolDeclaration().GetEvaluatedPermission() == "deny"
	})
	r.replies("do it", first)
	declaration.await(30 * time.Second)
	lost := denial("Before the loss.")
	lost[neverDeclared] = true
	r.hasTheRecords(lost)
	if declared := r.evaluations(); len(declared) != 0 {
		t.Fatalf("before the Runtime is killed %q is declared; want the record alone", declared)
	}

	r.asks("asked again", "do it", callOf("exec_command", first))
	r.willBeAnswered(first, denying("After the loss."))
	r.asks("after the denial", "After the loss.", callOf("exec_command", second))
	r.asks("at the end of the run", denialLimitReached, providerReplyEvent{Type: "text", Text: "Stopped."})
	r.v.killRuntime()
	declaration.lose()
	r.v.startRuntime()
	r.v.provider.reached("at the end of the run", "finished", 90*time.Second)
	r.v.c.awaitIdle(r.v.key, r.session, 1)
	r.laptop.wasSentNoOtherTool()
	r.reviewerIsAsked(2)
	r.hasTheResults("error "+deniedBecause("exec_command", "After the loss."), "error "+failedReview(denialLimitReached))
	r.isJudged(judgedTooRisky, judgedWithNoVerdict)
	lost = denial("Before the loss.")
	lost[neverDeclared] = true
	r.hasTheRecords(lost, denial("After the loss."), limitReached())
}

func (r *reviewedCommands) nothingOfAReviewIsLeftOpen() {
	r.v.c.t.Helper()
	open := []int{
		r.v.c.count("SELECT count(*) FROM session_model_requests WHERE session_id = $1 AND state = 'open'", r.session),
		r.v.c.count("SELECT count(*) FROM session_tool_calls WHERE session_id = $1 AND result_event_id IS NULL", r.session),
		r.v.c.count("SELECT count(*) FROM session_runtime_inbox WHERE session_id = $1 AND input_kind = 'approval_review' AND status NOT IN ('committed', 'cancelled')", r.session),
	}
	if !reflect.DeepEqual(open, []int{0, 0, 0}) {
		r.v.c.t.Fatalf("the Session holds %v open model requests, calls with no result and inputs of a review that are neither committed nor cancelled; want none of each", open)
	}
}

func recordOf(kind string) func(request []byte) bool {
	return func(request []byte) bool {
		var write agentcontrollerv1.WriteEventRequest
		return proto.Unmarshal(request, &write) == nil && write.GetEventType() == kind
	}
}

func TestADenialAtTheDeadlineDeclaredBeforeTheRuntimeIsKilledIsWrittenOnceWithTheDeadlinesText(t *testing.T) {
	besideOtherTests(t)
	r := commandsUnderReview(t, reviewsEndAfterTwoSeconds)
	command := r.reviewed("sudo make")
	r.willBeJudged(command, allowing())
	owed := r.v.controller.hold("SettleToolResult", beforeTheCall, nil)
	r.replies("do it", command)
	owed.await(30 * time.Second)
	r.isJudged(judgedWithNoVerdict)
	r.hasTheResults()
	r.asks("asked again", "did not finish before its deadline", providerReplyEvent{Type: "text", Text: "Stopped."})
	r.v.killRuntime()
	owed.lose()
	r.v.startRuntime()
	again := r.v.provider.reached("asked again", "finished", 90*time.Second).asked(t)
	r.v.c.awaitIdle(r.v.key, r.session, 1)
	r.laptop.wasSentNoOtherTool()
	r.reviewerIsAsked(1)
	r.hasTheResults("error " + pastTheDeadline)
	if got, want := timeless(again.history), with(saidSoFar, "assistant: calls exec_command "+quoted(command), "user: result of exec_command failed "+quoted(pastTheDeadline),
		"user: The previous response stopped before it was complete."); !reflect.DeepEqual(got, want) {
		t.Fatalf("the request after the recovery asked the model with\n%s\nwant the call and the deadline's text once\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	r.isJudged(judgedWithNoVerdict)
	r.hasTheRecords(map[string]any{"type": "approval_review.failure", "failure_kind": "timeout", "message": "approval review did not finish before its deadline"})
	r.nothingOfAReviewIsLeftOpen()
}

func TestARuntimeKilledWhileTheReviewersCommandRunsLeavesNothingOpenAndTheCommandIsReviewedAgain(t *testing.T) {
	besideOtherTests(t)
	r := commandsUnderReview(t)
	command := r.reviewed("sudo make")
	r.v.provider.expect(providerExpectation{ID: "looks first", Route: reviewerRoute, Credential: openaiPlatformKey, Review: &providerReview{Action: quoted(command)},
		Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{callOf("exec_command", map[string]any{"cmd": "cat Makefile"})}}})
	r.replies("do it", command)
	looked := r.laptop.nextTool(30 * time.Second)
	r.reviews++
	r.asks("asked again", "do it", callOf("exec_command", command))
	r.willBeAnswered(command, allowing())
	r.v.killRuntime()
	r.v.startRuntime()
	if cancelled := r.laptop.nextTool(60 * time.Second); cancelled.kind != "tool.cancel" || cancelled.payload["task_id"] != looked.payload["task_id"] {
		t.Fatalf("after the Runtime was killed the machine was sent %s of the task %v; want the cancel of the reviewer's command, the task %v", cancelled.kind, cancelled.payload["task_id"], looked.payload["task_id"])
	}
	allowed := r.atTheMachine(60*time.Second, "sudo make")
	r.endsAndIsSummedUp(allowed, "built", with(saidSoFar, "user: The previous response stopped before it was complete.",
		"assistant: calls exec_command "+quoted(command), "user: result of exec_command "+quoted(ran("built")))...)
	r.shows("at the end", with(with(readSoFar, "span.model_request_end is_error=true", "session.status_rescheduled", "span.model_request_start",
		"agent.tool_use exec_command allow", "span.model_request_end is_error=false", "agent.tool_result ok "+ran("built")), summedUp...)...)
	r.hasTheRecords(map[string]any{"type": "approval_review.decision", "outcome": "allow", "risk_level": "low", "user_authorization": "unknown", "rationale": "Builds what the user asked for."})
	if calls := r.v.c.count("SELECT count(*) FROM session_tool_calls call JOIN session_threads thread ON thread.id = call.session_thread_id WHERE call.session_id = $1 AND thread.role = 'approval_reviewer' AND call.result_event_id IS NOT NULL", r.session); calls != 1 {
		t.Fatalf("%d commands of a reviewer have a result; want the one of the killed review, closed by the repair", calls)
	}
	r.nothingOfAReviewIsLeftOpen()
}

func TestAnInterruptWhileTheRecordOfAnAllowedReviewIsBeingWrittenLeavesTheCommandUndeclaredAndUnrun(t *testing.T) {
	besideOtherTests(t)
	r := commandsUnderReview(t)
	toRuntime := r.v.reachTheRuntimeThroughARelay()
	command := r.reviewed("sudo make")
	r.willBeAnswered(command, allowing())
	record := r.v.controller.hold("WriteEvent", beforeItsAnswer, recordOf("approval_review.decision"))
	r.replies("do it", command)
	record.await(30 * time.Second)
	r.v.c.interrupt(r.v.key, r.session)
	r.v.c.eventually("the Runtime has answered the interrupt", 30*time.Second, func() (bool, string) {
		interrupts := toRuntime.callsOf("Interrupt")
		return len(interrupts) == 1 && len(interrupts[0].answers) == 1, ""
	})
	record.release()
	r.v.c.awaitIdle(r.v.key, r.session, 1)
	r.laptop.wasSentNoOtherTool()
	r.shows("after the interrupt", with(readSoFar, "user.interrupt", "span.model_request_end is_error=true", "session.status_idle end_turn")...)
	r.hasTheRecords(allowedAndNeverDeclared())
	r.isJudged()
	r.reviewerIsAsked(1)
	r.nothingOfAReviewIsLeftOpen()
}

func TestAReplyThatTheGatewayEndsForGoodWhileTheRecordOfAnAllowedReviewIsBeingWrittenLeavesTheCommandUndeclaredAndUnrun(t *testing.T) {
	besideOtherTests(t)
	r := commandsUnderReview(t)
	r.v.c.expectsErrors("agent-controller", "runtime_declaration_rejected")
	command := r.reviewed("sudo make")
	r.willBeAnswered(command, allowing())
	record := r.v.controller.hold("WriteEvent", beforeItsAnswer, recordOf("approval_review.decision"))
	const blocks = 4096
	events := []providerReplyEvent{callOf("exec_command", command)}
	for word := range blocks {
		events = append(events, providerReplyEvent{Type: "text", Text: fmt.Sprintf("word %d", word)})
	}
	r.v.provider.expect(providerExpectation{ID: "burst", Route: "anthropic-messages", Contains: "read all", Answer: providerAnswer{Kind: "reply", Events: events, PauseAfterToolCalls: 1}})
	r.streams = len(r.agentStreams())
	r.v.c.sendMessage(r.v.key, r.session, "read all")
	record.await(30 * time.Second)
	r.v.provider.release("burst")
	r.theReplyIsReadToItsEnd()
	if got := r.frames(r.streams); got[len(got)-1] != "provider_error provider_stream_limit_exceeded retryable=false" {
		t.Fatalf("the Gateway's last frame is %q; want its own final failure", got[len(got)-1])
	}
	record.release()
	r.v.c.eventually("the Gateway's final failure has ended the thread", 30*time.Second, func() (bool, string) {
		shown := transcript(r.v.c.sessionEvents(r.v.key, r.session))
		return shown[len(shown)-1] == "session.status_terminated", shown[len(shown)-1]
	})
	r.laptop.wasSentNoOtherTool()
	r.hasTheRecords(allowedAndNeverDeclared())
	r.isJudged()
	r.reviewerIsAsked(1)
	r.nothingOfAReviewIsLeftOpen()
}

func TestARuntimeToldToStopWaitsForTheReviewItAwaitsAndHandsTheThreadOverWithTheDenialStored(t *testing.T) {
	besideOtherTests(t)
	r := commandsUnderReview(t)
	command := r.reviewed("sudo make")
	awaited := r.willBeJudged(command, denying("Too risky."))
	r.replies("do it", command)
	r.isAskedAbout(awaited, numbered(saidBeforeTheCommands...)...)
	r.v.runtime.signal(syscall.SIGTERM)
	r.v.theRuntimeToldToStopDrains()
	if r.hasEnded(awaited) {
		t.Fatal("the review was ended by the stop; want it awaited to its answer")
	}
	r.answers(awaited)
	if failed := r.v.runtime.awaitExit(30 * time.Second); failed {
		t.Fatal("the Runtime told to stop ended with a failure; want it to end clean after handing its Session over")
	}
	releases := r.v.controller.callsOf("ReleaseRuntimeBinding")
	if len(releases) != 1 || len(releases[0].answers) != 1 {
		t.Fatalf("the Runtime released its Session by %d calls; want one answered call", len(releases))
	}
	handoff := decoded(t, releases[0].answers[0], &agentcontrollerv1.ReleaseRuntimeBindingResponse{}).GetHandoffId()
	tooRisky := deniedBecause("exec_command", "Too risky.")
	stored := with(readSoFar, "agent.tool_use exec_command deny", "agent.tool_result error "+tooRisky, "span.model_request_end is_error=false")
	r.shows("with no Runtime after the stop", stored...)
	r.hasTheRecords(denial("Too risky."))
	r.nothingOfAReviewIsLeftOpen()

	r.asks("after the handoff", "Too risky.", providerReplyEvent{Type: "text", Text: "Stopped."})
	r.v.startRuntime()
	r.v.provider.reached("after the handoff", "finished", 60*time.Second)
	r.v.c.awaitIdle(r.v.key, r.session, 1)
	r.laptop.wasSentNoOtherTool()
	if loads := r.v.loadsOf(r.session); len(loads) != 2 || handoff == "" || loads[1].GetHandoffId() != handoff {
		t.Fatalf("the thread was read by %v; want the second Runtime to read it under the handoff %q", loads, handoff)
	}
	r.shows("at the end", with(stored, "span.model_request_start", "agent.message Stopped.", "span.model_request_end is_error=false", "session.status_idle end_turn")...)
	r.hasTheRecords(denial("Too risky."))
	r.reviewerIsAsked(1)
	r.nothingOfAReviewIsLeftOpen()
}

func TestARuntimeToldToStopThatCannotEndAReviewInTimeLeavesItToTheRepairAndTheNextRuntimeHasTheCommandReviewedAgain(t *testing.T) {
	besideOtherTests(t)
	r := commandsUnderReview(t, "TETRAL_RUNTIME_DRAIN_TIMEOUT_MS=1000")
	command := r.reviewed("sudo make")
	awaited := r.willBeJudged(command, allowing())
	r.replies("do it", command)
	r.isAskedAbout(awaited, numbered(saidBeforeTheCommands...)...)
	r.asks("asked again", "do it", callOf("exec_command", command))
	r.willBeAnswered(command, allowing())
	r.v.runtime.signal(syscall.SIGTERM)
	if failed := r.v.runtime.awaitExit(30 * time.Second); !failed {
		t.Fatal("the Runtime that could not end its review in time ended clean; want it to end with a failure and claim no handoff")
	}
	r.v.provider.reached(awaited.id, "disconnected", 10*time.Second)
	if releases := r.v.controller.callsOf("ReleaseRuntimeBinding"); len(releases) != 0 {
		t.Fatalf("the Runtime released a Session by %d calls; want none for a Session whose step did not end", len(releases))
	}
	r.v.startRuntime()
	allowed := r.atTheMachine(90*time.Second, "sudo make")
	r.endsAndIsSummedUp(allowed, "built", with(saidSoFar, "user: The previous response stopped before it was complete.",
		"assistant: calls exec_command "+quoted(command), "user: result of exec_command "+quoted(ran("built")))...)
	r.shows("at the end", with(with(readSoFar, "span.model_request_end is_error=true", "session.status_rescheduled", "span.model_request_start",
		"agent.tool_use exec_command allow", "span.model_request_end is_error=false", "agent.tool_result ok "+ran("built")), summedUp...)...)
	r.hasTheRecords(map[string]any{"type": "approval_review.decision", "outcome": "allow", "risk_level": "low", "user_authorization": "unknown", "rationale": "Builds what the user asked for."})
	if got, want := r.requestsOfReviewers(), "failed runtime_lost, completed"; got != want {
		t.Fatalf("the reviewers' requests ended as %q; want the one of the Runtime that stopped closed by the repair and the one after it answered, %q", got, want)
	}
	r.nothingOfAReviewIsLeftOpen()
}

func (r *reviewedCommands) requestsOfReviewers() string {
	r.v.c.t.Helper()
	rows, err := r.v.c.admin.Query(`SELECT request.state || ' ' || coalesce(request.error_kind, '') FROM session_model_requests request WHERE request.session_id = $1 AND request.request_kind = 'approval_reviewer' ORDER BY request.started_at`, r.session)
	if err != nil {
		r.v.c.t.Fatalf("the reviewers' requests are not read: %v", err)
	}
	defer func() { _ = rows.Close() }()
	var states []string
	for rows.Next() {
		var state string
		if err := rows.Scan(&state); err != nil {
			r.v.c.t.Fatalf("a reviewer's request is not read: %v", err)
		}
		states = append(states, strings.TrimSpace(state))
	}
	return strings.Join(states, ", ")
}
