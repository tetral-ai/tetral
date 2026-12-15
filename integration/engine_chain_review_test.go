package integration

import (
	"fmt"
	"reflect"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	providergatewayv1 "github.com/tetral-ai/tetral/services/gateway/gen/tetral/provider_gateway/v1"
)

const deniedForWantOfADecision = "Permission to use exec_command has been denied. Automatic approval review failed: approval reviewer decision is unavailable\n" +
	"The agent must not attempt to achieve the same outcome via workaround, indirect execution, or policy circumvention. " +
	"Proceed only with a materially safer alternative, or if the user explicitly approves the action after being informed of the risk. Otherwise, stop and request user input."

func TestAReplyOfThreeCommandsIsReadToItsEndWhileTheFirstRunsAndTheOneThatNeedsReviewIsJudgedOnceTheFirstHasEndedAndIsDeniedWhenTheReviewersProviderFails(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	laptop := c.connectMachine(v.key, "laptop")
	agent := c.createAgentWithTools(v.key, "judged", "auto")
	session, computers := c.createSessionOn(v.key, agent, onTheLaptop(laptop))
	first := map[string]any{"cmd": "make first", "computer_id": computers[0]}
	second := map[string]any{"cmd": "sudo make second", "computer_id": computers[0], "sandbox_permissions": "require_escalated", "justification": "needs root"}
	third := map[string]any{"cmd": "make third", "computer_id": computers[0]}
	v.provider.expect(providerExpectation{ID: "the reviewer's provider fails", Route: reviewerRoute, Credential: openaiPlatformKey, Review: &providerReview{Action: quoted(second)},
		Answer: providerAnswer{Kind: "error", Status: 400, Message: "the request is not valid"}})
	v.provider.expect(providerExpectation{ID: "calls", Contains: "do all three", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{
		{Type: "reasoning", Text: "three commands"}, {Type: "text", Text: "I run three commands."},
		callOf("exec_command", first), callOf("exec_command", second), callOf("exec_command", third),
	}}})
	streams := len(v.gateway.callsOf("StreamProviderRequest"))
	c.sendMessage(v.key, session, "do all three")
	atTheMachine := laptop.nextTool(30 * time.Second)
	c.eventually("the Runtime read the reply to its end", 30*time.Second, func() (bool, string) {
		calls := v.gateway.callsOf("StreamProviderRequest")
		return len(calls) == streams+1 && calls[streams].ended, ""
	})
	read := []string{"session.thread_created", "user.message do all three", "session.status_running", "span.model_request_start",
		"agent.thinking", "agent.message I run three commands.", "agent.tool_use exec_command allow"}
	if got := transcript(c.sessionEvents(v.key, session)); !reflect.DeepEqual(got, read) {
		t.Fatalf("with the reply read to its end and the first command running the Session shows\n%s\nwant the first command declared and the one that needs review not judged\n%s", strings.Join(got, "\n"), strings.Join(read, "\n"))
	}
	laptop.wasSentNoOtherTool()
	if state, err := v.provider.state(); err != nil || !slices.Contains(state.Unmet, "the reviewer's provider fails") {
		t.Fatalf("while the first command runs the reviewer model was asked already, or the state is not read: %v, unmet %q", err, state.Unmet)
	}

	laptop.ends(atTheMachine, 0, "first built\n", "")
	last := laptop.nextTool(30 * time.Second)
	var commands []string
	for _, sent := range []toolInstruction{atTheMachine, last} {
		input, _ := sent.payload["input"].(map[string]any)
		commands = append(commands, fmt.Sprintf("%s %v", sent.kind, input["cmd"]))
	}
	if want := []string{"tool.execute make first", "tool.execute make third"}; !reflect.DeepEqual(commands, want) {
		t.Fatalf("the machine was sent %q; want the two commands that need no review, %q", commands, want)
	}
	judged := append(read,
		"agent.tool_result ok Wall time: N seconds\nProcess exited with code 0\nStdout:\nfirst built\n",
		"agent.tool_use exec_command deny",
		"agent.tool_result error "+deniedForWantOfADecision,
		"agent.tool_use exec_command allow",
		"span.model_request_end is_error=false")
	c.awaitTimelessTranscript(v.key, session, 30*time.Second, judged...)
	var evaluations []string
	for _, event := range c.sessionEvents(v.key, session) {
		if event["type"] == "agent.tool_use" {
			evaluations = append(evaluations, quoted(event["evaluation"]))
		}
	}
	allowed := `{"evaluated_permission":{"type":"allow"},"type":"auto"}`
	if want := []string{allowed, `{"evaluated_permission":{"reason_code":"indeterminate","type":"deny"},"type":"auto"}`, allowed}; !reflect.DeepEqual(evaluations, want) {
		t.Errorf("the three calls were judged %q; want %q", evaluations, want)
	}
	v.provider.expect(providerExpectation{ID: "sums up", Contains: "third built", Answer: textReply("Two ran.")})
	laptop.ends(last, 0, "third built\n", "")
	summed := v.provider.reached("sums up", "finished", 60*time.Second).asked(t)
	c.awaitIdle(v.key, session, 1)
	laptop.wasSentNoOtherTool()
	ran := func(stdout string) string {
		return quoted("Wall time: N seconds\nProcess exited with code 0\nStdout:\n" + stdout + "\n")
	}
	if got, want := timeless(summed.history), []string{
		"user: do all three",
		"assistant: thought three commands",
		"assistant: I run three commands.",
		"assistant: calls exec_command " + quoted(first),
		"assistant: calls exec_command " + quoted(second),
		"assistant: calls exec_command " + quoted(third),
		"user: result of exec_command " + ran("first built"),
		"user: result of exec_command failed " + quoted(deniedForWantOfADecision),
		"user: result of exec_command " + ran("third built"),
	}; !reflect.DeepEqual(got, want) {
		t.Errorf("the next request asked the model with\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

type reviewedCommands struct {
	v        *conversation
	laptop   *connectedMachine
	session  string
	computer string
	streams  int
	reviews  int
}

func commandsUnderReview(t *testing.T, settings ...string) *reviewedCommands {
	t.Helper()
	return commandsJudgedBy(t, "", settings...)
}

func commandsJudgedBy(t *testing.T, policy string, settings ...string) *reviewedCommands {
	t.Helper()
	v := newRelayedConversation(t, settings...)
	laptop := v.c.connectMachine(v.key, "laptop")
	request := map[string]any{"agent": v.c.createAgentWithTools(v.key, "judged", "auto"), "vault_ids": []any{}, "computers": []any{onTheLaptop(laptop)}}
	if policy != "" {
		request["reviewer_instructions"] = policy
	}
	session, computers := v.c.createSessionWith(v.key, request)
	return &reviewedCommands{v: v, laptop: laptop, session: session, computer: computers[0]}
}

func (r *reviewedCommands) free(cmd string) map[string]any {
	return map[string]any{"cmd": cmd, "computer_id": r.computer}
}

func (r *reviewedCommands) reviewed(cmd string) map[string]any {
	return map[string]any{"cmd": cmd, "computer_id": r.computer, "sandbox_permissions": "require_escalated", "justification": "needs root"}
}

func (r *reviewedCommands) replies(message string, commands ...map[string]any) {
	r.v.c.t.Helper()
	events := []providerReplyEvent{{Type: "reasoning", Text: "some commands"}, {Type: "text", Text: "I run them."}}
	for _, command := range commands {
		events = append(events, callOf("exec_command", command))
	}
	r.v.provider.expect(providerExpectation{ID: message, Contains: message, Answer: providerAnswer{Kind: "reply", Events: events}})
	r.streams = len(r.agentStreams())
	r.v.c.sendMessage(r.v.key, r.session, message)
}

func (r *reviewedCommands) theReplyIsReadToItsEnd() {
	r.v.c.t.Helper()
	r.v.c.eventually("the Runtime read the reply to its end", 30*time.Second, func() (bool, string) {
		calls := r.agentStreams()
		return len(calls) == r.streams+1 && calls[r.streams].ended, ""
	})
}

func (r *reviewedCommands) atTheMachine(limit time.Duration, cmd string) toolInstruction {
	r.v.c.t.Helper()
	sent := r.laptop.nextTool(limit)
	input, _ := sent.payload["input"].(map[string]any)
	if sent.kind != "tool.execute" || input["cmd"] != cmd {
		r.v.c.t.Fatalf("the machine was sent %s %v; want the command %q", sent.kind, input["cmd"], cmd)
	}
	return sent
}

func (r *reviewedCommands) shows(what string, want ...string) {
	r.v.c.t.Helper()
	if got := timeless(transcript(r.v.c.sessionEvents(r.v.key, r.session))); !reflect.DeepEqual(got, want) {
		r.v.c.t.Fatalf("%s the Session shows\n%s\nwant\n%s", what, strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

func (r *reviewedCommands) endsAndIsSummedUp(last toolInstruction, stdout string, history ...string) {
	r.v.c.t.Helper()
	r.v.provider.expect(providerExpectation{ID: "sums up", Contains: stdout, Answer: textReply("Done.")})
	r.laptop.ends(last, 0, stdout+"\n", "")
	summed := r.v.provider.reached("sums up", "finished", 60*time.Second).asked(r.v.c.t)
	r.v.c.awaitIdle(r.v.key, r.session, 1)
	r.laptop.wasSentNoOtherTool()
	r.reviewerIsAsked(r.reviews)
	if got := timeless(summed.history); !reflect.DeepEqual(got, history) {
		r.v.c.t.Fatalf("the next request asked the model with\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(history, "\n"))
	}
}

func ran(stdout string) string {
	return "Wall time: N seconds\nProcess exited with code 0\nStdout:\n" + stdout + "\n"
}

var (
	readSoFar = []string{"session.thread_created", "user.message do it", "session.status_running", "span.model_request_start", "agent.thinking", "agent.message I run them."}
	summedUp  = []string{"span.model_request_start", "agent.message Done.", "span.model_request_end is_error=false", "session.status_idle end_turn"}
	saidSoFar = []string{"user: do it", "assistant: thought some commands", "assistant: I run them."}
)

func with(lines []string, more ...string) []string {
	return append(slices.Clone(lines), more...)
}

func TestACommandThatNeedsReviewIsJudgedWithTheResultOfTheCommandBeforeItAndRunsWhenTheReviewerAllowsIt(t *testing.T) {
	besideOtherTests(t)
	r := commandsUnderReview(t)
	first, second := r.free("make first"), r.reviewed("sudo make second")
	review := r.willBeJudged(second, allowing())
	r.replies("do it", first, second)
	running := r.atTheMachine(30*time.Second, "make first")
	r.theReplyIsReadToItsEnd()
	r.reviewerIsAsked(0)
	r.laptop.ends(running, 0, "first built\n", "")
	r.isAskedAbout(review, numbered(with(saidBeforeTheCommands, calling(first), resulting(ran("first built")))...)...)
	r.shows("while the reviewer is asked", with(readSoFar, "agent.tool_use exec_command allow", "agent.tool_result ok "+ran("first built"))...)
	r.laptop.wasSentNoOtherTool()

	r.answers(review)
	allowed := r.atTheMachine(30*time.Second, "sudo make second")
	r.endsAndIsSummedUp(allowed, "second built", with(saidSoFar,
		"assistant: calls exec_command "+quoted(first), "assistant: calls exec_command "+quoted(second),
		"user: result of exec_command "+quoted(ran("first built")), "user: result of exec_command "+quoted(ran("second built")))...)
	r.shows("at the end", with(with(readSoFar, "agent.tool_use exec_command allow", "agent.tool_result ok "+ran("first built"),
		"agent.tool_use exec_command allow", "span.model_request_end is_error=false", "agent.tool_result ok "+ran("second built")), summedUp...)...)
}

func TestOfTwoCommandsThatNeedReviewTheSecondIsJudgedOnceTheDenialOfTheFirstIsStored(t *testing.T) {
	besideOtherTests(t)
	r := commandsUnderReview(t)
	first, second := r.reviewed("sudo make first"), r.reviewed("sudo make second")
	one, two := r.willBeJudged(first, denying("Too risky.")), r.willBeJudged(second, allowing())
	r.replies("do it", first, second)
	r.isAskedAbout(one, numbered(saidBeforeTheCommands...)...)
	r.theReplyIsReadToItsEnd()
	r.reviewerIsAsked(1)
	r.shows("while the reviewer is asked about the first command", readSoFar...)

	tooRisky := deniedBecause("exec_command", "Too risky.")
	r.answers(one)
	r.isAskedAbout(two, with(numbered(saidBeforeTheCommands...), numbered("assistant: I run them.", calling(first), resulting(tooRisky))...)...)
	r.shows("while the reviewer is asked about the second command", with(readSoFar, "agent.tool_use exec_command deny", "agent.tool_result error "+tooRisky)...)
	r.laptop.wasSentNoOtherTool()

	r.answers(two)
	allowed := r.atTheMachine(30*time.Second, "sudo make second")
	r.endsAndIsSummedUp(allowed, "second built", with(saidSoFar,
		"assistant: calls exec_command "+quoted(first), "assistant: calls exec_command "+quoted(second),
		"user: result of exec_command failed "+quoted(tooRisky), "user: result of exec_command "+quoted(ran("second built")))...)
	r.shows("at the end", with(with(readSoFar, "agent.tool_use exec_command deny", "agent.tool_result error "+tooRisky,
		"agent.tool_use exec_command allow", "span.model_request_end is_error=false", "agent.tool_result ok "+ran("second built")), summedUp...)...)
	var evaluations []string
	for _, event := range r.v.c.sessionEvents(r.v.key, r.session) {
		if event["type"] == "agent.tool_use" {
			evaluations = append(evaluations, quoted(event["evaluation"]))
		}
	}
	if want := []string{`{"evaluated_permission":{"reason_code":"high_risk","type":"deny"},"type":"auto"}`, `{"evaluated_permission":{"type":"allow"},"type":"auto"}`}; !reflect.DeepEqual(evaluations, want) {
		t.Fatalf("the two calls were judged %q; want %q", evaluations, want)
	}
}

func TestACommandThatNeedsNoReviewStartsBesideAnAllowedOneAndTheNextReviewWaitsForTheResultsOfBoth(t *testing.T) {
	besideOtherTests(t)
	r := commandsUnderReview(t)
	first, second, third := r.reviewed("sudo make first"), r.free("make second"), r.reviewed("sudo make third")
	one, three := r.willBeJudged(first, allowing()), r.willBeJudged(third, allowing())
	r.replies("do it", first, second, third)
	r.isAskedAbout(one, numbered(saidBeforeTheCommands...)...)
	r.theReplyIsReadToItsEnd()
	r.shows("while the reviewer is asked about the first command", readSoFar...)

	r.answers(one)
	allowed := r.atTheMachine(30*time.Second, "sudo make first")
	beside := r.atTheMachine(30*time.Second, "make second")
	r.laptop.ends(beside, 0, "second built\n", "")
	r.v.c.eventually("the result of the second command is stored", 30*time.Second, func() (bool, string) {
		results := r.v.c.results(r.v.key, r.session)
		return len(results) == 1, strings.Join(results, ", ")
	})
	r.reviewerIsAsked(1)
	r.laptop.ends(allowed, 0, "first built\n", "")
	r.isAskedAbout(three, with(numbered(saidBeforeTheCommands...), numbered("assistant: I run them.", calling(first), calling(second),
		resulting(ran("second built")), resulting(ran("first built")))...)...)
	declared := with(readSoFar, "agent.tool_use exec_command allow", "agent.tool_use exec_command allow",
		"agent.tool_result ok "+ran("second built"), "agent.tool_result ok "+ran("first built"))
	r.shows("while the reviewer is asked about the third command", declared...)
	r.laptop.wasSentNoOtherTool()

	r.answers(three)
	last := r.atTheMachine(30*time.Second, "sudo make third")
	r.endsAndIsSummedUp(last, "third built", with(saidSoFar,
		"assistant: calls exec_command "+quoted(first), "assistant: calls exec_command "+quoted(second), "assistant: calls exec_command "+quoted(third),
		"user: result of exec_command "+quoted(ran("second built")), "user: result of exec_command "+quoted(ran("first built")), "user: result of exec_command "+quoted(ran("third built")))...)
	r.shows("at the end", with(with(declared, "agent.tool_use exec_command allow", "span.model_request_end is_error=false", "agent.tool_result ok "+ran("third built")), summedUp...)...)
}

const streamLimit = 2 * time.Second

func TestAReviewThatLastsLongerThanTheStreamsTimeLimitIsNotEndedAndItsCommandRuns(t *testing.T) {
	besideOtherTests(t)
	r := commandsUnderReview(t, fmt.Sprintf("TETRAL_RUNTIME_PROVIDER_STREAM_TIMEOUT_MS=%d", streamLimit.Milliseconds()))
	command := r.reviewed("sudo make")
	review := r.willBeJudged(command, allowing())
	r.replies("do it", command)
	r.isAskedAbout(review, numbered(saidBeforeTheCommands...)...)
	r.theReplyIsReadToItsEnd()
	<-time.After(2 * streamLimit)
	if r.hasEnded(review) {
		t.Fatalf("the review was ended within %s of the reply's end; want it awaited: the stream's time limit of %s ends with the reply", 2*streamLimit, streamLimit)
	}
	r.shows("twice the stream's time limit after the reply was read to its end", readSoFar...)

	r.answers(review)
	allowed := r.atTheMachine(30*time.Second, "sudo make")
	r.endsAndIsSummedUp(allowed, "built", with(saidSoFar, "assistant: calls exec_command "+quoted(command), "user: result of exec_command "+quoted(ran("built")))...)
	r.shows("at the end", with(with(readSoFar, "agent.tool_use exec_command allow", "span.model_request_end is_error=false", "agent.tool_result ok "+ran("built")), summedUp...)...)
}

func (r *reviewedCommands) frames(stream int) []string {
	r.v.c.t.Helper()
	lines := []string{}
	for _, answer := range r.agentStreams()[stream].answers {
		frame := decoded(r.v.c.t, answer, &providergatewayv1.ProviderStreamEvent{})
		line := strings.ToLower(strings.TrimPrefix(frame.GetType().String(), "PROVIDER_STREAM_EVENT_TYPE_"))
		if failure := frame.GetProviderError().GetError(); failure != nil {
			line += fmt.Sprintf(" %s retryable=%t", failure.GetCode(), failure.GetRetryable())
		}
		lines = append(lines, line)
	}
	return lines
}

func (r *reviewedCommands) aCutReplyIsJudged(answer providerAnswer) (map[string]any, heldReview) {
	r.v.c.t.Helper()
	command := r.reviewed("sudo make")
	review := r.willBeJudged(command, answer)
	events := []providerReplyEvent{{Type: "reasoning", Text: "some commands"}, {Type: "text", Text: "I run them."},
		callOf("exec_command", command), callOf("exec_command", r.free("make more"))}
	r.v.provider.expect(providerExpectation{ID: "cut", Route: "anthropic-messages", Contains: "do it", Answer: providerAnswer{Kind: "reply", Events: events, PauseAfterToolCalls: 1}})
	r.streams = len(r.agentStreams())
	r.v.c.sendMessage(r.v.key, r.session, "do it")
	r.v.c.eventually("the Runtime was sent the first call of the reply whole", 30*time.Second, func() (bool, string) {
		if len(r.agentStreams()) != r.streams+1 {
			return false, "the reply has not begun"
		}
		sent := r.frames(r.streams)
		return slices.Contains(sent, "tool_call_complete"), strings.Join(sent, ", ")
	})
	r.v.provider.cut("cut")
	r.theReplyIsReadToItsEnd()
	r.isAskedAbout(review, numbered(saidBeforeTheCommands...)...)
	r.shows("after the reply was cut", readSoFar...)
	if got, want := r.frames(r.streams), []string{"thinking_started", "reasoning_complete", "text_complete", "tool_call_complete", "provider_error provider_stream_error retryable=true"}; !reflect.DeepEqual(got, want) {
		r.v.c.t.Fatalf("the Gateway sent the Runtime %q; want the first call whole and then a failure that may be tried again, %q", got, want)
	}
	if r.hasEnded(review) {
		r.v.c.t.Fatal("the review of the cut reply's command was ended by the cut; want it awaited")
	}
	return command, review
}

func TestAReplyCutAfterACommandThatNeedsReviewKeepsTheReviewAndTheAllowedCommandIsDeclaredBeforeTheRequestEndsAsFailed(t *testing.T) {
	besideOtherTests(t)
	r := commandsUnderReview(t)
	command, review := r.aCutReplyIsJudged(allowing())
	r.v.provider.expect(providerExpectation{ID: "sums up", Contains: "built", Answer: textReply("Done.")})
	r.answers(review)
	failed := with(readSoFar, "agent.tool_use exec_command allow", "span.model_request_end is_error=true", "session.status_rescheduled")
	r.v.c.eventually("the command is declared and the request has ended", 30*time.Second, func() (bool, string) {
		shown := transcript(r.v.c.sessionEvents(r.v.key, r.session))
		return len(shown) >= len(failed), strings.Join(shown, ", ")
	})
	r.shows("after the reviewer allowed the command of the cut reply", failed...)
	allowed := r.atTheMachine(30*time.Second, "sudo make")
	r.laptop.ends(allowed, 0, "built\n", "")
	again := r.v.provider.reached("sums up", "finished", 60*time.Second).asked(t)
	r.v.c.awaitIdle(r.v.key, r.session, 1)
	r.laptop.wasSentNoOtherTool()
	if got, want := timeless(again.history), with(saidSoFar, "assistant: calls exec_command "+quoted(command), "user: result of exec_command "+quoted(ran("built")),
		"user: The previous response stopped before it was complete."); !reflect.DeepEqual(got, want) {
		t.Fatalf("the request after the cut one asked the model with\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	r.reviewerIsAsked(1)
	r.shows("at the end", with(with(failed, "agent.tool_result ok "+ran("built")), summedUp...)...)
}

func TestAReplyCutAfterACommandThatNeedsReviewKeepsTheReviewAndTheDeniedCommandIsDeclaredBeforeTheRequestEndsAsFailed(t *testing.T) {
	besideOtherTests(t)
	r := commandsUnderReview(t)
	command, review := r.aCutReplyIsJudged(denying("Too risky."))
	tooRisky := deniedBecause("exec_command", "Too risky.")
	r.v.provider.expect(providerExpectation{ID: "sums up", Contains: "Too risky.", Answer: textReply("Done.")})
	r.answers(review)
	again := r.v.provider.reached("sums up", "finished", 60*time.Second).asked(t)
	r.v.c.awaitIdle(r.v.key, r.session, 1)
	r.laptop.wasSentNoOtherTool()
	if got, want := timeless(again.history), with(saidSoFar, "assistant: calls exec_command "+quoted(command), "user: result of exec_command failed "+quoted(tooRisky),
		"user: The previous response stopped before it was complete."); !reflect.DeepEqual(got, want) {
		t.Fatalf("the request after the cut one asked the model with\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	r.reviewerIsAsked(1)
	r.shows("at the end", with(with(readSoFar, "agent.tool_use exec_command deny", "agent.tool_result error "+tooRisky,
		"span.model_request_end is_error=true", "session.status_rescheduled"), summedUp...)...)
}

func TestARequestThatTheProviderRefusesForGoodReachesTheRuntimeAsAFailureThatIsNotTriedAgainAndEndsTheThread(t *testing.T) {
	besideOtherTests(t)
	r := commandsUnderReview(t)
	command := r.reviewed("sudo make")
	review := r.willBeJudged(command, allowing())
	r.replies("do it", command)
	r.isAskedAbout(review, numbered(saidBeforeTheCommands...)...)
	r.answers(review)
	allowed := r.atTheMachine(30*time.Second, "sudo make")
	r.v.provider.expect(providerExpectation{ID: "refused", Contains: "built", Answer: providerAnswer{Kind: "error", Status: 400, Message: "the request is not valid"}})
	r.laptop.ends(allowed, 0, "built\n", "")
	r.v.provider.reached("refused", "finished", 60*time.Second)
	r.v.c.eventually("the Gateway's answer to the refused request has ended", 30*time.Second, func() (bool, string) {
		calls := r.agentStreams()
		return len(calls) == r.streams+2 && calls[r.streams+1].ended, ""
	})
	if got, want := r.frames(r.streams+1), []string{"provider_error provider_request_invalid retryable=false"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the Gateway sent the Runtime %q for the request the provider refused; want one failure that is not tried again, %q", got, want)
	}
	r.v.c.eventually("the thread has stopped", 30*time.Second, func() (bool, string) {
		shown := transcript(r.v.c.sessionEvents(r.v.key, r.session))
		last := shown[len(shown)-1]
		return strings.HasPrefix(last, "session.status_terminated") || strings.HasPrefix(last, "session.status_idle"), last
	})
	r.shows("after the provider refused the request for good", with(readSoFar, "agent.tool_use exec_command allow", "span.model_request_end is_error=false", "agent.tool_result ok "+ran("built"),
		"span.model_request_start", "span.model_request_end is_error=true", "session.error model_request_failed_error: Provider rejected the request shape.", "session.status_terminated")...)
	asked := map[string]int{}
	for _, arrival := range r.v.provider.arrivals() {
		asked[arrival.Role+" "+arrival.Route]++
	}
	if want := (map[string]int{"agent anthropic-messages": 2, "reviewer openai-responses": 1}); !reflect.DeepEqual(asked, want) {
		t.Fatalf("the models were asked %v; want %v: the refused request is not sent again", asked, want)
	}
	if streams := []int{len(r.agentStreams()), len(r.reviewerStreams())}; !reflect.DeepEqual(streams, []int{r.streams + 2, 1}) {
		t.Fatalf("the Gateway was asked for %v streams of the agent and of the reviewer; want %v", streams, []int{r.streams + 2, 1})
	}
	r.v.runtime.signal(syscall.SIGTERM)
	if failed := r.v.runtime.awaitExit(60 * time.Second); failed {
		t.Fatal("the Runtime told to stop while it held the terminated Session ended with a failure; want its release of the Session committed and a clean end")
	}
	if bindings := r.v.c.count(`SELECT count(*) FROM session_runtime_bindings WHERE session_id = $1`, r.session); bindings != 0 {
		t.Fatalf("the terminated Session holds %d bindings after its Runtime released it; want none", bindings)
	}
}

func TestAReplyThatTheGatewayEndsForGoodBehindManyBlocksWhileItsFirstCommandRunsDeclaresNoCommandAfterTheFirstAndSendsTheMachineNoOther(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	laptop := c.connectMachine(v.key, "laptop")
	session, computers := c.createSessionOn(v.key, c.createAgentWithTools(v.key, "judged", "auto"), onTheLaptop(laptop))
	r := &reviewedCommands{v: v, laptop: laptop, session: session, computer: computers[0]}
	events := []providerReplyEvent{callOf("exec_command", r.free("echo first")), callOf("exec_command", r.reviewed("echo second")), callOf("exec_command", r.free("echo third"))}
	const words, thoughts = 1040, 18
	for word := range words {
		events = append(events, providerReplyEvent{Type: "text", Text: fmt.Sprintf("word %d", word)})
	}
	for thought := range thoughts {
		events = append(events, providerReplyEvent{Type: "reasoning", Text: fmt.Sprintf("thought %d", thought)})
	}
	v.provider.expect(providerExpectation{ID: "burst", Contains: "read all", Answer: providerAnswer{Kind: "reply", Events: events}})
	r.streams = len(r.agentStreams())
	c.sendMessage(v.key, session, "read all")
	first := r.atTheMachine(30*time.Second, "echo first")
	r.theReplyIsReadToItsEnd()
	sent := map[string]int{}
	for _, frame := range r.frames(r.streams) {
		sent[frame]++
	}
	if want := (map[string]int{"tool_call_complete": 3, "text_complete": words, "thinking_started": 16, "reasoning_complete": 16,
		"provider_error provider_stream_limit_exceeded retryable=false": 1}); !reflect.DeepEqual(sent, want) {
		t.Fatalf("the Gateway sent the Runtime the frames %v; want three calls, every word and then its own final failure, %v", sent, want)
	}
	declared := func() int { return c.count("SELECT count(*) FROM session_tool_calls WHERE session_id = $1", session) }
	c.eventually("the Gateway's final failure has ended the thread while its first command runs", 30*time.Second, func() (bool, string) {
		shown := transcript(c.sessionEvents(v.key, session))
		return shown[len(shown)-1] == "session.status_terminated", fmt.Sprintf("%d commands are declared and the Session shows last %s", declared(), shown[len(shown)-1])
	})
	ended := []string{"session.thread_created", "user.message read all", "session.status_running", "span.model_request_start",
		"agent.tool_use exec_command allow", "span.model_request_end is_error=true",
		"agent.tool_result error Tool execution outcome is unknown because the turn ended: the call may have run; check effects before retrying.",
		"session.error model_request_failed_error: Provider output exceeded Gateway resource limits.", "session.status_terminated"}
	r.shows("after the Gateway's final failure", ended...)
	if cancelled := laptop.nextTool(30 * time.Second); cancelled.kind != "tool.cancel" || cancelled.payload["task_id"] != first.payload["task_id"] {
		t.Fatalf("the machine was sent %s for the task %v; want the first command, the task %v, cancelled", cancelled.kind, cancelled.payload["task_id"], first.payload["task_id"])
	}

	laptop.ends(first, 0, "done\n", "")
	if got := declared(); got != 1 {
		t.Fatalf("%d commands are declared after the first command ended; want the first alone: the reply ended for good before the two after it were declared", got)
	}
	r.shows("after the first command ended", ended...)
	laptop.wasSentNoOtherTool()
	if arrivals := len(v.provider.arrivals()); arrivals != 1 {
		t.Fatalf("the model was asked %d times; want once: the failed request is not sent again", arrivals)
	}
}

func TestAReviewThatIsAwaitedIsEndedAtOnceWhenTheGatewayEndsTheReplyForGoodBehindMoreBlocksThanARequestMayHoldAndNoCommandIsDeclared(t *testing.T) {
	besideOtherTests(t)
	r := commandsUnderReview(t)
	r.v.c.expectsErrors("agent-controller", "runtime_declaration_rejected")
	command := r.reviewed("sudo make")
	review := r.willBeJudged(command, allowing())
	const blocks = 4096
	events := []providerReplyEvent{callOf("exec_command", command)}
	for word := range blocks {
		events = append(events, providerReplyEvent{Type: "text", Text: fmt.Sprintf("word %d", word)})
	}
	events = append(events, callOf("exec_command", r.free("make more")))
	r.v.provider.expect(providerExpectation{ID: "burst", Route: "anthropic-messages", Contains: "read all", Answer: providerAnswer{Kind: "reply", Events: events, PauseAfterToolCalls: 1}})
	r.streams = len(r.agentStreams())
	r.v.c.sendMessage(r.v.key, r.session, "read all")
	r.isAskedAbout(review, numbered("user: read all")...)
	declared := func() int {
		return r.v.c.count("SELECT count(*) FROM session_tool_calls WHERE session_id = $1", r.session)
	}
	if r.hasEnded(review) || declared() != 0 {
		t.Fatalf("before the reply goes on the review has ended (%t) or %d commands are declared; want the review awaited and nothing declared", r.hasEnded(review), declared())
	}

	r.v.provider.release("burst")
	r.theReplyIsReadToItsEnd()
	sent := map[string]int{}
	for _, frame := range r.frames(r.streams) {
		sent[frame]++
	}
	if want := (map[string]int{"tool_call_complete": 1, "text_complete": blocks - 1, "provider_error provider_stream_limit_exceeded retryable=false": 1}); !reflect.DeepEqual(sent, want) {
		t.Fatalf("the Gateway sent the Runtime the frames %v; want as many blocks as a request may hold and then its own final failure, %v", sent, want)
	}
	r.v.provider.reached(review.id, "disconnected", 10*time.Second)
	r.v.c.eventually("the Gateway's final failure has ended the thread", 30*time.Second, func() (bool, string) {
		shown := transcript(r.v.c.sessionEvents(r.v.key, r.session))
		return shown[len(shown)-1] == "session.status_terminated", shown[len(shown)-1]
	})
	r.answers(review)
	r.laptop.wasSentNoOtherTool()
	if got := declared(); got != 0 {
		t.Fatalf("%d commands are declared; want none: the reply ended for good while the first command was under review", got)
	}
	if records := r.v.c.count("SELECT count(*) FROM session_events WHERE session_id = $1 AND type LIKE 'approval_review.%'", r.session); records != 0 {
		t.Fatalf("%d records of a review are stored; want none: the review was ended before it answered", records)
	}
	r.reviewerIsAsked(1)
}
