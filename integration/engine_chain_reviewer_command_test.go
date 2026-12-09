package integration

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

func (r *reviewedCommands) looksFirst(command map[string]any, cmd string) {
	r.v.c.t.Helper()
	r.reviews++
	r.v.provider.expect(providerExpectation{ID: "looks first", Route: reviewerRoute, Credential: openaiPlatformKey, Review: &providerReview{Action: quoted(command)},
		Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{callOf("exec_command", map[string]any{"cmd": cmd})}}})
}

func (r *reviewedCommands) thenDecides(command map[string]any, answer providerAnswer) {
	r.v.c.t.Helper()
	r.reviews++
	r.v.provider.expect(providerExpectation{ID: "then decides", Route: reviewerRoute, Credential: openaiPlatformKey, Review: &providerReview{Action: quoted(command), Commands: 1}, Answer: answer})
}

func (r *reviewedCommands) reviewerCalls() []string {
	r.v.c.t.Helper()
	rows, err := r.v.c.admin.Query(`SELECT call.tool_use_event_id FROM session_tool_calls call JOIN session_threads thread ON thread.id = call.session_thread_id
		WHERE call.session_id = $1 AND thread.role = 'approval_reviewer' ORDER BY call.created_at`, r.session)
	if err != nil {
		r.v.c.t.Fatalf("the reviewers' calls are not read: %v", err)
	}
	var uses []string
	for rows.Next() {
		var use string
		if err := rows.Scan(&use); err != nil {
			r.v.c.t.Fatalf("a reviewer's call is not read: %v", err)
		}
		uses = append(uses, use)
	}
	_ = rows.Close()
	states := make([]string, 0, len(uses))
	for _, use := range uses {
		states = append(states, r.v.c.callState(r.session, use))
	}
	return states
}

func (r *reviewedCommands) theReviewerThreadShows(want ...string) {
	r.v.c.t.Helper()
	rows, err := r.v.c.admin.Query(`SELECT event.payload_json FROM session_events event JOIN session_threads thread ON thread.id = event.session_thread_id
		WHERE event.session_id = $1 AND thread.role = 'approval_reviewer' ORDER BY event.sequence`, r.session)
	if err != nil {
		r.v.c.t.Fatalf("the events of the reviewer are not read: %v", err)
	}
	defer func() { _ = rows.Close() }()
	var events []map[string]any
	for rows.Next() {
		var payload string
		event := map[string]any{}
		if err := rows.Scan(&payload); err != nil {
			r.v.c.t.Fatalf("an event of the reviewer is not read: %v", err)
		}
		if err := json.Unmarshal([]byte(payload), &event); err != nil {
			r.v.c.t.Fatalf("an event of the reviewer is no JSON object: %v", err)
		}
		events = append(events, event)
	}
	if got := timeless(transcript(events)); !reflect.DeepEqual(recordBeforeItsReviewsCleanup(got), recordBeforeItsReviewsCleanup(want)) {
		r.v.c.t.Fatalf("the reviewer's thread holds\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

func recordBeforeItsReviewsCleanup(lines []string) []string {
	ordered := slices.Clone(lines)
	for at, line := range ordered {
		if !strings.HasPrefix(line, "approval_review.") {
			continue
		}
		cleanup := at
		for cleanup > 0 && (strings.HasPrefix(ordered[cleanup-1], "agent.tool_use ") || strings.HasPrefix(ordered[cleanup-1], "agent.tool_result ")) {
			cleanup--
		}
		if cleanup > 0 && ordered[cleanup-1] == "span.model_request_end is_error=true" {
			copy(ordered[cleanup:at+1], ordered[cleanup-1:at])
			ordered[cleanup-1] = line
			continue
		}
		results := at
		for results > 0 && strings.HasPrefix(ordered[results-1], "agent.tool_result ") {
			results--
		}
		copy(ordered[results+1:at+1], ordered[results:at])
		ordered[results] = line
	}
	return ordered
}

func (f *followedEvents) holding(text string) []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var found []string
	for kind, events := range f.of {
		for _, event := range events {
			if strings.HasPrefix(kind, "approval_review") || strings.Contains(quoted(event), text) {
				found = append(found, kind)
			}
		}
	}
	return found
}

func TestTheReviewersCommandRunsReadOnlyOnTheMachineOfTheActionAndNoClientSeesIt(t *testing.T) {
	besideOtherTests(t)
	r := commandsUnderReview(t)
	stream := r.v.c.follow(r.v.key, r.session)
	command := r.reviewed("sudo make")
	r.looksFirst(command, "cat Makefile")
	r.thenDecides(command, allowing())
	r.replies("do it", command)
	looked := r.laptop.nextTool(30 * time.Second)
	if got, want := quoted([]any{looked.kind, looked.payload["sandbox_policy"], looked.payload["input"]}), `["tool.execute",`+readOnly+`,{"cmd":"cat Makefile","cwd":"/home/dev/project","on_wait_expiry":"kill"}]`; got != want {
		t.Fatalf("the reviewer's command reached the machine as %s; want %s", got, want)
	}
	r.laptop.ends(looked, 0, "all:\n\tcc main.c\n", "")
	allowed := r.atTheMachine(30*time.Second, "sudo make")
	decided := r.v.provider.reached("then decides", "finished", 30*time.Second)
	if looked := decided.Review.Commands; len(looked) != 1 || looked[0].Cmd != "cat Makefile" || timeless([]string{looked[0].Output})[0] != ran("all:\n\tcc main.c") {
		t.Fatalf("the reviewer decided with the commands %s; want its one command with what the machine reported", quoted(looked))
	}
	r.endsAndIsSummedUp(allowed, "built", with(saidSoFar, "assistant: calls exec_command "+quoted(command), "user: result of exec_command "+quoted(ran("built")))...)
	r.shows("at the end", with(with(readSoFar, "agent.tool_use exec_command allow", "span.model_request_end is_error=false", "agent.tool_result ok "+ran("built")), summedUp...)...)
	if shown := quoted(r.v.c.sessionEvents(r.v.key, r.session)); strings.Contains(shown, "cat Makefile") || strings.Contains(shown, "approval_review") {
		t.Fatalf("the Session's events hold the reviewer's command or a record of the review: %s", shown)
	}
	stream.await("session.status_idle", 1)
	if seen := stream.holding("cat Makefile"); len(seen) != 0 {
		t.Fatalf("the Session's stream gave the events %q of the reviewer's command or of the review; want none", seen)
	}
	r.theReviewerThreadShows("session.thread_created", "span.model_request_start", "agent.tool_use exec_command allow", "span.model_request_end is_error=false", "agent.tool_result ok "+ran("all:\n\tcc main.c"),
		"span.model_request_start", `agent.message {"outcome":"allow","rationale":"Builds what the user asked for.","risk_level":"low","user_authorization":"unknown"}`, "span.model_request_end is_error=false", "approval_review.decision")
	r.nothingOfAReviewIsLeftOpen()
}

func TestTheReviewersCommandOnAMachineThatIsNotConnectedIsNotSentAndTheReviewerIsToldSo(t *testing.T) {
	besideOtherTests(t)
	r := commandsUnderReview(t)
	command := r.reviewed("sudo make")
	r.looksFirst(command, "cat Makefile")
	r.thenDecides(command, denying("Cannot look."))
	r.laptop.disconnects()
	r.asks("sums up", "Cannot look.", providerReplyEvent{Type: "text", Text: "Stopped."})
	r.replies("do it", command)
	decided := r.v.provider.reached("then decides", "finished", 30*time.Second)
	if got, want := quoted(decided.Review.Commands), `[{"cmd":"cat Makefile","output":"The tool call was not executed: computer offline"}]`; got != want {
		t.Fatalf("the reviewer decided with the commands %s; want %s", got, want)
	}
	r.v.provider.reached("sums up", "finished", 60*time.Second)
	r.v.c.awaitIdle(r.v.key, r.session, 1)
	if got, want := r.reviewerCalls(), []string{"call resolved allow, machine consumed, instruction none, command none"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the reviewer's call is stored as %q; want %q: nothing sent to a machine", got, want)
	}
	r.theReviewerThreadShows("session.thread_created", "span.model_request_start", "agent.tool_use exec_command allow", "span.model_request_end is_error=false", "agent.tool_result error The tool call was not executed: computer offline",
		"span.model_request_start", `agent.message {"outcome":"deny","rationale":"Cannot look.","risk_level":"high","user_authorization":"unknown"}`, "span.model_request_end is_error=false", "approval_review.decision")
	r.hasTheResults("error " + deniedBecause("exec_command", "Cannot look."))
	r.nothingOfAReviewIsLeftOpen()
}

func TestTheReviewersCommandThatWaitsForItsMachinePastTheDeadlineIsNeverRun(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t, reviewsEndAfterTwoSeconds)
	laptop := v.c.connectMachine(v.key, "laptop")
	laptop.withholdsPreparation()
	session, computers := v.c.createSessionOn(v.key, v.c.createAgentWithTools(v.key, "judged", "auto"), onTheLaptop(laptop))
	r := &reviewedCommands{v: v, laptop: laptop, session: session, computer: computers[0]}
	command := r.reviewed("sudo make")
	r.looksFirst(command, "cat Makefile")
	r.asks("sums up", "did not finish before its deadline", providerReplyEvent{Type: "text", Text: "Stopped."})
	r.replies("do it", command)
	r.v.provider.reached("sums up", "finished", 60*time.Second)
	r.v.c.awaitIdle(r.v.key, r.session, 1)
	r.laptop.prepares()
	r.v.c.eventually("the machine's late report is stored", 30*time.Second, func() (bool, string) { return r.laptop.preparedFor(r.session) != "", "" })
	r.laptop.wasSentNoOtherTool()
	if got, want := r.reviewerCalls(), []string{"call resolved allow, machine consumed, instruction tool.execute ended, command none"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the reviewer's call is stored as %q; want %q: its instruction ended before the machine was ready", got, want)
	}
	r.theReviewerThreadShows("session.thread_created", "span.model_request_start", "agent.tool_use exec_command allow", "span.model_request_end is_error=false", "approval_review.failure",
		"agent.tool_result error The tool call was not executed: Tool execution was cancelled before it started.")
	r.hasTheResults("error " + pastTheDeadline)
	r.nothingOfAReviewIsLeftOpen()
}

func TestAnInterruptWhileTheReviewersCommandRunsCancelsItAndLeavesTheCommandUnderReviewUndeclared(t *testing.T) {
	besideOtherTests(t)
	r := commandsUnderReview(t)
	command, next := r.reviewed("sudo make"), r.reviewed("sudo make again")
	r.looksFirst(command, "cat Makefile")
	r.replies("do it", command)
	looked := r.laptop.nextTool(30 * time.Second)
	r.v.c.interrupt(r.v.key, r.session)
	if cancelled := r.laptop.nextTool(30 * time.Second); cancelled.kind != "tool.cancel" || cancelled.payload["task_id"] != looked.payload["task_id"] {
		t.Fatalf("after the interrupt the machine was sent %s of the task %v; want the cancel of the reviewer's command, the task %v", cancelled.kind, cancelled.payload["task_id"], looked.payload["task_id"])
	}
	r.v.c.awaitIdle(r.v.key, r.session, 1)
	r.laptop.wasSentNoOtherTool()
	r.shows("after the interrupt", with(readSoFar, "user.interrupt", "span.model_request_end is_error=true", "session.status_idle end_turn")...)
	r.hasTheRecords()
	r.isJudged()
	r.theReviewerThreadShows("session.thread_created", "span.model_request_start", "agent.tool_use exec_command allow", "span.model_request_end is_error=false",
		"agent.tool_result error Tool execution outcome is unknown because the turn ended: the call may have run; check effects before retrying.")
	r.nothingOfAReviewIsLeftOpen()

	again := r.willBeAnswered(next, allowing())
	r.replies("once more", next)
	allowed := r.atTheMachine(30*time.Second, "sudo make again")
	r.isAskedAbout(again, numbered("user: do it", "assistant: I run them.", "notice: The previous response was interrupted by the user before it was complete.", "user: once more", "assistant: I run them.")...)
	r.asks("sums up", "built", providerReplyEvent{Type: "text", Text: "Done."})
	r.laptop.ends(allowed, 0, "built\n", "")
	r.v.provider.reached("sums up", "finished", 60*time.Second)
	r.v.c.awaitIdle(r.v.key, r.session, 2)
	r.isJudged(judgedAllowed)
	r.nothingOfAReviewIsLeftOpen()
}

func TestAnEscalationOnAComputerWithoutASandboxRunsAsAnOpenCommandWithNoReview(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	box := c.connectContainer(v.key, "box")
	session, computers := c.createSessionOn(v.key, c.createAgentWithTools(v.key, "judged", "auto"), map[string]any{}, map[string]any{"instance_id": box.instance, "working_directory": "/srv/app"})
	r := &reviewedCommands{v: v, session: session, computer: computers[0]}
	inTheSandbox, inTheBox := r.reviewed("sudo make"), map[string]any{"cmd": "sudo make install", "computer_id": computers[1], "sandbox_permissions": "require_escalated", "justification": "needs root"}
	r.asks("told", "installed", providerReplyEvent{Type: "text", Text: "Done."})
	r.replies("do it", inTheSandbox, inTheBox)
	claimed := c.claim(v.key, c.awaitInstanceRequest(v.key).id, "worker-1")
	sandbox := c.connectContainerAs("sandbox", claimed.instance, claimed.credential, claimed.connectionKey)
	uses := c.toolUses(v.key, session)
	first := sandbox.nextTool(30 * time.Second)
	sandbox.isSentTheOpenPolicy(first, uses[0], map[string]any{"cmd": "sudo make", "cwd": "/workspace", "on_wait_expiry": "detach"})
	second := box.nextTool(30 * time.Second)
	box.isSentTheOpenPolicy(second, uses[1], map[string]any{"cmd": "sudo make install", "cwd": "/srv/app", "on_wait_expiry": "detach"})
	sandbox.ends(first, 0, "built\n", "")
	box.ends(second, 0, "installed\n", "")
	v.provider.reached("told", "finished", 60*time.Second)
	c.awaitIdle(v.key, session, 1)
	r.reviewerIsAsked(0)
	r.hasTheRecords()
	r.isJudged(judgedAllowed, judgedAllowed)
	if threads := c.count("SELECT count(*) FROM session_threads WHERE session_id = $1", session); threads != 1 {
		t.Fatalf("the Session has %d threads; want the main thread alone, no reviewer's", threads)
	}
	sandbox.wasSentNoOtherTool()
	box.wasSentNoOtherTool()
}

func instructionsOf(t *testing.T, asked providerArrival) string {
	t.Helper()
	var body struct {
		Input []struct {
			Role    string `json:"role"`
			Content any    `json:"content"`
		} `json:"input"`
	}
	if err := json.Unmarshal([]byte(asked.Body), &body); err != nil || len(body.Input) == 0 || body.Input[0].Role != "developer" {
		t.Fatalf("the reviewer's request does not begin with a developer's entry: %v", err)
	}
	instructions, _ := body.Input[0].Content.(string)
	return instructions
}

func TestTheReviewPolicyFileIsReadAtEachReviewAndAReviewKeepsThePolicyItBeganWith(t *testing.T) {
	besideOtherTests(t)
	file := filepath.Join(t.TempDir(), "policy.md")
	policy := func(name string, size int) string {
		line := "Policy " + name + ": allow what the user asked for.\n"
		return line + strings.Repeat("x", size-len(line))
	}
	largest, next, tooLarge := policy("of the largest size", 65536), policy("after the change", 300), policy("that is too large", 65537)
	write := func(text string) {
		t.Helper()
		if err := os.WriteFile(file, []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write(largest)
	r := commandsUnderReview(t, "TETRAL_RUNTIME_APPROVAL_REVIEWER_POLICY_FILE="+file)
	first, second, third := r.reviewed("sudo make first"), r.reviewed("sudo make second"), r.reviewed("sudo make third")
	r.looksFirst(first, "cat Makefile")
	r.thenDecides(first, allowing())
	r.replies("do it", first)
	looked := r.laptop.nextTool(30 * time.Second)
	write(next)
	r.laptop.ends(looked, 0, "all:\n", "")
	allowed := r.atTheMachine(30*time.Second, "sudo make first")
	began, decided := instructionsOf(t, r.v.provider.reached("looks first", "finished", 30*time.Second)), instructionsOf(t, r.v.provider.reached("then decides", "finished", 30*time.Second))
	guide, found := strings.CutPrefix(began, largest+"\n\n")
	if !found || guide == "" || decided != began {
		t.Fatalf("the review that began under the largest policy was asked with %d and then %d bytes of instructions; want both the 65,536 bytes of the file, a blank line and the guide", len(began), len(decided))
	}
	r.asks("first built", "first built", providerReplyEvent{Type: "text", Text: "Done."})
	r.laptop.ends(allowed, 0, "first built\n", "")
	r.v.provider.reached("first built", "finished", 60*time.Second)
	r.v.c.awaitIdle(r.v.key, r.session, 1)

	changed := r.willBeAnswered(second, allowing())
	r.replies("once more", second)
	allowed = r.atTheMachine(30*time.Second, "sudo make second")
	if got := instructionsOf(t, r.v.provider.reached(changed.id, "finished", 30*time.Second)); got != next+"\n\n"+guide {
		t.Fatalf("the review after the change was asked with %d bytes of instructions that begin %q; want the changed file, a blank line and the guide", len(got), got[:min(len(got), 60)])
	}
	r.asks("second built", "second built", providerReplyEvent{Type: "text", Text: "Done."})
	r.laptop.ends(allowed, 0, "second built\n", "")
	r.v.provider.reached("second built", "finished", 60*time.Second)
	r.v.c.awaitIdle(r.v.key, r.session, 2)

	write(tooLarge)
	builtIn := r.willBeAnswered(third, allowing())
	r.replies("and again", third)
	allowed = r.atTheMachine(30*time.Second, "sudo make third")
	fallen := instructionsOf(t, r.v.provider.reached(builtIn.id, "finished", 30*time.Second))
	if own, found := strings.CutSuffix(fallen, "\n\n"+guide); !found || own == "" || strings.Contains(fallen, "Policy ") {
		t.Fatalf("the review under a file of 65,537 bytes was asked with %d bytes of instructions that begin %q; want the built-in policy, a blank line and the guide", len(fallen), fallen[:min(len(fallen), 60)])
	}
	r.asks("third built", "third built", providerReplyEvent{Type: "text", Text: "Done."})
	r.laptop.ends(allowed, 0, "third built\n", "")
	r.v.provider.reached("third built", "finished", 60*time.Second)
	r.v.c.awaitIdle(r.v.key, r.session, 3)
	var fallbacks []string
	for _, record := range r.v.c.logRecords("runtime-1-40") {
		if record["event"] == "reviewer.prompt_file_fallback" {
			fallbacks = append(fallbacks, quoted([]any{record["level"], record["error.code"]}))
		}
	}
	if want := []string{`["WARN","too_large"]`}; !reflect.DeepEqual(fallbacks, want) {
		t.Fatalf("the Runtime recorded the fallbacks %q; want %q", fallbacks, want)
	}
}
