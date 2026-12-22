package integration

import (
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
	providergatewayv1 "github.com/tetral-ai/tetral/services/gateway/gen/tetral/provider_gateway/v1"
)

const (
	firstSummaryPrompt = "You MUST summarize the conversation above"
	laterSummaryPrompt = "Update the existing checkpoint in the conversation above"
	compactedEvent     = "agent.thread_context_compacted"
)

func (c *engineChain) createAgentWithAWindow(key, name, model string, window int) string {
	c.t.Helper()
	answer := c.call(http.MethodPost, "/v1/agents", apiKey(key), map[string]any{"name": name, "model": modelOf(model, window)})
	if answer.status != http.StatusOK && answer.status != http.StatusCreated {
		c.t.Fatalf("create the agent %s: %d %s", name, answer.status, answer.body)
	}
	id, _ := answer.json(c.t)["id"].(string)
	return id
}

func modelOf(model string, window int) any {
	if window == 0 {
		return model
	}
	return map[string]any{"id": model, "context_window_tokens": window}
}

func reportedReply(text string, input int) providerAnswer {
	answer := textReply(text)
	answer.Usage = &providerUsage{InputTokens: input, OutputTokens: 20}
	return answer
}

func (v *conversation) requestsOfTheSession(session string) []*providergatewayv1.ProviderRequest {
	v.c.t.Helper()
	var requests []*providergatewayv1.ProviderRequest
	for _, call := range v.gateway.callsOf("StreamProviderRequest") {
		request := decoded(v.c.t, call.request, &providergatewayv1.ProviderRequest{})
		if request.GetSessionId() == session {
			requests = append(requests, request)
		}
	}
	return requests
}

func kindsOf(requests []*providergatewayv1.ProviderRequest) []string {
	kinds := make([]string, len(requests))
	for i, request := range requests {
		kinds[i] = strings.TrimPrefix(request.GetRequestKind().String(), "PROVIDER_REQUEST_KIND_")
	}
	return kinds
}

func textsOf(request *providergatewayv1.ProviderRequest) []string {
	var texts []string
	for _, entry := range request.GetContext() {
		for _, item := range entry.GetContent() {
			if text := item.GetText(); text != nil {
				texts = append(texts, text.GetText())
			}
		}
	}
	return texts
}

func (c *engineChain) summariesOf(session string) []string {
	c.t.Helper()
	rows, err := c.admin.Query(`SELECT path || ' ' || state FROM session_thread_summaries WHERE session_id = $1 ORDER BY started_at`, session)
	if err != nil {
		c.t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	var summaries []string
	for rows.Next() {
		var summary string
		if err := rows.Scan(&summary); err != nil {
			c.t.Fatal(err)
		}
		summaries = append(summaries, summary)
	}
	return summaries
}

func (c *engineChain) compactionsOf(session string) int {
	c.t.Helper()
	var count int
	if err := c.admin.QueryRow(`SELECT count(*) FROM session_messages WHERE session_id = $1 AND kind = 'compaction'`, session).Scan(&count); err != nil {
		c.t.Fatal(err)
	}
	return count
}

func (c *engineChain) summaryRequestsOf(session string) []string {
	c.t.Helper()
	rows, err := c.admin.Query(`SELECT state || ' ' || coalesce(error_kind, '') FROM session_model_requests
		WHERE session_id = $1 AND request_kind = 'compaction_summary' ORDER BY start_sequence`, session)
	if err != nil {
		c.t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	var requests []string
	for rows.Next() {
		var request string
		if err := rows.Scan(&request); err != nil {
			c.t.Fatal(err)
		}
		requests = append(requests, strings.TrimSpace(request))
	}
	return requests
}

func withoutRepeats(text string) string {
	var shown strings.Builder
	runes := []rune(text)
	for at := 0; at < len(runes); {
		end := at
		for end < len(runes) && runes[end] == runes[at] {
			end++
		}
		if end-at >= 50 {
			fmt.Fprintf(&shown, "%c×%d", runes[at], end-at)
		} else {
			shown.WriteString(string(runes[at:end]))
		}
		at = end
	}
	return shown.String()
}

func compactedEventsOf(t *testing.T, events []map[string]any) int {
	t.Helper()
	count := 0
	for _, event := range events {
		if event["type"] != compactedEvent {
			continue
		}
		count++
		keys := make([]string, 0, len(event))
		for key := range event {
			keys = append(keys, key)
		}
		slices.Sort(keys)
		if want := []string{"id", "processed_at", "type"}; !slices.Equal(keys, want) {
			t.Fatalf("the event of a compaction holds the fields %q; want only %q", keys, want)
		}
	}
	return count
}

func TestAConversationLongerThanTheSmallestWindowIsSummarizedFromAShortenedTranscriptWithoutToolsAndTheTurnGoesOnUnderTheSummary(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	session := c.createSession(v.key, c.createAgentAs(v.key, map[string]any{"name": "small", "model": modelOf(anthropicModel, 32_000), "tools": underAuto}))
	stream := c.follow(v.key, session)
	part := func(turn int) string {
		return fmt.Sprintf("part %d ", turn) + strings.Repeat("w", 40_000) + fmt.Sprintf(" end %d", turn)
	}
	for turn, reported := range []int{2_000, 2_000, 20_000} {
		id := fmt.Sprintf("turn %d", turn+1)
		v.provider.expect(providerExpectation{ID: id, Route: "anthropic-messages", Contains: fmt.Sprintf(" end %d", turn+1), Answer: reportedReply(fmt.Sprintf("noted %d", turn+1), reported)})
		c.sendMessage(v.key, session, part(turn+1))
		v.provider.reached(id, "finished", 30*time.Second)
		c.awaitIdle(v.key, session, turn+1)
	}
	if summaries := c.summariesOf(session); len(summaries) != 0 {
		t.Fatalf("below its ceiling the thread stored the summaries %q; want none", summaries)
	}
	before := len(v.requestsOfTheSession(session))

	const summary = "## Objective\nKeep the parts."
	v.provider.expect(providerExpectation{ID: "summary", Route: "anthropic-messages", Contains: firstSummaryPrompt, Answer: textReply(summary)})
	v.provider.expect(providerExpectation{ID: "after", Route: "anthropic-messages", Contains: "Keep the parts.", Answer: textReply("Done.")})
	c.sendMessage(v.key, session, part(4))
	summarized := v.provider.reached("summary", "finished", 30*time.Second)
	after := v.provider.reached("after", "finished", 30*time.Second)
	c.awaitIdle(v.key, session, 4)

	requests := v.requestsOfTheSession(session)[before:]
	if got, want := kindsOf(requests), []string{"COMPACTION_SUMMARY", "AGENT_PROVIDER_REQUEST"}; !slices.Equal(got, want) {
		t.Fatalf("the fourth turn asked the model %q; want %q", got, want)
	}
	shortened := strings.Join(textsOf(requests[0]), "\n")
	clipped := func(turn int) string {
		return fmt.Sprintf("part %d ", turn) + strings.Repeat("w", 993) + "\n[… 38013 characters omitted …]\n" + strings.Repeat("w", 994) + fmt.Sprintf(" end %d", turn)
	}
	if asked := summarized.asked(t); len(requests[1].GetTools()) == 0 || len(requests[0].GetTools()) != 0 || len(asked.tools) != 0 {
		t.Fatalf("the summary of a shortened transcript was sent the tools %q to the Gateway and %q to the provider; want none while the turn's own request has its tools", requests[0].GetTools(), asked.tools)
	}
	for _, want := range []string{"[User]: " + clipped(1) + "\n\n[User]: " + clipped(2) + "\n\n[User]: " + part(3)} {
		if !strings.Contains(shortened, want) {
			t.Fatalf("the transcript summarized lacks %.80q:\n%s", want, withoutRepeats(shortened))
		}
	}
	if strings.Contains(shortened, "noted") || !strings.HasPrefix(textsOf(requests[0])[len(textsOf(requests[0]))-1], firstSummaryPrompt) {
		t.Fatalf("the transcript summarized holds a reply or does not end in the summary prompt:\n%s", withoutRepeats(shortened))
	}
	checkpoint := textsOf(requests[1])[0]
	if !strings.Contains(checkpoint, summary) || !strings.Contains(checkpoint, "<recent-context>") || !strings.Contains(checkpoint, "noted 3") {
		t.Fatalf("the request after the summary opens with %.400q; want the summary and the kept reply as its recent context", checkpoint)
	}
	if body := after.Body; strings.Contains(body, " end 1") || strings.Contains(body, " end 2") || strings.Contains(body, " end 3") || !strings.Contains(body, part(4)) {
		t.Fatalf("the request after the summary still holds a summarized turn or lacks the fourth part whole")
	}
	if got, want := c.summariesOf(session), []string{"sync swapped"}; !slices.Equal(got, want) {
		t.Fatalf("the thread stored the summaries %q; want %q", got, want)
	}
	if got, want := c.summaryRequestsOf(session), []string{"completed"}; !slices.Equal(got, want) {
		t.Fatalf("the summary requests are stored as %q; want %q", got, want)
	}
	if got := c.compactionsOf(session); got != 1 {
		t.Fatalf("the thread holds %d compaction entries; want 1", got)
	}
	events := c.sessionEvents(v.key, session)
	if got := compactedEventsOf(t, events); got != 1 {
		t.Fatalf("the Session's events show %d compactions; want 1", got)
	}
	if got := stream.await(compactedEvent, 1); len(got) != 1 {
		t.Fatalf("the Session stream gave %d compactions; want 1", len(got))
	}
	for _, line := range transcript(events) {
		if strings.HasPrefix(line, "session.error") || strings.Contains(line, "Keep the parts.") {
			t.Fatalf("the Session's events show %q", line)
		}
	}
}

func TestAnAgentsContextWindowIsFixedForEachSessionWhenItStartsAndAnOpenAIModelWithoutOneSummarizesInTheBackgroundAboveItsDefault(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	fixed := c.createAgentWithAWindow(v.key, "fixed", anthropicModel, 64_000)
	first := c.createSession(v.key, fixed)
	changed := c.call(http.MethodPost, "/v1/agents/"+fixed, apiKey(v.key), map[string]any{"version": 1, "model": modelOf(anthropicModel, 200_000)})
	if changed.status != http.StatusOK {
		t.Fatalf("change the agent's window: %d %s", changed.status, changed.body)
	}
	if version := changed.json(t)["version"]; version != float64(2) {
		t.Fatalf("the changed agent is of version %v; want 2", version)
	}
	second := c.createSession(v.key, fixed)
	defaulted := c.createSession(v.key, c.createAgentWithAWindow(v.key, "defaulted", vectorModel, 0))
	raised := c.createSession(v.key, c.createAgentWithAWindow(v.key, "raised", vectorModel, 500_000))

	type session struct {
		name, id, route string
		reported        int
		summarizes      bool
	}
	sessions := []session{
		{"first", first, "anthropic-messages", 50_000, true},
		{"second", second, "anthropic-messages", 50_000, false},
		{"defaulted", defaulted, "openai-responses", 200_000, true},
		{"raised", raised, "openai-responses", 200_000, false},
	}
	opening := func(name string) string { return "opening of " + name + " " + strings.Repeat("o", 60_000) }
	for _, s := range sessions {
		v.provider.expect(providerExpectation{ID: s.name + " opens", Route: s.route, Contains: "opening of " + s.name, Answer: reportedReply("opened "+s.name, s.reported)})
		c.sendMessage(v.key, s.id, opening(s.name))
		v.provider.reached(s.name+" opens", "finished", 30*time.Second)
		c.awaitIdle(v.key, s.id, 1)
		if s.summarizes {
			v.provider.expect(providerExpectation{ID: s.name + " summary", Route: s.route, Contains: firstSummaryPrompt, Answer: textReply("## Objective\nOpen " + s.name + ".")})
		}
		v.provider.expect(providerExpectation{ID: s.name + " goes on", Route: s.route, Contains: "next of " + s.name, Answer: textReply("went on " + s.name)})
		c.sendMessage(v.key, s.id, "next of "+s.name)
		v.provider.reached(s.name+" goes on", "finished", 30*time.Second)
		if s.summarizes {
			v.provider.reached(s.name+" summary", "finished", 30*time.Second)
		}
		c.awaitIdle(v.key, s.id, 2)
	}
	for _, s := range sessions {
		kinds := kindsOf(v.requestsOfTheSession(s.id))
		want := []string{"AGENT_PROVIDER_REQUEST", "AGENT_PROVIDER_REQUEST"}
		if s.summarizes {
			want = []string{"AGENT_PROVIDER_REQUEST", "COMPACTION_SUMMARY", "AGENT_PROVIDER_REQUEST"}
		}
		slices.Sort(kinds)
		slices.Sort(want)
		if !slices.Equal(kinds, want) {
			t.Fatalf("the Session %s asked the model %q; want %q", s.name, kinds, want)
		}
	}
	c.eventually("the background summary of the defaulted Session is stored", 30*time.Second, func() (bool, string) {
		summaries := c.summariesOf(defaulted)
		return slices.Equal(summaries, []string{"background stored"}), fmt.Sprint(summaries)
	})
	if got, want := c.summariesOf(first), []string{"sync swapped"}; !slices.Equal(got, want) {
		t.Fatalf("the Session that keeps the window of 64000 stored the summaries %q; want %q", got, want)
	}
}

const (
	longFirstMessage  = 520_000
	longSecondMessage = 440_000
)

func (r *reviewedCommands) runs(cmd, output, reply string) {
	r.v.c.t.Helper()
	ran := r.atTheMachine(30*time.Second, cmd)
	r.v.provider.expect(providerExpectation{ID: reply, Route: "anthropic-messages", Contains: output, Answer: textReply(reply)})
	r.laptop.ends(ran, 0, output+"\n", "")
	r.v.provider.reached(reply, "finished", 30*time.Second)
}

func longReviewedConversation(t *testing.T) *reviewedCommands {
	t.Helper()
	return longConversationJudgedBy(t, "")
}

func longConversationJudgedBy(t *testing.T, policy string) *reviewedCommands {
	t.Helper()
	r := commandsJudgedBy(t, policy, reviewsEndAfterTwoSeconds,
		"TETRAL_RUNTIME_APPROVAL_REVIEW_MESSAGE_ENTRY_TOKENS=200000", "TETRAL_RUNTIME_APPROVAL_REVIEW_MESSAGE_TOTAL_TOKENS=300000")
	one := r.reviewed("sudo make one")
	opening := r.willBeAnswered(one, allowing())
	r.v.provider.expect(providerExpectation{ID: "first turn", Route: "anthropic-messages", Contains: "first end", Answer: calls(callOf("exec_command", one))})
	r.v.c.sendMessage(r.v.key, r.session, "first words "+strings.Repeat("a", longFirstMessage)+" first end")
	r.v.provider.reached(opening.id, "finished", 60*time.Second)
	r.runs("sudo make one", "one done", "Made one.")
	r.v.c.awaitIdle(r.v.key, r.session, 1)
	return r
}

const (
	builtInPolicyOpening = "You are judging one planned agent action."
	materialGuideOpening = "# How to read the review material"
)

func reviewPolicyOf(request *providergatewayv1.ProviderRequest) string {
	for _, segment := range request.GetSystem() {
		if segment.GetKind() == providergatewayv1.SystemSegmentKind_SYSTEM_SEGMENT_KIND_APPROVAL_REVIEWER_POLICY {
			return segment.GetText()
		}
	}
	return ""
}

func TestATrunkReviewerWhoseCompactionOutlastsTheReviewDeadlineFinishesItWhileATemporaryReviewerTakesTheNextCallAndTheCallAfterIsReviewedFromTheCheckpoint(t *testing.T) {
	besideOtherTests(t)
	theTrunkSummarizesBesideATemporaryReviewerAndReviewsAgainOnAColdRuntime(t, "")
}

func TestASessionsReviewerInstructionsAreWhatEveryReviewTheTrunksSummaryATemporaryReviewerAndAColdRuntimeAskWithAndOnlyReviewsCarryTheAnswerFormat(t *testing.T) {
	besideOtherTests(t)
	theTrunkSummarizesBesideATemporaryReviewerAndReviewsAgainOnAColdRuntime(t, "Rule 7f3a of this session: allow a build that the user asked for & deny every deletion outside <the project>.")
}

func theTrunkSummarizesBesideATemporaryReviewerAndReviewsAgainOnAColdRuntime(t *testing.T, policy string) {
	t.Helper()
	r := longConversationJudgedBy(t, policy)
	v, c := r.v, r.v.c
	second := "second words " + strings.Repeat("b", longSecondMessage) + " second end"
	two, three, four, five := r.reviewed("sudo make two"), r.reviewed("sudo make three"), r.reviewed("sudo make four"), r.reviewed("sudo make five")

	const summary = "## Objective\nMake the parts."
	v.provider.expect(providerExpectation{ID: "trunk summary", Route: reviewerRoute, Credential: openaiPlatformKey, Contains: firstSummaryPrompt, Held: true, Answer: textReply(summary)})
	v.provider.expect(providerExpectation{ID: "second turn", Route: "anthropic-messages", Contains: "second end", Answer: calls(callOf("exec_command", two))})
	r.asks("after the deadline", "did not finish before its deadline", callOf("exec_command", three))
	beside := r.willBeAnswered(three, allowing())
	c.sendMessage(v.key, r.session, second)
	held := v.provider.reached("trunk summary", "arrived", 60*time.Second)
	besideAsked := v.provider.reached(beside.id, "finished", 60*time.Second)
	r.runs("sudo make three", "three done", "Made three.")
	c.awaitIdle(v.key, r.session, 2)
	if state, err := v.provider.state(); err != nil || slices.ContainsFunc(state.Arrivals, func(arrival providerArrival) bool { return arrival.Expectation == "trunk summary" && arrival.Finished }) {
		t.Fatalf("the trunk's summary ended before it was released, or the state is not read: %v", err)
	}
	if got := len(v.controller.callsOf("EnsureApprovalReviewerSidecar")); got != 1 {
		t.Fatalf("while the trunk summarized, %d temporary reviewers were ensured; want 1", got)
	}
	if summaries := c.summariesOf(r.session); len(summaries) != 0 {
		t.Fatalf("before its summary was answered the trunk stored %q; want nothing", summaries)
	}

	v.provider.release("trunk summary")
	c.eventually("the trunk swaps its summary in", 30*time.Second, func() (bool, string) {
		summaries := c.summariesOf(r.session)
		return slices.Equal(summaries, []string{"sync swapped"}), fmt.Sprint(summaries)
	})
	back := r.willBeAnswered(four, allowing())
	v.provider.expect(providerExpectation{ID: "third turn", Route: "anthropic-messages", Contains: "third words", Answer: calls(callOf("exec_command", four))})
	c.sendMessage(v.key, r.session, "third words")
	backAsked := v.provider.reached(back.id, "finished", 60*time.Second)
	r.runs("sudo make four", "four done", "Made four.")
	c.awaitIdle(v.key, r.session, 3)

	r.theRuntimeIsKilledAndStartedAgain()
	cold := r.willBeAnswered(five, allowing())
	v.provider.expect(providerExpectation{ID: "fourth turn", Route: "anthropic-messages", Contains: "fourth words", Answer: calls(callOf("exec_command", five))})
	c.sendMessage(v.key, r.session, "fourth words")
	v.provider.reached(cold.id, "finished", 60*time.Second)
	r.runs("sudo make five", "five done", "Made five.")
	c.awaitIdle(v.key, r.session, 4)

	var reviews, summaries []*providergatewayv1.ProviderRequest
	for _, request := range v.requestsOfTheSession(r.session) {
		switch request.GetRequestKind() {
		case providergatewayv1.ProviderRequestKind_PROVIDER_REQUEST_KIND_APPROVAL_REVIEWER:
			reviews = append(reviews, request)
		case providergatewayv1.ProviderRequestKind_PROVIDER_REQUEST_KIND_APPROVAL_REVIEWER_COMPACTION:
			summaries = append(summaries, request)
		}
	}
	if len(reviews) != 4 || len(summaries) != 1 {
		t.Fatalf("the reviewers were asked %d reviews and %d summaries; want 4 and 1", len(reviews), len(summaries))
	}
	trunk := reviews[0].GetSessionThreadId()
	threads := []string{summaries[0].GetSessionThreadId(), reviews[2].GetSessionThreadId(), reviews[3].GetSessionThreadId()}
	if !slices.Equal(threads, []string{trunk, trunk, trunk}) || reviews[1].GetSessionThreadId() == trunk || !strings.HasPrefix(reviews[1].GetSessionThreadId(), "thrd_aprv_sidecar_") {
		t.Fatalf("the summary, the review after it and the cold Runtime's review were asked on %q and the review beside on %s; want the trunk %s for the first three and a temporary reviewer's thread for the last", threads, reviews[1].GetSessionThreadId(), trunk)
	}
	if summaries[0].OutputSchemaJson != nil || !strings.Contains(held.Body, "first end") || strings.Contains(held.Body, "second end") {
		t.Fatal("the trunk's summary request asks for an answer format, lacks the first review's material or holds the second message")
	}
	instructions := reviewPolicyOf(reviews[0])
	own, guide, split := strings.Cut(instructions, "\n\n"+materialGuideOpening)
	if !split || guide == "" || policy != "" && own != policy || policy == "" && !strings.HasPrefix(own, builtInPolicyOpening) {
		t.Fatalf("the first review was asked with %d bytes of instructions that begin %q; want the policy %q (the built-in one when empty), a blank line and the guide to the material", len(instructions), instructions[:min(len(instructions), 80)], policy)
	}
	for at, request := range append(slices.Clone(reviews), summaries[0]) {
		if got := reviewPolicyOf(request); got != instructions {
			t.Fatalf("request %d of the reviewers (%s) holds %d bytes of instructions that begin %q; want the first review's", at, request.GetRequestKind(), len(got), got[:min(len(got), 80)])
		}
		if isReview := request.GetRequestKind() == providergatewayv1.ProviderRequestKind_PROVIDER_REQUEST_KIND_APPROVAL_REVIEWER; (request.OutputSchemaJson != nil) != isReview {
			t.Fatalf("request %d of the reviewers (%s) asks for an answer format: %t; want it of a review only", at, request.GetRequestKind(), request.OutputSchemaJson != nil)
		}
	}
	arrived := r.reviewerArrivals()
	if len(arrived) != 4 {
		t.Fatalf("the reviewer model was asked for %d reviews; want 4", len(arrived))
	}
	for at, arrival := range append(arrived, held) {
		if got := instructionsOf(t, arrival); got != instructions {
			t.Fatalf("the provider's request %d of a reviewer begins with %d bytes of instructions that begin %q; want what the Gateway was given", at, len(got), got[:min(len(got), 80)])
		}
	}
	if besideAsked.Review.Actions != 1 || !strings.HasPrefix(materialOf(besideAsked)[0], "[1] user: first words") || !slices.ContainsFunc(materialOf(besideAsked), func(line string) bool { return strings.HasSuffix(line, "second end") }) {
		t.Fatalf("the temporary reviewer was asked %d actions; want a first review of its own from the start of the Session", besideAsked.Review.Actions)
	}
	texts := strings.Join(backAsked.Review.Texts, "\n")
	if !strings.Contains(textsOf(reviews[2])[0], summary) || !strings.Contains(texts, "first end") || !strings.Contains(texts, "second end") || !strings.Contains(texts, "third words") {
		t.Fatal("the review after the summary does not open with the trunk's checkpoint and give the developer's messages again")
	}
	r.hasTheResults("ok "+ran("one done"), "error "+pastTheDeadline, "ok "+ran("three done"), "ok "+ran("four done"), "ok "+ran("five done"))
	if got := c.compactionsOf(r.session); got != 1 {
		t.Fatalf("the Session holds %d compaction entries; want the trunk's 1", got)
	}
	events := c.sessionEvents(v.key, r.session)
	if got := compactedEventsOf(t, events); got != 0 {
		t.Fatalf("the Session's events show %d compactions; want none of a reviewer's", got)
	}
	for _, line := range transcript(events) {
		if strings.HasPrefix(line, "session.error") || strings.Contains(line, "Make the parts.") {
			t.Fatalf("the Session's events show %q", line)
		}
	}
	r.nothingOfAReviewIsLeftOpen()
}

func TestATrunkReviewThatTheProviderRejectsAsTooLongFailsAndTheNextTrunkReviewSummarizesTheConversationFirstThoughItIsBelowTheCeiling(t *testing.T) {
	besideOtherTests(t)
	r := commandsUnderReview(t, "TETRAL_RUNTIME_APPROVAL_REVIEW_MESSAGE_ENTRY_TOKENS=200000", "TETRAL_RUNTIME_APPROVAL_REVIEW_MESSAGE_TOTAL_TOKENS=300000")
	v, c := r.v, r.v.c
	one, two, three := r.reviewed("sudo make one"), r.reviewed("sudo make two"), r.reviewed("sudo make three")
	first := r.willBeAnswered(one, allowing())
	v.provider.expect(providerExpectation{ID: "first turn", Route: "anthropic-messages", Contains: "first end", Answer: calls(callOf("exec_command", one))})
	c.sendMessage(v.key, r.session, "first words "+strings.Repeat("a", 120_000)+" first end")
	v.provider.reached(first.id, "finished", 60*time.Second)
	r.runs("sudo make one", "one done", "Made one.")
	c.awaitIdle(v.key, r.session, 1)

	rejected := r.willBeAnswered(two, tooLong())
	v.provider.expect(providerExpectation{ID: "second turn", Route: "anthropic-messages", Contains: "second words", Answer: calls(callOf("exec_command", two))})
	r.asks("without a decision", reviewWithNoDecision, providerReplyEvent{Type: "text", Text: "Two was not made."})
	c.sendMessage(v.key, r.session, "second words")
	v.provider.reached(rejected.id, "finished", 30*time.Second)
	v.provider.reached("without a decision", "finished", 30*time.Second)
	c.awaitIdle(v.key, r.session, 2)

	const summary = "## Objective\nMake the parts."
	v.provider.expect(providerExpectation{ID: "trunk summary", Route: reviewerRoute, Credential: openaiPlatformKey, Contains: firstSummaryPrompt, Answer: textReply(summary)})
	third := r.willBeAnswered(three, allowing())
	v.provider.expect(providerExpectation{ID: "third turn", Route: "anthropic-messages", Contains: "third words", Answer: calls(callOf("exec_command", three))})
	c.sendMessage(v.key, r.session, "third words")
	v.provider.reached(third.id, "finished", 60*time.Second)
	r.runs("sudo make three", "three done", "Made three.")
	c.awaitIdle(v.key, r.session, 3)

	var asked []string
	var reviews []*providergatewayv1.ProviderRequest
	for _, request := range v.requestsOfTheSession(r.session) {
		switch request.GetRequestKind() {
		case providergatewayv1.ProviderRequestKind_PROVIDER_REQUEST_KIND_APPROVAL_REVIEWER:
			reviews = append(reviews, request)
		case providergatewayv1.ProviderRequestKind_PROVIDER_REQUEST_KIND_APPROVAL_REVIEWER_COMPACTION:
		default:
			continue
		}
		asked = append(asked, kindsOf([]*providergatewayv1.ProviderRequest{request})[0])
	}
	if want := []string{"APPROVAL_REVIEWER", "APPROVAL_REVIEWER", "APPROVAL_REVIEWER_COMPACTION", "APPROVAL_REVIEWER"}; !slices.Equal(asked, want) {
		t.Fatalf("the reviewer was asked %q; want the first review, the one rejected as too long, a summary of the trunk's conversation and the next review", asked)
	}
	if !strings.Contains(textsOf(reviews[2])[0], summary) {
		t.Fatal("the review after the summary does not open with the trunk's checkpoint")
	}
	r.hasTheResults("ok "+ran("one done"), "error "+failedReview(reviewWithNoDecision), "ok "+ran("three done"))
	r.nothingOfAReviewIsLeftOpen()
}

func (v *conversation) reviewerKindsOf(session string) []string {
	v.c.t.Helper()
	var asked []*providergatewayv1.ProviderRequest
	for _, request := range v.requestsOfTheSession(session) {
		switch request.GetRequestKind() {
		case providergatewayv1.ProviderRequestKind_PROVIDER_REQUEST_KIND_APPROVAL_REVIEWER,
			providergatewayv1.ProviderRequestKind_PROVIDER_REQUEST_KIND_APPROVAL_REVIEWER_COMPACTION:
			asked = append(asked, request)
		}
	}
	return kindsOf(asked)
}

const (
	reviewerWindow     = 258_000
	firstRationale     = "The first part is built as the user asked."
	reviewUsageOfFirst = `SELECT (input_uncached_tokens + coalesce(input_cache_read_tokens, 0) + coalesce(input_cache_write_tokens, 0) + output_total_tokens)::int FROM session_model_requests WHERE session_id = $1 AND request_kind = 'approval_reviewer' AND state = 'completed' ORDER BY started_at LIMIT 1`
)

func carriesTheFirstRationale(summary *providergatewayv1.ProviderRequest) bool {
	return strings.Contains(strings.Join(textsOf(summary), "\n"), firstRationale)
}

func TestATrunkReviewAfterOneWhoseReportedUsageReachedTheCeilingSummarizesTheConversationFirstSizedFromThatUsage(t *testing.T) {
	t.Parallel()
	for _, prior := range []struct {
		name  string
		input int
		whole bool
	}{
		{"the whole history fits the summary under an output limit of what the window has left", 232_200, true},
		{"the whole history is over the summary's fit so the kept verdict is left out", 249_000, false},
	} {
		t.Run(prior.name, func(t *testing.T) {
			besideOtherTests(t)
			r := commandsUnderReview(t, "TETRAL_RUNTIME_APPROVAL_REVIEW_MESSAGE_ENTRY_TOKENS=200000", "TETRAL_RUNTIME_APPROVAL_REVIEW_MESSAGE_TOTAL_TOKENS=300000")
			v, c := r.v, r.v.c
			one, two := r.reviewed("sudo make one"), r.reviewed("sudo make two")
			reported := verdict("allow", "low", firstRationale)
			reported.Usage = &providerUsage{InputTokens: prior.input, OutputTokens: 12}
			first := r.willBeAnswered(one, reported)
			v.provider.expect(providerExpectation{ID: "first turn", Route: "anthropic-messages", Contains: "first end", Answer: calls(callOf("exec_command", one))})
			c.sendMessage(v.key, r.session, "first words "+strings.Repeat("a", 120_000)+" first end")
			v.provider.reached(first.id, "finished", 60*time.Second)
			r.runs("sudo make one", "one done", "Made one.")
			c.awaitIdle(v.key, r.session, 1)
			used := c.count(reviewUsageOfFirst, r.session)
			if used != prior.input+12 {
				t.Fatalf("the first review stored a usage of %d; want the %d it reported", used, prior.input+12)
			}

			const summary = "## Objective\nMake the parts."
			v.provider.expect(providerExpectation{ID: "trunk summary", Route: reviewerRoute, Credential: openaiPlatformKey, Contains: firstSummaryPrompt, Answer: textReply(summary)})
			second := r.willBeAnswered(two, allowing())
			v.provider.expect(providerExpectation{ID: "second turn", Route: "anthropic-messages", Contains: "second words", Answer: calls(callOf("exec_command", two))})
			c.sendMessage(v.key, r.session, "second words")
			v.provider.reached(second.id, "finished", 60*time.Second)
			r.runs("sudo make two", "two done", "Made two.")
			c.awaitIdle(v.key, r.session, 2)

			if got, want := v.reviewerKindsOf(r.session), []string{"APPROVAL_REVIEWER", "APPROVAL_REVIEWER_COMPACTION", "APPROVAL_REVIEWER"}; !slices.Equal(got, want) {
				t.Fatalf("the reviewer was asked %q; want the first review, whose usage reached the ceiling, then a summary before the next review", got)
			}
			asked := v.kindsAskedOf(r.session, providergatewayv1.ProviderRequestKind_PROVIDER_REQUEST_KIND_APPROVAL_REVIEWER_COMPACTION)[0]
			limit := int(asked.GetLimits().GetMaxOutputTokens())
			if prior.whole && (!carriesTheFirstRationale(asked) || limit < 1 || limit > reviewerWindow-used) {
				t.Fatalf("the summary after a review that used %d tokens carries the first verdict %t with an output limit of %d; want the whole history with a limit from 1 to the %d tokens the window has left", used, carriesTheFirstRationale(asked), limit, reviewerWindow-used)
			}
			if !prior.whole && (carriesTheFirstRationale(asked) || len(asked.GetTools()) == 0) {
				t.Fatalf("the summary after a review that used %d tokens carries the first verdict %t and %d tools; want the history before its kept verdict, with the reviewer's command", used, carriesTheFirstRationale(asked), len(asked.GetTools()))
			}
			reviews := v.kindsAskedOf(r.session, providergatewayv1.ProviderRequestKind_PROVIDER_REQUEST_KIND_APPROVAL_REVIEWER)
			if !strings.Contains(textsOf(reviews[1])[0], summary) {
				t.Fatal("the review after the summary does not open with the trunk's checkpoint")
			}
			r.hasTheResults("ok "+ran("one done"), "ok "+ran("two done"))
			r.nothingOfAReviewIsLeftOpen()
		})
	}
}

func TestATrunkReviewRejectedAsTooLongIsTheFirstRefusalOfTheNextSummaryWhichIsTriedAtFourShorterLimitsOnly(t *testing.T) {
	besideOtherTests(t)
	r := commandsUnderReview(t, "TETRAL_RUNTIME_APPROVAL_REVIEW_MESSAGE_ENTRY_TOKENS=200000", "TETRAL_RUNTIME_APPROVAL_REVIEW_MESSAGE_TOTAL_TOKENS=300000")
	v, c := r.v, r.v.c
	one, two, three := r.reviewed("sudo make one"), r.reviewed("sudo make two"), r.reviewed("sudo make three")
	reported := verdict("allow", "low", firstRationale)
	reported.Usage = &providerUsage{InputTokens: 210_000, OutputTokens: 12}
	first := r.willBeAnswered(one, reported)
	v.provider.expect(providerExpectation{ID: "first turn", Route: "anthropic-messages", Contains: "first end", Answer: calls(callOf("exec_command", one))})
	c.sendMessage(v.key, r.session, "first words "+strings.Repeat("a", 120_000)+" first end")
	v.provider.reached(first.id, "finished", 60*time.Second)
	r.runs("sudo make one", "one done", "Made one.")
	c.awaitIdle(v.key, r.session, 1)

	rejected := r.willBeAnswered(two, tooLong())
	v.provider.expect(providerExpectation{ID: "second turn", Route: "anthropic-messages", Contains: "second words", Answer: calls(callOf("exec_command", two))})
	r.asks("without a decision", reviewWithNoDecision, providerReplyEvent{Type: "text", Text: "Two was not made."})
	c.sendMessage(v.key, r.session, "second words")
	v.provider.reached(rejected.id, "finished", 30*time.Second)
	v.provider.reached("without a decision", "finished", 30*time.Second)
	c.awaitIdle(v.key, r.session, 2)

	for limit := 1; limit <= 4; limit++ {
		v.provider.expect(providerExpectation{ID: fmt.Sprintf("refused summary %d", limit), Route: reviewerRoute, Credential: openaiPlatformKey, Contains: firstSummaryPrompt, Answer: tooLong()})
	}
	v.provider.expect(providerExpectation{ID: "third turn", Route: "anthropic-messages", Contains: "third words", Answer: calls(callOf("exec_command", three))})
	r.asks("after the summaries were refused", reviewWithNoDecision, providerReplyEvent{Type: "text", Text: "Three was not made."})
	c.sendMessage(v.key, r.session, "third words")
	v.provider.reached("after the summaries were refused", "finished", 60*time.Second)
	c.awaitIdle(v.key, r.session, 3)

	want := []string{"APPROVAL_REVIEWER", "APPROVAL_REVIEWER", "APPROVAL_REVIEWER_COMPACTION", "APPROVAL_REVIEWER_COMPACTION", "APPROVAL_REVIEWER_COMPACTION", "APPROVAL_REVIEWER_COMPACTION"}
	if got := v.reviewerKindsOf(r.session); !slices.Equal(got, want) {
		t.Fatalf("the reviewer was asked %q; want the review rejected as too long to count as the summary's first refusal, then four shorter summaries and no review", got)
	}
	if summaries := v.kindsAskedOf(r.session, providergatewayv1.ProviderRequestKind_PROVIDER_REQUEST_KIND_APPROVAL_REVIEWER_COMPACTION); carriesTheFirstRationale(summaries[0]) {
		t.Fatalf("the first summary, at 85%% of the estimate of the rejected review after one that used %d tokens, carries the first verdict; want the history before its kept verdict", c.count(reviewUsageOfFirst, r.session))
	}
	r.hasTheResults("ok "+ran("one done"), "error "+failedReview(reviewWithNoDecision), "error "+failedReview(reviewWithNoDecision))
	r.nothingOfAReviewIsLeftOpen()
}

func (c *engineChain) summariesAndReasonsOf(session string) []string {
	c.t.Helper()
	rows, err := c.admin.Query(`SELECT path || ' ' || state || coalesce(' ' || void_reason, '') FROM session_thread_summaries WHERE session_id = $1 ORDER BY started_at`, session)
	if err != nil {
		c.t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	var summaries []string
	for rows.Next() {
		var summary string
		if err := rows.Scan(&summary); err != nil {
			c.t.Fatal(err)
		}
		summaries = append(summaries, summary)
	}
	return summaries
}

func TestASummaryOfATrunkReviewerStoredByARuntimeKilledBeforeItsSwapIsVoidedWhenTheNextRuntimeStoresTheTrunksNextSummaryAndThatOneIsSwappedIn(t *testing.T) {
	besideOtherTests(t)
	r := commandsUnderReview(t, "TETRAL_RUNTIME_APPROVAL_REVIEW_TIMEOUT_MS=5000",
		"TETRAL_RUNTIME_APPROVAL_REVIEW_MESSAGE_ENTRY_TOKENS=200000", "TETRAL_RUNTIME_APPROVAL_REVIEW_MESSAGE_TOTAL_TOKENS=300000")
	v, c := r.v, r.v.c
	const lost, next = "## Objective\nNever swapped.", "## Objective\nMake the rest."
	swap := v.controller.holdEvery("CommitCompaction", func(request []byte) bool {
		var commit agentcontrollerv1.CommitCompactionRequest
		return proto.Unmarshal(request, &commit) == nil && commit.GetScope().GetSessionId() == r.session && strings.Contains(commit.GetText(), lost)
	})
	turn := func(id, words, cmd string, answer providerAnswer) {
		t.Helper()
		command := r.reviewed(cmd)
		review := r.willBeAnswered(command, answer)
		v.provider.expect(providerExpectation{ID: id, Route: "anthropic-messages", Contains: words, Answer: calls(callOf("exec_command", command))})
		c.sendMessage(v.key, r.session, words)
		v.provider.reached(review.id, "finished", 60*time.Second)
	}
	turn("first turn", "first words "+strings.Repeat("a", 120_000)+" first end", "sudo make one", allowing())
	r.runs("sudo make one", "one done", "Made one.")
	c.awaitIdle(v.key, r.session, 1)
	r.asks("first unavailable", "sudo make two", providerReplyEvent{Type: "text", Text: "Two was not made."})
	turn("second turn", "second words", "sudo make two", tooLong())
	c.awaitIdle(v.key, r.session, 2)
	v.provider.expect(providerExpectation{ID: "lost summary", Route: reviewerRoute, Credential: openaiPlatformKey, Contains: firstSummaryPrompt, Answer: textReply(lost)})
	r.asks("after the deadline", "did not finish before its deadline", providerReplyEvent{Type: "text", Text: "Three was not made."})
	three := r.reviewed("sudo make three")
	v.provider.expect(providerExpectation{ID: "third turn", Route: "anthropic-messages", Contains: "third words", Answer: calls(callOf("exec_command", three))})
	c.sendMessage(v.key, r.session, "third words")
	swap.await(60 * time.Second)
	v.provider.reached("after the deadline", "finished", 60*time.Second)
	c.awaitIdle(v.key, r.session, 3)
	if got, want := c.summariesAndReasonsOf(r.session), []string{"sync stored"}; !slices.Equal(got, want) {
		t.Fatalf("while its swap is held the trunk's summaries are %q; want %q", got, want)
	}

	v.killRuntime()
	swap.lose()
	v.startRuntime()
	turn("fourth turn", "fourth words", "sudo make four", allowing())
	r.runs("sudo make four", "four done", "Made four.")
	c.awaitIdle(v.key, r.session, 4)
	r.asks("second unavailable", "sudo make five", providerReplyEvent{Type: "text", Text: "Five was not made."})
	turn("fifth turn", "fifth words", "sudo make five", tooLong())
	c.awaitIdle(v.key, r.session, 5)
	v.provider.expect(providerExpectation{ID: "next summary", Route: reviewerRoute, Credential: openaiPlatformKey, Contains: firstSummaryPrompt, Answer: textReply(next)})
	six := r.reviewed("sudo make six")
	review := r.willBeAnswered(six, allowing())
	v.provider.expect(providerExpectation{ID: "sixth turn", Route: "anthropic-messages", Contains: "sixth words", Answer: calls(callOf("exec_command", six))})
	c.sendMessage(v.key, r.session, "sixth words")
	v.provider.reached("next summary", "finished", 60*time.Second)
	c.eventually("the next Runtime's summary of the trunk is stored and swapped in", 30*time.Second, func() (bool, string) {
		got := c.summariesAndReasonsOf(r.session)
		return slices.Equal(got, []string{"sync voided swap_failed", "sync swapped"}), fmt.Sprintf("summaries %q; want the one the killed Runtime stored voided as swap_failed and the next swapped in", got)
	})
	asked := v.provider.reached(review.id, "finished", 60*time.Second)
	r.runs("sudo make six", "six done", "Made six.")
	c.awaitIdle(v.key, r.session, 6)
	if !strings.Contains(strings.Join(asked.Review.Texts, "\n"), "sixth words") {
		t.Fatal("the review after the swap does not give the developer's newest message")
	}
	r.hasTheResults("ok "+ran("one done"), "error "+failedReview(reviewWithNoDecision), "error "+pastTheDeadline,
		"ok "+ran("four done"), "error "+failedReview(reviewWithNoDecision), "ok "+ran("six done"))
	r.nothingOfAReviewIsLeftOpen()
}

func TestAPredefinedChildKeepsTheContextWindowItsAgentHadWhenTheSessionStartedAndASelfCopyKeepsTheParents(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	answers := v.holdTheAnswersOfSubAgents()
	worker := c.createAgentAs(v.key, map[string]any{"name": "worker", "model": modelOf(workerModel, 48_000)})
	lead := c.createAgentAs(v.key, map[string]any{"name": "lead", "model": modelOf(leadModel, 64_000),
		"multiagent": subAgents("disabled", map[string]any{"type": "agent", "id": worker}, map[string]any{"type": "self"})})
	session := c.createSession(v.key, lead)
	if changed := c.call(http.MethodPost, "/v1/agents/"+worker, apiKey(v.key), map[string]any{"version": 1, "model": modelOf(workerModel, 200_000)}); changed.status != http.StatusOK || changed.json(t)["version"] != float64(2) {
		t.Fatalf("the worker's window is not changed in a second version: %d %s", changed.status, changed.body)
	}

	kinds := []string{"earlier", "copy"}
	v.provider.expect(providerExpectation{ID: "splits", Thread: "main", Contains: "split the work", Answer: calls(
		spawn("earlier", map[string]any{"agent": "worker"}), spawn("copy", map[string]any{"agent": "lead"}))})
	for _, kind := range kinds {
		looks := calls(callOf("exec_command", map[string]any{"cmd": "ls", "computer_id": "cmp_missing"}))
		looks.Usage = &providerUsage{InputTokens: 30_000, OutputTokens: 20}
		v.provider.expect(providerExpectation{ID: kind + " looks", Route: "anthropic-messages", Thread: kind, Contains: "do the part of " + kind, Answer: looks})
	}
	v.provider.expect(providerExpectation{ID: "earlier summary", Route: "anthropic-messages", Thread: "earlier", Contains: firstSummaryPrompt, Answer: textReply("## Objective\nDo the earlier part.")})
	for _, kind := range kinds {
		v.provider.expect(providerExpectation{ID: kind, Route: "anthropic-messages", Thread: kind, Answer: textReply("Done by " + kind + ".")})
	}
	v.provider.expect(providerExpectation{ID: "waits", Thread: "main", Contains: "do the part of copy", Answer: calls(about("wait_agent", "earlier"), about("wait_agent", "copy"))})
	v.provider.expect(providerExpectation{ID: "ends", Thread: "main", Contains: "Done by copy.", Held: true, Answer: textReply("Both are done.")})
	v.provider.expect(providerExpectation{ID: "notes", Thread: "main", Contains: "Both are done.", Answer: textReply("Noted.")})
	c.sendMessage(v.key, session, "split the work")
	v.provider.reached("earlier summary", "finished", 60*time.Second)
	v.provider.reached("ends", "arrived", 60*time.Second)
	answers.release()
	c.awaitMailsTakenByTheMainThread(session, 2)
	v.provider.release("ends")
	v.provider.reached("notes", "finished", 60*time.Second)
	c.awaitRest(v.key, session)

	summarized := v.kindsAskedOf(session, providergatewayv1.ProviderRequestKind_PROVIDER_REQUEST_KIND_COMPACTION_SUMMARY)
	if len(summarized) != 1 {
		t.Fatalf("the Session asked for %d summaries; want the predefined child's 1", len(summarized))
	}
	var role, agent string
	if err := c.admin.QueryRow(`SELECT role, coalesce(agent_json::text, '') FROM session_threads WHERE session_id = $1 AND id = $2`, session, summarized[0].GetSessionThreadId()).Scan(&role, &agent); err != nil {
		t.Fatal(err)
	}
	if role != "subagent" || !strings.Contains(agent, worker) {
		t.Fatalf("the summary was asked on a thread of the role %q running as %s; want the worker's child", role, agent)
	}
	c.awaitSummaries(session, "background stored")
}

func TestATrunkReviewerKilledWhileItsSummaryIsOutAfterTheReviewDeadlineHasTheSummaryEndedByTheRepairAndTheNextReviewStartsANewConversation(t *testing.T) {
	besideOtherTests(t)
	r := longReviewedConversation(t)
	v, c := r.v, r.v.c
	two, three := r.reviewed("sudo make two"), r.reviewed("sudo make three")
	v.provider.expect(providerExpectation{ID: "trunk summary", Route: reviewerRoute, Credential: openaiPlatformKey, Contains: firstSummaryPrompt, Held: true, Answer: textReply("## Objective\nNever stored.")})
	v.provider.expect(providerExpectation{ID: "second turn", Route: "anthropic-messages", Contains: "second end", Answer: calls(callOf("exec_command", two))})
	r.asks("after the deadline", "did not finish before its deadline", providerReplyEvent{Type: "text", Text: "Stopped."})
	c.sendMessage(v.key, r.session, "second words "+strings.Repeat("b", longSecondMessage)+" second end")
	v.provider.reached("trunk summary", "arrived", 60*time.Second)
	v.provider.reached("after the deadline", "finished", 60*time.Second)
	c.awaitIdle(v.key, r.session, 2)
	r.laptop.wasSentNoOtherTool()
	if got, want := c.summaryRequestsOf(r.session), []string{"open"}; !slices.Equal(got, want) {
		t.Fatalf("after the review's deadline the trunk's summary requests are stored as %q; want %q", got, want)
	}

	v.killRuntime()
	v.startRuntime()
	c.eventually("the repair ends the trunk's summary request", 30*time.Second, func() (bool, string) {
		got := c.summaryRequestsOf(r.session)
		return slices.Equal(got, []string{"failed runtime_lost"}), fmt.Sprint(got)
	})
	if queued := c.count(`SELECT count(*) FROM session_threads WHERE session_id = $1 AND role = 'approval_reviewer' AND recovery_id IS NOT NULL`, r.session); queued != 0 {
		t.Fatalf("the repair queued %d recoveries of reviewers; want none", queued)
	}
	review := r.willBeAnswered(three, allowing())
	v.provider.expect(providerExpectation{ID: "third turn", Route: "anthropic-messages", Contains: "third words", Answer: calls(callOf("exec_command", three))})
	c.sendMessage(v.key, r.session, "third words")
	asked := v.provider.reached(review.id, "finished", 60*time.Second)
	r.runs("sudo make three", "three done", "Made three.")
	c.awaitIdle(v.key, r.session, 3)
	if material := materialOf(asked); !strings.HasPrefix(material[0], "[1] user: first words") || !slices.ContainsFunc(material, func(line string) bool { return strings.HasSuffix(line, "second end") }) {
		t.Fatal("the review after the Runtime was lost is not a first review from the start of the Session")
	}
	r.hasTheResults("ok "+ran("one done"), "error "+pastTheDeadline, "ok "+ran("three done"))
	if got := []int{c.compactionsOf(r.session), len(c.summariesOf(r.session)), v.summariesAskedOf(r.session)}; !slices.Equal(got, []int{0, 0, 0}) {
		t.Fatalf("the Session holds %d compaction entries, %d summaries and asked %d agent summaries; want none of each", got[0], got[1], got[2])
	}
	r.nothingOfAReviewIsLeftOpen()
}
