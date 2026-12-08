package integration

import (
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/encoding/prototext"
	"google.golang.org/protobuf/proto"

	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
	providergatewayv1 "github.com/tetral-ai/tetral/services/gateway/gen/tetral/provider_gateway/v1"
)

func committing(session string) func(request []byte) bool {
	return func(request []byte) bool {
		var commit agentcontrollerv1.CommitCompactionRequest
		return proto.Unmarshal(request, &commit) == nil && commit.GetScope().GetSessionId() == session
	}
}

func (v *conversation) summariesAskedOf(session string) int {
	v.c.t.Helper()
	asked := 0
	for _, request := range v.requestsOfTheSession(session) {
		if request.GetRequestKind() == providergatewayv1.ProviderRequestKind_PROVIDER_REQUEST_KIND_COMPACTION_SUMMARY {
			asked++
		}
	}
	return asked
}

type compactedSession struct {
	name, id, summary, path string
}

func (v *conversation) wasCompactedOnce(s compactedSession, last string) {
	v.c.t.Helper()
	c := v.c
	requests := v.requestsOfTheSession(s.id)
	if asked := v.summariesAskedOf(s.id); asked != 1 {
		c.t.Fatalf("the Session %s asked for %d summaries; want 1", s.name, asked)
	}
	final := requests[len(requests)-1]
	if texts := textsOf(final); final.GetRequestKind() != providergatewayv1.ProviderRequestKind_PROVIDER_REQUEST_KIND_AGENT_PROVIDER_REQUEST ||
		!strings.Contains(texts[0], s.summary) || !strings.Contains(strings.Join(texts, "\n"), last) {
		c.t.Fatalf("the last request of the Session %s does not open with its summary and hold %q", s.name, last)
	}
	if got, want := c.summariesOf(s.id), []string{s.path + " swapped"}; !slices.Equal(got, want) {
		c.t.Fatalf("the Session %s stored the summaries %q; want %q", s.name, got, want)
	}
	if got, want := c.summaryRequestsOf(s.id), []string{"completed"}; !slices.Equal(got, want) {
		c.t.Fatalf("the summary requests of the Session %s are stored as %q; want %q", s.name, got, want)
	}
	if got := c.compactionsOf(s.id); got != 1 {
		c.t.Fatalf("the Session %s holds %d compaction entries; want 1", s.name, got)
	}
	events := c.sessionEvents(v.key, s.id)
	if got := compactedEventsOf(c.t, events); got != 1 {
		c.t.Fatalf("the events of the Session %s show %d compactions; want 1", s.name, got)
	}
	for _, line := range transcript(events) {
		if strings.HasPrefix(line, "session.error") || strings.Contains(line, s.summary) {
			c.t.Fatalf("the events of the Session %s show %q", s.name, line)
		}
	}
}

func TestASummaryStoredBeforeTheRuntimeIsKilledWhileItsSwapIsOnItsWayIsSwappedInByTheNextRuntimeWithoutBeingAskedForAgain(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	sync := compactedSession{"sync", c.createSession(v.key, c.createAgentWithAWindow(v.key, "small", anthropicModel, 32_000)), "## Objective\nAnswer the sync questions.", "sync"}
	background := compactedSession{"background", c.createSession(v.key, c.createAgentWithAWindow(v.key, "middle", anthropicModel, 64_000)), "## Objective\nAnswer the background questions.", "background"}

	opens := func(s compactedSession, reported int) {
		v.provider.expect(providerExpectation{ID: s.name + " opens", Route: "anthropic-messages", Contains: "first of " + s.name, Answer: reportedReply("opened "+s.name, reported)})
		c.sendMessage(v.key, s.id, "first of "+s.name)
		v.provider.reached(s.name+" opens", "finished", 30*time.Second)
		c.awaitIdle(v.key, s.id, 1)
	}
	opens(sync, 20_000)
	opens(background, 42_000)
	v.provider.expect(providerExpectation{ID: "background summary", Contains: firstSummaryPrompt, Answer: textReply(background.summary)})
	v.provider.expect(providerExpectation{ID: "background goes on", Route: "anthropic-messages", Contains: "second of background", Answer: reportedReply("went on background", 43_000)})
	c.sendMessage(v.key, background.id, "second of background")
	v.provider.reached("background summary", "finished", 30*time.Second)
	v.provider.reached("background goes on", "finished", 30*time.Second)
	c.awaitIdle(v.key, background.id, 2)
	c.eventually("the background summary is stored", 30*time.Second, func() (bool, string) {
		summaries := c.summariesOf(background.id)
		return slices.Equal(summaries, []string{"background stored"}), fmt.Sprint(summaries)
	})

	swaps := map[string]*heldCall{}
	for _, s := range []compactedSession{sync, background} {
		swaps[s.name] = v.controller.hold("CommitCompaction", beforeTheCall, committing(s.id))
		t.Cleanup(swaps[s.name].release)
	}
	v.provider.expect(providerExpectation{ID: "sync summary", Contains: firstSummaryPrompt, Answer: textReply(sync.summary)})
	c.sendMessage(v.key, sync.id, "second of sync")
	v.provider.reached("sync summary", "finished", 30*time.Second)
	swaps["sync"].await(30 * time.Second)
	c.sendMessage(v.key, background.id, "third of background")
	swaps["background"].await(30 * time.Second)
	if got, want := c.summariesOf(sync.id), []string{"sync stored"}; !slices.Equal(got, want) {
		t.Fatalf("with its swap held the synchronous summary is stored as %q; want %q", got, want)
	}
	for _, s := range []compactedSession{sync, background} {
		if got := c.compactionsOf(s.id); got != 0 {
			t.Fatalf("with its swap held the Session %s holds %d compaction entries; want none", s.name, got)
		}
	}

	v.killRuntime()
	v.provider.expect(providerExpectation{ID: "sync after", Contains: "second of sync", Answer: textReply("went on sync")})
	v.provider.expect(providerExpectation{ID: "background after", Contains: "third of background", Answer: textReply("went on background again")})
	v.startRuntime()
	v.provider.reached("sync after", "finished", 60*time.Second)
	v.provider.reached("background after", "finished", 60*time.Second)
	c.awaitIdle(v.key, sync.id, 2)
	c.awaitIdle(v.key, background.id, 3)
	v.wasCompactedOnce(sync, "second of sync")
	v.wasCompactedOnce(background, "third of background")
}

func TestABackgroundSummaryStoredBeforeItsThreadLeavesMemoryIsSwappedInOnItsNextLoadAndOneStillRunningIsDroppedUncountedAsTheThreadLeaves(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t, "TETRAL_RUNTIME_THREAD_IDLE_MS=300", "TETRAL_RUNTIME_THREAD_SWEEP_INTERVAL_MS=100")
	c := v.c
	stored := compactedSession{"stored", c.createSession(v.key, c.createAgentWithAWindow(v.key, "kept", anthropicModel, 64_000)), "## Objective\nKeep the stored notes.", "background"}
	running := c.createSession(v.key, c.createAgentWithAWindow(v.key, "dropped", anthropicModel, 64_000))

	for name, session := range map[string]string{"stored": stored.id, "running": running} {
		v.provider.expect(providerExpectation{ID: name + " opens", Route: "anthropic-messages", Contains: "first of " + name, Answer: reportedReply("opened "+name, 42_000)})
		c.sendMessage(v.key, session, "first of "+name)
		v.provider.reached(name+" opens", "finished", 30*time.Second)
		c.awaitIdle(v.key, session, 1)
	}
	for _, name := range []string{"stored", "running"} {
		session := map[string]string{"stored": stored.id, "running": running}[name]
		v.provider.expect(providerExpectation{ID: name + " summary", Contains: firstSummaryPrompt, Held: name == "running", Answer: textReply("## Objective\nKeep the " + name + " notes.")})
		v.provider.expect(providerExpectation{ID: name + " goes on", Contains: "second of " + name, Answer: textReply("went on " + name)})
		c.sendMessage(v.key, session, "second of "+name)
		v.provider.reached(name+" goes on", "finished", 30*time.Second)
		c.awaitIdle(v.key, session, 2)
		if name == "stored" {
			v.provider.reached("stored summary", "finished", 30*time.Second)
			continue
		}
		v.provider.reached("running summary", "arrived", 30*time.Second)
	}
	loads := map[string]int{"stored": len(v.loadsOf(stored.id)), "running": len(v.loadsOf(running))}
	c.awaitNoThreadInMemory()
	c.eventually("the summary of the thread that left memory is ended at the provider", 30*time.Second, func() (bool, string) {
		for _, arrival := range v.provider.arrivals() {
			if arrival.Expectation == "running summary" {
				return arrival.Disconnected, ""
			}
		}
		return false, "never arrived"
	})
	if got, want := c.summariesOf(stored.id), []string{"background stored"}; !slices.Equal(got, want) {
		t.Fatalf("after its thread left memory the Session stored the summaries %q; want %q", got, want)
	}
	failures := func() []int {
		return []int{c.count(`SELECT background_summary_failures FROM session_threads WHERE session_id = $1 AND role = 'main'`, running),
			c.count(`SELECT count(*) FROM session_thread_summaries WHERE session_id = $1`, running),
			c.count(`SELECT count(*) FROM session_model_requests WHERE session_id = $1 AND request_kind = 'compaction_summary'`, running)}
	}
	if got := failures(); !slices.Equal(got, []int{0, 0, 0}) {
		t.Fatalf("the Session whose summary was running as its thread left memory counts %d failures, %d summaries and %d summary requests; want none of each", got[0], got[1], got[2])
	}

	v.provider.expect(providerExpectation{ID: "stored after", Contains: "third of stored", Answer: textReply("went on stored again")})
	v.provider.expect(providerExpectation{ID: "running after", Contains: "third of running", Answer: textReply("went on running again")})
	for name, session := range map[string]string{"stored": stored.id, "running": running} {
		c.sendMessage(v.key, session, "third of "+name)
		v.provider.reached(name+" after", "finished", 30*time.Second)
		c.awaitIdle(v.key, session, 3)
		if got := len(v.loadsOf(session)); got != loads[name]+1 {
			t.Fatalf("the Session %s was loaded %d times after its thread left memory; want once", name, got-loads[name])
		}
	}
	v.wasCompactedOnce(stored, "third of stored")
	if got := failures(); !slices.Equal(got, []int{0, 0, 0}) {
		t.Fatalf("after its next turn the Session whose summary was dropped counts %d failures, %d summaries and %d summary requests; want none of each", got[0], got[1], got[2])
	}
}

func withoutAttachmentRefs(request *providergatewayv1.ProviderRequest) *providergatewayv1.ProviderRequest {
	cleared, _ := proto.Clone(request).(*providergatewayv1.ProviderRequest)
	for _, entry := range cleared.GetContext() {
		for _, item := range entry.GetContent() {
			if media := item.GetMedia(); media != nil {
				media.AttachmentRef = ""
			}
		}
	}
	return cleared
}

func mediaOf(request *providergatewayv1.ProviderRequest) int {
	count := 0
	for _, entry := range request.GetContext() {
		for _, item := range entry.GetContent() {
			if item.GetMedia() != nil {
				count++
			}
		}
	}
	return count
}

func TestThreeCompactionsOfAThreadKeptInMemoryAskTheSameRequestsAsTheSameTurnsLoadedAfterEachCompaction(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	session := c.createSession(v.key, c.createAgentWithAWindow(v.key, "compared", anthropicModel, 64_000))
	first, _ := pictureBlock(t, 16, 9)
	v.provider.expect(providerExpectation{ID: "first", Route: "anthropic-messages", Contains: "first look", Answer: reportedReply("noted MARK-R1 "+strings.Repeat("r", 60_000), 50_000)})
	c.sendContent(v.key, session, textBlock("first look"), first)
	v.provider.reached("first", "finished", 30*time.Second)
	c.awaitIdle(v.key, session, 1)
	c.eventually("the first turn at rest", 30*time.Second, func() (bool, string) {
		rests := c.threadRests(session)
		return strings.HasPrefix(rests, "idle stop=end_turn run=false"), rests
	})
	rested := c.rowsOf(session)
	checkpoint := c.holdCheckpoint()
	last, _ := pictureBlock(t, 17, 9)
	turns := [][]map[string]any{{textBlock("second look")}, {textBlock("third look")}, {textBlock("fourth look"), last}}
	play := func(phase string, between func()) []*providergatewayv1.ProviderRequest {
		t.Helper()
		before := len(v.requestsOfTheSession(session))
		for at, content := range turns {
			text := content[0]["text"].(string)
			prompt := firstSummaryPrompt
			if at > 0 {
				prompt = laterSummaryPrompt
			}
			v.provider.expect(providerExpectation{ID: phase + " summary of " + text, Route: "anthropic-messages", Contains: prompt, Answer: textReply(fmt.Sprintf("## Objective\nSummary %d.", at+1))})
			v.provider.expect(providerExpectation{ID: phase + " " + text, Route: "anthropic-messages", Contains: text, Answer: reportedReply("noted "+text+" "+strings.Repeat("r", 60_000), 50_000)})
			c.sendContent(v.key, session, content...)
			v.provider.reached(phase+" "+text, "finished", 30*time.Second)
			c.awaitIdle(v.key, session, at+2)
			between()
		}
		return v.requestsOfTheSession(session)[before:]
	}
	hot := play("hot", func() {})
	if loads := v.loadsOf(session); len(loads) != 1 {
		t.Fatalf("the thread kept in memory was read %d times; want once", len(loads))
	}

	v.killRuntime()
	c.stop()
	c.returnTo(checkpoint)
	if again := c.rowsOf(session); again != rested {
		t.Fatalf("returned to the checkpoint, the Session's stored rows are\n%s\nwant\n%s", again, rested)
	}
	c.start()
	v.startRuntime()
	cold := play("cold", func() {
		v.killRuntime()
		v.startRuntime()
	})

	want := []string{"COMPACTION_SUMMARY", "AGENT_PROVIDER_REQUEST", "COMPACTION_SUMMARY", "AGENT_PROVIDER_REQUEST", "COMPACTION_SUMMARY", "AGENT_PROVIDER_REQUEST"}
	if !slices.Equal(kindsOf(hot), want) || !slices.Equal(kindsOf(cold), want) {
		t.Fatalf("the thread kept in memory asked %q and the one loaded after each compaction %q; want %q each", kindsOf(hot), kindsOf(cold), want)
	}
	for at := range hot {
		held, loaded := withoutAttachmentRefs(hot[at]), withoutAttachmentRefs(cold[at])
		if !slices.EqualFunc(held.GetSystem(), loaded.GetSystem(), func(a, b *providergatewayv1.SystemSegment) bool { return proto.Equal(a, b) }) ||
			!slices.EqualFunc(held.GetTools(), loaded.GetTools(), func(a, b *providergatewayv1.RuntimeToolDefinition) bool { return proto.Equal(a, b) }) ||
			!slices.EqualFunc(held.GetContext(), loaded.GetContext(), func(a, b *providergatewayv1.ProviderContextEntry) bool { return proto.Equal(a, b) }) {
			t.Fatalf("request %d of the loaded thread differs from the one kept in memory:\n%v\nwant\n%v", at+1, loaded.GetContext(), held.GetContext())
		}
	}
	for _, requests := range [][]*providergatewayv1.ProviderRequest{hot, cold} {
		afterFirst := textsOf(requests[1])
		if strings.Count(strings.Join(afterFirst, "\n"), "MARK-R1") != 1 || !strings.Contains(afterFirst[0], "MARK-R1") || mediaOf(requests[1]) != 0 {
			t.Fatal("the request after the first compaction does not hold the kept reply once, in its checkpoint, without the first picture")
		}
		if mediaOf(requests[5]) != 1 || strings.Contains(strings.Join(textsOf(requests[5]), "\n"), "MARK-R1") {
			t.Fatal("the request after the third compaction does not hold the picture of the message that triggered it once, or still holds the first reply")
		}
	}
	c.awaitSummaries(session, "sync swapped", "sync swapped", "sync swapped")
	c.showsNoError(v.key, session)
}

func computersOf(request *providergatewayv1.ProviderRequest) string {
	for _, segment := range request.GetSystem() {
		if segment.GetKind() == providergatewayv1.SystemSegmentKind_SYSTEM_SEGMENT_KIND_COMPUTERS {
			return segment.GetText()
		}
	}
	return ""
}

func asCompared(request *providergatewayv1.ProviderRequest, added string) string {
	held := withoutAttachmentRefs(request)
	var parts []string
	for _, segment := range held.GetSystem() {
		parts = append(parts, prototext.Format(segment))
	}
	for _, tool := range held.GetTools() {
		parts = append(parts, prototext.Format(tool))
	}
	for _, entry := range held.GetContext() {
		parts = append(parts, prototext.Format(entry))
	}
	return wallTime.ReplaceAllString(strings.ReplaceAll(strings.Join(parts, "\n"), added, "<the added computer>"), "Wall time: N seconds")
}

func TestABackgroundSummaryBesideACallOnAMachineAndACompactionAfterAComputerWasAddedAskTheSameRequestsKeptInMemoryAsLoadedAfterEachCompaction(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	laptop := c.connectMachine(v.key, "laptop")
	created := c.call(http.MethodPost, "/v1/agents", apiKey(v.key), map[string]any{"name": "compared on a machine", "model": modelOf(anthropicModel, 64_000),
		"tools": []any{map[string]any{"type": "tetral_agent_toolset", "default_config": map[string]any{"permission_policy": map[string]any{"type": "always_allow"}}}}})
	if created.status != http.StatusCreated && created.status != http.StatusOK {
		t.Fatalf("create the agent: %d %s", created.status, created.body)
	}
	agent, _ := created.json(t)["id"].(string)
	session, computers := c.createSessionOn(v.key, agent, onTheLaptop(laptop))
	v.provider.expect(providerExpectation{ID: "first", Route: "anthropic-messages", Contains: "first look", Answer: reportedReply("noted first", 42_000)})
	c.sendMessage(v.key, session, "first look")
	v.provider.reached("first", "finished", 30*time.Second)
	c.awaitIdle(v.key, session, 1)
	c.eventually("the first turn at rest", 30*time.Second, func() (bool, string) {
		rests := c.threadRests(session)
		return strings.HasPrefix(rests, "idle stop=end_turn run=false"), rests
	})
	point := v.holdsThePoint(laptop, session)
	command := map[string]any{"cmd": "make", "computer_id": computers[0]}
	play := func(phase string, between func()) ([]*providergatewayv1.ProviderRequest, string) {
		t.Helper()
		before := len(v.requestsOfTheSession(session))
		v.provider.expect(providerExpectation{ID: phase + " background", Route: "anthropic-messages", Contains: firstSummaryPrompt, Held: true, Answer: textReply("## Objective\nMake it.")})
		v.provider.expect(providerExpectation{ID: phase + " calls", Route: "anthropic-messages", Contains: "second look", Answer: calls(callOf("exec_command", command))})
		v.provider.expect(providerExpectation{ID: phase + " made", Route: "anthropic-messages", Contains: "MARK-T2", Answer: reportedReply("made", 50_000)})
		c.sendMessage(v.key, session, "second look")
		v.provider.reached(phase+" background", "arrived", 30*time.Second)
		call := laptop.nextTool(30 * time.Second)
		v.provider.release(phase + " background")
		c.awaitSummaries(session, "background stored")
		laptop.ends(call, 0, "MARK-T2 built\n", "")
		v.provider.reached(phase+" made", "finished", 30*time.Second)
		c.awaitIdle(v.key, session, 2)
		between()
		header := apiKey(v.key)
		header.Set("Idempotency-Key", phase+"-cloud-computer")
		answer := c.call(http.MethodPost, "/v1/sessions/"+session+"/computers", header, map[string]any{"type": "cloud", "working_directory": "/srv"})
		if answer.status != http.StatusCreated {
			t.Fatalf("add a computer: %d %s", answer.status, answer.body)
		}
		added, _ := answer.json(t)["id"].(string)
		c.eventually("the notice of the added computer in the inbox", 30*time.Second, func() (bool, string) {
			inbox := c.inbox(session)
			return slices.ContainsFunc(inbox, func(row inboxRow) bool { return row.kind == "machine_message" }), c.rowsOf(session)
		})
		v.provider.expect(providerExpectation{ID: phase + " sync", Route: "anthropic-messages", Contains: laterSummaryPrompt, Answer: textReply("## Objective\nMade it.")})
		v.provider.expect(providerExpectation{ID: phase + " third", Route: "anthropic-messages", Contains: "third look", Answer: reportedReply("noted third", 2_000)})
		c.sendMessage(v.key, session, "third look")
		v.provider.reached(phase+" third", "finished", 30*time.Second)
		c.awaitIdle(v.key, session, 3)
		between()
		v.provider.expect(providerExpectation{ID: phase + " fourth", Route: "anthropic-messages", Contains: "fourth look", Answer: textReply("noted fourth")})
		c.sendMessage(v.key, session, "fourth look")
		v.provider.reached(phase+" fourth", "finished", 30*time.Second)
		c.awaitIdle(v.key, session, 4)
		c.awaitSummaries(session, "background swapped", "sync swapped")
		requests := v.requestsOfTheSession(session)[before:]
		if len(requests) > 1 && requests[0].GetRequestKind() == providergatewayv1.ProviderRequestKind_PROVIDER_REQUEST_KIND_COMPACTION_SUMMARY {
			requests[0], requests[1] = requests[1], requests[0]
		}
		return requests, added
	}
	hot, hotAdded := play("hot", func() {})
	point.wasContinuedInMemory()
	point.isReturnedToAndMetByANewRuntime()
	cold, coldAdded := play("cold", func() {
		v.killRuntime()
		v.startRuntime()
	})

	want := []string{"AGENT_PROVIDER_REQUEST", "COMPACTION_SUMMARY", "AGENT_PROVIDER_REQUEST", "COMPACTION_SUMMARY", "AGENT_PROVIDER_REQUEST", "AGENT_PROVIDER_REQUEST"}
	if !slices.Equal(kindsOf(hot), want) || !slices.Equal(kindsOf(cold), want) {
		t.Fatalf("the thread kept in memory asked %q and the one loaded after each compaction %q; want %q each", kindsOf(hot), kindsOf(cold), want)
	}
	for at := range hot {
		if held, loaded := asCompared(hot[at], hotAdded), asCompared(cold[at], coldAdded); held != loaded {
			t.Fatalf("request %d of the thread loaded after each compaction differs from the one kept in memory:\n%s\nwant\n%s", at+1, loaded, held)
		}
	}
	for _, requests := range [][]*providergatewayv1.ProviderRequest{hot, cold} {
		calls, background := requests[0], requests[1]
		if !slices.EqualFunc(background.GetSystem(), calls.GetSystem(), func(a, b *providergatewayv1.SystemSegment) bool { return proto.Equal(a, b) }) ||
			!slices.EqualFunc(background.GetTools(), calls.GetTools(), func(a, b *providergatewayv1.RuntimeToolDefinition) bool { return proto.Equal(a, b) }) ||
			len(background.GetContext()) <= len(calls.GetContext()) ||
			!slices.EqualFunc(background.GetContext()[:len(calls.GetContext())], calls.GetContext(), func(a, b *providergatewayv1.ProviderContextEntry) bool { return proto.Equal(a, b) }) {
			t.Fatal("the background summary request does not open with the request it was sent beside")
		}
		made := textsOf(requests[2])
		if strings.Count(strings.Join(made, "\n"), "MARK-T2") != 1 || !strings.Contains(made[0], "MARK-T2") || !strings.Contains(made[0], "Make it.") {
			t.Fatalf("the request after the call does not open with the background summary holding the call's result once: %q", made)
		}
	}
	for at, request := range hot {
		if computers := computersOf(request); strings.Contains(computers, hotAdded) != (at >= 4) {
			t.Fatalf("request %d of the thread kept in memory carries the computers segment %q; want the added computer %s only after the compaction that followed its addition", at+1, computers, hotAdded)
		}
		if at < 4 && !proto.Equal(&providergatewayv1.ProviderRequest{System: request.GetSystem()}, &providergatewayv1.ProviderRequest{System: hot[0].GetSystem()}) {
			t.Fatalf("request %d of the thread kept in memory changes the system segments before the compaction that followed the computer's addition", at+1)
		}
	}
	if checkpoint := textsOf(hot[4])[0]; !strings.Contains(checkpoint, "Made it.") || !strings.Contains(checkpoint, "Computer added: "+hotAdded) {
		t.Fatalf("the request after the compaction that followed the computer's addition does not open with a checkpoint that tells of it: %.2000q", textsOf(hot[4]))
	}
	c.showsNoError(v.key, session)
}

func TestARuntimeThatLostItsSessionWhileItsCompactionWasHeldIsAnsweredStaleAndSendsNothingMoreWhileTheNewProcessSwapsTheSummaryIn(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	session := c.createSession(v.key, c.createAgentWithAWindow(v.key, "moved", anthropicModel, 32_000))
	v.provider.expect(providerExpectation{ID: "opens", Route: "anthropic-messages", Contains: "first of moved", Answer: reportedReply("opened "+strings.Repeat("o", 20_000), 20_000)})
	c.sendMessage(v.key, session, "first of moved")
	v.provider.reached("opens", "finished", 30*time.Second)
	c.awaitIdle(v.key, session, 1)
	first, _, _ := c.currentProcess("runtime-1")
	commit := v.controller.hold("CommitCompaction", beforeTheCall, committing(session))
	report := v.controller.hold("ReportRuntimeProcess", beforeTheCall, func(request []byte) bool {
		var told agentcontrollerv1.ReportRuntimeProcessRequest
		return proto.Unmarshal(request, &told) == nil && told.GetRuntimeProcessId() == first
	})
	v.provider.expect(providerExpectation{ID: "summary", Route: "anthropic-messages", Contains: firstSummaryPrompt, Answer: textReply("## Objective\nOpen the moved Session.")})
	v.provider.expect(providerExpectation{ID: "goes on", Route: "anthropic-messages", Contains: "second of moved", Answer: textReply("went on")})
	c.sendMessage(v.key, session, "second of moved")
	commit.await(30 * time.Second)
	report.await(30 * time.Second)

	firstProcess := v.runtime
	c.startRuntime("runtime-1", 44, 45, 4, "TETRAL_AGENT_CONTROLLER_GRPC_ADDR="+v.controller.address, "TETRAL_PROVIDER_GATEWAY_GRPC_ADDR="+v.gateway.address)
	goesOn := v.provider.reached("goes on", "finished", 60*time.Second)
	c.awaitIdle(v.key, session, 2)
	commit.release()
	var stale bool
	c.eventually("the first process's compaction is answered", 30*time.Second, func() (bool, string) {
		for _, call := range v.controller.callsOf("CommitCompaction") {
			var held agentcontrollerv1.CommitCompactionRequest
			if proto.Unmarshal(call.request, &held) != nil || held.GetScope().GetBinding().GetRuntimeProcessId() != first || !call.ended {
				continue
			}
			stale = call.code == codes.OK && len(call.answers) == 1 && decoded(t, call.answers[0], &agentcontrollerv1.CommitCompactionResponse{}).GetStale() != nil
			return true, ""
		}
		return false, "the first process's compaction is not answered"
	})
	if !stale {
		t.Fatal("the compaction of the process that lost the Session is not answered stale")
	}
	answered := time.Now()
	report.release()
	if failed := firstProcess.awaitExit(30 * time.Second); !failed {
		t.Fatal("the process told that it is no longer its Runtime's current one ended clean; want it to end with a failure")
	}
	for _, method := range v.controller.callsAfter(answered, session) {
		t.Fatalf("after its stale answer a process called %s for the Session", method)
	}
	if got := kindsOf(v.requestsOfTheSession(session)); !slices.Equal(got, []string{"AGENT_PROVIDER_REQUEST", "COMPACTION_SUMMARY", "AGENT_PROVIDER_REQUEST"}) {
		t.Fatalf("the Session asked %q; want its summary asked once and one agent request after it", got)
	}
	if !strings.Contains(goesOn.Body, "Open the moved Session.") {
		t.Fatal("the new process's request does not open with the summary")
	}
	c.awaitSummaries(session, "sync swapped")
	if got := c.compactionsOf(session); got != 1 {
		t.Fatalf("the Session holds %d compactions; want 1", got)
	}
	c.errorsAre(v.key, session)
}

func recentContextOf(text string) string {
	opens, closes := "<recent-context>\n", "\n</recent-context>"
	from := strings.Index(text, opens)
	to := strings.LastIndex(text, closes)
	if from < 0 || to < from {
		return ""
	}
	return text[from+len(opens) : to]
}

func TestAForkedChildsFirstCompactionCoversItsParentsTurnsOrItsOwnEntriesAndKeepsTheSameRecentContextWhenItsRuntimeIsKilledBeforeTheCommit(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	recent := map[string]string{}
	for _, row := range []struct {
		through string
		killed  bool
	}{{"parent", false}, {"parent", true}, {"own", false}, {"own", true}} {
		name := fmt.Sprintf("%s-%v", row.through, row.killed)
		lead := c.createAgentAs(v.key, map[string]any{"name": "lead-" + name, "model": modelOf(leadModel, 32_000), "multiagent": subAgents("enabled", map[string]any{"type": "self"})})
		session := c.createSession(v.key, lead)
		v.provider.expect(providerExpectation{ID: name + " p-one", Route: "anthropic-messages", Thread: "main", Contains: "p-one of " + name, Answer: reportedReply("p-one answer "+strings.Repeat("P", 20_000), 1_000)})
		c.sendMessage(v.key, session, "p-one of "+name)
		v.provider.reached(name+" p-one", "finished", 30*time.Second)
		c.awaitRest(v.key, session)

		first := calls(callOf("exec_command", map[string]any{"cmd": "ls", "computer_id": "cmp_missing"}))
		if row.through == "own" {
			first.Events = append([]providerReplyEvent{{Type: "text", Text: "c-two " + strings.Repeat("C", 20_000)}}, first.Events...)
		}
		first.Usage = &providerUsage{InputTokens: 1_000, OutputTokens: 20}
		second := calls(callOf("exec_command", map[string]any{"cmd": "pwd", "computer_id": "cmp_missing"}))
		second.Usage = &providerUsage{InputTokens: 20_000, OutputTokens: 20}
		var commit *heldCall
		if row.killed {
			commit = v.controller.hold("CommitCompaction", beforeTheCall, committing(session))
		}
		v.provider.expect(providerExpectation{ID: name + " spawns", Route: "anthropic-messages", Thread: "main", Contains: "split the work of " + name, Answer: calls(spawn("kid", nil))})
		v.provider.expect(providerExpectation{ID: name + " started", Route: "anthropic-messages", Thread: "main", Contains: "do the part of kid", Answer: textReply("Started.")})
		v.provider.expect(providerExpectation{ID: name + " kid first", Route: "anthropic-messages", Thread: "kid", Contains: "do the part of kid", Answer: first})
		v.provider.expect(providerExpectation{ID: name + " kid second", Route: "anthropic-messages", Thread: "kid", Contains: "do the part of kid", Answer: second})
		v.provider.expect(providerExpectation{ID: name + " kid summary", Route: "anthropic-messages", Contains: firstSummaryPrompt, Answer: textReply("## Objective\n" + named("kid", "The kid's part."))})
		v.provider.expect(providerExpectation{ID: name + " kid done", Route: "anthropic-messages", Thread: "kid", Held: true, Answer: textReply("kid done")})
		v.provider.expect(providerExpectation{ID: name + " noted", Route: "anthropic-messages", Thread: "main", Contains: "kid done", Answer: textReply("Noted.")})
		c.sendMessage(v.key, session, "split the work of "+name)
		v.provider.reached(name+" started", "finished", 30*time.Second)
		if commit != nil {
			commit.await(30 * time.Second)
			c.eventually("the main thread rests while its child waits for its compaction", 30*time.Second, func() (bool, string) {
				var status string
				if err := c.admin.QueryRow(`SELECT status FROM session_threads WHERE session_id=$1 AND role='main'`, session).Scan(&status); err != nil {
					return false, err.Error()
				}
				return status == "idle", status
			})
			v.killRuntime()
			v.startRuntime()
		}
		v.provider.reached(name+" kid done", "arrived", 60*time.Second)
		v.provider.release(name + " kid done")
		v.provider.reached(name+" noted", "finished", 60*time.Second)
		c.awaitRest(v.key, session)

		var kid string
		if err := c.admin.QueryRow(`SELECT id FROM session_threads WHERE session_id=$1 AND role='subagent'`, session).Scan(&kid); err != nil {
			t.Fatal(err)
		}
		var kidRequests []*providergatewayv1.ProviderRequest
		for _, request := range v.requestsOfTheSession(session) {
			if request.GetSessionThreadId() == kid {
				kidRequests = append(kidRequests, request)
			}
		}
		if got := kindsOf(kidRequests); !slices.Equal(got, []string{"AGENT_PROVIDER_REQUEST", "AGENT_PROVIDER_REQUEST", "COMPACTION_SUMMARY", "AGENT_PROVIDER_REQUEST"}) {
			t.Fatalf("the child of %s asked %q", name, got)
		}
		checkpoint := textsOf(kidRequests[3])[0]
		kept := recentContextOf(checkpoint)
		var parent, consumed bool
		if err := c.admin.QueryRow(`SELECT s.covers_through_parent, p.consumed_by_checkpoint_message_id IS NOT NULL
			FROM session_thread_summaries s JOIN session_thread_context_prefixes p ON p.child_thread_id = s.session_thread_id
			WHERE s.session_thread_id=$1 AND s.state='swapped'`, kid).Scan(&parent, &consumed); err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(checkpoint, "The kid's part.") || parent != (row.through == "parent") || !consumed {
			t.Fatalf("the child of %s holds a checkpoint with the summary %v, covering its parent's turns %v, its copied prefix consumed %v", name, strings.Contains(checkpoint, "The kid's part."), parent, consumed)
		}
		switch row.through {
		case "parent":
			if !strings.HasPrefix(kept, "[User]: split the work of "+name+"\n\n[User]: "+named("kid", "do the part of kid")+"\n\n") || strings.Contains(kept, "p-one") {
				t.Fatalf("the child of %s keeps the recent context\n%s\nwant the parent's last turn and every entry of its own", name, kept)
			}
		case "own":
			if kept == "" || strings.Contains(kept, "[User]: ") || strings.Contains(kept, "c-two") || strings.Contains(kept, "cmd\":\"ls") {
				t.Fatalf("the child of %s keeps the recent context\n%s\nwant only its newest entry", name, kept)
			}
		}
		kept = strings.ReplaceAll(kept, name, "<row>")
		if twin, found := recent[row.through]; found && twin != kept {
			t.Fatalf("the child of %s keeps the recent context\n%s\nwhile its twin kept in memory keeps\n%s", name, kept, twin)
		}
		recent[row.through] = kept
		if row.killed {
			for _, load := range v.controller.callsOf("LoadContext") {
				request := decoded(t, load.request, &agentcontrollerv1.LoadContextRequest{})
				if request.GetScope().GetSessionThreadId() != kid || len(load.answers) != 1 {
					continue
				}
				if answer := decoded(t, load.answers[0], &agentcontrollerv1.LoadContextResponse{}); answer.GetForkCopy() == nil {
					t.Fatalf("the child of %s was loaded without its copied prefix before its compaction was committed", name)
				}
			}
		}
		c.errorsAre(v.key, session)
	}
}

func linesOfRole(material []string, role, text string) int {
	count := 0
	for _, line := range material {
		if _, said, found := strings.Cut(line, "] "); found && said == role+": "+strings.ReplaceAll(text, "\n", `\n`) {
			count++
		}
	}
	return count
}

func TestAnAgentsMessageAndAUserMessageOfTheSameTextReachTheReviewerOfAForkedChildEachInItsOwnRoleBeforeAndAfterTheChildIsLoadedFromItsCopyOnceItsParentCompacted(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	laptop := c.connectMachine(v.key, "laptop")
	lead := withToolsAndSubAgents("lead", "auto")
	lead["model"] = modelOf(leadModel, 64_000)
	session, computers := c.createSessionOn(v.key, c.createAgentAs(v.key, lead), onTheLaptop(laptop))
	r := &reviewedCommands{v: v, laptop: laptop, session: session, computer: computers[0]}
	same := finalAnswer("fresh", "Done by fresh.")
	r.asThread("main", "opens", "split the work", calls(spawn("fresh", map[string]any{"fork_turns": "none"})))
	v.provider.expect(providerExpectation{ID: "fresh ends", Thread: "fresh", Contains: "do the part of fresh", Held: true, Answer: textReply("Done by fresh.")})
	r.asThread("main", "started", "status: delivered", textReply("Started."))
	c.sendMessage(v.key, session, "split the work")
	v.provider.reached("started", "finished", 60*time.Second)
	r.asThread("main", "notes", "Done by fresh.", textReply("Noted."))
	v.provider.release("fresh ends")
	v.provider.reached("notes", "finished", 60*time.Second)
	c.awaitRest(v.key, session)

	once, twice := r.reviewed("sudo make once"), r.reviewed("sudo make twice")
	r.asThread("main", "forks", "Noted.", calls(spawn("copy", nil)))
	r.asThread("copy", "copy calls", named("copy", "do the part of copy"), calls(callOf("exec_command", once)))
	first := r.willBeAnswered(once, denying("Not now."))
	v.provider.expect(providerExpectation{ID: "copy ends", Thread: "copy", Contains: "Not now.", Held: true, Answer: textReply(named("main", "Done by copy."))})
	v.provider.expect(providerExpectation{ID: "copied", Thread: "main", Route: "anthropic-messages", Contains: "task_name: copy", Answer: reportedReply("Copied.", 50_000)})
	c.sendMessage(v.key, session, same)
	v.provider.reached("copied", "finished", 60*time.Second)
	v.provider.expect(providerExpectation{ID: "main summary", Thread: "main", Contains: firstSummaryPrompt, Answer: textReply("## Objective\nSplit the work.")})
	r.asThread("main", "notes the copy", "Done by copy.", textReply("Noted the copy."))
	v.provider.release("copy ends")
	v.provider.reached("notes the copy", "finished", 60*time.Second)
	c.awaitRest(v.key, session)
	if got := c.compactionsOf(session); got != 1 {
		t.Fatalf("the Session holds %d compaction entries; want the main thread's one", got)
	}

	v.killRuntime()
	v.startRuntime()
	r.asThread("main", "writes", "go on", calls(callOf("send_message", map[string]any{"task_name": "copy", "message": "continue"})))
	r.asThread("copy", "copy calls again", "continue", calls(callOf("exec_command", twice)))
	second := r.willBeAnswered(twice, denying("Still not."))
	v.provider.expect(providerExpectation{ID: "copy ends again", Thread: "copy", Contains: "Still not.", Held: true, Answer: textReply(named("main", "Done again by copy."))})
	r.asThread("main", "asked", "send_message", textReply("Asked."))
	c.sendMessage(v.key, session, "go on")
	v.provider.reached("asked", "finished", 60*time.Second)
	r.asThread("main", "notes again", "Done again by copy.", textReply("Noted again."))
	v.provider.release("copy ends again")
	v.provider.reached("notes again", "finished", 60*time.Second)
	c.awaitRest(v.key, session)

	var materials []string
	for _, review := range []struct {
		name string
		held heldReview
	}{{"after the fork", first}, {"after the copy was loaded", second}} {
		material := materialOf(v.provider.reached(review.held.id, "finished", 30*time.Second))
		if linesOfRole(material, "agent_message", same) != 1 || linesOfRole(material, "user", same) != 1 {
			t.Fatalf("the review of the forked child %s holds the material\n%s\nwant the child's final answer once as an agent's message and the developer's message of the same text once as the user's", review.name, strings.Join(material, "\n"))
		}
		materials = append(materials, strings.Join(material, "\n"))
	}
	if !strings.Contains(materials[1], materials[0]+"\n") {
		t.Fatalf("the review after the copy was loaded holds\n%s\nwant the lines of the review after the fork unchanged\n%s", materials[1], materials[0])
	}
	r.nothingOfAReviewIsLeftOpen()
}
