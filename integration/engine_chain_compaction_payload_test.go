package integration

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"google.golang.org/protobuf/proto"

	providergatewayv1 "github.com/tetral-ai/tetral/services/gateway/gen/tetral/provider_gateway/v1"
)

const mixedBlock = "压缩上下文🧩ab"

func mixed(mark string, size int) string {
	head, tail := mark+" ", " "+mark+" end"
	body := strings.Repeat(mixedBlock, (size-len(head)-len(tail))/len(mixedBlock))
	return head + body + strings.Repeat("x", size-len(head)-len(tail)-len(body)) + tail
}

func clippedByScalars(text string) string {
	runes := []rune(text)
	if len(runes) <= 2_000 {
		return text
	}
	return string(runes[:1_000]) + fmt.Sprintf("\n[… %d characters omitted …]\n", len(runes)-2_000) + string(runes[len(runes)-1_000:])
}

func (v *conversation) kindsAskedOf(session string, kind providergatewayv1.ProviderRequestKind) []*providergatewayv1.ProviderRequest {
	v.c.t.Helper()
	var asked []*providergatewayv1.ProviderRequest
	for _, request := range v.requestsOfTheSession(session) {
		if request.GetRequestKind() == kind {
			asked = append(asked, request)
		}
	}
	return asked
}

func (c *engineChain) voidsOf(session string) []string {
	c.t.Helper()
	rows, err := c.admin.Query(`SELECT coalesce(void_reason, '') FROM session_thread_summaries WHERE session_id = $1 AND state = 'voided' ORDER BY started_at`, session)
	if err != nil {
		c.t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	var voids []string
	for rows.Next() {
		var reason string
		if err := rows.Scan(&reason); err != nil {
			c.t.Fatal(err)
		}
		voids = append(voids, reason)
	}
	return voids
}

func (c *engineChain) awaitSummaries(session string, want ...string) {
	c.t.Helper()
	c.eventually("the summaries of the Session are stored as "+strings.Join(want, ", "), 30*time.Second, func() (bool, string) {
		summaries := c.summariesOf(session)
		return slices.Equal(summaries, want), fmt.Sprint(summaries)
	})
}

func (c *engineChain) showsNoError(key, session string) {
	c.t.Helper()
	for _, line := range transcript(c.sessionEvents(key, session)) {
		if strings.HasPrefix(line, "session.error") {
			c.t.Fatalf("the Session %s shows %q", session, line)
		}
	}
}

func (v *conversation) under(t *testing.T) *conversation {
	c := *v.c
	c.t = t
	provider := *v.provider
	provider.c = &c
	shared := *v
	shared.c, shared.provider = &c, &provider
	return &shared
}

func TestLargeAndMixedPayloadsAreCompactedInFourSessionsSideBySideOnOneStack(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversationWithPlacesFor(t, 5)
	for _, payload := range []struct {
		name string
		runs func(*testing.T, *conversation)
	}{
		{"a conversation of about a megabyte and a half of mixed script text is summarized in the background under the same request and keeps a large command result whole", aMegabyteAndAHalfOfMixedScriptText},
		{"a kept part of exactly sixty thousand tokens is swapped in whole and one of one more voids the summary uncounted", aKeptPartAtTheLimitAndOneTokenOver},
		{"old images and documents are left out of a compacted conversation while the message that triggered it keeps its own once", imagesAndDocumentsAroundASummary},
		{"a shortened transcript of mixed script messages clips each at whole characters", aShortenedTranscriptOfMixedScript},
	} {
		t.Run(payload.name, func(t *testing.T) {
			t.Parallel()
			payload.runs(t, v.under(t))
		})
	}
}

func aMegabyteAndAHalfOfMixedScriptText(t *testing.T, v *conversation) {
	c := v.c
	laptop := c.connectMachine(v.key, "laptop")
	session, computers := c.createSessionOn(v.key, c.createAgentWithTools(v.key, "reader", "always_allow"), onTheLaptop(laptop))
	for turn, reported := range []int{105_000, 210_000} {
		id := fmt.Sprintf("mixed %d", turn+1)
		v.provider.expect(providerExpectation{ID: id, Route: "anthropic-messages", Contains: id + " end", Answer: reportedReply("read "+id, reported)})
		c.sendMessage(v.key, session, mixed(named("background", id), 420_000))
		v.provider.reached(id, "finished", 30*time.Second)
		c.awaitIdle(v.key, session, turn+1)
	}
	if summaries := c.summariesOf(session); len(summaries) != 0 {
		t.Fatalf("below its background mark the thread stored %q; want nothing", summaries)
	}

	const summary = "## Objective\nRead the mixed notes."
	notes := mixed("notes", 100_000)
	v.provider.expect(providerExpectation{ID: "background summary", Route: "anthropic-messages", Thread: "background", Contains: firstSummaryPrompt, Answer: textReply(summary)})
	v.provider.expect(providerExpectation{ID: "looks", Route: "anthropic-messages", Contains: "mixed 3 end", Answer: calls(callOf("exec_command",
		map[string]any{"cmd": "cat notes.txt", "computer_id": computers[0], "max_output_tokens": 100_000}))})
	v.provider.expect(providerExpectation{ID: "after notes", Route: "anthropic-messages", Contains: "notes end", Answer: textReply("Read them.")})
	c.sendMessage(v.key, session, mixed("mixed 3", 400_000))
	looked := laptop.nextTool(30 * time.Second)
	v.provider.reached("background summary", "finished", 30*time.Second)
	c.awaitSummaries(session, "background stored")
	laptop.ends(looked, 0, notes, "")
	after := v.provider.reached("after notes", "finished", 30*time.Second)
	c.awaitIdle(v.key, session, 3)

	summaries := v.kindsAskedOf(session, providergatewayv1.ProviderRequestKind_PROVIDER_REQUEST_KIND_COMPACTION_SUMMARY)
	agents := v.kindsAskedOf(session, providergatewayv1.ProviderRequestKind_PROVIDER_REQUEST_KIND_AGENT_PROVIDER_REQUEST)
	if len(summaries) != 1 || len(agents) != 4 {
		t.Fatalf("the Session asked for %d summaries and %d agent requests; want 1 and 4", len(summaries), len(agents))
	}
	beside, summarized := agents[2], summaries[0]
	if size := proto.Size(beside); size < 1_200_000 || size > 1_700_000 {
		t.Fatalf("the request beside the summary is %d bytes; want about a megabyte and a half", size)
	}
	sent := summarized.GetContext()
	if len(sent) != len(beside.GetContext())+1 || !slices.EqualFunc(sent[:len(sent)-1], beside.GetContext(), func(a, b *providergatewayv1.ProviderContextEntry) bool { return proto.Equal(a, b) }) ||
		!slices.EqualFunc(summarized.GetSystem(), beside.GetSystem(), func(a, b *providergatewayv1.SystemSegment) bool { return proto.Equal(a, b) }) ||
		!slices.EqualFunc(summarized.GetTools(), beside.GetTools(), func(a, b *providergatewayv1.RuntimeToolDefinition) bool { return proto.Equal(a, b) }) {
		t.Fatal("the background summary was not asked under the system, tools and context of the request beside it with its prompt after them")
	}
	checkpoint := textsOf(agents[3])[0]
	if !strings.Contains(checkpoint, summary) || !strings.Contains(checkpoint, notes) || strings.Contains(checkpoint, "[truncated]") || strings.Contains(checkpoint, "mixed 3 end") {
		t.Fatalf("the request after the swap opens with %d bytes that do not hold the summary and the whole command result alone", len(checkpoint))
	}
	if !utf8.ValidString(after.Body) || strings.Contains(after.Body, "mixed 1 end") || strings.Contains(after.Body, "mixed 2 end") {
		t.Fatal("the request after the swap is not valid UTF-8 or still holds a summarized message")
	}
	c.awaitSummaries(session, "background swapped")
	if got := c.compactionsOf(session); got != 1 {
		t.Fatalf("the Session holds %d compaction entries; want 1", got)
	}
	c.showsNoError(v.key, session)
}

func aKeptPartAtTheLimitAndOneTokenOver(t *testing.T, v *conversation) {
	c := v.c
	sessions := map[string]string{}
	replies := map[string]string{"exact": mixed("kept exact", 240_000-len("[Assistant]: ")), "over": mixed("kept over", 240_001-len("[Assistant]: "))}
	for _, name := range []string{"exact", "over"} {
		session := c.createSession(v.key, c.createAgentWithAWindow(v.key, name, anthropicModel, 0))
		sessions[name] = session
		v.provider.expect(providerExpectation{ID: name + " opens", Route: "anthropic-messages", Contains: "first of " + name, Answer: reportedReply("opened "+name, 306_500)})
		c.sendMessage(v.key, session, named(name, "first of "+name))
		v.provider.reached(name+" opens", "finished", 30*time.Second)
		c.awaitIdle(v.key, session, 1)
		v.provider.expect(providerExpectation{ID: name + " summary", Route: "anthropic-messages", Thread: name, Contains: firstSummaryPrompt, Held: true, Answer: textReply("## Objective\nOpen " + name + ".")})
		v.provider.expect(providerExpectation{ID: name + " replies", Route: "anthropic-messages", Contains: "second of " + name, Answer: textReply(replies[name])})
		c.sendMessage(v.key, session, "second of "+name)
		v.provider.reached(name+" replies", "finished", 30*time.Second)
		c.awaitIdle(v.key, session, 2)
		v.provider.reached(name+" summary", "arrived", 30*time.Second)
		v.provider.release(name + " summary")
		c.awaitSummaries(session, "background stored")
		v.provider.expect(providerExpectation{ID: name + " after", Route: "anthropic-messages", Contains: "third of " + name, Answer: textReply("went on " + name)})
		c.sendMessage(v.key, session, "third of "+name)
		v.provider.reached(name+" after", "finished", 30*time.Second)
		c.awaitIdle(v.key, session, 3)
		c.showsNoError(v.key, session)
	}

	exact := v.kindsAskedOf(sessions["exact"], providergatewayv1.ProviderRequestKind_PROVIDER_REQUEST_KIND_AGENT_PROVIDER_REQUEST)
	if checkpoint := textsOf(exact[len(exact)-1])[0]; !strings.Contains(checkpoint, "<recent-context>") || !strings.Contains(checkpoint, "[Assistant]: "+replies["exact"]) || strings.Contains(checkpoint, "[truncated]") {
		t.Fatalf("the request after a kept part of exactly sixty thousand tokens opens with %d bytes that do not hold the whole reply as its recent context", len(checkpoint))
	}
	c.awaitSummaries(sessions["exact"], "background swapped")
	c.awaitSummaries(sessions["over"], "background voided")
	if got, want := c.voidsOf(sessions["over"]), []string{"kept_part_too_large"}; !slices.Equal(got, want) {
		t.Fatalf("the summary of a kept part one token over is voided as %q; want %q", got, want)
	}
	over := v.kindsAskedOf(sessions["over"], providergatewayv1.ProviderRequestKind_PROVIDER_REQUEST_KIND_AGENT_PROVIDER_REQUEST)
	if body := textsOf(over[len(over)-1]); strings.Contains(strings.Join(body, "\n"), "<recent-context>") || !slices.Contains(body, replies["over"]) {
		t.Fatal("the request after the voided summary opens with a checkpoint or lacks the whole reply")
	}
	if got := []int{c.count(`SELECT background_summary_failures FROM session_threads WHERE session_id = $1 AND role = 'main'`, sessions["over"]), c.compactionsOf(sessions["over"]), c.compactionsOf(sessions["exact"])}; !slices.Equal(got, []int{0, 0, 1}) {
		t.Fatalf("the Sessions count %d background failures and %d and %d compaction entries; want 0, 0 and 1", got[0], got[1], got[2])
	}
}

func imagesAndDocumentsAroundASummary(t *testing.T, v *conversation) {
	c := v.c
	session := c.createSession(v.key, c.createAgentWithAWindow(v.key, "looking", anthropicModel, 32_000))
	pictureA, _ := pictureBlock(t, 40, 20)
	paperA, _ := paperBlock(2)
	pictureB, _ := pictureBlock(t, 41, 20)
	paperB, _ := paperBlock(3)
	pictureC, _ := pictureBlock(t, 42, 20)
	paperC, _ := paperBlock(4)
	turns := []struct {
		text     string
		content  []map[string]any
		reply    string
		reported int
	}{
		{named("media", "first look"), []map[string]any{pictureA, paperA}, "saw a " + strings.Repeat("a", 16_000), 2_000},
		{"second look", []map[string]any{pictureB, paperB}, "saw b", 20_000},
	}
	for at, turn := range turns {
		v.provider.expect(providerExpectation{ID: turn.text, Route: "anthropic-messages", Contains: turn.text, Answer: reportedReply(turn.reply, turn.reported)})
		c.sendContent(v.key, session, append([]map[string]any{textBlock(turn.text)}, turn.content...)...)
		v.provider.reached(turn.text, "finished", 30*time.Second)
		c.awaitIdle(v.key, session, at+1)
	}
	const summary = "## Objective\nLook at the pictures."
	v.provider.expect(providerExpectation{ID: "media summary", Route: "anthropic-messages", Thread: "media", Contains: firstSummaryPrompt, Answer: textReply(summary)})
	v.provider.expect(providerExpectation{ID: "third look", Route: "anthropic-messages", Contains: "third look", Answer: textReply("saw c")})
	c.sendContent(v.key, session, textBlock("third look"), pictureC, paperC)
	v.provider.reached("third look", "finished", 30*time.Second)
	c.awaitIdle(v.key, session, 3)

	requests := v.requestsOfTheSession(session)
	if got, want := kindsOf(requests[2:]), []string{"COMPACTION_SUMMARY", "AGENT_PROVIDER_REQUEST"}; !slices.Equal(got, want) {
		t.Fatalf("the third turn asked the model %q; want %q", got, want)
	}
	media := func(request *providergatewayv1.ProviderRequest) []string {
		var refs []string
		for _, entry := range request.GetContext() {
			for _, item := range entry.GetContent() {
				if item.GetMedia() != nil {
					refs = append(refs, item.GetMedia().GetMime())
				}
			}
		}
		return refs
	}
	if got, want := media(requests[2]), []string{"image/png", "application/pdf"}; !slices.Equal(got, want) {
		t.Fatalf("the summary was sent the media %q; want the first message's picture and document it summarizes", got)
	}
	after := requests[3]
	if got, want := media(after), []string{"image/png", "application/pdf"}; !slices.Equal(got, want) {
		t.Fatalf("the request after the summary was sent the media %q; want only the third message's picture and document, once each", got)
	}
	checkpoint := textsOf(after)[0]
	recent := "[User]: second look\n[image/png omitted]\n[application/pdf omitted]\n\n[Assistant]: saw b"
	if !strings.Contains(checkpoint, summary) || !strings.Contains(checkpoint, recent) || strings.Contains(checkpoint, "first look") {
		t.Fatalf("the request after the summary opens with %q; want the summary and the second message with its media left out as its recent context", checkpoint)
	}
	if entries := after.GetContext(); len(entries) != 2 || len(entries[1].GetContent()) != 3 || entries[1].GetContent()[0].GetText().GetText() != "third look" {
		t.Fatal("the message that triggered the summary does not follow the checkpoint whole")
	}
	c.awaitSummaries(session, "sync swapped")
	c.showsNoError(v.key, session)
}

func aShortenedTranscriptOfMixedScript(t *testing.T, v *conversation) {
	c := v.c
	session := c.createSession(v.key, c.createAgentWithAWindow(v.key, "clipping", anthropicModel, 32_000))
	parts := []string{mixed(named("clipped", "片段 1"), 40_000), mixed("片段 2", 40_000), mixed("片段 3", 40_000)}
	for turn, reported := range []int{2_000, 2_000, 20_000} {
		id := fmt.Sprintf("片段 %d", turn+1)
		v.provider.expect(providerExpectation{ID: id, Route: "anthropic-messages", Contains: id + " end", Answer: reportedReply("noted", reported)})
		c.sendMessage(v.key, session, parts[turn])
		v.provider.reached(id, "finished", 30*time.Second)
		c.awaitIdle(v.key, session, turn+1)
	}
	v.provider.expect(providerExpectation{ID: "clipped summary", Route: "anthropic-messages", Thread: "clipped", Contains: firstSummaryPrompt, Answer: textReply("## Objective\nKeep the fragments.")})
	v.provider.expect(providerExpectation{ID: "clipped after", Route: "anthropic-messages", Contains: "片段 4 end", Answer: textReply("Done.")})
	c.sendMessage(v.key, session, mixed("片段 4", 40_000))
	v.provider.reached("clipped after", "finished", 30*time.Second)
	c.awaitIdle(v.key, session, 4)

	summaries := v.kindsAskedOf(session, providergatewayv1.ProviderRequestKind_PROVIDER_REQUEST_KIND_COMPACTION_SUMMARY)
	if len(summaries) != 1 || len(summaries[0].GetTools()) != 0 {
		t.Fatalf("the Session asked for %d summaries; want 1 from a shortened transcript without tools", len(summaries))
	}
	shortened := textsOf(summaries[0])[0]
	want := "[User]: " + clippedByScalars(parts[0]) + "\n\n[User]: " + clippedByScalars(parts[1]) + "\n\n[User]: " + parts[2]
	if !utf8.ValidString(shortened) || !strings.HasPrefix(shortened, want) {
		t.Fatalf("the shortened transcript reads\n%s\nwant it to open with\n%s", withoutRepeats(shortened[:min(len(shortened), 3_000)]), withoutRepeats(want[:3_000]))
	}
	c.awaitSummaries(session, "sync swapped")
	c.showsNoError(v.key, session)
}
