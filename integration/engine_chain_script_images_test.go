package integration

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

const (
	missingImage          = "[image not found]"
	storedResultTextBytes = 512 * 1024
)

func imagesOmitted(count int) string {
	return fmt.Sprintf("[%d image(s) omitted: output limit reached]", count)
}

func shows(image string, times int) string {
	return fmt.Sprintf("for (let i = 0; i < %d; i++) image(%s);\n", times, image)
}

func within(call map[string]any, limit string, tokens int) map[string]any {
	if tokens > 0 {
		call[limit] = tokens
	}
	return call
}

func cutToItsEnds(unit string, written, allowed, after int) string {
	return fmt.Sprintf("Warning: truncated output (original token count: %d)\n", (written+3)/4) + strings.Repeat(unit, allowed/2) +
		fmt.Sprintf("…%d tokens truncated…", (written-allowed+3)/4) + strings.Repeat(unit, allowed/2-after)
}

func (v *conversation) imagesSentToBeStored(session string) []int {
	v.c.t.Helper()
	var sent []int
	for _, call := range v.controller.callsOf("SettleToolResult") {
		settlement := decoded(v.c.t, call.request, &agentcontrollerv1.SettleToolResultRequest{})
		if settlement.GetScope().GetSessionId() != session || settlement.GetScriptState() == nil {
			continue
		}
		var parts []struct {
			Type string `json:"type"`
		}
		if err := json.Unmarshal([]byte(settlement.GetSettlement().GetOutputJson()), &parts); err != nil {
			v.c.t.Fatalf("a script's result is sent as no list of parts: %v", err)
		}
		images := 0
		for _, part := range parts {
			if part.Type == "media" {
				images++
			}
		}
		sent = append(sent, images)
	}
	return sent
}

func (c *engineChain) storedResultTexts(key, session string) []string {
	c.t.Helper()
	var texts []string
	for _, event := range c.sessionEvents(key, session) {
		if event["type"] != "agent.tool_result" {
			continue
		}
		parts, _ := event["content"].([]any)
		var text strings.Builder
		for _, part := range parts {
			block, _ := part.(map[string]any)
			said, _ := block["text"].(string)
			text.WriteString(said)
		}
		texts = append(texts, text.String())
	}
	return texts
}

func TestAResultOfAScriptShowsItsFirst32ImagesCountsTheOthersOnceAndLeavesItsSessionInUse(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversationWithPlacesFor(t, 8)
	c := v.c
	laptop := c.connectMachine(v.key, "laptop")
	agent := c.createAgentWithTools(v.key, "with scripts", "always_allow")
	common, special := picture(t, 40), picture(t, 90)
	shownAs := func(drawn []byte) string { return fmt.Sprintf("image image/png sha256:%x", sha256.Sum256(drawn)) }
	const nowhere, never = `({type: "image", attachment_ref: ""})`, `({type: "image", attachment_ref: "att_never"})`
	const aLongText, itsEnds = `text("a".repeat(700));`, 64
	cutText := cutToItsEnds("a", 700+len("finished"), itsEnds, len("finished"))
	for _, shown := range []struct {
		name, code string
		budget     int
		read       []string
	}{
		{"32 pictures", shows("common", 31) + shows("special", 1), 0,
			append(slices.Repeat([]string{shownAs(common)}, 31), shownAs(special), "finished")},
		{"33 pictures", shows("common", 32) + shows("special", 1), 0,
			append(slices.Repeat([]string{shownAs(common)}, 32), "finished", imagesOmitted(1))},
		{"32 pictures after a text longer than its call allows", aLongText + shows("common", 32), itsEnds / 4,
			append(append([]string{cutText}, slices.Repeat([]string{shownAs(common)}, 32)...), "finished")},
		{"33 pictures after a text longer than its call allows", aLongText + shows("common", 33), itsEnds / 4,
			append(append([]string{cutText}, slices.Repeat([]string{shownAs(common)}, 32)...), "finished", imagesOmitted(1))},
		{"pictures among images that are not found", shows("special", 1) + shows(never, 30) + shows("common", 1) + shows("special", 2), 0,
			append(append([]string{shownAs(special)}, slices.Repeat([]string{missingImage}, 30)...), shownAs(common), "finished", imagesOmitted(2))},
		{"30,838 images without a name", shows(nowhere, 30_838), 0,
			append(slices.Repeat([]string{missingImage}, 32), "finished", imagesOmitted(30_806))},
		{"31,000 images of a name that is not stored", shows(never, 31_000), 0,
			append(slices.Repeat([]string{missingImage}, 32), "finished", imagesOmitted(30_968))},
	} {
		session, computers := c.createSessionOn(v.key, agent, onTheLaptop(laptop))
		ask := "show " + shown.name + "."
		code := strings.ReplaceAll("const common = "+look("/common.png")+" const special = "+look("/special.png")+"\n"+shown.code+`text("finished");`, "COMPUTER", computers[0])
		v.provider.expect(providerExpectation{ID: ask, Contains: ask, Answer: calls(callOf("execute", within(script(code), "max_output_tokens", shown.budget)))})
		v.provider.expect(providerExpectation{ID: ask + " read", Contains: ask, Answer: textReply("Seen.")})
		c.sendMessage(v.key, session, ask)
		for _, drawn := range [][]byte{common, special} {
			laptop.views(laptop.nextTool(30*time.Second), drawn, nil)
		}
		history := withoutScriptTimes(v.provider.reached(ask+" read", "finished", 60*time.Second).asked(t).history)
		want := resultLine("execute", append([]string{completedScript}, shown.read...)...)
		for _, drawn := range [][]byte{common, special} {
			want = strings.ReplaceAll(want, `"`+shownAs(drawn)+`"`, shownAs(drawn))
		}
		linesAre(t, "the request after the script that shows "+shown.name, history[len(history)-1:], []string{want})
		if sent := v.imagesSentToBeStored(session); !slices.Equal(sent, []int{32}) {
			t.Errorf("the script that shows %s had %v images looked up; want 32", shown.name, sent)
		}
		v.answers(session, "and later than "+shown.name)
	}
}

func TestAResultOfAScriptThatFillsItsTextKeepsItsLastWordsAndTheCountOfItsImagesWithinTheBoundOfAStoredResult(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversationWithPlacesFor(t, 4)
	c := v.c
	laptop := c.connectMachine(v.key, "laptop")
	agent := c.createAgentWithTools(v.key, "with scripts", "always_allow")
	const nowhere, itsPlace = `({type: "image", attachment_ref: ""})`, "exec_main.mjs"
	for _, filled := range []struct {
		name, code string
		budget     int
		holds      map[string]int
	}{
		{"the text of a stored result", fmt.Sprintf(`text("begins "); text("x".repeat(%d)); `, storedResultTextBytes) + shows(nowhere, 40) + `text("last words");`, 1_000_000,
			map[string]int{"begins ": 1, "last words": 1, imagesOmitted(8): 1}},
		{"what a call allows by itself, with an error as long after its images", `text("begins "); text("x".repeat(42000)); ` + shows(nowhere, 33) + `text("last words"); throw new Error("y".repeat(49000));`, 0,
			map[string]int{"begins ": 1, "last words": 0, itsPlace: 1, imagesOmitted(1): 1}},
		{"the text of a stored result together with the error after its images", `text("begins "); text("x".repeat(300000)); ` + shows(nowhere, 33) + `text("last words"); throw new Error("y".repeat(300000));`, 1_000_000,
			map[string]int{"begins ": 1, "last words": 0, itsPlace: 1, imagesOmitted(1): 1}},
	} {
		session, _ := c.createSessionOn(v.key, agent, onTheLaptop(laptop))
		ask := "fill " + filled.name + "."
		v.provider.expect(providerExpectation{ID: ask, Contains: ask, Answer: calls(callOf("execute", within(script(filled.code), "max_output_tokens", filled.budget)))})
		v.provider.expect(providerExpectation{ID: ask + " read", Contains: ask, Answer: textReply("Seen.")})
		c.sendMessage(v.key, session, ask)
		history := v.provider.reached(ask+" read", "finished", 60*time.Second).asked(t).history
		c.awaitIdleStops(v.key, session, "end_turn")
		stored := c.storedResultTexts(v.key, session)
		if len(stored) != 1 || len(stored[0]) > storedResultTextBytes {
			t.Fatalf("the script that fills %s stores %d results, the first of %d bytes; want one of at most %d", filled.name, len(stored), len(strings.Join(stored[:min(1, len(stored))], "")), storedResultTextBytes)
		}
		filled.holds[missingImage], filled.holds["tokens truncated…"] = 32, 1
		for where, text := range map[string]string{"stored result": stored[0], "result the model reads": history[len(history)-1]} {
			for said, times := range filled.holds {
				if got := strings.Count(text, said); got != times {
					t.Errorf("of the script that fills %s the %s holds %q %d times; want %d", filled.name, where, said, got, times)
				}
			}
		}
		v.answers(session, "and later than "+filled.name)
	}
}

func TestAWaitThatTakesOverWhatWasKeptOfAScriptGivesItOneAllowanceOfImagesAndTheNextResultAnother(t *testing.T) {
	besideOtherTests(t)
	s := scriptsToSteer(t, "always_allow")
	drawn := map[string][]byte{"first": picture(t, 40), "beyond": picture(t, 90), "later": picture(t, 140)}
	shownAs := func(name string) string { return fmt.Sprintf("image image/png sha256:%x", sha256.Sum256(drawn[name])) }
	first := s.steeredOnce(strings.ReplaceAll("const first = "+look("/first.png")+"\n"+shows("first", 31)+`text("b".repeat(700));`+"yield_control(); const beyond = "+look("/beyond.png")+"\n"+
		shows(`({type: "image", attachment_ref: "att_never"})`, 1)+shows("beyond", 1)+`text("halfway"); yield_control(); const later = `+look("/later.png")+"\n"+shows("later", 33)+`text("finished");`, "COMPUTER", s.computer))
	s.laptop.views(first, drawn["first"], nil)
	beyond := s.laptop.nextTool(30 * time.Second)
	s.watched(2)
	const itsEnds = 64
	waits := calls(callOf("wait", map[string]any{"cell_id": "1", "yield_time_ms": 60000, "max_tokens": itsEnds / 4}))
	s.expects("waits", "and now", false, waits)
	s.says("and now")
	s.watched(3)
	s.expects("waits again", "halfway", false, waits)
	s.expects("reads the end", "finished", false, textReply("Done."))
	s.laptop.views(beyond, drawn["beyond"], nil)
	s.laptop.views(s.laptop.nextTool(30*time.Second), drawn["later"], nil)
	history := s.asked("reads the end")
	result := func(name, status string, parts ...string) string {
		return strings.ReplaceAll(resultLine("wait", append([]string{status}, parts...)...), `"`+shownAs(name)+`"`, shownAs(name))
	}
	linesAre(t, "the last request", slices.DeleteFunc(history, func(line string) bool { return !strings.HasPrefix(line, "user: result of wait ") }), []string{
		result("first", runningCell("1"), append(slices.Repeat([]string{shownAs("first")}, 31), cutToItsEnds("b", 700+len("halfway"), itsEnds, len("halfway")), missingImage, "halfway", imagesOmitted(1))...),
		result("later", completedScript, append(slices.Repeat([]string{shownAs("later")}, 32), "finished", imagesOmitted(1))...),
	})
	if sent := s.v.imagesSentToBeStored(s.session); !slices.Equal(sent, []int{0, 32, 32}) {
		t.Errorf("the results of the script had %v images looked up; want none by its start and 32 by each wait", sent)
	}
	s.c.awaitIdleStops(s.v.key, s.session, "end_turn")
	s.v.answers(s.session, "and later")
}
