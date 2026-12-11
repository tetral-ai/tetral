package integration

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"
	"unicode/utf8"
)

func TestEachBadScriptEndsAsAResultTheModelReadsAndTheNextScriptRuns(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t)
	c := v.c
	laptop := c.connectMachine(v.key, "laptop")
	agent := c.createAgentWithTools(v.key, "with scripts", "always_allow")
	session, computers := c.createSessionOn(v.key, agent, map[string]any{"instance_id": laptop.instance, "working_directory": "/home/dev/project"})

	unreadable := map[string]any{"code": `text("open";`}
	pictures := map[string]any{"code": `try { image("data:image/png;base64,AAAA"); } catch (error) { text("data threw " + error); }
try { image({type: "document", attachment_ref: "att_none"}); } catch (error) { text("document threw " + error); }
text("pictures tried");`}
	nowhere := map[string]any{"cell_id": "99"}
	nowhereByLink := map[string]any{"cell_id": "https://example.org/cell"}
	noPicture := map[string]any{"code": `image({type: "image", attachment_ref: ""}); text("no picture shown");`}
	misses := map[string]any{"code": `try { await tools.custom.missing({}); } catch (error) { text("missing threw " + error); }
try { await tools.exec_command({}); } catch (error) { text("no command threw " + error); }
text("went on");`}
	hogs := map[string]any{"code": `const hog = []; for (;;) { hog.push("x".repeat(1 << 20) + hog.length); }`}
	linked := map[string]any{"code": `text("https://example.org/"); throw Error("oops");`}
	wordyWrote := []written{{lead: "head", unit: "x", times: 530000, tail: "tail"}}
	wordy := map[string]any{"code": scriptWriting(wordyWrote), "max_output_tokens": 150000}
	heavy := map[string]any{"code": fmt.Sprintf(`try { await tools.exec_command({cmd: "echo " + "x".repeat(4200000), computer_id: %q}); } catch (error) { text("heavy threw " + error); }
text("went on after the heavy call");`, computers[0])}
	busy := map[string]any{"code": `for (let call = 0; call < 41; call++) { try { await tools.custom.missing({pad: "y".repeat(1000)}); } catch (error) {} }
text("z".repeat(600000));
throw Error("after many calls");`, "max_output_tokens": 150000}
	v.provider.expect(providerExpectation{ID: "unreadable", Contains: "try them", Answer: calls(callOf("execute", unreadable))})
	v.provider.expect(providerExpectation{ID: "pictures", Contains: "SyntaxError", Answer: calls(callOf("execute", pictures))})
	v.provider.expect(providerExpectation{ID: "nowhere", Contains: "pictures tried", Answer: calls(callOf("wait", nowhere))})
	v.provider.expect(providerExpectation{ID: "nowhere by link", Contains: "No script with cell ID 99", Answer: calls(callOf("wait", nowhereByLink))})
	v.provider.expect(providerExpectation{ID: "no picture", Contains: "No script with cell ID https://example.org/cell", Answer: calls(callOf("execute", noPicture))})
	v.provider.expect(providerExpectation{ID: "misses", Contains: "no picture shown", Answer: calls(callOf("execute", misses))})
	v.provider.expect(providerExpectation{ID: "hogs", Contains: "went on", Answer: calls(callOf("execute", hogs))})
	v.provider.expect(providerExpectation{ID: "linked", Contains: "heap limit", Answer: calls(callOf("execute", linked))})
	v.provider.expect(providerExpectation{ID: "wordy", Contains: "oops", Answer: calls(callOf("execute", wordy))})
	v.provider.expect(providerExpectation{ID: "heavy", Contains: "tokens truncated", Answer: calls(callOf("execute", heavy))})
	v.provider.expect(providerExpectation{ID: "busy", Contains: "went on after the heavy call", Answer: calls(callOf("execute", busy))})
	v.provider.expect(providerExpectation{ID: "answers", Contains: "after many calls", Answer: textReply("Recovered.")})
	c.sendMessage(v.key, session, "try them")

	asked := v.provider.reached("answers", "finished", 60*time.Second).asked(t)
	c.awaitRest(v.key, session)
	shownEnds, readEnds := c.scriptEnds(v.key, session), scriptEndsRead(t, asked.history)
	if len(shownEnds) != 11 || len(readEnds) != 11 {
		t.Fatalf("the Session shows the ends of %d scripts and the model reads %d; want 11 of each", len(shownEnds), len(readEnds))
	}
	failed, completed := "Script failed\nWall time N seconds\nOutput:\n", "Script completed\nWall time N seconds\nOutput:\n"
	unread := "Script error:\nSyntaxError: missing ) after argument list"
	notAPicture := `TypeError: image expects one object { type: "image", attachment_ref: string }, such as a view_image result`
	noCell := "Script error:\nNo script with cell ID 99 is running."
	noCellByLink := "Script error:\nNo script with cell ID https://example.org/cell is running."
	noComputer := "computer_id is required: name one of this session's computers."
	overTheHeap := "Script error:\nScript exceeded the heap limit of 268435456 bytes."
	oops := "Script error:\nError: oops\n    at exec_main.mjs:1:37"
	cut := "head" + strings.Repeat("x", 64) + "…N tokens truncated…" + strings.Repeat("x", 64) + "tail"
	heavyThrew := "heavy threw The tool input is larger than a call of a script can carry."
	afterMany := "Script error:\nError: after many calls\n    at exec_main.mjs:3:7"
	busyTotal := 600000 + len(afterMany)
	callList := "Tool calls made by this script:\n... and 1 earlier calls"
	var refusals []string
	for call := 1; call <= 41; call++ {
		if call > 1 {
			callList += fmt.Sprintf("\n%d. custom.missing {\"pad\":\"%s…: failed\ntool not available", call, strings.Repeat("y", 392))
		}
		refusals = append(refusals, "agent.tool_use custom.missing deny", "agent.tool_result error tool not available")
	}
	busyCut := fmt.Sprintf("Warning: truncated output (original token count: %d)\n", (busyTotal+3)/4) + strings.Repeat("z", 64) + "…N tokens truncated…" + strings.Repeat("z", 64)
	for _, ends := range [][][]string{shownEnds, readEnds} {
		theStoredOutputKeepsWhatFits(t, "the script that writes more than a stored result holds", ends[8], wordyWrote, 150000)
		theStoredOutputKeepsWhatFits(t, "the script that writes more than its call allows and made 41 calls", ends[10],
			[]written{{unit: "z", times: 600000}, {lead: afterMany}}, 150000, callList)
	}
	if got, want := withCutsUnmeasured(withLongRunsCounted(withoutScriptTimes(asked.history))), withCutsUnmeasured(withLongRunsCounted([]string{
		"user: try them",
		callLine("execute", unreadable),
		resultLine("execute", failed, unread),
		callLine("execute", pictures),
		resultLine("execute", completed, "data threw "+notAPicture, "document threw "+notAPicture, "pictures tried"),
		callLine("wait", nowhere),
		resultLine("wait", failed, noCell),
		callLine("wait", nowhereByLink),
		resultLine("wait", failed, noCellByLink),
		callLine("execute", noPicture),
		resultLine("execute", completed, "[image not found]", "no picture shown"),
		callLine("execute", misses),
		resultLine("execute", completed, "missing threw tool not available", "no command threw "+noComputer, "went on"),
		callLine("execute", hogs),
		resultLine("execute", failed, overTheHeap),
		callLine("execute", linked),
		resultLine("execute", failed, "https://example.org/", oops),
		callLine("execute", wordy),
		resultLine("execute", completed, cut),
		callLine("execute", heavy),
		resultLine("execute", completed, heavyThrew, "went on after the heavy call"),
		callLine("execute", busy),
		resultLine("execute", failed, busyCut, afterMany, callList),
	})); !reflect.DeepEqual(got, want) {
		t.Fatalf("the model reads\n%s\nwant the end of each script as the result of its call\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	if got, want := withCutsUnmeasured(withLongRunsCounted(withoutRequestSpans(withoutScriptTimes(timeless(transcript(c.sessionEvents(v.key, session))))))), withCutsUnmeasured(withLongRunsCounted(append([]string{
		"session.thread_created",
		"user.message try them",
		"session.status_running",
		"agent.tool_use execute allow",
		"agent.tool_result error " + failed + "|" + unread,
		"agent.tool_use execute allow",
		"agent.tool_result ok " + completed + "|data threw " + notAPicture + "|document threw " + notAPicture + "|pictures tried",
		"agent.tool_use wait allow",
		"agent.tool_result error " + failed + "|" + noCell,
		"agent.tool_use wait allow",
		"agent.tool_result error " + failed + "|" + noCellByLink,
		"agent.tool_use execute allow",
		"agent.tool_result ok " + completed + "|[image not found]|no picture shown",
		"agent.tool_use execute allow",
		"agent.tool_use custom.missing deny",
		"agent.tool_result error tool not available",
		"agent.tool_use exec_command deny",
		"agent.tool_result error " + noComputer,
		"agent.tool_result ok " + completed + "|missing threw tool not available|no command threw " + noComputer + "|went on",
		"agent.tool_use execute allow",
		"agent.tool_result error " + failed + "|" + overTheHeap,
		"agent.tool_use execute allow",
		"agent.tool_result error " + failed + "|https://example.org/|" + oops,
		"agent.tool_use execute allow",
		"agent.tool_result ok " + completed + "|" + cut,
		"agent.tool_use execute allow",
		"agent.tool_result ok " + completed + "|" + heavyThrew + "|went on after the heavy call",
		"agent.tool_use execute allow",
	}, append(refusals,
		"agent.tool_result error "+failed+"|"+busyCut+"|"+afterMany+"|"+callList,
		"agent.message Recovered.",
		"session.status_idle end_turn",
	)...))); !reflect.DeepEqual(got, want) {
		t.Fatalf("the Session shows\n%s\nwant each script's end and each refused call, and no call for a client to answer\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	if waiting := c.count(`SELECT count(*) FROM session_tool_calls WHERE session_id = $1 AND route_capability = 'custom_tool'`, session); waiting != 0 {
		t.Fatalf("the call of a custom tool that is not declared left %d rows a client could answer; want none", waiting)
	}
	laptop.wasSentNoOtherTool()

	const shapedLikeAMark, crowding, snug, tight = "…7 tokens truncated…", 30832, 30833, 30834
	measured := []struct {
		mark   string
		wrote  []written
		budget int
	}{
		{"whole", []written{{lead: "whole:", unit: "w", times: 450555}}, 120000},
		{"amid", []written{{lead: "amid:", unit: "a", times: 249995}, {picture: true}, {unit: "b", times: 249996, tail: "!end"}}, 150000},
		{"amidcut", []written{{lead: "amidcut:", unit: "c", times: 269992}, {picture: true}, {unit: "d", times: 269996, tail: "!end"}}, 150000},
		{"after", append([]written{{lead: "after:", unit: "f", times: 450554}}, slices.Repeat([]written{{picture: true}}, 4610)...), 120000},
		{"single", []written{{lead: "single:", unit: "s", times: 499989, tail: "!end"}}, 100000},
		{"double", []written{{lead: "double:", unit: "t", times: 799989, tail: "!end"}}, 140000},
		{"split", []written{{lead: "split:", unit: "g", times: 99994}, {picture: true}, {unit: "h", times: 600000}, {picture: true}, {unit: "i", times: 99996, tail: "!end"}}, 140000},
		{"wide", []written{{lead: "wide:", unit: "漢", times: 100000}, {picture: true}, {unit: "é", times: 150001, tail: "!end"}}, 150000},
		{"fixA", []written{{lead: "fixA:" + shapedLikeAMark, unit: "k", times: 1367, tail: "!end"}, {picture: true, times: 3}}, 350},
		{"fixB", []written{{lead: "fixB:" + shapedLikeAMark, unit: "k", times: 1367, tail: "!end"}, {picture: true, times: 3}}, 30},
		{"fixC", []written{{lead: "fixC:" + shapedLikeAMark, unit: "k", times: 1367, tail: "!end"}, {picture: true, times: crowding}}, 350},
		{"fixD", []written{{lead: "fixD:" + shapedLikeAMark, unit: "k", times: 1367, tail: "!end"}, {picture: true, times: crowding}}, 30},
		{"widA", []written{{lead: "widA:", unit: "漢", times: 300}, {picture: true, times: 3}, {unit: "é", times: 250, tail: "!end"}}, 353},
		{"widB", []written{{lead: "widB:", unit: "漢", times: 300}, {picture: true, times: 3}, {unit: "é", times: 250, tail: "!end"}}, 30},
		{"widC", []written{{picture: true, times: 3}, {lead: "widC:", unit: "漢", times: 300}, {unit: "é", times: 250, tail: "!end"}}, 30},
		{"widD", []written{{lead: "widD:", unit: "漢", times: 300}, {picture: true, times: crowding}, {unit: "é", times: 250, tail: "!end"}}, 30},
		{"tipA", []written{{lead: "tipA:", unit: "k", times: 1200, tail: "!end"}, {picture: true, times: snug}}, 1},
		{"tipB", []written{{lead: "tipB:", unit: "k", times: 1200, tail: "漢"}, {picture: true, times: tight}}, 1},
		{"tipC", []written{{lead: "漢tipC:", unit: "k", times: 1200, tail: "!end"}, {picture: true, times: tight}}, 1},
		{"tipD", []written{{lead: "漢tipD:", unit: "k", times: 1200, tail: "漢"}, {picture: true, times: tight}}, 1},
	}
	wide := c.createAgentAs(v.key, map[string]any{"name": "with long results", "model": modelOf(anthropicModel, 1_000_000), "tools": []any{toolset("always_allow", nil)}})
	var sessions []string
	var from []int
	for first, each := 0, 4; first < len(measured); first += each {
		if measured[first].budget == 1 {
			each = 1
		}
		from = append(from, first)
		opening := "measure from " + measured[first].mark
		said := opening
		for _, script := range measured[first : first+each] {
			v.provider.expect(providerExpectation{ID: script.mark, Contains: said, Answer: calls(callOf("execute", map[string]any{"code": scriptWriting(script.wrote), "max_output_tokens": script.budget}))})
			said = script.mark + ":"
		}
		v.provider.expect(providerExpectation{ID: "measured " + measured[first].mark, Contains: said, Answer: textReply("Measured.")})
		long := c.createSession(v.key, wide)
		sessions = append(sessions, long)
		c.sendMessage(v.key, long, opening)
	}
	for at, long := range sessions {
		scripts := measured[from[at]:]
		if at+1 < len(from) {
			scripts = measured[from[at]:from[at+1]]
		}
		each := len(scripts)
		var status string
		c.eventually("the Session that measures from "+scripts[0].mark+" is answered after its last script or ends", 120*time.Second, func() (bool, string) {
			status, _ = objectOf(t, "read the Session", c.call(http.MethodGet, "/v1/sessions/"+long, apiKey(v.key), nil), http.StatusOK)["status"].(string)
			if status == "terminated" {
				return true, status
			}
			state, err := v.provider.stateWithoutBodies()
			if err != nil {
				return false, err.Error()
			}
			return slices.ContainsFunc(state.Arrivals, func(arrival providerArrival) bool {
				return arrival.Expectation == "measured "+scripts[0].mark && arrival.Finished
			}), status
		})
		if status == "terminated" {
			lines := withoutRequestSpans(transcript(c.sessionEvents(v.key, long)))
			t.Errorf("the Session that measures from %s ends with %.600q after the ends of %d of its %d scripts; want each script's result settled and the turn at its end", scripts[0].mark, lines[max(len(lines)-3, 0):], len(c.scriptEnds(v.key, long)), each)
			continue
		}
		read := scriptEndsRead(t, v.provider.reached("measured "+scripts[0].mark, "finished", 120*time.Second).asked(t).history)
		c.awaitRest(v.key, long)
		shown := c.scriptEnds(v.key, long)
		if len(shown) != each || len(read) != each {
			t.Fatalf("the Session that measures from %s shows the ends of %d scripts and the model reads %d; want %d of each", scripts[0].mark, len(shown), len(read), each)
		}
		for index, script := range scripts {
			theStoredOutputKeepsWhatFits(t, "the Session's event of the script "+script.mark, shown[index], script.wrote, script.budget)
			theStoredOutputKeepsWhatFits(t, "the model's reading of the script "+script.mark, read[index], script.wrote, script.budget)
		}
		if lines := withoutRequestSpans(transcript(c.sessionEvents(v.key, long))); len(lines) < 2 || !reflect.DeepEqual(lines[len(lines)-2:], []string{"agent.message Measured.", "session.status_idle end_turn"}) {
			t.Fatalf("the Session that measures from %s ends with %.300q; want the answer and its rest", scripts[0].mark, lines[max(len(lines)-2, 0):])
		}
	}
}

type written struct {
	lead, unit, tail string
	times            int
	picture          bool
}

func (w written) text() string { return w.lead + strings.Repeat(w.unit, w.times) + w.tail }

func scriptWriting(wrote []written) string {
	var code strings.Builder
	for _, item := range wrote {
		if item.picture {
			fmt.Fprintf(&code, "for (let shown = 0; shown < %d; shown++) image({type: \"image\", attachment_ref: \"\"});\n", max(item.times, 1))
			continue
		}
		fmt.Fprintf(&code, "text(%q + %q.repeat(%d) + %q);\n", item.lead, item.unit, item.times, item.tail)
	}
	return code.String()
}

func (c *engineChain) scriptEnds(key, session string) [][]string {
	c.t.Helper()
	var ends [][]string
	for _, event := range c.sessionEvents(key, session) {
		content, _ := event["content"].([]any)
		if event["type"] != "agent.tool_result" || len(content) == 0 {
			continue
		}
		var parts []string
		for _, item := range content {
			block, _ := item.(map[string]any)
			text, isText := block["text"].(string)
			if !isText {
				text = fmt.Sprintf("<%v>", block["type"])
			}
			parts = append(parts, text)
		}
		if strings.HasPrefix(parts[0], "Script ") {
			ends = append(ends, parts)
		}
	}
	return ends
}

func scriptEndsRead(t *testing.T, history []string) [][]string {
	t.Helper()
	var ends [][]string
	for _, line := range history {
		result, isResult := strings.CutPrefix(line, "user: result of ")
		_, quoted, _ := strings.Cut(result, " ")
		if !isResult || !strings.HasPrefix(quoted, `"Script `) {
			continue
		}
		var parts []string
		decoder := json.NewDecoder(strings.NewReader(strings.ReplaceAll(quoted, `" + "`, `" "`)))
		for decoder.More() {
			var part string
			if err := decoder.Decode(&part); err != nil {
				t.Fatalf("the model reads the end of a script that is no list of texts: %v in %.200q", err, line)
			}
			parts = append(parts, part)
		}
		ends = append(ends, parts)
	}
	return ends
}

var (
	cutMarker  = regexp.MustCompile(`…(\d+) tokens truncated…`)
	cutWarning = regexp.MustCompile(`^Warning: truncated output \(original token count: (\d+)\)\n`)
)

var scriptStatusItem = regexp.MustCompile(`^Script (completed|failed|terminated|running with cell ID \S+)\nWall time \d+\.\d seconds\nOutput:\n$`)

func theStoredOutputKeepsWhatFits(t *testing.T, where string, parts []string, wrote []written, budget int, added ...string) bool {
	t.Helper()
	const bound, missing = 512 * 1024, "[image not found]"
	tokens := func(byteCount int) int { return (byteCount + 3) / 4 }
	if len(parts) < 1+len(added) || !slices.Equal(parts[len(parts)-len(added):], added) {
		t.Errorf("%s ends with %.300q; want what Agent Controller adds after the script's own items, whole: %.300q", where, parts[max(len(parts)-len(added), 0):], added)
		return false
	}
	if !scriptStatusItem.MatchString(parts[0]) {
		t.Errorf("%s starts with the item %.120q; want the script's status, its wall time and the line that opens its output, whole", where, parts[0])
		return false
	}
	stored := 0
	for _, part := range parts {
		stored += len(part)
	}
	if stored > bound {
		t.Errorf("%s holds %d bytes of text; a stored result holds at most %d", where, stored, bound)
		return false
	}
	body := parts[1 : len(parts)-len(added)]
	var original string
	var pictures []int
	whole := []string{}
	for _, item := range wrote {
		if item.picture {
			for range max(item.times, 1) {
				pictures = append(pictures, len(original))
				whole = append(whole, missing)
			}
			continue
		}
		original += item.text()
		whole = append(whole, item.text())
	}
	room := bound - len(parts[0]) - len(pictures)*len(missing)
	for _, text := range added {
		room -= len(text)
	}
	if len(original) <= budget*4 && len(original) <= room {
		if !slices.Equal(body, whole) {
			t.Errorf("%s holds %d items of %d bytes; want each of the %d items the script wrote whole and in its place, since its %d bytes fit the call's %d tokens and the stored result", where, len(body), stored, len(whole), len(original), budget)
			return false
		}
		return true
	}
	var kept string
	var notes []int
	for _, part := range body {
		if part == missing {
			notes = append(notes, len(kept))
			continue
		}
		kept += part
	}
	warning := cutWarning.FindStringSubmatch(kept)
	warned := fmt.Sprintf("Warning: truncated output (original token count: %d)\n", tokens(len(original)))
	switch overBudget := len(original) > budget*4; {
	case overBudget && warning == nil && room >= len(warned)+len(fmt.Sprintf("…%d tokens truncated…", tokens(len(original)))):
		t.Errorf("%s starts its output with %.80q; the script wrote %d bytes, more than its call's %d tokens, and beside the texts kept whole %d bytes are left, enough for the warning of that cut and a mark, so want the warning first and whole", where, kept, len(original), budget, room)
		return false
	case !overBudget && warning != nil:
		t.Errorf("%s warns of a cut to its call's budget; the script wrote %d bytes, within its call's %d tokens, so want the mark of the stored result's cut alone", where, len(original), budget)
		return false
	}
	allowed := len(original)
	if warning != nil {
		if warning[1] != fmt.Sprint(tokens(len(original))) {
			t.Errorf("%s warns of an original of %s tokens; the script wrote %d bytes, which are %d", where, warning[1], len(original), tokens(len(original)))
			return false
		}
		kept = kept[len(warning[0]):]
		for index := range notes {
			notes[index] = max(notes[index]-len(warning[0]), 0)
		}
		room = room - len(warning[0])
	}
	if len(original) > budget*4 {
		allowed = budget * 4
	}
	if len(notes) != len(pictures) {
		t.Errorf("%s holds %d notes of a missing image; the script showed %d", where, len(notes), len(pictures))
		return false
	}
	head, mark, tail, cut := theCutKeepsWhatFits(t, where, kept, original, room, allowed)
	if !cut {
		return false
	}
	for index, at := range pictures {
		var places []int
		switch {
		case at <= len(head):
			places = []int{at}
		case at >= len(original)-len(tail):
			places = []int{len(head) + len(mark) + at - (len(original) - len(tail))}
		default:
			places = []int{len(head), len(head) + len(mark)}
		}
		if !slices.Contains(places, notes[index]) {
			t.Errorf("%s holds the note of its missing image %d after %d bytes of what is kept; the script showed it after %d bytes of the %d it wrote, of which the first %d and the last %d are kept, so the note stands at %v", where, index+1, notes[index], at, len(original), len(head), len(tail), places)
			return false
		}
	}
	return true
}

func theCutKeepsWhatFits(t *testing.T, where, kept, original string, room, allowed int) (head, mark, tail string, cut bool) {
	t.Helper()
	var marks [][]int
	for _, at := range cutMarker.FindAllStringIndex(kept, -1) {
		if len(kept)-(at[1]-at[0]) < len(original) && strings.HasPrefix(original, kept[:at[0]]) && strings.HasSuffix(original, kept[at[1]:]) {
			marks = append(marks, at)
		}
	}
	if len(marks) != 1 {
		t.Errorf("%s holds %d marks of a cut that stand between a start and an end of the %d bytes that were written (%.60q … %.60q); want one, which tells of all that is missing", where, len(marks), len(original), kept, kept[max(len(kept)-60, 0):])
		return "", "", "", false
	}
	head, mark, tail = kept[:marks[0][0]], kept[marks[0][0]:marks[0][1]], kept[marks[0][1]:]
	if !utf8.ValidString(head) || !utf8.ValidString(tail) {
		t.Errorf("%s keeps %d bytes before its mark and %d after (%.40q … %.40q); want each cut between two characters", where, len(head), len(tail), head, tail)
		return "", "", "", false
	}
	if omitted := len(original) - len(head) - len(tail); mark != fmt.Sprintf("…%d tokens truncated…", (omitted+3)/4) {
		t.Errorf("%s says %s; of the %d bytes that were written it keeps %d and %d, so %d bytes are missing, which are %d tokens", where, mark, len(original), len(head), len(tail), omitted, (omitted+3)/4)
		return "", "", "", false
	}
	fits := min(room-len(mark), allowed)
	if keeps := len(head) + len(tail); keeps > fits || keeps < fits-16 {
		t.Errorf("%s keeps %d bytes of what was written; want all that fits, %d bytes, less at most a character at each side of the cut", where, keeps, fits)
		return "", "", "", false
	}
	if apart := len(head) - len(tail); apart > 256 || apart < -256 {
		t.Errorf("%s keeps %d bytes before its mark and %d after; want the two halves of what fits", where, len(head), len(tail))
		return "", "", "", false
	}
	return head, mark, tail, true
}

var cutAmounts = regexp.MustCompile(`<\d+×|…\d+ tokens truncated…`)

func withCutsUnmeasured(lines []string) []string {
	out := make([]string, len(lines))
	for index, line := range lines {
		out[index] = line
		if cutMarker.MatchString(line) || strings.Contains(line, "…N tokens truncated…") {
			out[index] = cutAmounts.ReplaceAllStringFunc(line, func(amount string) string {
				if strings.HasPrefix(amount, "<") {
					return "<×"
				}
				return "…N tokens truncated…"
			})
		}
	}
	return out
}

func withLongRunsCounted(lines []string) []string {
	counted := make([]string, len(lines))
	for index, line := range lines {
		var out strings.Builder
		runes := []rune(line)
		for start := 0; start < len(runes); {
			end := start
			for end < len(runes) && runes[end] == runes[start] {
				end++
			}
			if end-start >= 64 {
				fmt.Fprintf(&out, "<%d×%c>", end-start, runes[start])
			} else {
				out.WriteString(string(runes[start:end]))
			}
			start = end
		}
		counted[index] = out.String()
	}
	return counted
}

func withoutRequestSpans(lines []string) []string {
	kept := []string{}
	for _, line := range lines {
		if !strings.HasPrefix(line, "span.model_request_") {
			kept = append(kept, line)
		}
	}
	return kept
}

func TestAScriptClearsATimerYieldsOnItsOwnAndItsLateThrowEndsTheWaitWithItsCallsAndNoNotice(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t)
	c := v.c
	laptop := c.connectMachine(v.key, "laptop")
	agent := c.createAgentWithTools(v.key, "with scripts", "always_allow")
	session, _ := c.createSessionOn(v.key, agent, map[string]any{"instance_id": laptop.instance, "working_directory": "/home/dev/project"})

	starts := map[string]any{"code": `const never = setTimeout(() => text("never"), 20);
clearTimeout(never);
await new Promise((done) => setTimeout(done, 100));
text("timers done");
try { await tools.nothing({}); } catch (error) { text("caught " + error); }
yield_control();
await new Promise((done) => setTimeout(done, 400));
text("after the yield");
throw new Error("late");`}
	resumes := map[string]any{"cell_id": "1", "yield_time_ms": 20000}
	v.provider.expect(providerExpectation{ID: "starts", Contains: "time it", Answer: calls(callOf("execute", starts))})
	v.provider.expect(providerExpectation{ID: "resumes", Contains: "Script running with cell ID 1", Answer: calls(callOf("wait", resumes))})
	v.provider.expect(providerExpectation{ID: "answers", Contains: "after the yield", Answer: textReply("It threw.")})
	c.sendMessage(v.key, session, "time it")

	running, failed := "Script running with cell ID 1\nWall time N seconds\nOutput:\n", "Script failed\nWall time N seconds\nOutput:\n"
	thrown := "Script error:\nError: late\n    at exec_main.mjs:9:7"
	made := "Tool calls made by this script:\n1. nothing {}: failed\ntool not available"
	v.awaitTheScriptTurn(t, session, "answers", []string{
		"session.thread_created",
		"user.message time it",
		"session.status_running",
		"span.model_request_start",
		"agent.tool_use execute allow",
		"span.model_request_end is_error=false",
		"agent.tool_use nothing deny",
		"agent.tool_result error tool not available",
		"agent.tool_result ok " + running + "|timers done|caught tool not available",
		"span.model_request_start",
		"agent.tool_use wait allow",
		"span.model_request_end is_error=false",
		"agent.tool_result error " + failed + "|after the yield|" + thrown + "|" + made,
		"span.model_request_start",
		"agent.message It threw.",
		"span.model_request_end is_error=false",
		"session.status_idle end_turn",
	}, []string{
		"user: time it",
		callLine("execute", starts),
		resultLine("execute", running, "timers done", "caught tool not available"),
		callLine("wait", resumes),
		resultLine("wait", failed, "after the yield", thrown, made),
	})
	laptop.wasSentNoOtherTool()
}

var attachmentID = regexp.MustCompile(`att_[0-9a-f]{16}`)

func onePagePDF() []byte {
	var body strings.Builder
	body.WriteString("%PDF-1.4\n")
	offsets := make([]int, 4)
	for number, value := range []string{"<< /Type /Catalog /Pages 2 0 R >>", "<< /Type /Pages /Kids [3 0 R] /Count 1 >>", "<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] >>"} {
		offsets[number+1] = body.Len()
		fmt.Fprintf(&body, "%d 0 obj\n%s\nendobj\n", number+1, value)
	}
	table := body.Len()
	fmt.Fprintf(&body, "xref\n0 4\n0000000000 65535 f \n")
	for number := 1; number < 4; number++ {
		fmt.Fprintf(&body, "%010d 00000 n \n", offsets[number])
	}
	fmt.Fprintf(&body, "trailer\n<< /Size 4 /Root 1 0 R >>\nstartxref\n%d\n%%%%EOF\n", table)
	return []byte(body.String())
}

func TestAScriptShowsTheModelThePictureItViewedAndTheOneItsClientGaveWhoseKeyedAnswerReplaysOnceStoredUntilItExpiresAndItsTextIsCutToWhatItsCallAllows(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t)
	c := v.c
	laptop := c.connectMachine(v.key, "laptop")
	agent := c.createAgentAs(v.key, map[string]any{"name": "with pictures", "model": anthropicModel, "tools": []any{
		map[string]any{"type": "tetral_agent_toolset", "default_config": map[string]any{"permission_policy": map[string]any{"type": "always_allow"}}},
		map[string]any{"type": "custom", "name": "sketch", "description": "Draws what it is told.", "input_schema": map[string]any{"type": "object"}},
	}})
	other, others := c.createSessionOn(v.key, agent, map[string]any{"instance_id": laptop.instance, "working_directory": "/home/dev/project"})
	v.provider.expect(providerExpectation{ID: "looks elsewhere", Contains: "look there", Answer: calls(callOf("view_image", map[string]any{"path": "/home/dev/project/b.png", "computer_id": others[0]}))})
	v.provider.expect(providerExpectation{ID: "looked elsewhere", Contains: "look there", Answer: textReply("Looked.")})
	c.sendMessage(v.key, other, "look there")
	laptop.views(laptop.nextTool(30*time.Second), picture(t, 90), nil)
	v.provider.reached("looked elsewhere", "finished", 30*time.Second)
	var elsewhere string
	if err := c.admin.QueryRow(`SELECT attachment_id FROM session_attachments WHERE session_id = $1`, other).Scan(&elsewhere); err != nil {
		t.Fatalf("the picture of the other Session: %v", err)
	}
	session, computers := c.createSessionOn(v.key, agent, map[string]any{"instance_id": laptop.instance, "working_directory": "/home/dev/project"})

	shows := map[string]any{"code": fmt.Sprintf(`const seen = await tools.view_image({path: "/home/dev/project/a.png", computer_id: %q});
text("seen " + JSON.stringify(seen));
image(seen);
const drawn = await tools.custom.sketch({of: "a cat"});
text("drawn " + JSON.stringify(drawn));
image(drawn.content[1]);
try { image(drawn.content[2]); } catch (error) { text("the document threw " + error); }
image({type: "image", attachment_ref: drawn.content[2].attachment_ref});
image({type: "image", attachment_ref: "att_never"});
image({type: "image", attachment_ref: %q});`, computers[0], elsewhere)}
	wordy := map[string]any{"max_output_tokens": 40, "code": `text("head " + "word ".repeat(2000) + "tail");`}
	v.provider.expect(providerExpectation{ID: "shows", Contains: "show me", Answer: calls(callOf("execute", shows))})
	v.provider.expect(providerExpectation{ID: "wordy", Contains: "the document threw", Answer: calls(callOf("execute", wordy))})
	fits := map[string]any{"max_output_tokens": 100000, "code": `text("fits" + "x".repeat(299996));`}
	v.provider.expect(providerExpectation{ID: "fits", Contains: "head word", Answer: calls(callOf("execute", fits))})
	v.provider.expect(providerExpectation{ID: "answers", Contains: "fitsxxxx", Answer: textReply("Seen both.")})
	c.sendMessage(v.key, session, "show me")
	mine, theirs := picture(t, 200), picture(t, 10)
	laptop.views(laptop.nextTool(30*time.Second), mine, nil)
	asked := c.customToolUse(v.key, session, 30*time.Second)
	keyed := apiKey(v.key)
	keyed.Set("Idempotency-Key", "drawn-once")
	answerOf := func(text string) map[string]any {
		return map[string]any{"events": []any{
			map[string]any{"type": "user.custom_tool_result", "custom_tool_use_id": asked["id"], "is_error": true, "content": []any{
				map[string]any{"type": "text", "text": text},
				map[string]any{"type": "image", "source": map[string]any{"type": "base64", "media_type": "image/png", "data": base64.StdEncoding.EncodeToString(theirs)}},
				map[string]any{"type": "document", "source": map[string]any{"type": "base64", "media_type": "application/pdf", "data": base64.StdEncoding.EncodeToString(onePagePDF())}},
				map[string]any{"type": "search_result", "source": "https://example.com/a", "title": "A", "content": []any{map[string]any{"type": "text", "text": "the page"}}},
			}},
		}}
	}
	answer := c.call(http.MethodPost, "/v1/sessions/"+session+"/events", keyed, answerOf("a rough one"))
	if answer.status != http.StatusOK {
		t.Fatalf("the client's answer of the custom tool = %d %s; want 200", answer.status, answer.body)
	}
	completed := "Script completed\nWall time N seconds\nOutput:\n"
	seen := `seen {"attachment_ref":"att_N","mimeType":"image/png","size_bytes":102,"type":"image"}`
	drawn := `drawn {"content":[{"text":"a rough one","type":"text"},{"attachment_ref":"att_N","mimeType":"image/png","size_bytes":102,"type":"image"},` +
		`{"attachment_ref":"att_N","mimeType":"application/pdf","type":"document"},` +
		`{"content":[{"text":"the page","type":"text"}],"source":"https://example.com/a","title":"A","type":"search_result"}],"is_error":true}`
	notAPicture := `the document threw TypeError: image expects one object { type: "image", attachment_ref: string }, such as a view_image result`
	cut := "Warning: truncated output (original token count: 2503)\nhead" + strings.Repeat(" word", 15) + " …2463 tokens truncated…" + strings.Repeat(" word", 15) + " tail"
	whole := "fits" + strings.Repeat("x", 299996)
	withoutAttachments := func(lines []string) []string {
		out := make([]string, len(lines))
		for i, line := range lines {
			out[i] = attachmentID.ReplaceAllString(line, "att_N")
		}
		return out
	}
	shown := func(image []byte) string { return fmt.Sprintf("image image/png sha256:%x", sha256.Sum256(image)) }
	v.awaitTheScriptTurn(t, session, "answers", []string{
		"session.thread_created",
		"user.message show me",
		"session.status_running",
		"span.model_request_start",
		"agent.tool_use execute allow",
		"span.model_request_end is_error=false",
		"agent.tool_use view_image allow",
		"agent.tool_result ok <image>",
		"agent.custom_tool_use",
		"session.status_idle requires_action",
		"user.custom_tool_result",
		"session.status_running",
		"agent.tool_result ok " + completed + "|" + seen + "|<image>|" + drawn + "|<image>|" + notAPicture + "|[image not found]|[image not found]|[image not found]",
		"span.model_request_start",
		"agent.tool_use execute allow",
		"span.model_request_end is_error=false",
		"agent.tool_result ok " + completed + "|" + cut,
		"span.model_request_start",
		"agent.tool_use execute allow",
		"span.model_request_end is_error=false",
		"agent.tool_result ok " + completed + "|" + whole,
		"span.model_request_start",
		"agent.message Seen both.",
		"span.model_request_end is_error=false",
		"session.status_idle end_turn",
	}, []string{
		"user: show me",
		withoutAttachments([]string{callLine("execute", shows)})[0],
		strings.Join([]string{"user: result of execute " + quoted(completed), quoted(seen), shown(mine), quoted(drawn), shown(theirs),
			quoted(notAPicture), quoted("[image not found]"), quoted("[image not found]"), quoted("[image not found]")}, " + "),
		callLine("execute", wordy),
		resultLine("execute", completed, cut),
		callLine("execute", fits),
		resultLine("execute", completed, whole),
	}, withoutAttachments)
	laptop.wasSentNoOtherTool()

	stored := func() string {
		var facts string
		if err := c.admin.QueryRow(`SELECT concat_ws(' ',
			(SELECT count(*) FROM session_attachments WHERE session_id = $1),
			(SELECT count(*) FROM session_attachment_uploads WHERE workspace_id = (SELECT workspace_id FROM sessions WHERE id = $1)),
			(SELECT string_agg(status, ',') FROM session_runtime_inbox WHERE session_id = $1 AND input_kind = 'custom_tool_result'),
			(SELECT count(*) FROM session_events WHERE session_id = $1 AND type = 'user.custom_tool_result'))`, session).Scan(&facts); err != nil {
			t.Fatal(err)
		}
		return facts
	}
	if got := stored(); got != "3 0 committed 1" {
		t.Fatalf("the answered Session stores attachments, staged uploads, the answer's inbox states and answer events %q; want the viewed picture, the client's picture and PDF, no staged upload, one committed answer and one event", got)
	}
	if again := c.call(http.MethodPost, "/v1/sessions/"+session+"/events", keyed, answerOf("a rough one")); again.status != answer.status || !bytes.Equal(again.body, answer.body) {
		t.Fatalf("the same answer under its key after the script ended = %d %s; want the first answer %d %s", again.status, again.body, answer.status, answer.body)
	}
	if other := c.call(http.MethodPost, "/v1/sessions/"+session+"/events", keyed, answerOf("another one")); other.status != http.StatusConflict || !strings.Contains(string(other.body), "idempotency key was used with a different request") {
		t.Fatalf("another answer under the same key = %d %s; want 409 for a key used with a different request", other.status, other.body)
	}
	if got := stored(); got != "3 0 committed 1" {
		t.Fatalf("after the replay and the conflict the Session stores %q; want what it stored before", got)
	}
	if _, err := c.admin.Exec(`UPDATE session_attachments SET created_at = created_at - interval '2 hours' WHERE session_id = $1`, session); err != nil {
		t.Fatal(err)
	}
	expired := 0
	for _, event := range c.sessionEvents(v.key, session) {
		if event["type"] != "user.custom_tool_result" {
			continue
		}
		expired++
		content, _ := event["content"].([]any)
		if got := quoted(content); got != `[{"text":"a rough one","type":"text"},{"text":"[image expired]","type":"text"},{"text":"[document expired]","type":"text"},`+
			`{"content":[{"text":"the page","type":"text"}],"source":"https://example.com/a","title":"A","type":"search_result"}]` {
			t.Fatalf("the client's answer whose attachments expired reads %s; want its picture and PDF expired and its text and search result as they were", got)
		}
	}
	if expired != 1 {
		t.Fatalf("the Session lists %d answers of its client after their attachments expired; want the one", expired)
	}

	unkeyed := apiKey(v.key)
	unkeyed.Set("Idempotency-Key", "drawn-twice")
	if twice := c.call(http.MethodPost, "/v1/sessions/"+session+"/events", unkeyed, answerOf("a rough one")); twice.status != http.StatusConflict {
		t.Fatalf("the same answer under a key of its own after the call was answered = %d %s; want 409", twice.status, twice.body)
	}
	var viewed string
	for _, event := range c.sessionEvents(v.key, session) {
		if event["type"] == "agent.tool_use" && event["name"] == "view_image" {
			viewed, _ = event["id"].(string)
		}
	}
	ofAnotherKind := apiKey(v.key)
	ofAnotherKind.Set("Idempotency-Key", "drawn-for-a-view")
	if wrong := c.call(http.MethodPost, "/v1/sessions/"+session+"/events", ofAnotherKind, map[string]any{"events": []any{
		map[string]any{"type": "user.custom_tool_result", "custom_tool_use_id": viewed, "content": []any{map[string]any{"type": "text", "text": "a rough one"}}},
	}}); viewed == "" || wrong.status != http.StatusConflict {
		t.Fatalf("a client's answer that names the view_image call %q = %d %s; want 409", viewed, wrong.status, wrong.body)
	}
	if got := stored(); got != "3 2 committed 1" {
		t.Fatalf("after the two refused answers the Session stores %q; want what it stored before and the two uploads the refused answer staged, left for their collection", got)
	}
	if deleted := c.call(http.MethodDelete, "/v1/sessions/"+session, apiKey(v.key), nil); deleted.status != http.StatusOK {
		t.Fatalf("the deletion of the answered Session = %d %s; want 200", deleted.status, deleted.body)
	}
	if after := c.call(http.MethodPost, "/v1/sessions/"+session+"/events", keyed, answerOf("a rough one")); after.status != http.StatusNotFound {
		t.Fatalf("the first answer under its key after its Session was deleted = %d %s; want 404", after.status, after.body)
	}
}
