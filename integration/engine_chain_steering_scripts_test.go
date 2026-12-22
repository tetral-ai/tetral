package integration

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protowire"

	providergatewayv1 "github.com/tetral-ai/tetral/services/gateway/gen/tetral/provider_gateway/v1"
)

type steeredScripts struct {
	v        *conversation
	c        *engineChain
	toHost   *relay
	laptop   *connectedMachine
	session  string
	computer string
}

func scriptsToSteer(t *testing.T, policy string, settings ...string) *steeredScripts {
	t.Helper()
	v := newRelayedConversation(t, settings...)
	s := &steeredScripts{v: v, c: v.c, toHost: v.reachTheScriptHostThroughARelay()}
	v.killRuntime()
	v.startRuntime()
	s.laptop = s.c.connectMachine(v.key, "laptop")
	session, computers := s.c.createSessionOn(v.key, s.c.createAgentWithTools(v.key, "with scripts", policy), onTheLaptop(s.laptop))
	s.session, s.computer = session, computers[0]
	return s
}

func (s *steeredScripts) runs(command string) string {
	return fmt.Sprintf(`await tools.exec_command({"cmd":%q,"computer_id":%q});`, command, s.computer)
}

func (s *steeredScripts) views(path string) string {
	return fmt.Sprintf(`image(await tools.view_image({"path":%q,"computer_id":%q}));`, path, s.computer)
}

func script(code string) map[string]any {
	return map[string]any{"yield_time_ms": 60000, "code": code}
}

func (s *steeredScripts) expects(id, contains string, held bool, answer providerAnswer) {
	s.v.provider.expect(providerExpectation{ID: id, Route: "anthropic-messages", Contains: contains, Held: held, Answer: answer})
}

func (s *steeredScripts) asked(id string) []string {
	s.c.t.Helper()
	return withoutScriptTimes(s.v.provider.reached(id, "finished", 60*time.Second).asked(s.c.t).history)
}

func (s *steeredScripts) says(text string) {
	s.c.t.Helper()
	s.c.sendMessage(s.v.key, s.session, text)
}

func (s *steeredScripts) hostCalls(want string) {
	s.c.t.Helper()
	got := fmt.Sprintf("%d observations, %d yields, %d ends", s.toHost.countOf("Wait"), s.toHost.countOf("YieldObservation"), s.toHost.countOf("Terminate"))
	if got != want {
		s.c.t.Fatalf("over the turn the script host was asked for %s; want %s", got, want)
	}
}

func (s *steeredScripts) settlements(want string) {
	s.c.t.Helper()
	controller := s.v.controller
	got := fmt.Sprintf("%d ends told by %d writes, %d scripts stopped", len(s.c.scriptEndsTold(s.session)), controller.countOf("SettleScriptCompletion"), controller.countOf("SettleLostScript"))
	if got != want {
		s.c.t.Fatalf("over the turn the Session stores %s; want %s", got, want)
	}
}

func (c *engineChain) scriptEndsTold(session string) []string {
	c.t.Helper()
	rows, err := c.admin.Query(`SELECT concat_ws(' ', operation, source_kind, ack_status) FROM session_runtime_operations
		WHERE session_id = $1 AND source_kind = 'settle_script_completion' ORDER BY created_at`, session)
	if err != nil {
		c.t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	var told []string
	for rows.Next() {
		var receipt string
		if err := rows.Scan(&receipt); err != nil {
			c.t.Fatal(err)
		}
		told = append(told, receipt)
	}
	if err := rows.Err(); err != nil {
		c.t.Fatal(err)
	}
	return told
}

func endOfCell(cell, how string, parts ...string) []string {
	lines := []string{"user: Script with cell ID " + cell + " " + how + "\nWall time N seconds\nOutput:\n"}
	for _, part := range parts {
		lines = append(lines, "user: "+part)
	}
	return lines
}

const completedScript = "Script completed\nWall time N seconds\nOutput:\n"

func runningCell(cell string) string {
	return "Script running with cell ID " + cell + "\nWall time N seconds\nOutput:\n"
}

func linesAre(t *testing.T, what string, got, want []string) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("%s reads\n%s\nwant\n%s", what, strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

func TestAScriptThatAMessageMadeYieldGoesOnAfterAReplyInTextAloneAndItsEndIsReadOnceInTheSameRun(t *testing.T) {
	t.Parallel()
	for _, when := range []string{"its end is stored at once", "the answer to the write of its end is lost", "its Runtime is lost once its end is stored"} {
		t.Run(when, func(t *testing.T) {
			besideOtherTests(t)
			s := scriptsToSteer(t, "always_allow")
			v, c, laptop := s.v, s.c, s.laptop
			works := script(`text("started"); ` + s.runs("first") + ` text("after first"); ` + s.views("/home/dev/project/a.png") + ` ` + s.runs("second") + ` text("after second");`)
			s.expects("starts", "start it", false, calls(callOf("execute", works)))
			s.expects("answers", "how far are you", false, textReply("It still runs."))
			s.expects("reads the end", "after second", false, textReply("Done."))
			s.says("start it")
			first := laptop.nextTool(30 * time.Second)
			s.says("how far are you")
			v.provider.reached("answers", "finished", 20*time.Second)
			c.eventually("the script is watched once the model answered", 30*time.Second, func() (bool, string) {
				waits := s.toHost.countOf("Wait")
				return waits == 1, fmt.Sprint(waits)
			})
			laptop.ends(first, 0, "one\n", "")
			picture := picture(t, 40)
			laptop.views(laptop.nextTool(30*time.Second), picture, map[string]any{"committed": 2, "deleted": 1, "rejected": []any{}, "not_synced": []any{}})
			second := laptop.nextTool(30 * time.Second)
			var stored *heldCall
			if when != "its end is stored at once" {
				stored = v.controller.hold("SettleScriptCompletion", beforeItsAnswer, of(s.session))
			}
			laptop.ends(second, 0, "two\n", "")
			switch when {
			case "the answer to the write of its end is lost":
				stored.await(30 * time.Second)
				stored.lose()
			case "its Runtime is lost once its end is stored":
				stored.await(30 * time.Second)
				v.killRuntime()
				v.startRuntime()
			}
			want := append([]string{
				"user: start it", callLine("execute", works), resultLine("execute", runningCell("1"), "started"), "user: how far are you", "assistant: It still runs.",
			}, endOfCell("1", "completed", "after first", fmt.Sprintf("image image/png sha256:%x", sha256.Sum256(picture)), "after second",
				"Drive sync of this script's tool calls: saved 2 written and 1 deleted files to the drives")...)
			linesAre(t, "the request after the script's end", s.asked("reads the end"), want)
			c.awaitIdleStops(v.key, s.session, "end_turn")
			c.inOneRun(s.session, 2)
			s.hostCalls("1 observations, 1 yields, 0 ends")
			writes := 1
			if when == "the answer to the write of its end is lost" {
				writes = 2
			}
			s.settlements(fmt.Sprintf("1 ends told by %d writes, 0 scripts stopped", writes))
			s.expects("later", "go on", false, textReply("Later."))
			s.says("go on")
			linesAre(t, "the next turn", s.asked("later"), append(want, "assistant: Done.", "user: go on"))
			if got := c.scriptsOfTheSession(s.session); !slices.Equal(got, []string{"1 ended"}) {
				t.Fatalf("the Session's scripts are stored as %q; want one that ended", got)
			}
			laptop.wasSentNoOtherTool()
		})
	}
}

func wireText(message []byte, field protowire.Number, inner ...protowire.Number) string {
	for len(message) > 0 {
		number, kind, tag := protowire.ConsumeTag(message)
		if tag < 0 {
			return ""
		}
		if kind == protowire.BytesType {
			value, size := protowire.ConsumeBytes(message[tag:])
			if size < 0 {
				return ""
			}
			if number == field {
				for _, field := range inner {
					value = []byte(wireText(value, field))
				}
				return string(value)
			}
			message = message[tag+size:]
			continue
		}
		size := protowire.ConsumeFieldValue(number, kind, message[tag:])
		if size < 0 {
			return ""
		}
		message = message[tag+size:]
	}
	return ""
}

func (s *steeredScripts) cellOf(code string) string {
	s.c.t.Helper()
	for _, call := range s.toHost.callsOf("Execute") {
		if wireText(call.request, 4) != code {
			continue
		}
		for _, answer := range call.answers {
			if cell := wireText(answer, 1, 2); cell != "" {
				return cell
			}
		}
	}
	s.c.t.Fatalf("the script host started no script %q", code)
	return ""
}

func (s *steeredScripts) waitsAt(cell string) func([]byte) bool {
	return func(request []byte) bool { return wireText(request, 2) == cell }
}

func (s *steeredScripts) watched(waits int) {
	s.c.t.Helper()
	s.c.eventually(fmt.Sprintf("the script host was asked for %d observations", waits), 30*time.Second, func() (bool, string) {
		got := s.toHost.countOf("Wait")
		return got == waits, fmt.Sprint(got)
	})
}

func (s *steeredScripts) endsStored(count int) {
	s.c.t.Helper()
	s.c.eventually(fmt.Sprintf("the ends of %d scripts are stored", count), 30*time.Second, func() (bool, string) {
		got := s.c.scriptEndsTold(s.session)
		return len(got) == count, fmt.Sprint(got)
	})
}

type watchedPair struct {
	*steeredScripts
	long, short         string
	longCell, shortCell string
	calls               map[string]toolInstruction
}

func (p *watchedPair) next() {
	p.c.t.Helper()
	call := p.laptop.nextTool(30 * time.Second)
	input, _ := call.payload["input"].(map[string]any)
	path, _ := input["path"].(string)
	if path == "" {
		p.c.t.Fatalf("the machine was sent %s %v; want an image to view", call.kind, call.payload)
	}
	p.calls[path] = call
}

func (p *watchedPair) shows(path string) {
	p.c.t.Helper()
	call, sent := p.calls[path]
	if !sent {
		p.c.t.Fatalf("the machine was not asked for %s", path)
	}
	p.laptop.views(call, picture(p.c.t, 40), nil)
}

func watchesAPair(t *testing.T, longFirst bool, held func(p *watchedPair), long, short string, settings ...string) *watchedPair {
	t.Helper()
	p := &watchedPair{steeredScripts: scriptsToSteer(t, "always_allow", settings...), calls: map[string]toolInstruction{}}
	p.long = strings.ReplaceAll(long, "COMPUTER", p.computer)
	p.short = strings.ReplaceAll(short, "COMPUTER", p.computer)
	first, second := p.long, p.short
	if !longFirst {
		first, second = second, first
	}
	p.expects("starts", "start both", false, calls(callOf("execute", script(first)), callOf("execute", script(second))))
	p.expects("answers", "how far are you", true, textReply("Both still run."))
	p.says("start both")
	p.next()
	p.says("how far are you")
	p.v.provider.reached("answers", "arrived", 30*time.Second)
	p.longCell, p.shortCell = p.cellOf(p.long), p.cellOf(p.short)
	if held != nil {
		held(p)
	}
	p.v.provider.release("answers")
	p.next()
	p.watched(2)
	return p
}

func look(path string) string {
	return `await tools.view_image({"path":"` + path + `","computer_id":"COMPUTER"});`
}

func afterTheReply(history []string, reply string) []string {
	at := slices.Index(history, "assistant: "+reply)
	return history[at+1:]
}

func TestTwoScriptsThatTheRuntimeWatchesAreBothReadByOneRequestOnceBothEndedThoughOneYieldedBeforeTheOtherEnded(t *testing.T) {
	t.Parallel()
	for _, longFirst := range []bool{true, false} {
		for _, message := range []bool{false, true} {
			t.Run(fmt.Sprintf("the one that yields starts first %t, a message comes between %t", longFirst, message), func(t *testing.T) {
				besideOtherTests(t)
				p := watchesAPair(t, longFirst, nil,
					look("/long/1.png")+` text("long said"); yield_control(); `+look("/long/2.png")+` text("long ends");`,
					look("/short/1.png")+` text("short ends");`)
				p.shows("/long/1.png")
				p.watched(3)
				p.next()
				p.shows("/short/1.png")
				p.endsStored(1)
				short, long := endOfCell(p.shortCell, "completed", "short ends"), endOfCell(p.longCell, "completed", "long said", "long ends")
				observations, yields := 3, 2
				if message {
					observations, yields = 4, 3
					p.expects("reads the message", "and now", false, textReply("One is left."))
					p.says("and now")
					linesAre(t, "the request that the message asked for", afterTheReply(p.asked("reads the message"), "Both still run."), append(slices.Clone(short), "user: and now"))
					p.watched(4)
				}
				p.expects("reads the end", "long ends", false, textReply("Done."))
				p.shows("/long/2.png")
				history := p.asked("reads the end")
				if message {
					linesAre(t, "the request after the long script's end", afterTheReply(history, "One is left."), long)
				} else {
					linesAre(t, "the one request after both ends", afterTheReply(history, "Both still run."), append(slices.Clone(short), long...))
				}
				p.c.awaitIdleStops(p.v.key, p.session, "end_turn")
				p.hostCalls(fmt.Sprintf("%d observations, %d yields, 0 ends", observations, yields))
				p.settlements("2 ends told by 2 writes, 0 scripts stopped")
				p.laptop.wasSentNoOtherTool()
			})
		}
	}
}

func stoppedCell(cell, why, path, computer, unknown string) string {
	return "user: Script with cell ID " + cell + " is no longer running.\n" + why + scriptStoppedAdvice + "\n" + scriptCallsHeading +
		fmt.Sprintf("1. view_image {\"computer_id\":%q,\"path\":%q}: failed\n", computer, path) + unknown
}

func TestScriptsThatTheRuntimeWatchesAreStoppedByAnInterruptAHandoverAndTheLossOfTheirHostAndTellNoEnd(t *testing.T) {
	t.Parallel()
	for _, how := range []string{"an interrupt", "a handover", "the loss of the host"} {
		t.Run(how, func(t *testing.T) {
			besideOtherTests(t)
			p := watchesAPair(t, true, nil, look("/long/1.png")+` text("never");`, look("/short/1.png")+` text("never");`)
			why := "The script stopped before it finished. Values saved with store() were cleared."
			unknown := "Tool execution outcome is unknown because its script ended: the call may have run; check effects before retrying."
			stopped := 2
			switch how {
			case "an interrupt":
				p.c.interrupt(p.v.key, p.session)
				why = "The script was stopped because the turn was interrupted."
				unknown = "Tool execution outcome is unknown because the Thread was interrupted: the call may have run; check effects before retrying."
				stopped = 0
			case "a handover":
				p.v.restartRuntime()
			case "the loss of the host":
				p.c.expectsErrors(p.v.runtime.name, "script.session_ended").naming(`"session.id":"` + p.session + `"`)
				p.c.kill("script-host")
			}
			p.c.awaitIdleStops(p.v.key, p.session, "end_turn")
			p.shows("/long/1.png")
			p.shows("/short/1.png")
			p.expects("later", "go on", false, textReply("Later."))
			p.says("go on")
			got := afterTheReply(p.asked("later"), "Both still run.")
			want := []string{stoppedCell(p.longCell, why, "/long/1.png", p.computer, unknown), stoppedCell(p.shortCell, why, "/short/1.png", p.computer, unknown), "user: go on"}
			slices.Sort(got)
			slices.Sort(want)
			linesAre(t, "the next turn", got, want)
			p.settlements(fmt.Sprintf("0 ends told by 0 writes, %d scripts stopped", stopped))
		})
	}
}

func TestAScriptWhoseCallWaitsForTheClientIsKeptOverItsTimersWhileTheEndOfAnotherIsStoredAndBothAreReadAfterTheAnswer(t *testing.T) {
	t.Parallel()
	for _, lost := range []bool{false, true} {
		t.Run(fmt.Sprintf("the Runtime is lost while the client is asked %t", lost), func(t *testing.T) {
			besideOtherTests(t)
			v := newRelayedConversation(t, "TETRAL_RUNTIME_CODE_MODE_YIELD_TIME_MS=1000", "TETRAL_RUNTIME_CODE_MODE_MAX_YIELD_TIME_MS=3000")
			p := &watchedPair{steeredScripts: &steeredScripts{v: v, c: v.c, toHost: v.reachTheScriptHostThroughARelay()}, calls: map[string]toolInstruction{}}
			v.killRuntime()
			v.startRuntime()
			c := p.c
			p.laptop = c.connectMachine(v.key, "laptop")
			session, computers := c.createSessionOn(v.key, c.createAgentWithToolset(v.key, "asks for commands", toolset("always_allow", map[string]map[string]any{
				"exec_command": {"permission_policy": map[string]any{"type": "always_ask"}}})), onTheLaptop(p.laptop))
			p.session, p.computer = session, computers[0]
			p.long = strings.ReplaceAll(look("/long/1.png")+` text("long asks"); `, "COMPUTER", p.computer) + p.runs("make") + ` text("long ends");`
			p.short = strings.ReplaceAll(look("/short/1.png")+` text("short ends");`, "COMPUTER", p.computer)
			p.expects("starts", "start both", false, calls(callOf("execute", script(p.long)), callOf("execute", script(p.short))))
			p.expects("answers", "how far are you", true, textReply("Both still run."))
			p.says("start both")
			p.next()
			p.says("how far are you")
			v.provider.reached("answers", "arrived", 30*time.Second)
			p.longCell, p.shortCell = p.cellOf(p.long), p.cellOf(p.short)
			short := p.toHost.hold("Wait", beforeItsAnswer, p.waitsAt(p.shortCell))
			v.provider.release("answers")
			p.next()
			p.shows("/short/1.png")
			short.await(30 * time.Second)
			p.shows("/long/1.png")
			c.awaitIdleStops(v.key, session, "requires_action")
			ended := func() int {
				count := 0
				for _, call := range p.toHost.callsOf("Wait") {
					if call.ended && p.waitsAt(p.longCell)(call.request) {
						count++
					}
				}
				return count
			}
			before := ended()
			c.eventually("the timer of the script that waits for the client ran out", 30*time.Second, func() (bool, string) { return ended() > before, fmt.Sprint(ended()) })
			short.release()
			p.endsStored(1)
			time.Sleep(time.Second)
			c.awaitIdleStops(v.key, session, "requires_action")
			if starts := strings.Count(strings.Join(c.startsAndStops(v.key, session), "\n"), "running"); starts != 1 {
				t.Fatalf("before the client answered the Session started %d runs; want 1", starts)
			}
			shortEnd := endOfCell(p.shortCell, "completed", "short ends")
			if lost {
				rests := func(requests int, stops ...string) {
					t.Helper()
					c.awaitIdleStops(v.key, session, append([]string{"requires_action"}, stops...)...)
					if got := len(v.provider.arrivals()); got != requests {
						t.Fatalf("the Session rests after %d requests to the model; want %d", got, requests)
					}
					p.settlements("1 ends told by 1 writes, 0 scripts stopped")
				}
				v.killRuntime()
				p.expects("reads the loss", "short ends", false, textReply("One was lost."))
				v.startRuntime()
				stop := "user: Script with cell ID " + p.longCell + " is no longer running.\nThe script stopped before it finished. Values saved with store() were cleared." + scriptStoppedAdvice + "\n" + scriptCallsHeading +
					fmt.Sprintf("1. view_image {\"computer_id\":%q,\"path\":\"/long/1.png\"}: completed\n[image/png omitted]\n2. exec_command {\"cmd\":\"make\",\"computer_id\":%[1]q}: failed\n", p.computer) +
					"Tool execution was cancelled; the call took no effect."
				linesAre(t, "the request that no message asked for", afterTheReply(p.asked("reads the loss"), "Both still run."), append(slices.Clone(shortEnd), stop))
				rests(3, "end_turn")
				p.expects("later", "go on", false, textReply("Later."))
				p.says("go on")
				linesAre(t, "the next turn", afterTheReply(p.asked("later"), "One was lost."), []string{"user: go on"})
				rests(4, "end_turn", "end_turn")
				return
			}
			p.expects("reads the short", "short ends", false, textReply("One is left."))
			p.expects("reads the long", "long ends", false, textReply("Done."))
			c.allow(v.key, session, c.usesOf(v.key, session, "exec_command")[0])
			run := p.laptop.nextTool(30 * time.Second)
			linesAre(t, "the request after the client's answer", afterTheReply(p.asked("reads the short"), "Both still run."), shortEnd)
			p.laptop.ends(run, 0, "built\n", "")
			linesAre(t, "the request after the long script's end", afterTheReply(p.asked("reads the long"), "One is left."), endOfCell(p.longCell, "completed", "long asks", "long ends"))
			c.awaitIdleStops(v.key, session, "requires_action", "end_turn")
			p.settlements("2 ends told by 2 writes, 0 scripts stopped")
			p.laptop.wasSentNoOtherTool()
		})
	}
}

func notSynced(size int, name string) map[string]any {
	entry := map[string]any{"path": "", "reason": "uploading"}
	path := "/drives/work/" + name
	for {
		entry["path"] = path
		encoded, _ := json.Marshal(entry)
		missing := size - len(encoded)
		if missing <= 0 {
			return entry
		}
		if missing > 201 {
			path += "/" + strings.Repeat("p", 199)
			continue
		}
		path += strings.Repeat("q", missing)
	}
}

func (s *steeredScripts) steeredOnce(code string) toolInstruction {
	s.c.t.Helper()
	s.expects("starts", "start it", false, calls(callOf("execute", script(code))))
	s.expects("answers", "how far are you", false, textReply("It still runs."))
	s.says("start it")
	first := s.laptop.nextTool(30 * time.Second)
	s.says("how far are you")
	s.v.provider.reached("answers", "finished", 30*time.Second)
	s.watched(1)
	return first
}

func TestAWatchedScriptThatPrintsWithoutEndIsKeptWithinItsBoundsAndIsReadOnceWithOneCountOfWhatWasLeftOut(t *testing.T) {
	t.Parallel()
	for _, ends := range []string{"by itself", "in a wait of the model"} {
		t.Run(ends, func(t *testing.T) {
			besideOtherTests(t)
			s := scriptsToSteer(t, "always_allow")
			code := strings.ReplaceAll(look("/first.png")+`
const line = "€".repeat(341) + "\n";
text("begins!\n");
for (let turn = 0; turn < 8; turn++) {
  text("?");
  for (let i = 0; i < 160; i++) text(line);
  for (let i = 0; i < 8; i++) image({type: "image", attachment_ref: i % 2 ? "r".repeat(300000) : "att_never"});
  yield_control();
  `+look("/turn.png")+`
}
text("ends\n");`, "COMPUTER", s.computer)
			s.laptop.views(s.steeredOnce(code), picture(t, 40), nil)
			var call toolInstruction
			for turn := range 8 {
				call = s.laptop.nextTool(30 * time.Second)
				s.watched(turn + 2)
				if turn < 7 {
					s.laptop.views(call, picture(t, 40), nil)
				}
			}
			how := "end"
			if ends == "in a wait of the model" {
				how = "result"
				s.expects("observes", "and now", false, calls(callOf("wait", map[string]any{"cell_id": "1", "yield_time_ms": 60000})))
				s.expects("reads the end", "ends", false, textReply("Done."))
				s.says("and now")
				s.watched(10)
			} else {
				s.expects("reads the end", "ends", false, textReply("Done."))
			}
			s.laptop.views(call, picture(t, 40), nil)
			request := s.v.provider.reached("reads the end", "finished", 60*time.Second)
			whole := strings.Join(afterTheReply(request.asked(t).history, "It still runs."), "\n")
			written := 8*(1+160*1024) + len("begins!\n") + len("ends\n") + len("[32 image(s) omitted: output limit reached]")
			tokens := (written + 3) / 4
			for text, times := range map[string]int{
				fmt.Sprintf("original token count: %d)", tokens): 1, "Warning: truncated output": 1, "tokens truncated": 1, "begins": 1, "ends": 1,
				"[32 image(s) omitted: output limit reached]": 1, "[image not found]": 32, strings.Repeat("r", 90): 0, "\uFFFD": 0,
			} {
				if got := strings.Count(whole, text); got != times {
					t.Errorf("the %s of the script holds %q %d times; want %d (%d bytes in all)\n%.400s", how, text, got, times, len(whole), whole)
				}
			}
			if len(whole) > 60_000 {
				t.Errorf("the %s of the script is %d bytes; want it cut to its budget", how, len(whole))
			}
			sent := 0
			for _, method := range []string{"SettleScriptCompletion", "SettleToolResult"} {
				for _, call := range s.v.controller.callsOf(method) {
					sent = max(sent, len(call.request))
				}
			}
			if sent > 128*1024 {
				t.Errorf("the largest write of the script's output is %d bytes; want the invalid references left out", sent)
			}
			s.c.awaitIdleStops(s.v.key, s.session, "end_turn")
			s.v.answers(s.session, "and later")
		})
	}
}

func TestTheImagesOfAWatchedScriptShareOneAllowanceAndItsLastWordsAreReadHoweverItsOutputIsSpread(t *testing.T) {
	t.Parallel()
	const missing, shown = "[image not found]", "image(shown);"
	drawn := picture(t, 40)
	pictured := fmt.Sprintf("image image/png sha256:%x", sha256.Sum256(drawn))
	nowhere := func(count int) string {
		return fmt.Sprintf(`for (let i = 0; i < %d; i++) image({type: "image", attachment_ref: i %% 2 ? "r".repeat(129) : "att_never"});`, count)
	}
	crowded := append(slices.Repeat([]string{missing}, 31), pictured, "finished", "[31000 image(s) omitted: output limit reached]")
	for _, spread := range []struct {
		name, before, after string
		read                []string
	}{
		{"on both sides of a yield", nowhere(31), shown + nowhere(31_000) + `text("finished");`, crowded},
		{"after its last yield", "", nowhere(31) + shown + nowhere(31_000) + `text("finished");`, crowded},
		{"with an image named by a zero byte", `text("a"); text("b"); image({type: "image", attachment_ref: "att\u0000none"});`, shown + `text("finished");`, []string{"ab", missing, pictured, "finished"}},
	} {
		for _, ends := range []string{"by itself", "in a wait of the model"} {
			t.Run(spread.name+", read "+ends, func(t *testing.T) {
				besideOtherTests(t)
				s := scriptsToSteer(t, "always_allow")
				first := s.steeredOnce(strings.ReplaceAll(look("/1.png")+spread.before+` yield_control(); const shown = `+look("/2.png")+spread.after, "COMPUTER", s.computer))
				s.laptop.views(first, drawn, nil)
				last := s.laptop.nextTool(30 * time.Second)
				s.watched(2)
				if ends == "in a wait of the model" {
					s.expects("observes", "and now", false, calls(callOf("wait", map[string]any{"cell_id": "1", "yield_time_ms": 60000})))
					s.says("and now")
					s.watched(3)
				}
				s.expects("reads the end", "finished", false, textReply("Done."))
				s.laptop.views(last, drawn, nil)
				history := afterTheReply(s.asked("reads the end"), "It still runs.")
				want, told := endOfCell("1", "completed", spread.read...), 1
				if ends == "in a wait of the model" {
					history, want, told = history[len(history)-1:], []string{strings.ReplaceAll(resultLine("wait", append([]string{completedScript}, spread.read...)...), `"`+pictured+`"`, pictured)}, 0
				}
				linesAre(t, "the request after the end", history, want)
				s.c.awaitIdleStops(s.v.key, s.session, "end_turn")
				s.settlements(fmt.Sprintf("%d ends told by %d writes, 0 scripts stopped", told, told))
				s.v.answers(s.session, "and later")
			})
		}
	}
}

func TestTheDriveSyncOfAWatchedScriptIsCutAtTheFirstEntryThatDoesNotFitHoweverItsCallsAreSpread(t *testing.T) {
	t.Parallel()
	for _, ends := range []string{"by itself", "in a wait of the model"} {
		for _, second := range []int{2_000, 500} {
			t.Run(fmt.Sprintf("%s, with a second report of %d bytes", ends, second), func(t *testing.T) {
				besideOtherTests(t)
				s := scriptsToSteer(t, "always_allow")
				code := strings.ReplaceAll(look("/1.png")+` yield_control(); `+look("/2.png")+` yield_control(); `+look("/3.png")+` text("ends");`, "COMPUTER", s.computer)
				reported := func(entries ...any) map[string]any {
					return map[string]any{"committed": 1, "deleted": 0, "rejected": []any{}, "not_synced": entries}
				}
				var most []any
				for i := range 60 {
					most = append(most, notSynced(1_070, fmt.Sprintf("a%02d", i)))
				}
				call := s.steeredOnce(code)
				s.laptop.views(call, picture(t, 40), reported(most...))
				call = s.laptop.nextTool(30 * time.Second)
				s.watched(2)
				s.laptop.views(call, picture(t, 40), reported(notSynced(second, "b")))
				call = s.laptop.nextTool(30 * time.Second)
				s.watched(3)
				if ends == "in a wait of the model" {
					s.expects("observes", "and now", false, calls(callOf("wait", map[string]any{"cell_id": "1", "yield_time_ms": 60000})))
					s.says("and now")
					s.watched(4)
				}
				s.expects("reads the end", "ends", false, textReply("Done."))
				s.laptop.views(call, picture(t, 40), reported(notSynced(60, "c")))
				told, more := most, "\n... and 2 more"
				if second == 500 {
					told, more = append(slices.Clone(most), notSynced(500, "b"), notSynced(60, "c")), ""
				}
				block := "Drive sync of this script's tool calls: saved 3 written and 0 deleted files to the drives\nNot synced to the drives:"
				for _, entry := range told {
					path, _ := entry.(map[string]any)["path"].(string)
					block += "\n[" + s.computer + "] " + path + ": still uploading; it is saved when its upload ends, and a later drive sync report tells you if the drive rejects it"
				}
				block += more
				history := afterTheReply(s.asked("reads the end"), "It still runs.")
				want := endOfCell("1", "completed", "ends", block)
				if ends == "in a wait of the model" {
					history, want = history[len(history)-1:], []string{resultLine("wait", completedScript, "ends", block)}
				}
				linesAre(t, "the request after the end", history, want)
			})
		}
	}
}

func TestAWaitOfTheModelTakesWhatTheRuntimeKeptOfAWatchedScriptOnceAndDecidesWhetherTheScriptGoesOn(t *testing.T) {
	t.Parallel()
	for _, terminates := range []bool{false, true} {
		t.Run(fmt.Sprintf("it terminates the script %t", terminates), func(t *testing.T) {
			besideOtherTests(t)
			s := scriptsToSteer(t, "always_allow")
			code := strings.ReplaceAll(look("/1.png")+` text("kept"); yield_control(); `+look("/2.png")+` text("never");`, "COMPUTER", s.computer)
			first := s.steeredOnce(code)
			s.laptop.views(first, picture(t, 40), nil)
			s.watched(2)
			s.laptop.nextTool(30 * time.Second)
			wait, status, made, stopped := map[string]any{"cell_id": "1", "yield_time_ms": 1000}, runningCell("1"), []string(nil), 1
			if terminates {
				wait, status, stopped = map[string]any{"cell_id": "1", "terminate": true}, "Script terminated\nWall time N seconds\nOutput:\n", 0
				made = []string{scriptCallsHeading + fmt.Sprintf("1. view_image {\"computer_id\":%[1]q,\"path\":\"/1.png\"}: completed\n[image/png omitted]\n2. view_image {\"computer_id\":%[1]q,\"path\":\"/2.png\"}: failed\n", s.computer) +
					"Tool execution outcome is unknown because its script ended: the call may have run; check effects before retrying."}
			}
			s.expects("observes", "and now", false, calls(callOf("wait", wait)))
			s.expects("answers again", "kept", false, textReply("So it is."))
			s.says("and now")
			history := s.asked("answers again")
			linesAre(t, "the wait of the model", history[len(history)-1:], []string{resultLine("wait", append([]string{status, "kept"}, made...)...)})
			s.c.awaitIdleStops(s.v.key, s.session, "end_turn")
			s.expects("later", "go on", false, textReply("Later."))
			s.says("go on")
			later := afterTheReply(s.asked("later"), "So it is.")
			whole := strings.Join(later, "\n")
			if terminates {
				linesAre(t, "the next turn", later, []string{"user: go on"})
				s.hostCalls("2 observations, 2 yields, 1 ends")
			} else {
				if strings.Count(whole, "Script with cell ID 1 is no longer running.") != 1 || strings.Contains(whole, "kept") {
					t.Fatalf("the next turn reads\n%s\nwant the stop of the script at the end of its turn, once", whole)
				}
				if waits := s.toHost.countOf("Wait"); waits != 3 {
					t.Fatalf("the script host was asked for %d observations; want 2 by the Runtime and 1 by the model", waits)
				}
			}
			s.settlements(fmt.Sprintf("0 ends told by 0 writes, %d scripts stopped", stopped))
		})
	}
}

func (s *steeredScripts) inASmallWindow(background bool, name string) {
	s.c.t.Helper()
	agent := s.c.createAgentAs(s.v.key, map[string]any{"name": name, "model": modelOf(leadModel, 2*smallCeiling), "tools": []any{toolset("always_allow", nil)}})
	session, computers := s.c.createSessionOn(s.v.key, agent, onTheLaptop(s.laptop))
	s.session, s.computer = session, computers[0]
	opened := 5_000
	if background {
		opened = 14_000
	}
	s.expects("opens", "first of "+name, false, reportedReply("opened "+strings.Repeat("o", 20_000), opened))
	s.says("first of " + name)
	s.v.provider.reached("opens", "finished", 30*time.Second)
	s.c.awaitIdleStops(s.v.key, s.session, "end_turn")
}

func TestTheEndOfAWatchedScriptIsReadWholeByTheRequestThatFollowsThoughItFillsTheConversation(t *testing.T) {
	t.Parallel()
	for _, how := range []string{
		"at the threshold", "at the threshold, and its Runtime is lost", "beside a summary that is stored", "beside a summary that is stored, and its Runtime is lost",
		"and the first try to prepare the request fails", "and the provider finds the request too long",
	} {
		t.Run(how, func(t *testing.T) {
			besideOtherTests(t)
			background := strings.HasPrefix(how, "beside")
			s := scriptsToSteer(t, "always_allow", fmt.Sprintf("TETRAL_RUNTIME_COMPACTION_BACKGROUND=%t", background))
			v, c := s.v, s.c
			if background {
				s.expects("background", firstSummaryPrompt, true, textReply("## Objective\nOpen."))
			}
			s.inASmallWindow(background, "filled")
			code := s.runs("make") + ` text("w".repeat(6000)); ` + s.views("/home/dev/project/a.png")
			s.expects("starts", "start it", false, calls(callOf("execute", script(code))))
			s.expects("answers", "how far are you", false, reportedReply("It still runs.", smallCeiling-200))
			var added *driveAddedInTheRun
			if how == "and the first try to prepare the request fails" {
				window := &steeredWindow{v: v, laptop: s.laptop, session: s.session}
				added = window.startsARunThatADriveIsAddedTo(v.reachTheRuntimeThroughARelay(), "start it", func() { s.says("how far are you") })
			} else {
				s.says("start it")
			}
			run := s.laptop.nextTool(30 * time.Second)
			if added != nil {
				added.joins.release()
			} else {
				s.says("how far are you")
			}
			v.provider.reached("answers", "finished", 30*time.Second)
			s.watched(1)
			if background {
				v.provider.release("background")
				c.awaitSummaries(s.session, "background stored")
			}
			if added != nil {
				added.config.release()
			}
			picture := picture(t, 40)
			s.laptop.ends(run, 0, "built\n", "")
			view := s.laptop.nextTool(30 * time.Second)
			next := providerExpectation{ID: "reads the end", Route: "anthropic-messages", Contains: "with cell ID 1 completed", Held: true, Answer: reportedReply("Read.", 9_000)}
			if how == "and the provider finds the request too long" {
				next.Answer = tooLong()
			}
			v.provider.expect(next)
			var stored *heldCall
			if strings.HasSuffix(how, "its Runtime is lost") {
				stored = v.controller.hold("SettleScriptCompletion", beforeItsAnswer, of(s.session))
			}
			s.laptop.views(view, picture, nil)
			if stored != nil {
				stored.await(30 * time.Second)
				v.killRuntime()
				v.startRuntime()
			}
			if added != nil {
				added.unread.await(30 * time.Second)
				added.unread.lose()
			}
			request := v.provider.reached("reads the end", "arrived", 60*time.Second)
			linesAre(t, "the request after the end", afterTheReply(withoutScriptTimes(request.asked(t).history), "It still runs."),
				endOfCell("1", "completed", strings.Repeat("w", 6000), fmt.Sprintf("image image/png sha256:%x", sha256.Sum256(picture))))
			summaries := 0
			for _, asked := range v.requestsOfTheSession(s.session) {
				if asked.GetRequestKind() == providergatewayv1.ProviderRequestKind_PROVIDER_REQUEST_KIND_COMPACTION_SUMMARY {
					summaries++
				}
			}
			if want := map[bool]int{true: 1, false: 0}[background]; summaries != want {
				t.Fatalf("before the end was read the conversation was summarized %d times; want %d", summaries, want)
			}
			if how == "and the provider finds the request too long" {
				s.expects("summary", firstSummaryPrompt, false, textReply("## Objective\nOpen."))
				v.provider.expect(providerExpectation{ID: "goes on", Route: "anthropic-messages", Contains: "with cell ID 1 completed", Answer: textReply("Read.")})
				v.provider.release("reads the end")
				v.provider.reached("goes on", "finished", 60*time.Second)
				c.awaitSummaries(s.session, "sync swapped")
			} else {
				v.provider.release("reads the end")
			}
			c.awaitIdleStops(v.key, s.session, "end_turn", "end_turn")
			s.settlements("1 ends told by 1 writes, 0 scripts stopped")
			v.answers(s.session, "and later")
		})
	}
}
