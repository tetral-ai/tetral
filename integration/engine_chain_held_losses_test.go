package integration

import (
	"bytes"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/integration/enginetest"
	"github.com/tetral-ai/tetral/internal/protocol"
)

const (
	heldLossMarker = "held-loss-session"
	heldLossDrain  = "TETRAL_RUNTIME_DRAIN_TIMEOUT_MS=3000"
)

func (v *conversation) answers(session, text string) {
	c := v.c
	c.t.Helper()
	v.provider.expect(providerExpectation{ID: text, Contains: text, Answer: textReply("Done: " + text)})
	c.sendMessage(v.key, session, text)
	v.provider.reached(text, "finished", 60*time.Second)
	c.eventually("the Session rests with every input committed", 30*time.Second, func() (bool, string) {
		lines := transcript(c.sessionEvents(v.key, session))
		got := statuses(c.inbox(session))
		return lastStatusOf(lines) == "session.status_idle end_turn" && !slices.ContainsFunc(got, func(row string) bool { return !strings.HasSuffix(row, " committed") }), fmt.Sprint(lastStatusOf(lines), got)
	})
}

func eachHeldLoss(t *testing.T, where string, loses func(t *testing.T, book *targetedLossBook, target *targetedLoss)) {
	t.Helper()
	book := newTargetedLossBook(where)
	t.Run("losses", func(t *testing.T) {
		for _, target := range targetsIn(where) {
			t.Run(target.String(), func(t *testing.T) {
				besideOtherTests(t)
				loses(t, book, target)
			})
		}
	})
	if left := book.unstruck(); len(left) != 0 {
		t.Errorf("the losses held at %s have not come about; want each once", strings.Join(left, ", "))
	}
}

type heldLossScene struct {
	v       *conversation
	c       *engineChain
	session string
	after   func()
	tend    func()
}

func (v *conversation) sceneOf(session string) *heldLossScene {
	return &heldLossScene{v: v, c: v.c, session: session}
}

func (s *heldLossScene) decidesAfterTheFirst(reviewed bool) {
	c := s.c
	c.t.Helper()
	first := heldLossMarker + " first"
	s.v.provider.expect(providerExpectation{ID: first, Contains: first, Answer: textReply("Noted.")})
	c.sendMessage(s.v.key, s.session, first)
	asked := s.v.provider.reached(first, "finished", 60*time.Second).asked(c.t)
	c.awaitRest(s.v.key, s.session)
	var tools []string
	leads := false
	for _, tool := range asked.tools {
		if strings.HasSuffix(tool, "_agent") || tool == "send_message" || tool == "list_agents" {
			leads = true
			continue
		}
		tools = append(tools, tool)
	}
	told := map[string]any{"seed": "1", "max_tool_rounds": 0, "reviewer": map[string]any{"credential": openaiPlatformKey},
		"sessions": []any{map[string]any{"marker": heldLossMarker, "tools": tools, "sub_agents": leads, "reviewed": reviewed, "denied": reviewed}}}
	if status, body := s.v.provider.control(http.MethodPost, "/model", told, nil); status != http.StatusOK {
		c.t.Fatalf("tell the fake provider its model: %d %s", status, body)
	}
}

func (s *heldLossScene) losesAt(book *targetedLossBook, target *targetedLoss, provoke func()) {
	s.c.t.Helper()
	l := s.c.targetedLosses(s.v.controller, book, func(id string) bool { return id == s.session })
	held := l.only(target.method, target.point, target.signal)
	s.v.losesItsRuntimeAt(l, held, provoke, false)
}

func (s *heldLossScene) goesOnAfterTheLoss() {
	c := s.c
	c.t.Helper()
	s.v.startRuntime()
	if s.after != nil {
		s.after()
	}
	c.eventually("the Session rests with nothing left open", 60*time.Second, func() (bool, string) {
		if s.tend != nil {
			s.tend()
		}
		last := lastStatusOf(transcript(c.sessionEvents(s.v.key, s.session)))
		var calls string
		if err := c.admin.QueryRow(`SELECT coalesce(string_agg(tool_name || ' ' || status, ', '), '') FROM session_tool_calls WHERE session_id = $1 AND result_event_id IS NULL AND status IN ('pending', 'resolving')`, s.session).Scan(&calls); err != nil {
			return false, err.Error()
		}
		open := []int{
			c.count("SELECT count(*) FROM session_model_requests WHERE session_id = $1 AND state = 'open'", s.session),
			c.count("SELECT count(*) FROM session_tool_calls WHERE session_id = $1 AND result_event_id IS NULL AND status IN ('pending', 'resolving')", s.session),
			c.count("SELECT count(*) FROM session_runtime_inbox WHERE session_id = $1 AND status NOT IN ('committed', 'cancelled')", s.session),
			c.count("SELECT count(*) FROM session_scripts WHERE session_id = $1 AND status = 'running'", s.session),
		}
		return last == "session.status_idle end_turn" && slices.Equal(open, []int{0, 0, 0, 0}),
			fmt.Sprintf("%s, %v open requests, calls with no result, inputs not committed and scripts running; the calls with no result: %s", last, open, calls)
	})
	s.v.answers(s.session, heldLossMarker+" again after the loss")
	c.errorsAre(s.v.key, s.session)
}

func TestALossOfTheRuntimeHeldAtEachWriteOfItsLifeStopsOnItsSideOfTheWriteAndTheNextRuntimeAnswersTheSession(t *testing.T) {
	t.Parallel()
	eachHeldLoss(t, inTheLifeOfARuntime, func(t *testing.T, book *targetedLossBook, target *targetedLoss) {
		v := newRelayedConversation(t, heldLossDrain)
		c := v.c
		session := c.createSession(v.key, v.agent)
		v.answers(session, "first of the life")
		l := c.targetedLosses(v.controller, book, func(id string) bool { return id == session })
		if target.method == "ReleaseRuntimeBinding" {
			held := l.only(target.method, target.point, target.signal)
			v.losesItsRuntimeAt(l, held, func() { v.runtime.signal(syscall.SIGTERM) }, target.signal == syscall.SIGTERM)
		} else {
			c.expectsErrors(v.runtime.name, "startup_failed")
			v.runtime.signal(syscall.SIGKILL)
			v.runtime.awaitExit(30 * time.Second)
			held := l.only(target.method, target.point, target.signal)
			v.losesItsRuntimeAt(l, held, func() { v.launchRuntime() }, false)
		}
		v.startRuntime()
		v.answers(session, "again after the loss")
		c.errorsAre(v.key, session)
	})
}

func TestALossOfTheRuntimeHeldAtTheEndOfASessionStopsOnItsSideOfTheWriteAndTheSessionEndsOnceAndRefusesTheNextMessage(t *testing.T) {
	t.Parallel()
	refused := providerAnswer{Kind: "error", Status: 400, Message: "the request is not valid"}
	eachHeldLoss(t, inTheEndOfASession, func(t *testing.T, book *targetedLossBook, target *targetedLoss) {
		v := newRelayedConversation(t)
		c := v.c
		session := c.createSession(v.key, v.agent)
		v.answers(session, "first of the end")
		l := c.targetedLosses(v.controller, book, func(id string) bool { return id == session })
		held := l.only(target.method, target.point, target.signal)
		v.provider.expect(providerExpectation{ID: "ends", Contains: "end it", Answer: refused})
		v.losesItsRuntimeAt(l, held, func() { c.sendMessage(v.key, session, "end it") }, false)
		if target.point == beforeTheCall && target.signal == syscall.SIGKILL {
			v.provider.expect(providerExpectation{ID: "ends again", Contains: "end it", Answer: refused})
		}
		v.startRuntime()
		c.eventually("the Session ends", 60*time.Second, func() (bool, string) {
			lines := transcript(c.sessionEvents(v.key, session))
			return lastStatusOf(lines) == "session.status_terminated", fmt.Sprint(lines)
		})
		if lines := transcript(c.sessionEvents(v.key, session)); strings.Count(strings.Join(lines, "\n"), "session.status_terminated") != 1 {
			t.Fatalf("the Session shows %q; want one end", lines)
		}
		answer := c.callMeantToBeRefused(http.MethodPost, "/v1/sessions/"+session+"/events", apiKey(v.key), map[string]any{"events": []any{map[string]any{
			"type": "user.message", "content": []any{map[string]any{"type": "text", "text": "after the end"}},
		}}})
		if answer.status != http.StatusConflict || !strings.Contains(string(answer.body), "session is terminated") {
			t.Fatalf("a message after the end was answered %d %s; want 409 session is terminated", answer.status, answer.body)
		}
	})
}

func TestALossOfTheRuntimeHeldAtEachWriteOfAReviewStopsOnItsSideOfTheWriteAndTheSessionGoesOn(t *testing.T) {
	t.Parallel()
	eachHeldLoss(t, inTheReviewOfACommand, func(t *testing.T, book *targetedLossBook, target *targetedLoss) {
		r := commandsUnderReview(t, heldLossDrain)
		s := r.v.sceneOf(r.session)
		s.decidesAfterTheFirst(true)
		command := r.reviewed("sudo make " + heldLossMarker)
		provoke := func() { r.replies(heldLossMarker+" do it", command) }
		switch target.method {
		case "EnsureApprovalReviewerSidecar", "CloseApprovalReviewer":
			other := r.reviewed("sudo make other " + heldLossMarker)
			r.looksFirst(command, "cat Makefile")
			r.loses(3, "WriteEvent", beforeItsAnswer, declaring("cat Makefile"))
			settling := r.v.controller.holdEvery(closeoutOfReview, func(request []byte) bool { return !bytes.Contains(request, []byte("thrd_aprv_sidecar_")) })
			provoke = func() { r.replies(heldLossMarker+" do both", command, other) }
			s.after = settling.release
		case "CloseOutApprovalReviewerCall":
			r.looksFirst(command, "cat Makefile")
			r.loses(3, "WriteEvent", beforeItsAnswer, declaring("cat Makefile"))
		case "CancelToolCall":
			r.looksFirst(command, "cat Makefile")
			provoke = func() {
				r.replies(heldLossMarker+" do it", command)
				r.laptop.nextTool(30 * time.Second)
				r.v.c.interrupt(r.v.key, r.session)
			}
		}
		s.losesAt(book, target, provoke)
		s.goesOnAfterTheLoss()
	})
}

func TestALossOfTheRuntimeHeldAtTheInputToARunningCommandStopsOnItsSideOfTheWriteAndTheSessionGoesOn(t *testing.T) {
	t.Parallel()
	eachHeldLoss(t, inTheInputToACommand, func(t *testing.T, book *targetedLossBook, target *targetedLoss) {
		v := newRelayedConversation(t, heldLossDrain)
		c := v.c
		laptop := c.connectMachine(v.key, "laptop")
		session, computers := c.createSessionOn(v.key, c.createAgentWithTools(v.key, "agent of always_allow", "always_allow"), map[string]any{"instance_id": laptop.instance, "working_directory": "/home/dev/project"})
		s := v.sceneOf(session)
		s.decidesAfterTheFirst(false)
		var server *runningCommand
		s.losesAt(book, target, func() {
			v.provider.expect(providerExpectation{ID: "serves", Contains: heldLossMarker + " serve it", Answer: calls(callOf("exec_command", map[string]any{"cmd": "serve", "computer_id": computers[0]}))})
			v.provider.expect(providerExpectation{ID: "writes", Contains: "session ID 1000", Answer: calls(callOf("write_stdin", map[string]any{"session_id": 1000, "chars": "go\n"}))})
			c.sendMessage(v.key, session, heldLossMarker+" serve it")
			server = laptop.plays(enginetest.CaseTookInput, laptop.nextTool(30*time.Second))
			server.keepsRunning("up\n")
		})
		s.tend = func() {
			if len(laptop.tools) == 0 {
				return
			}
			if sent := laptop.nextTool(time.Second); sent.kind == "tool.stdin" {
				server.answers(sent, "running", "ok\n", map[string]any{"written_bytes": 3}, nil)
			}
		}
		s.goesOnAfterTheLoss()
	})
}

func TestALossOfTheRuntimeHeldAtEachWriteOfTheWorkOfAChildStopsOnItsSideOfTheWriteAndTheSessionGoesOn(t *testing.T) {
	t.Parallel()
	eachHeldLoss(t, inTheWorkOfAChild, func(t *testing.T, book *targetedLossBook, target *targetedLoss) {
		v := newRelayedConversation(t, heldLossDrain)
		c := v.c
		session := c.createSession(v.key, c.createAgentAs(v.key, map[string]any{"name": "lead", "model": leadModel, "multiagent": subAgents("enabled")}))
		s := v.sceneOf(session)
		s.decidesAfterTheFirst(false)
		main := func(id string, answer providerAnswer) {
			v.provider.expect(providerExpectation{ID: id, Thread: "main", Contains: heldLossMarker + " " + id, Answer: answer})
		}
		opens := calls(spawn("worker", map[string]any{"fork_turns": "none", "prompt": named("worker", heldLossMarker+" do the part of worker")}))
		turn := func(id string, answer providerAnswer) {
			main(id, answer)
			c.sendMessage(v.key, session, heldLossMarker+" "+id)
			v.provider.reached(id, "finished", 60*time.Second)
			c.eventually("the Session rests with its worker", 60*time.Second, func() (bool, string) {
				last := lastStatusOf(transcript(c.sessionEvents(v.key, session)))
				got := statuses(c.inbox(session))
				return last == "session.status_idle end_turn" && !slices.ContainsFunc(got, func(row string) bool { return !strings.HasSuffix(row, " committed") }), fmt.Sprint(last, got)
			})
		}
		turn("opens", opens)
		turn("closes", calls(about("close_agent", "worker")))
		if target.method == "SettleSubAgentCall" {
			for range 8 {
				v.controller.hold("MarkChildThreadActive", beforeItsAnswer, of(session)).lose()
			}
		}
		provoke := func() {
			main("reopens", calls(about("resume_agent", "worker")))
			c.sendMessage(v.key, session, heldLossMarker+" reopens")
		}
		s.losesAt(book, target, provoke)
		s.goesOnAfterTheLoss()
	})
}

func TestALossOfTheRuntimeHeldAtANoticeToTheModelStopsOnItsSideOfTheWriteAndTheSessionGoesOn(t *testing.T) {
	t.Parallel()
	eachHeldLoss(t, inANoticeToTheModel, func(t *testing.T, book *targetedLossBook, target *targetedLoss) {
		v := newRelayedConversation(t, heldLossDrain)
		c := v.c
		laptop, session, _ := v.sessionOnAConnectedComputer()
		s := v.sceneOf(session)
		s.decidesAfterTheFirst(false)
		laptop.reportDriveSync(session, "sync_1", protocol.DriveSyncOutcome{Committed: 2, Deleted: 1, Rejected: []protocol.DriveRejection{}, NotSynced: []protocol.DriveNotSynced{}})
		c.awaitReportHeldByTheRuntime(session, 1)
		s.losesAt(book, target, func() { c.sendMessage(v.key, session, heldLossMarker+" after the report") })
		s.goesOnAfterTheLoss()
	})
}

func TestALossOfTheRuntimeHeldAtEachWriteOfASummaryStopsOnItsSideOfTheWriteAndTheSessionGoesOn(t *testing.T) {
	t.Parallel()
	eachHeldLoss(t, inTheSummaryOfAThread, func(t *testing.T, book *targetedLossBook, target *targetedLoss) {
		v := newRelayedConversation(t, heldLossDrain)
		c := v.c
		session := c.createSession(v.key, c.createAgentWithAWindow(v.key, "summarized", anthropicModel, 64_000))
		s := v.sceneOf(session)
		s.decidesAfterTheFirst(false)
		v.provider.expect(providerExpectation{ID: "near the trigger", Route: "anthropic-messages", Contains: heldLossMarker + " near the trigger", Answer: reportedReply("noted first", 42_000)})
		c.sendMessage(v.key, session, heldLossMarker+" near the trigger")
		v.provider.reached("near the trigger", "finished", 30*time.Second)
		c.awaitIdleStops(v.key, session, "end_turn", "end_turn")
		summarizes := func(second providerAnswer) {
			v.provider.expect(providerExpectation{ID: "summary", Route: "anthropic-messages", Contains: firstSummaryPrompt, Answer: textReply("## Objective\nThe work of " + heldLossMarker + ".")})
			v.provider.expect(providerExpectation{ID: "second", Route: "anthropic-messages", Contains: heldLossMarker + " second", Answer: second})
			c.sendMessage(v.key, session, heldLossMarker+" second")
		}
		provoke := func() { summarizes(reportedReply("noted second", 42_000)) }
		if target.method == "RecordModelRequestSpans" {
			provoke = func() {
				v.provider.expect(providerExpectation{ID: "summary", Route: "anthropic-messages", Contains: firstSummaryPrompt, Answer: providerAnswer{Kind: "error", Status: 500, Message: "the provider broke"}})
				v.provider.expect(providerExpectation{ID: "second", Route: "anthropic-messages", Contains: heldLossMarker + " second", Answer: reportedReply("noted second", 42_000)})
				c.sendMessage(v.key, session, heldLossMarker+" second")
			}
		}
		if target.method == "CommitCompaction" || target.method == "VoidSummary" {
			second := reportedReply("noted second", 42_000)
			if target.method == "VoidSummary" {
				second = reportedReply("long "+strings.Repeat("r", 60_000), 25_000)
			}
			summarizes(second)
			v.provider.reached("second", "finished", 30*time.Second)
			v.provider.reached("summary", "finished", 30*time.Second)
			c.awaitSummaries(session, "background stored")
			c.awaitIdleStops(v.key, session, "end_turn", "end_turn", "end_turn")
			provoke = func() { c.sendMessage(v.key, session, heldLossMarker+" third") }
		}
		s.losesAt(book, target, provoke)
		s.goesOnAfterTheLoss()
	})
}

func TestALossOfTheRuntimeHeldAtEachWriteOfTheScriptsOfAThreadStopsOnItsSideOfTheWriteAndTheSessionGoesOn(t *testing.T) {
	t.Parallel()
	eachHeldLoss(t, inTheScriptsOfAThread, func(t *testing.T, book *targetedLossBook, target *targetedLoss) {
		if target.method == "SettleScriptCompletion" {
			v := newRelayedConversation(t, heldLossDrain)
			laptop, session, computer := v.sessionOnAConnectedComputer()
			s := v.sceneOf(session)
			s.decidesAfterTheFirst(false)
			code := fmt.Sprintf(`await tools.exec_command({cmd: "make", computer_id: %q}); text("built");`, computer)
			v.provider.expect(providerExpectation{ID: "runs", Contains: heldLossMarker + " build it", Answer: calls(callOf("execute", map[string]any{"code": code}))})
			v.provider.expect(providerExpectation{ID: "answers", Contains: heldLossMarker + " how far", Answer: textReply("It still runs.")})
			v.c.sendMessage(v.key, session, heldLossMarker+" build it")
			run := laptop.nextTool(30 * time.Second)
			v.c.sendMessage(v.key, session, heldLossMarker+" how far")
			v.provider.reached("answers", "finished", 30*time.Second)
			s.losesAt(book, target, func() { laptop.ends(run, 0, "built\n", "") })
			s.goesOnAfterTheLoss()
			return
		}
		link := newHostLink(t)
		v := newRelayedConversation(t, heldLossDrain, "TETRAL_RUNTIME_SCRIPT_HOST_ADDR="+link.listener.Addr().String())
		c := v.c
		link.to(c.address(15))
		session := c.createSession(v.key, c.createAgentAs(v.key, map[string]any{"name": "with a custom tool", "model": anthropicModel, "tools": []any{
			map[string]any{"type": "tetral_agent_toolset", "default_config": map[string]any{"enabled": false}},
			map[string]any{"type": "custom", "name": "lookup", "description": "Looks an order up.", "input_schema": map[string]any{"type": "object"}},
		}}))
		s := v.sceneOf(session)
		s.decidesAfterTheFirst(false)
		v.provider.expect(providerExpectation{ID: "runs", Contains: heldLossMarker + " where is it", Answer: calls(callOf("execute", map[string]any{"code": `const found = await tools.custom.lookup({order: "A-7"}); text("never");`}))})
		c.sendMessage(v.key, session, heldLossMarker+" where is it")
		c.customToolUse(v.key, session, 30*time.Second)
		if target.method == "LoadContext" {
			for range 8 {
				v.controller.hold("SettleLostScript", beforeTheCall, of(session)).lose()
			}
		}
		provoke := func() {
			c.expectsErrors(v.runtime.name, "script.session_ended").naming(`"session.id":"` + session + `"`)
			link.cut()
		}
		s.losesAt(book, target, provoke)
		s.goesOnAfterTheLoss()
	})
}
