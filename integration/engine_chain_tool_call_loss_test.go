package integration

import (
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/integration/enginetest"
)

func (c *engineChain) callState(session, toolUse string) string {
	c.t.Helper()
	var state string
	if err := c.admin.QueryRow(`SELECT 'call ' || call.status || ' ' || coalesce(call.decision, 'undecided')
		|| ', machine ' || coalesce((SELECT m.execution_state || coalesce(' ' || (m.result_json::jsonb ->> 'settlement'), '') FROM session_runtime_tool_results m
			WHERE m.session_id = call.session_id AND m.tool_use_event_id = call.tool_use_event_id), 'none')
		|| ', instruction ' || coalesce((SELECT string_agg(d.type || ' ' || d.state, ' + ' ORDER BY d.created_at) FROM session_tool_dispatches d
			WHERE d.session_id = call.session_id AND d.tool_use_event_id = call.tool_use_event_id), 'none')
		|| ', command ' || coalesce((SELECT t.status || ' ' || coalesce(t.model_session_id::text, 'unnumbered') FROM session_background_tasks t
			WHERE t.session_id = call.session_id AND t.source_tool_use_event_id = call.tool_use_event_id), 'none')
		FROM session_tool_calls call WHERE call.session_id = $1 AND call.tool_use_event_id = $2`, session, toolUse).Scan(&state); err != nil {
		c.t.Fatalf("the state of the call %s: %v", toolUse, err)
	}
	return state
}

type callLoss struct {
	t       *testing.T
	v       *conversation
	c       *engineChain
	laptop  *connectedMachine
	session string
	on      string
	closes  bool
	use     string
	sent    toolInstruction
	command *runningCommand
	held    *heldCall
	history []string
	results []string
}

func (s *callLoss) calls(tool string, input map[string]any) {
	s.t.Helper()
	s.v.provider.expect(providerExpectation{ID: "calls", Contains: "do it", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{callOf(tool, input)}}})
	s.history = []string{"user: do it", "assistant: calls " + tool + " " + quoted(input)}
	s.c.sendMessage(s.v.key, s.session, "do it")
}

func (s *callLoss) makes() {
	s.t.Helper()
	s.calls("exec_command", map[string]any{"cmd": "make", "computer_id": s.on})
}

func (s *callLoss) declared() {
	s.t.Helper()
	want := 1 + len(s.results)
	s.c.eventually("the call is declared", 30*time.Second, func() (bool, string) {
		uses := s.c.toolUses(s.v.key, s.session)
		if len(uses) == want {
			s.use = uses[want-1]
		}
		return len(uses) == want, fmt.Sprint(uses)
	})
}

func (s *callLoss) holds(method string) {
	s.t.Helper()
	s.held = s.v.controller.holdEvery(method, of(s.session))
}

func (s *callLoss) reaches(state string) {
	s.t.Helper()
	s.declared()
	s.c.eventually("the call stands as "+state, 30*time.Second, func() (bool, string) {
		got := s.c.callState(s.session, s.use)
		return got == state, got
	})
	s.c.eventually("the reply that made the call has ended", 30*time.Second, func() (bool, string) {
		open := s.c.count("SELECT count(*) FROM session_model_requests WHERE session_id = $1 AND state = 'open'", s.session)
		return open == 0, fmt.Sprint(open, " model requests open")
	})
}

const servesUp = "Wall time: N seconds\nProcess running with session ID 1000\nStdout:\nup\n"

func (s *callLoss) writesToAServer() toolInstruction {
	s.t.Helper()
	serve := map[string]any{"cmd": "serve", "computer_id": s.on}
	write := map[string]any{"session_id": 1000, "chars": "go\n"}
	s.v.provider.expect(providerExpectation{ID: "serves", Contains: "do it", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{callOf("exec_command", serve)}}})
	s.v.provider.expect(providerExpectation{ID: "writes", Contains: "session ID 1000", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{callOf("write_stdin", write)}}})
	s.c.sendMessage(s.v.key, s.session, "do it")
	s.command = s.laptop.plays(enginetest.CaseTookInput, s.laptop.nextTool(30*time.Second))
	s.command.keepsRunning("up\n")
	control := s.laptop.nextTool(30 * time.Second)
	s.results = []string{"ok " + servesUp}
	s.history = []string{"user: do it", "assistant: calls exec_command " + quoted(serve), "user: result of exec_command " + quoted(servesUp), "assistant: calls write_stdin " + quoted(write)}
	return control
}

func (s *callLoss) theServerTakesTheInput() {
	s.t.Helper()
	s.command.answers(s.sent, "running", "ok\n", map[string]any{"written_bytes": 3}, nil)
}

func (s *callLoss) theServerEndsAndItsThreadIsTold() {
	s.t.Helper()
	s.v.provider.expect(providerExpectation{ID: "ended", Contains: "has ended", Answer: textReply("Noted.")})
	s.command.ends(2, 0, "bye\n")
	s.v.provider.reached("ended", "finished", 30*time.Second)
}

func (i toolInstruction) rejection(connection string) []byte {
	return i.rejectionOf(connection, "binding_unavailable", "the binding is not prepared")
}

func (i toolInstruction) rejectionOf(connection, code, message string) []byte {
	data, err := json.Marshal(map[string]any{
		"protocol_version": 1, "connection_id": connection, "message_id": "report_" + i.message + "_rejected",
		"request_message_id": i.message, "session_id": i.payload["session_id"], "binding_id": i.payload["binding_id"],
		"tool_use_event_id": i.payload["tool_use_event_id"], "task_id": i.payload["task_id"],
		"kind": "execution", "phase": "rejected", "error": map[string]any{"code": code, "message": message},
	})
	if err != nil {
		panic(err)
	}
	return data
}

type callStanding struct {
	name     string
	policy   string
	arrange  func(s *callLoss)
	stored   string
	resume   func(s *callLoss)
	tool     string
	failed   bool
	result   string
	told     []string
	finish   func(s *callLoss)
	ends     string
	closed   string
	rests    string
	answered []string
	later    []string
	after    func(s *callLoss)
}

const (
	noEffect            = "Tool execution was cancelled; the call took no effect."
	interruptedUnknown  = "Tool execution outcome is unknown because the Thread was interrupted: the call may have run; check effects before retrying."
	cancelledBeforeSent = "The tool call was not executed: Tool execution was cancelled before it started."
)

func theMachineEndsTheCommand(s *callLoss) {
	s.t.Helper()
	s.sent = s.laptop.nextTool(30 * time.Second)
	s.laptop.ends(s.sent, 0, "built\n", "")
}

var callStandings = []callStanding{
	{
		name: "a call that waits for the developer's answer", policy: "always_ask",
		ends:    "call resolved allow, machine consumed, instruction tool.execute reported, command none",
		arrange: func(s *callLoss) { s.makes() },
		stored:  "call pending undecided, machine none, instruction none, command none",
		resume: func(s *callLoss) {
			s.c.eventually("after the loss the Session waits for the call alone", 30*time.Second, func() (bool, string) {
				got := s.c.callsThatWait(s.v.key, s.session)
				return reflect.DeepEqual(got, []string{s.use}), fmt.Sprint(got)
			})
			if results, sent := len(s.c.results(s.v.key, s.session)), len(s.laptop.tools); results != 0 || sent != 0 {
				s.t.Fatalf("after the loss the Session that waits for the call has %d results and %d instructions; want neither", results, sent)
			}
			s.c.allow(s.v.key, s.session, s.use)
			theMachineEndsTheCommand(s)
		},
		tool: "exec_command", result: built, told: []string{"user: Approval allowed"},
		closed: noEffect, rests: "call cancelled undecided, machine none, instruction none, command none",
	},
	{
		name: "a call the developer denied, whose result is not written", policy: "always_ask",
		ends: "call resolved deny, machine none, instruction none, command none",
		arrange: func(s *callLoss) {
			s.makes()
			s.reaches("call pending undecided, machine none, instruction none, command none")
			s.holds("SettleToolResult")
			words := "Not now."
			if answer := s.c.answerCall(s.v.key, s.session, s.use, "deny", &words); answer.status != 200 {
				s.t.Fatalf("the denial = %d %s", answer.status, answer.body)
			}
			s.held.await(30 * time.Second)
		},
		stored: "call resolving deny, machine none, instruction none, command none",
		tool:   "exec_command", failed: true, result: "Not now.", told: []string{"user: Approval denied: Not now."},
		closed: "Not now.", rests: "call resolved deny, machine none, instruction none, command none", answered: []string{"user: Approval denied: Not now."},
	},
	{
		name: "a call that may run and is not admitted", policy: "always_allow",
		ends: "call resolved allow, machine consumed, instruction tool.execute reported, command none",
		arrange: func(s *callLoss) {
			s.holds("AdmitToolCall")
			s.makes()
			s.held.await(30 * time.Second)
		},
		stored: "call resolving allow, machine none, instruction none, command none",
		resume: theMachineEndsTheCommand,
		tool:   "exec_command", result: built,
		closed: noEffect, rests: "call cancelled allow, machine none, instruction none, command none",
	},
	{
		name: "a call admitted while its computer is not prepared", policy: "always_allow",
		ends:    "call resolved allow, machine consumed, instruction tool.execute reported, command none",
		arrange: func(s *callLoss) { s.makes() },
		stored:  "call resolving allow, machine pending, instruction tool.execute waiting_preparation, command none",
		resume: func(s *callLoss) {
			s.laptop.prepares()
			theMachineEndsTheCommand(s)
		},
		tool: "exec_command", result: built,
		closed: cancelledBeforeSent, rests: "call cancelled allow, machine consumed, instruction tool.execute ended, command none",
		after: func(s *callLoss) { s.laptop.prepares() },
	},
	{
		name: "a call whose instruction is with the computer", policy: "always_allow",
		ends: "call resolved allow, machine consumed, instruction tool.execute reported, command none",
		arrange: func(s *callLoss) {
			s.makes()
			s.sent = s.laptop.nextTool(30 * time.Second)
		},
		stored: "call resolving allow, machine pending, instruction tool.execute ready, command none",
		resume: func(s *callLoss) { s.laptop.ends(s.sent, 0, "built\n", "") },
		tool:   "exec_command", result: built,
		closed: interruptedUnknown, rests: "call cancelled allow, machine consumed, instruction tool.execute ready, command none",
		after: func(s *callLoss) {
			s.laptop.plays(enginetest.CaseCancelledEarly, s.sent).isCancelled(s.laptop.nextTool(30*time.Second), 1)
		},
	},
	{
		name: "input whose instruction is with the computer", policy: "always_allow",
		ends:    "call resolved allow, machine consumed, instruction tool.stdin reported, command none",
		arrange: func(s *callLoss) { s.sent = s.writesToAServer() },
		stored:  "call resolving allow, machine pending, instruction tool.stdin ready, command none",
		resume:  func(s *callLoss) { s.theServerTakesTheInput() },
		tool:    "write_stdin", result: "Wall time: N seconds\nProcess running with session ID 1000\nStdout:\nok\n",
		finish: func(s *callLoss) { s.theServerEndsAndItsThreadIsTold() },
		closed: interruptedUnknown, rests: "call cancelled allow, machine consumed, instruction tool.stdin ready, command none",
		after: func(s *callLoss) {
			s.theServerTakesTheInput()
			s.theServerEndsAndItsThreadIsTold()
		},
		later: []string{"user: Process with session ID 1000 has ended.\nWall time: N seconds\nProcess exited with code 0\nStdout:\nbye\n", "assistant: Noted."},
	},
	{
		name: "a command reported running, whose result is not written", policy: "always_allow",
		ends: "call resolved allow, machine consumed, instruction tool.execute reported, command completed 1000",
		arrange: func(s *callLoss) {
			s.holds("SettleMachineCallResult")
			s.calls("exec_command", map[string]any{"cmd": "serve", "computer_id": s.on})
			played := enginetest.CaseRanThenEnded
			if s.closes {
				played = enginetest.CaseCancelled
			}
			s.sent = s.laptop.nextTool(30 * time.Second)
			s.command = s.laptop.plays(played, s.sent)
			s.command.keepsRunning("up\n")
			s.held.await(30 * time.Second)
		},
		stored: "call resolving allow, machine terminal_unconsumed report, instruction tool.execute ready, command running unnumbered",
		tool:   "exec_command", result: servesUp,
		finish: func(s *callLoss) { s.theServerEndsAndItsThreadIsTold() },
		closed: interruptedUnknown, rests: "call cancelled allow, machine consumed, instruction tool.execute ready, command cancelled unnumbered",
		after: func(s *callLoss) { s.command.isCancelled(s.laptop.nextTool(30*time.Second), 2) },
	},
	{
		name: "a command reported running that has ended, whose result is not written", policy: "always_allow",
		ends: "call resolved allow, machine consumed, instruction tool.execute reported, command completed unnumbered",
		arrange: func(s *callLoss) {
			s.holds("SettleMachineCallResult")
			s.calls("exec_command", map[string]any{"cmd": "serve", "computer_id": s.on})
			s.sent = s.laptop.nextTool(30 * time.Second)
			s.command = s.laptop.plays(enginetest.CaseRanThenEnded, s.sent)
			s.command.keepsRunning("up\n")
			s.held.await(30 * time.Second)
			s.command.ends(2, 0, "up\nbuilt\n")
		},
		stored: "call resolving allow, machine terminal_unconsumed report, instruction tool.execute reported, command completed unnumbered",
		tool:   "exec_command", result: "Wall time: N seconds\nProcess exited with code 0\nStdout:\nup\nbuilt\n",
		closed: "Wall time: N seconds\nProcess exited with code 0\nStdout:\nup\nbuilt\n",
		rests:  "call resolved allow, machine consumed, instruction tool.execute reported, command completed unnumbered",
	},
	{
		name: "a command reported ended, whose result is not written", policy: "always_allow",
		ends: "call resolved allow, machine consumed, instruction tool.execute reported, command none",
		arrange: func(s *callLoss) {
			s.holds("SettleMachineCallResult")
			s.makes()
			theMachineEndsTheCommand(s)
			s.held.await(30 * time.Second)
		},
		stored: "call resolving allow, machine terminal_unconsumed report, instruction tool.execute reported, command none",
		tool:   "exec_command", result: built,
		closed: built, rests: "call resolved allow, machine consumed, instruction tool.execute reported, command none",
	},
	{
		name: "input the computer answered, whose result is not written", policy: "always_allow",
		ends: "call resolved allow, machine consumed, instruction tool.stdin reported, command none",
		arrange: func(s *callLoss) {
			s.sent = s.writesToAServer()
			s.holds("SettleMachineCallResult")
			s.theServerTakesTheInput()
			s.held.await(30 * time.Second)
		},
		stored: "call resolving allow, machine terminal_unconsumed reply, instruction tool.stdin reported, command none",
		tool:   "write_stdin", result: "Wall time: N seconds\nProcess running with session ID 1000\nStdout:\nok\n",
		finish: func(s *callLoss) { s.theServerEndsAndItsThreadIsTold() },
		closed: "Wall time: N seconds\nProcess running with session ID 1000\nStdout:\nok\n",
		rests:  "call resolved allow, machine consumed, instruction tool.stdin reported, command none",
		after:  func(s *callLoss) { s.theServerEndsAndItsThreadIsTold() },
		later:  []string{"user: Process with session ID 1000 has ended.\nWall time: N seconds\nProcess exited with code 0\nStdout:\nbye\n", "assistant: Noted."},
	},
	{
		name: "a command the computer refused, whose result is not written", policy: "always_allow",
		ends: "call resolved allow, machine consumed, instruction tool.execute reported, command none",
		arrange: func(s *callLoss) {
			s.holds("SettleMachineCallResult")
			s.makes()
			s.sent = s.laptop.nextTool(30 * time.Second)
			answers, err := s.laptop.machine.React(enginetest.CaseRejected, s.sent.event, s.sent.rejection(s.laptop.machine.ConnectionID))
			if err != nil {
				s.t.Fatalf("the machine's refusal: %v", err)
			}
			if _, err := answers[0].Acknowledgement(); err != nil {
				s.t.Fatalf("the machine's refusal = %d %s: %v", answers[0].Status, answers[0].Body, err)
			}
			s.held.await(30 * time.Second)
		},
		stored: "call resolving allow, machine terminal_unconsumed rejected, instruction tool.execute reported, command none",
		tool:   "exec_command", failed: true, result: "The tool call was not executed: the binding is not prepared",
		closed: "The tool call was not executed: the binding is not prepared", rests: "call resolved allow, machine consumed, instruction tool.execute reported, command none",
	},
	{
		name: "a call settled as not executed, whose result is not written", policy: "always_allow",
		ends: "call resolved allow, machine consumed, instruction none, command none",
		arrange: func(s *callLoss) {
			s.laptop.disconnects()
			s.holds("SettleMachineCallResult")
			s.makes()
			s.held.await(30 * time.Second)
		},
		stored: "call resolving allow, machine terminal_unconsumed not_executed, instruction none, command none",
		tool:   "exec_command", failed: true, result: "The tool call was not executed: computer offline",
		closed: "The tool call was not executed: computer offline", rests: "call resolved allow, machine consumed, instruction none, command none",
	},
	{
		name: "a call whose computer's connection ended after its instruction, whose result is not written", policy: "always_allow",
		ends: "call resolved allow, machine consumed, instruction tool.execute ended, command none",
		arrange: func(s *callLoss) {
			s.makes()
			s.sent = s.laptop.nextTool(30 * time.Second)
			s.holds("SettleMachineCallResult")
			s.laptop.disconnects()
			s.held.await(30 * time.Second)
		},
		stored: "call resolving allow, machine terminal_unconsumed unknown_outcome, instruction tool.execute ended, command none",
		tool:   "exec_command", failed: true, result: "computer offline, result unknown: the call may have run; check effects before retrying.",
		closed: "computer offline, result unknown: the call may have run; check effects before retrying.", rests: "call resolved allow, machine consumed, instruction tool.execute ended, command none",
	},
}

func (standing callStanding) line(text string, failed bool) string {
	if failed {
		return "user: result of " + standing.tool + " failed " + quoted(text)
	}
	return "user: result of " + standing.tool + " " + quoted(text)
}

func event(text string, failed bool) string {
	if failed {
		return "error " + text
	}
	return "ok " + text
}

func TestACallInEachOfItsStatesOutlivesItsRuntimeAndGetsItsOneResult(t *testing.T) {
	t.Parallel()
	steps := []string{"AdmitToolCall", "AdmitToolControl", "AwaitToolCall", "SettleMachineCallResult", "SettleToolResult"}
	for _, standing := range callStandings {
		for _, loss := range []string{"its Runtime is killed", "its Runtime is told to stop", "its Runtime is killed and its thread is interrupted before a Runtime loads it"} {
			t.Run(standing.name+"/"+loss, func(t *testing.T) {
				besideOtherTests(t)
				v := newRelayedConversation(t, "TETRAL_RUNTIME_DRAIN_TIMEOUT_MS=1000")
				c := v.c
				s := &callLoss{t: t, v: v, c: c, laptop: c.connectMachine(v.key, "laptop"), closes: strings.Contains(loss, "interrupted")}
				if strings.Contains(standing.stored, "waiting_preparation") {
					s.laptop.withholdsPreparation()
				}
				agent := c.createAgentWithTools(v.key, "agent of "+standing.policy, standing.policy)
				var computers []string
				s.session, computers = c.createSessionOn(v.key, agent, map[string]any{"type": "user", "instance_id": s.laptop.instance, "working_directory": "/home/dev/project"})
				s.on = computers[0]
				standing.arrange(s)
				s.reaches(standing.stored)
				taken := len(v.controller.callsNaming(s.use))
				read := len(v.loadsOf(s.session))
				readByTheNext := func() {
					t.Helper()
					if got := len(v.loadsOf(s.session)); got <= read {
						t.Errorf("the thread was read %d times, as often as before its Runtime was lost; want the next Runtime to have read it", got)
					}
				}

				if loss == "its Runtime is told to stop" {
					v.runtime.signal(syscall.SIGTERM)
					v.runtime.awaitExit(30 * time.Second)
				} else {
					v.killRuntime()
				}
				if s.closes {
					c.interrupt(v.key, s.session)
				}
				if got := c.callState(s.session, s.use); got != standing.stored {
					t.Fatalf("with its Runtime gone the call stands as %q; want it unchanged, %q", got, standing.stored)
				}
				marker := standing.result
				if lines := strings.Split(strings.TrimSpace(marker), "\n"); len(lines) > 1 {
					marker = lines[len(lines)-1]
				}
				if !s.closes {
					v.provider.expect(providerExpectation{ID: "after", Contains: marker, Answer: textReply("Done.")})
				}
				if s.held != nil {
					s.held.release()
				}
				v.startRuntime()

				if s.closes {
					closed := append(slices.Clone(s.results), event(standing.closed, standing.closed != standing.result || standing.failed))
					var results []string
					c.eventually("the interrupt gave the call its result", 30*time.Second, func() (bool, string) {
						results = c.results(v.key, s.session)
						return len(results) >= len(closed), fmt.Sprint(results)
					})
					if !reflect.DeepEqual(results, closed) {
						t.Errorf("after the interrupt the results are %q; want %q", results, closed)
					}
					if got := c.callState(s.session, s.use); got != standing.rests {
						t.Errorf("after the interrupt the call stands as %q; want %q", got, standing.rests)
					}
					if standing.after != nil {
						standing.after(s)
					}
					s.laptop.wasSentNoOtherTool()
					var stepped []string
					for _, method := range v.controller.callsNaming(s.use)[taken:] {
						if slices.Contains(steps, method) {
							stepped = append(stepped, method)
						}
					}
					if len(stepped) != 0 {
						t.Errorf("the Runtime that loaded the interrupted thread took the steps %v for the call; want none", stepped)
					}
					v.provider.expect(providerExpectation{ID: "next", Contains: "go on", Answer: textReply("Going on.")})
					c.sendMessage(v.key, s.session, "go on")
					asked := v.provider.reached("next", "finished", 30*time.Second).asked(t)
					want := append(append(slices.Clone(s.history), standing.line(standing.closed, standing.closed != standing.result || standing.failed)), standing.answered...)
					want = append(append(want, standing.later...), "user: go on")
					if got := timeless(asked.history); !reflect.DeepEqual(got, want) {
						t.Errorf("the next turn asked the model with the history %q; want %q", got, want)
					}
					if got := c.results(v.key, s.session); !reflect.DeepEqual(got, closed) {
						t.Errorf("at the end the results are %q; want %q", got, closed)
					}
					s.laptop.wasSentNoOtherTool()
					readByTheNext()
					return
				}

				if standing.resume != nil {
					standing.resume(s)
				}
				asked := v.provider.reached("after", "finished", 30*time.Second).asked(t)
				want := append(append(slices.Clone(s.history), standing.line(standing.result, standing.failed)), standing.told...)
				if got := timeless(asked.history); !reflect.DeepEqual(got, want) {
					t.Errorf("the model was asked after the call with the history %q; want %q", got, want)
				}
				if standing.finish != nil {
					standing.finish(s)
				}
				if got := c.callState(s.session, s.use); got != standing.ends {
					t.Errorf("at the end the call stands as %q; want %q", got, standing.ends)
				}
				kept := append(slices.Clone(s.results), event(standing.result, standing.failed))
				if got := c.results(v.key, s.session); !reflect.DeepEqual(got, kept) {
					t.Errorf("the results are %q; want %q", got, kept)
				}
				s.laptop.wasSentNoOtherTool()
				readByTheNext()
			})
		}
	}
}

func TestAReplyCutAfterItsCallWasDeclaredIsAskedAgainWithTheCallsOneResult(t *testing.T) {
	besideOtherTests(t)
	asked := map[string][]string{}
	twins := []string{"its Runtime keeps the thread", "its Runtime is killed before the cut and the next reads the thread"}
	for _, twin := range twins {
		t.Run(twin, func(t *testing.T) {
			v := newRelayedConversation(t)
			c := v.c
			laptop := c.connectMachine(v.key, "laptop")
			agent := c.createAgentWithTools(v.key, "agent that may run", "always_allow")
			session, computers := c.createSessionOn(v.key, agent, map[string]any{"type": "user", "instance_id": laptop.instance, "working_directory": "/home/dev/project"})
			input := map[string]any{"cmd": "make", "computer_id": computers[0]}
			v.provider.expect(providerExpectation{ID: "calls", Contains: "do it", Route: "anthropic-messages", Answer: providerAnswer{
				Kind: "reply", PauseAfterToolCalls: 1, Events: []providerReplyEvent{callOf("exec_command", input), {Type: "text", Text: "never sent"}},
			}})
			c.sendMessage(v.key, session, "do it")
			sent := laptop.nextTool(30 * time.Second)
			use := c.toolUses(v.key, session)[0]
			if got, want := c.callState(session, use), "call resolving allow, machine pending, instruction tool.execute ready, command none"; got != want {
				t.Fatalf("with its reply open the call stands as %q; want %q", got, want)
			}

			if twin != twins[0] {
				v.killRuntime()
			}
			v.provider.cut("calls")
			v.provider.expect(providerExpectation{ID: "again", Contains: "built", Answer: textReply("Done.")})
			if twin != twins[0] {
				v.startRuntime()
			}
			laptop.ends(sent, 0, "built\n", "")

			history := timeless(v.provider.reached("again", "finished", 60*time.Second).asked(t).history)
			for _, line := range history {
				asked[twin] = append(asked[twin], strings.ReplaceAll(line, computers[0], "the computer"))
			}
			want := []string{"user: do it", "assistant: calls exec_command " + quoted(input), "user: result of exec_command " + quoted(built), "user: The previous response stopped before it was complete."}
			if !reflect.DeepEqual(history, want) {
				t.Errorf("the model was asked again with the history %q; want %q", history, want)
			}
			c.awaitIdle(v.key, session, 1)
			if got := c.results(v.key, session); !reflect.DeepEqual(got, []string{"ok " + built}) {
				t.Errorf("the results are %q; want the command's one result", got)
			}
			if got, want := c.callState(session, use), "call resolved allow, machine consumed, instruction tool.execute reported, command none"; got != want {
				t.Errorf("at the end the call stands as %q; want %q", got, want)
			}
			laptop.wasSentNoOtherTool()
			state, err := v.provider.state()
			if err != nil {
				t.Fatalf("the fake provider's record: %v", err)
			}
			if len(state.Arrivals) != 2 || len(state.Violations) != 0 {
				t.Errorf("the provider was asked %d times with the violations %q; want the cut request and one more", len(state.Arrivals), state.Violations)
			}
		})
	}
	if !t.Failed() && !reflect.DeepEqual(asked[twins[0]], asked[twins[1]]) {
		t.Errorf("the Runtime that kept the thread asked again with %q and the Runtime that read it with %q; want one history", asked[twins[0]], asked[twins[1]])
	}
}
