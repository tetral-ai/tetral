package integration

import (
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
	agentruntimev1 "github.com/tetral-ai/tetral/services/agent-runtime/gen/tetral/agent_runtime/v1"
)

func (c *engineChain) requestIDsOf(session, run string) []string {
	c.t.Helper()
	rows, err := c.admin.Query(`SELECT model_request_id FROM session_model_requests WHERE session_id = $1 AND run_id = $2 ORDER BY start_sequence`, session, run)
	if err != nil {
		c.t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			c.t.Fatal(err)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		c.t.Fatal(err)
	}
	return ids
}

func TestAReplyWithNothingInItAndTheRequestsThatFailBeforeTheyAreAskedAreStoredUnderIDsOfTheirOwnAndTheMessageIsThenRead(t *testing.T) {
	t.Parallel()
	for _, by := range []string{"the Runtime that read the reply", "a Runtime that loads the first failure", "a Runtime whose start of the first failure goes unanswered"} {
		t.Run(by, func(t *testing.T) {
			besideOtherTests(t)
			v := newRelayedConversation(t)
			c := v.c
			toRuntime := v.reachTheRuntimeThroughARelay()
			s := &steeredWindow{v: v, session: c.createSession(v.key, v.agent), name: "empty"}
			s.expects("opened", "the opening", false, textReply("opened"))
			c.sendMessage(v.key, s.session, "the opening")
			s.reached("opened", "finished")
			c.awaitRest(v.key, s.session)

			s.expects("empty", "the first message", true, textReply(""))
			s.expects("steered", "the second message", false, textReply("the steered reply"))
			added := s.startsARunThatADriveIsAddedTo(toRuntime, "the first message", func() { c.sendMessage(v.key, s.session, "the second message") })
			unreadAgain := v.controller.hold("ReadDriveSettings", beforeTheCall, of(s.session))
			s.reached("empty", "arrived")
			added.config.release()
			added.joins.release()
			c.awaitDelivered(s.session, 3, "runtime-1")
			var cut *heldCall
			if by == "a Runtime whose start of the first failure goes unanswered" {
				cut = v.controller.hold("WriteEvent", beforeItsAnswer, agentStartsOf(s.session, 1))
			}
			s.release("empty")
			added.unread.await(30 * time.Second)
			if by == "a Runtime that loads the first failure" {
				cut = v.controller.hold("WriteRequestEnd", beforeItsAnswer, endsOf(s.session))
			}
			added.unread.lose()
			switch {
			case cut == nil:
			case by == "a Runtime that loads the first failure":
				cut.await(30 * time.Second)
				v.killRuntime()
				v.startRuntime()
			default:
				cut.await(30 * time.Second)
				cut.lose()
			}
			unreadAgain.await(60 * time.Second)
			c.awaitDelivered(s.session, 3, "runtime-1")
			unreadAgain.lose()

			steered := s.reached("steered", "finished").asked(t).history
			if occurrences(steered, "user: the first message") != 1 || occurrences(steered, "user: the second message") != 1 {
				t.Fatalf("the request after the empty reply holds %q; want each message once", steered)
			}
			c.awaitRest(v.key, s.session)
			if arrivals := v.provider.arrivals(); len(arrivals) != 3 {
				t.Fatalf("the model was asked %d times; want for the opening, for the empty reply and for the message", len(arrivals))
			}
			_, runs := c.messagesOf(s.session)
			if starts := len(v.runStarts(s.session)); starts != 2 || runs[0] == runs[1] || runs[1] != runs[2] {
				t.Fatalf("the messages were read in the runs %q of %d; want the last two in the second of two", runs, starts)
			}
			ids := c.requestIDsOf(s.session, runs[1])
			empty := strings.TrimSuffix(ids[0], "_0")
			if want := []string{empty + "_0", empty + "_0_s1", empty + "_1_s1"}; len(ids) != 4 || !slices.Equal(ids[:3], want) || strings.HasPrefix(ids[3], empty+"_") || !strings.HasPrefix(empty, "mreq_"+strings.TrimPrefix(runs[1], "evt_")+"_") {
				t.Fatalf("the requests of the run are stored as %q; want the empty reply and the two failures as %q and the last under another place of the history", ids, want)
			}
			shown := []string{"session.status_running", "session.status_idle end_turn", "session.status_running", "session.status_rescheduled", "session.status_rescheduled", "session.status_idle end_turn"}
			if got := c.startsAndStops(v.key, s.session); !slices.Equal(got, shown) {
				t.Fatalf("the Session shows %q; want %q", got, shown)
			}
		})
	}
}

func refusesTheMessage(toRuntime *relay, session, text string) {
	refused := false
	matches := acceptsTheMessage(session, text)
	toRuntime.rewrite("AcceptInput", func(request []byte) []byte {
		if refused || !matches(request) {
			return request
		}
		var input agentruntimev1.AcceptInputRequest
		if proto.Unmarshal(request, &input) != nil {
			return request
		}
		input.StoredContentBytes = 0
		changed, err := proto.Marshal(&input)
		if err != nil {
			return request
		}
		refused = true
		return changed
	})
}

func (c *engineChain) awaitRefusedInputHeld(session string) {
	c.t.Helper()
	c.eventually("the refused message is held by the Runtime as an error", 30*time.Second, func() (bool, string) {
		var state string
		if err := c.admin.QueryRow(`SELECT COALESCE((SELECT input_kind || ' ' || status || ' ' || COALESCE(rejection_reason_code, '-') FROM session_runtime_inbox
			WHERE session_id = $1 ORDER BY accept_order DESC LIMIT 1), 'none')`, session).Scan(&state); err != nil {
			c.t.Fatal(err)
		}
		return state == "rejection accepted runtime_command_rejected", state
	})
}

func TestAMessageTheRuntimeRefusesWhileARunIsOpenIsReadInThatRunAsAnError(t *testing.T) {
	t.Parallel()
	for _, reported := range []int{smallCeiling - 5, smallCeiling - 4} {
		for _, by := range []string{"the Runtime that committed it", "a Runtime that loads it"} {
			t.Run(fmt.Sprintf("%d tokens before it, %s", reported, by), func(t *testing.T) {
				besideOtherTests(t)
				v := newRelayedConversation(t, "TETRAL_RUNTIME_COMPACTION_BACKGROUND=false")
				c := v.c
				toRuntime := v.reachTheRuntimeThroughARelay()
				s := v.opensAWindowToSteer(c.connectMachine(v.key, "laptop"), "refused", 5_000)
				s.expects("second", "second of refused", true, reportedReply("the second reply", reported-reportedOutput))
				compacts := reported+tokensOf("internal error") >= smallCeiling
				if compacts {
					s.expects("summary", firstSummaryPrompt, false, textReply("## Objective\nOpen refused."))
				}
				s.expects("reads it", "internal error", false, textReply("I could not read that."))
				c.sendMessage(v.key, s.session, "second of refused")
				s.reached("second", "arrived")
				refusesTheMessage(toRuntime, s.session, "a private correction")
				c.sendMessage(v.key, s.session, "a private correction")
				c.awaitRefusedInputHeld(s.session)
				if by == "a Runtime that loads it" {
					committed := v.controller.hold("CommitInputs", beforeItsAnswer, of(s.session))
					s.release("second")
					committed.await(30 * time.Second)
					v.killRuntime()
					v.startRuntime()
				} else {
					s.release("second")
				}
				reads := s.reached("reads it", "finished").asked(t).history
				if strings.Contains(strings.Join(reads, "\n"), "a private correction") || occurrences(reads, "assistant: internal error") != 1 {
					t.Fatalf("the request after the refused message holds %q; want one error in its place and nothing of the message", reads)
				}
				s.restsAfterOneMoreTurn()
				want := []string{"agent", "agent", "agent"}
				if compacts {
					want = []string{"agent", "agent", "summary", "agent"}
				}
				if asked, _ := s.asked(); !slices.Equal(asked, want) {
					t.Fatalf("the model was asked %q; want %q", asked, want)
				}
				if at := c.processedAt(v.key, s.session, "a private correction"); at == nil {
					t.Fatal("the refused message is shown as not read; want it processed")
				}
			})
		}
	}
}

func TestAMessageReadInARunStaysWhenTheRunIsInterruptedAndOneNotReadIsCancelledWhileTheMailOfASubAgentIsReadNext(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	laptop := c.connectMachine(v.key, "laptop")
	session, computers := c.createSessionOn(v.key, c.createAgentAs(v.key, withToolsAndSubAgents("lead", "always_allow")), onTheLaptop(laptop))
	build := map[string]any{"cmd": "make", "computer_id": computers[0]}
	main := func(id, contains string, answer providerAnswer) {
		v.provider.expect(providerExpectation{ID: id, Thread: "main", Contains: contains, Answer: answer})
	}
	main("starts", "start it", calls(spawn("worker", map[string]any{"fork_turns": "none"}), callOf("exec_command", build)))
	v.provider.expect(providerExpectation{ID: "works", Thread: "worker", Held: true, Answer: textReply("Worked.")})
	c.sendMessage(v.key, session, "start it")
	first := laptop.nextTool(30 * time.Second)
	v.provider.reached("works", "arrived", 60*time.Second)
	main("builds again", "the first steer", calls(callOf("exec_command", build)))
	c.sendMessage(v.key, session, "the first steer")
	c.awaitDelivered(session, 2, "runtime-1")
	laptop.ends(first, 0, "built\n", "")
	laptop.nextTool(30 * time.Second)
	c.sendMessage(v.key, session, "the second steer")
	c.awaitDelivered(session, 3, "runtime-1")
	v.provider.release("works")
	c.awaitMailsTakenByTheMainThread(session, 1)
	main("hears the mail", "Worked.", textReply("Heard."))
	c.interrupt(v.key, session)
	if cancel := laptop.nextTool(30 * time.Second); cancel.kind != "tool.cancel" {
		t.Fatalf("the interrupt sent the machine %s; want a cancel of the open command", cancel.kind)
	}
	heard := v.provider.reached("hears the mail", "finished", 60*time.Second).asked(t).history
	main("goes on", "the third message", textReply("Went on."))
	c.awaitRest(v.key, session)
	c.sendMessage(v.key, session, "the third message")
	last := v.provider.reached("goes on", "finished", 60*time.Second).asked(t).history
	c.awaitRest(v.key, session)
	for name, history := range map[string][]string{"after the interrupt": heard, "of the next message": last} {
		if occurrences(history, "user: the first steer") != 1 || occurrences(history, "user: "+finalAnswer("worker", "Worked.")) != 1 || strings.Contains(strings.Join(history, "\n"), "the second steer") {
			t.Fatalf("the request %s holds %q; want the message that was read and the mail once, and not the cancelled message", name, history)
		}
	}
	if occurrences(last, "user: the third message") != 1 {
		t.Fatalf("the last request holds %q; want the third message once", last)
	}
	if got, want := c.startsAndStops(v.key, session), []string{"session.status_running", "session.status_idle end_turn", "session.status_running", "session.status_idle end_turn", "session.status_running", "session.status_idle end_turn"}; !slices.Equal(got, want) {
		t.Fatalf("the Session shows %q; want the interrupted run, the one that reads the mail and the one of the third message", got)
	}
	if runs := c.runsOfMessages(session); runs[0] != runs[1] || runs[2] != "cancelled in no run" || runs[3] == runs[0] || !strings.HasPrefix(runs[3], "committed in evt_") {
		t.Fatalf("the messages are stored as %q; want the first two in one run, the next cancelled in none and the last in a run of its own", runs)
	}
}

func (v *conversation) inputsOfTheOpenRunRead(session string) [][]string {
	v.c.t.Helper()
	var read [][]string
	for _, call := range v.controller.callsOf("LoadContext") {
		if !of(session)(call.request) || len(call.answers) != 1 {
			continue
		}
		loaded := decoded(v.c.t, call.answers[0], &agentcontrollerv1.LoadContextResponse{})
		read = append(read, append([]string{}, loaded.GetOpenRunCommittedInputIds()...))
	}
	return read
}

func TestARuntimeLostAroundTheCommitOfAMessageThatJoinedARunIsReplacedByOneThatReadsItOnceInThatRun(t *testing.T) {
	t.Parallel()
	for _, cut := range []string{"before the message is committed", "once the message is committed", "while the model reads it", "while the model reads the result of a command"} {
		t.Run(cut, func(t *testing.T) {
			besideOtherTests(t)
			v := newRelayedConversation(t)
			c := v.c
			toRuntime := v.reachTheRuntimeThroughARelay()
			laptop := c.connectMachine(v.key, "laptop")
			session, computers := c.createSessionOn(v.key, c.createAgentAs(v.key, withToolsAndSubAgents("lead", "always_allow")), onTheLaptop(laptop))
			run := map[string]any{"cmd": "make", "computer_id": computers[0]}
			fromTheStart := []string{"user: the first message", "assistant: the first reply"}
			first := textReply("the first reply")
			if cut == "while the model reads the result of a command" {
				first = calls(callOf("exec_command", run))
			}
			v.provider.expect(providerExpectation{ID: "first", Contains: "the first message", Held: true, Answer: first})
			c.sendMessage(v.key, session, "the first message")
			v.provider.reached("first", "arrived", 30*time.Second)
			second := func() {
				c.sendMessage(v.key, session, "the second message")
				c.awaitDelivered(session, 2, "runtime-1")
			}
			var asked [][]string
			committedInTheRun, runs := 2, 2
			switch cut {
			case "before the message is committed":
				second()
				committed := v.controller.hold("CommitInputs", beforeTheCall, of(session))
				v.provider.release("first")
				committed.await(30 * time.Second)
				v.killRuntime()
				handed := toRuntime.hold("AcceptInput", beforeTheCall, acceptsTheMessage(session, "the second message"))
				closing := v.controller.hold("FinishIdle", beforeTheCall, of(session))
				v.startRuntime()
				closing.await(60 * time.Second)
				handed.release()
				c.awaitDelivered(session, 2, "runtime-1")
				closing.release()
				asked, committedInTheRun, runs = [][]string{append(slices.Clone(fromTheStart), "user: the second message")}, 1, 3
			case "once the message is committed":
				second()
				committed := v.controller.hold("CommitInputs", beforeItsAnswer, of(session))
				v.provider.release("first")
				committed.await(30 * time.Second)
				v.killRuntime()
				v.startRuntime()
				asked = [][]string{append(slices.Clone(fromTheStart), "user: the second message")}
			case "while the model reads it":
				second()
				v.provider.holds("lost", "the second message", "a reply no one reads")
				v.provider.release("first")
				v.provider.reached("lost", "arrived", 30*time.Second)
				c.sendMessage(v.key, session, "the third message")
				c.awaitDelivered(session, 3, "runtime-1")
				v.killRuntime()
				v.startRuntime()
				asked = [][]string{append(slices.Clone(fromTheStart), "user: the second message")}
				asked = append(asked, append(slices.Clone(asked[0]), "assistant: reply 1", "user: the third message"))
			default:
				v.provider.holds("lost", "built", "a reply no one reads")
				v.provider.release("first")
				laptop.ends(laptop.nextTool(30*time.Second), 0, "built\n", "")
				v.provider.reached("lost", "arrived", 30*time.Second)
				second()
				v.killRuntime()
				limits := v.gateway.hold("DescribeModelLimits", beforeTheCall, func([]byte) bool { return true })
				v.startRuntime()
				limits.await(60 * time.Second)
				c.awaitDelivered(session, 2, "runtime-1")
				limits.release()
				asked = [][]string{{fromTheStart[0], "assistant: calls exec_command " + quoted(run), "user: result of exec_command " + quoted(built), "user: the second message"}}
				committedInTheRun = 1
			}
			for index := range asked {
				id := fmt.Sprintf("steered %d", index+1)
				v.provider.expect(providerExpectation{ID: id, Contains: asked[index][len(asked[index])-1][len("user: "):], Held: true, Answer: textReply(fmt.Sprintf("reply %d", index+1))})
			}
			for index, want := range asked {
				id := fmt.Sprintf("steered %d", index+1)
				if index+1 < len(asked) {
					v.provider.reached(id, "arrived", 60*time.Second)
					c.awaitDelivered(session, index+3, "runtime-1")
				}
				v.provider.release(id)
				if got := v.provider.reached(id, "finished", 60*time.Second).asked(t).history; !reflect.DeepEqual(timeless(got), want) {
					t.Fatalf("request %d of the replacement holds %q; want %q", index+1, got, want)
				}
			}
			c.awaitRest(v.key, session)
			v.provider.holds("next", "a message of the next run", "a reply no one reads")
			c.sendMessage(v.key, session, "a message of the next run")
			v.provider.reached("next", "arrived", 30*time.Second)
			v.killRuntime()
			v.provider.answers("asked again", "a message of the next run", "the next reply")
			v.startRuntime()
			v.provider.reached("asked again", "finished", 60*time.Second)
			c.awaitRest(v.key, session)
			ids, of := c.messagesOf(session)
			last := len(ids) - 1
			if distinct := len(slices.Compact(slices.Clone(of))); distinct != runs || slices.Contains(of, "") || of[last] == of[last-1] {
				t.Fatalf("the messages were read in the runs %q; want %d runs and the last message in one of its own", of, runs)
			}
			if starts := len(v.runStarts(session)); starts != runs {
				t.Fatalf("%d runs were started; want %d", starts, runs)
			}
			if got, want := v.inputsOfTheOpenRunRead(session), [][]string{{}, ids[:committedInTheRun], ids[last:]}; !reflect.DeepEqual(got, want) {
				t.Fatalf("each read of the thread names the committed inputs of its open run as %q; want %q", got, want)
			}
		})
	}
}
