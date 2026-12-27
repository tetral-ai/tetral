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
)

var providerDown = providerAnswer{Kind: "error", Status: 500, Message: "the provider broke"}

type repliesOfATurn struct {
	name, session, computer string
	failures                []int
	expected                []string
}

func (r *repliesOfATurn) marker(reply int) string {
	return fmt.Sprintf("step %d of %s", reply, r.name)
}

func (r *repliesOfATurn) fails(v *conversation, reply int, how ...providerAnswer) {
	for index, answer := range how {
		id := fmt.Sprintf("%s fails %d", r.marker(reply), index+1)
		v.provider.expect(providerExpectation{ID: id, Contains: r.marker(reply), Answer: answer})
		r.expected = append(r.expected, id)
	}
}

func (r *repliesOfATurn) runsTheNext(reply int) providerReplyEvent {
	return callOf("execute", script(fmt.Sprintf(`await tools.exec_command({"cmd":"effect %s","computer_id":%q}); text(%q);`, r.marker(reply), r.computer, r.marker(reply+1))))
}

func (r *repliesOfATurn) answers(v *conversation, reply int, answer providerAnswer) {
	id := r.marker(reply) + " answered"
	v.provider.expect(providerExpectation{ID: id, Contains: r.marker(reply), Answer: answer})
	r.expected = append(r.expected, id)
}

func ranCommand(instruction toolInstruction) string {
	input, _ := instruction.payload["input"].(map[string]any)
	command, _ := input["cmd"].(string)
	return command
}

func (v *conversation) arrivalsNaming(text string) []string {
	v.c.t.Helper()
	var arrived []string
	for _, arrival := range v.provider.arrivals() {
		if strings.Contains(arrival.Body, text) {
			arrived = append(arrived, arrival.Expectation)
		}
	}
	return arrived
}

func (v *conversation) backoffsOf(session string) []string {
	v.c.t.Helper()
	var backoffs []string
	for _, call := range v.controller.callsOf("WriteRequestEnd") {
		end := decoded(v.c.t, call.request, &agentcontrollerv1.WriteRequestEndRequest{})
		if again := end.GetReschedule(); end.GetScope().GetSessionId() == session && again != nil {
			backoffs = append(backoffs, fmt.Sprintf("attempt %d after %d ms", again.GetAttempt(), again.GetBackoffMs()))
		}
	}
	return backoffs
}

func (c *engineChain) requestStates(session string) (ids, states []string) {
	c.t.Helper()
	c.eachRow(`SELECT model_request_id, state FROM session_model_requests WHERE session_id = $1 ORDER BY start_sequence`, []any{session}, func(columns []string) {
		ids, states = append(ids, columns[0]), append(states, columns[1])
	})
	return ids, states
}

func retriesFromTheStart(failures ...int) []string {
	var backoffs []string
	for _, failed := range failures {
		for attempt := range min(failed, 3) {
			backoffs = append(backoffs, fmt.Sprintf("attempt %d after %d ms", attempt+1, 1000<<attempt))
		}
	}
	return backoffs
}

func statesOf(failures ...int) []string {
	var states []string
	for _, failed := range failures {
		states = append(states, slices.Repeat([]string{"failed"}, failed)...)
		if failed < 4 {
			states = append(states, "completed")
		}
	}
	return states
}

func TestEachReplyOfATurnHasRetriesOfItsOwnThatOnlyTheStoredReplyBeforeItRenewsAndOneThatFailsPastThemEndsTheTurn(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversationWithPlacesFor(t, 6)
	c := v.c
	laptop := c.connectMachine(v.key, "laptop")
	agent := c.createAgentWithTools(v.key, "works in steps", "always_allow")
	turns := []*repliesOfATurn{
		{name: "four that each fail once", failures: []int{1, 1, 1, 1}},
		{name: "three that each fail once", failures: []int{1, 1, 1, 0}},
		{name: "one failure and then three", failures: []int{1, 3}},
		{name: "two failures and then three", failures: []int{2, 3}},
		{name: "one failure and then no end of them", failures: []int{1, 4}},
	}
	effects := map[string]int{}
	for _, turn := range turns {
		session, computers := c.createSessionOn(v.key, agent, onTheLaptop(laptop))
		turn.session, turn.computer = session, computers[0]
		for reply, failed := range turn.failures {
			how := slices.Repeat([]providerAnswer{providerDown}, failed)
			if failed == 4 {
				how[0] = providerAnswer{Kind: "reply", Events: []providerReplyEvent{{Type: "text", Text: "a reply that is cut before its end and never arrives whole"}}, Cut: &providerCut{Kind: "disconnect", AfterChunks: 2}}
			}
			turn.fails(v, reply, how...)
			switch {
			case failed == 4:
			case reply == len(turn.failures)-1:
				turn.answers(v, reply, textReply("The end of "+turn.name+"."))
			default:
				turn.answers(v, reply, calls(turn.runsTheNext(reply)))
				effects["effect "+turn.marker(reply)] = 1
			}
		}
	}
	for _, turn := range turns {
		c.sendMessage(v.key, turn.session, turn.marker(0))
	}
	ran := map[string]int{}
	for range effects {
		command := laptop.nextTool(60 * time.Second)
		ran[ranCommand(command)]++
		laptop.ends(command, 0, "", "")
	}
	for _, turn := range turns {
		stop, last := "end_turn", turn.failures[len(turn.failures)-1]
		if last == 4 {
			stop = "retries_exhausted"
		}
		c.awaitIdleStops(v.key, turn.session, stop)
		if arrived := v.arrivalsNaming(turn.marker(0)); !reflect.DeepEqual(arrived, turn.expected) {
			t.Errorf("in the turn of %s the provider received\n%s\nwant\n%s", turn.name, strings.Join(arrived, "\n"), strings.Join(turn.expected, "\n"))
		}
		ids, states := c.requestStates(turn.session)
		if want := statesOf(turn.failures...); !reflect.DeepEqual(states, want) {
			t.Errorf("the requests of the turn of %s are stored as %q; want %q", turn.name, states, want)
		}
		if distinct := slices.Compact(slices.Sorted(slices.Values(ids))); len(distinct) != len(ids) {
			t.Errorf("the requests of the turn of %s are stored under %q; want an ID of its own for each", turn.name, ids)
		}
		if waited, want := v.backoffsOf(turn.session), retriesFromTheStart(turn.failures...); !reflect.DeepEqual(waited, want) {
			t.Errorf("in the turn of %s the requests were asked again as\n%q\nwant the first delay again for each reply\n%q", turn.name, waited, want)
		}
	}
	if !reflect.DeepEqual(ran, effects) {
		t.Errorf("the machine ran the commands %v; want each step's once, %v", ran, effects)
	}
	laptop.wasSentNoOtherTool()

	spent := turns[len(turns)-1]
	v.provider.answers("after the spent turn", "the next message", "the next reply")
	c.sendMessage(v.key, spent.session, "the next message")
	c.awaitIdleStops(v.key, spent.session, "retries_exhausted", "end_turn")
}

func TestASummaryBetweenTwoTriesOfAReplyRenewsNoneOfItsRetries(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	const name = "shortened"
	session := c.opensASmallWindow(v, name, 2_000)
	turn := &repliesOfATurn{name: name, session: session}
	message := "second of " + name + ", " + turn.marker(0)
	turn.fails(v, 0, providerDown, tooLong())
	v.provider.expect(providerExpectation{ID: "summary", Contains: firstSummaryPrompt, Answer: textReply("## Objective\nOpen " + name + ".")})
	for index := range 3 {
		id := fmt.Sprintf("fails after the summary %d", index+1)
		v.provider.expect(providerExpectation{ID: id, Contains: turn.marker(0), Answer: providerDown})
		turn.expected = append(turn.expected, id)
	}
	c.sendMessage(v.key, session, message)
	c.awaitIdleStops(v.key, session, "end_turn", "retries_exhausted")
	want := append([]string{name + " opens"}, turn.expected[:2]...)
	want = append(append(want, "summary"), turn.expected[2:]...)
	if arrived := v.arrivalsNaming(name); !reflect.DeepEqual(arrived, want) {
		t.Fatalf("the provider received\n%s\nwant the three tries that were left after the summary and no more\n%s", strings.Join(arrived, "\n"), strings.Join(want, "\n"))
	}
	v.provider.answers("next", "the next message", "the next reply")
	c.sendMessage(v.key, session, "the next message")
	c.awaitIdleStops(v.key, session, "end_turn", "retries_exhausted", "end_turn")
}

func TestARuntimeLostInTheLastTryOfALaterReplyBuysNoOtherAndOneLostOnceAReplyIsStoredLeavesTheNextReplyAllItsRetries(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	laptop := c.connectMachine(v.key, "laptop")
	agent := c.createAgentWithTools(v.key, "works in steps", "always_allow")
	unfinished, stored := &repliesOfATurn{name: "the unfinished reply"}, &repliesOfATurn{name: "the stored reply"}
	for _, turn := range []*repliesOfATurn{unfinished, stored} {
		session, computers := c.createSessionOn(v.key, agent, onTheLaptop(laptop))
		turn.session, turn.computer = session, computers[0]
	}
	down := func(times int) []providerAnswer { return slices.Repeat([]providerAnswer{providerDown}, times) }
	unfinished.fails(v, 0, down(1)...)
	unfinished.answers(v, 0, calls(callOf("execute", script(fmt.Sprintf(`text(%q);`, unfinished.marker(1))))))
	unfinished.fails(v, 1, down(3)...)
	v.provider.holds("the last try", unfinished.marker(1), "a reply nobody reads")
	unfinished.expected = append(unfinished.expected, "the last try")

	stored.fails(v, 0, down(2)...)
	stored.answers(v, 0, calls(callOf("exec_command", map[string]any{"cmd": "effect " + stored.marker(1), "computer_id": stored.computer})))
	stored.fails(v, 1, down(3)...)
	stored.answers(v, 1, textReply("The end."))
	end := v.controller.hold("WriteRequestEnd", beforeItsAnswer, func(request []byte) bool {
		var end agentcontrollerv1.WriteRequestEndRequest
		return proto.Unmarshal(request, &end) == nil && end.GetScope().GetSessionId() == stored.session && !end.GetIsError()
	})

	c.sendMessage(v.key, unfinished.session, unfinished.marker(0))
	c.sendMessage(v.key, stored.session, stored.marker(0))
	end.await(60 * time.Second)
	v.provider.reached("the last try", "arrived", 60*time.Second)
	v.killRuntime()
	v.startRuntime()

	c.awaitIdleStops(v.key, unfinished.session, "retries_exhausted")
	command := laptop.nextTool(30 * time.Second)
	laptop.ends(command, 0, "done", "")
	v.provider.reached(stored.expected[len(stored.expected)-1], "finished", 60*time.Second)
	c.awaitIdleStops(v.key, stored.session, "end_turn")
	for _, turn := range []*repliesOfATurn{unfinished, stored} {
		if arrived := v.arrivalsNaming(turn.marker(0)); !reflect.DeepEqual(arrived, turn.expected) {
			t.Errorf("for %s the provider received\n%s\nwant\n%s", turn.name, strings.Join(arrived, "\n"), strings.Join(turn.expected, "\n"))
		}
	}
	if got, want := ranCommand(command), "effect "+stored.marker(1); got != want {
		t.Errorf("the machine ran %q; want the command of the stored reply, %q", got, want)
	}
	laptop.wasSentNoOtherTool()
	_, states := c.requestStates(stored.session)
	if want := statesOf(2, 3); !reflect.DeepEqual(states, want) {
		t.Errorf("the requests of the Session whose reply was stored are %q; want %q, with none sent again for the stored one", states, want)
	}
}

func TestAReplyOfASubAgentRenewsNoneOfTheRetriesOfItsParent(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	session := c.createSession(v.key, c.createAgentAs(v.key, map[string]any{"name": "lead", "model": leadModel, "multiagent": subAgents("enabled")}))
	v.provider.expect(providerExpectation{ID: "splits", Thread: "main", Contains: "split the work", Answer: calls(spawn("worker", nil))})
	v.provider.expect(providerExpectation{ID: "works", Thread: "worker", Held: true, Answer: calls(callOf("execute", script(`text("half done");`)))})
	v.provider.expect(providerExpectation{ID: "works on", Thread: "worker", Contains: "half done", Held: true, Answer: textReply("Done by worker.")})
	for index := range 4 {
		v.provider.expect(providerExpectation{ID: fmt.Sprintf("down %d", index+1), Thread: "main", Contains: "do the part of worker", Held: index == 2, Answer: providerDown})
	}
	c.sendMessage(v.key, session, "split the work")
	v.provider.reached("works", "arrived", 60*time.Second)
	v.provider.reached("down 3", "arrived", 60*time.Second)
	v.provider.release("works")
	v.provider.reached("works on", "arrived", 60*time.Second)
	v.provider.release("down 3")
	main := c.mainThread(session)
	c.eventually("the main thread rests out of retries", 60*time.Second, func() (bool, string) {
		shown := strings.Join(transcript(c.threadEvents(v.key, session, main)), "\n")
		return strings.HasSuffix(shown, "\nsession.status_idle retries_exhausted"), shown
	})
	v.provider.expect(providerExpectation{ID: "notes", Thread: "main", Contains: "Done by worker.", Answer: textReply("Noted.")})
	v.provider.release("works on")
	v.provider.reached("notes", "finished", 60*time.Second)
	c.awaitRest(v.key, session)
}
