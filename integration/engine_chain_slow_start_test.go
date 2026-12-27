package integration

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"
)

type passedDeadline struct {
	kind          string
	budget, spent time.Duration
}

func (c *engineChain) deadlinesPassed(session string) []passedDeadline {
	c.t.Helper()
	var passed []passedDeadline
	for _, record := range c.logRecords("gateway") {
		if record["event"] != "gateway_provider_timeout" || record["session.id"] != session {
			continue
		}
		kind, _ := record["timeout.kind"].(string)
		budget, _ := record["timeout.budget_ms"].(float64)
		spent, _ := record["timeout.spent_ms"].(float64)
		passed = append(passed, passedDeadline{kind, time.Duration(budget) * time.Millisecond, time.Duration(spent) * time.Millisecond})
	}
	return passed
}

func (c *engineChain) passed(session, how string, budget time.Duration, times int) {
	c.t.Helper()
	passed := c.deadlinesPassed(session)
	if len(passed) != times {
		c.t.Errorf("the Gateway recorded the passed deadlines %v; want %d", passed, times)
	}
	for _, deadline := range passed {
		if deadline.kind != how || deadline.budget != budget || deadline.spent < budget || deadline.spent > budget+5*time.Second {
			c.t.Errorf("the Gateway recorded the passed deadline %v; want %s with a budget of %s, passed within 5s of its end", deadline, how, budget)
		}
	}
}

func (v *conversation) endsOfArrivals(text string) []string {
	v.c.t.Helper()
	var ends []string
	for _, arrival := range v.provider.arrivals() {
		if !strings.Contains(arrival.Body, text) {
			continue
		}
		switch {
		case arrival.Disconnected:
			ends = append(ends, arrival.Expectation+" cancelled")
		case arrival.Finished:
			ends = append(ends, arrival.Expectation+" finished")
		default:
			ends = append(ends, arrival.Expectation+" open")
		}
	}
	return ends
}

var halfAReply = providerAnswer{Kind: "reply", Events: []providerReplyEvent{{Type: "text", Text: "half of a reply that goes on for more than a few words"}}, Cut: &providerCut{Kind: "stall", AfterChunks: 2}}

func TestAReplyThatStartsAfter32SecondsIsReadOnlyWhereTheOperatorGivesItsFirstEventLongerAndEachDeadlineIsToldByItsName(t *testing.T) {
	t.Parallel()
	for _, operator := range []struct {
		name     string
		settings []string
		allowed  time.Duration
	}{
		{"with no setting", nil, 30 * time.Second},
		{"with 45 seconds", []string{"TETRAL_PROVIDER_GATEWAY_FIRST_EVENT_TIMEOUT_MS=45000"}, 45 * time.Second},
	} {
		t.Run(operator.name, func(t *testing.T) {
			besideOtherTests(t)
			v := newRelayedConversationWithPlacesFor(t, 8, append(operator.settings, "TETRAL_PROVIDER_RESCHEDULE_BUDGET=0")...)
			c := v.c
			c.expectsErrors("gateway", "gateway_provider_timeout")
			sessions := map[string]string{}
			asks := func(name string, expectation providerExpectation) {
				sessions[name] = c.createSession(v.key, v.agent)
				expectation.ID, expectation.Contains = name, "ask "+name
				v.provider.expect(expectation)
				c.sendMessage(v.key, sessions[name], "ask "+name)
				v.provider.reached(name, "arrived", 30*time.Second)
			}
			late := []string{"for late headers", "for a late body"}
			asks(late[0], providerExpectation{Held: true, Answer: textReply("Here at last.")})
			asks(late[1], providerExpectation{HeldBody: true, Answer: textReply("Here at last.")})
			from := time.Now()
			asks("for nothing", providerExpectation{HeldBody: true, Answer: textReply("Never sent.")})
			asks("for half", providerExpectation{Answer: halfAReply})
			asks("for a refusal", providerExpectation{Answer: providerDown})
			c.awaitIdleStops(v.key, sessions["for a refusal"], "retries_exhausted")
			time.Sleep(time.Until(from.Add(32 * time.Second)))
			for _, name := range late {
				v.provider.release(name)
			}
			for _, name := range late {
				stop, end, times := "retries_exhausted", " cancelled", 1
				if operator.allowed > 32*time.Second {
					stop, end, times = "end_turn", " finished", 0
				}
				c.awaitIdleStops(v.key, sessions[name], stop)
				c.passed(sessions[name], "first_event", operator.allowed, times)
				if ends := v.endsOfArrivals("ask " + name); !slices.Equal(ends, []string{name + end}) {
					t.Errorf("the provider's requests ended as %q; want %q", ends, name+end)
				}
				if said := slices.Contains(transcript(c.sessionEvents(v.key, sessions[name])), "agent.message Here at last."); said != (times == 0) {
					t.Errorf("the reply that came late is in the Session's events: %t; want %t", said, times == 0)
				}
			}
			for name, how := range map[string]string{"for nothing": "first_event", "for half": "inter_event"} {
				c.awaitIdleStops(v.key, sessions[name], "retries_exhausted")
				budget := operator.allowed
				if how == "inter_event" {
					budget = 30 * time.Second
				}
				c.passed(sessions[name], how, budget, 1)
			}
			c.passed(sessions["for a refusal"], "", 0, 0)
			for name, session := range sessions {
				v.answers(session, "once more "+name)
			}
		})
	}
}

func TestAProviderThatDoesNotStartSpendsTheRetriesOfOneReplyAndAnInterruptEndsThem(t *testing.T) {
	besideOtherTests(t)
	const allowed, progress = 3 * time.Second, 4 * time.Second
	v := newRelayedConversationWithPlacesFor(t, 4, fmt.Sprintf("TETRAL_PROVIDER_GATEWAY_FIRST_EVENT_TIMEOUT_MS=%d", allowed.Milliseconds()),
		fmt.Sprintf("TETRAL_PROVIDER_GATEWAY_PROGRESS_TIMEOUT_MS=%d", progress.Milliseconds()))
	c := v.c
	c.expectsErrors("gateway", "gateway_provider_timeout")
	laptop := c.connectMachine(v.key, "laptop")
	agent := c.createAgentWithTools(v.key, "works in steps", "always_allow")
	silent, slow, stopped := &repliesOfATurn{name: "silence"}, &repliesOfATurn{name: "slow starts"}, &repliesOfATurn{name: "an interrupt"}
	staysSilent := func(turn *repliesOfATurn, reply, times int) {
		for index := range times {
			id := fmt.Sprintf("%s is silent %d", turn.marker(reply), index+1)
			v.provider.expect(providerExpectation{ID: id, Contains: turn.marker(reply), HeldBody: index%2 == 0, Held: index%2 == 1, Answer: textReply("Never sent.")})
			turn.expected = append(turn.expected, id+" cancelled")
		}
	}
	for _, turn := range []*repliesOfATurn{silent, slow, stopped} {
		session, computers := c.createSessionOn(v.key, agent, onTheLaptop(laptop))
		turn.session, turn.computer = session, computers[0]
	}
	staysSilent(silent, 0, 4)
	staysSilent(slow, 0, 1)
	slow.answers(v, 0, calls(slow.runsTheNext(0)))
	staysSilent(slow, 1, 3)
	slow.answers(v, 1, textReply("The end."))
	for index, id := range slow.expected {
		if !strings.HasSuffix(id, " cancelled") {
			slow.expected[index] = id + " finished"
		}
	}
	staysSilent(stopped, 0, 2)
	halted := c.createSession(v.key, v.agent)
	v.provider.expect(providerExpectation{ID: "stops halfway", Contains: "say all of it", Answer: halfAReply})
	v.provider.expect(providerExpectation{ID: "says all", Contains: "say all of it", Answer: textReply("All of it.")})
	c.sendMessage(v.key, halted, "say all of it")
	for _, turn := range []*repliesOfATurn{silent, slow, stopped} {
		c.sendMessage(v.key, turn.session, turn.marker(0))
	}
	v.provider.reached(stopped.marker(0)+" is silent 2", "arrived", 30*time.Second)
	c.interrupt(v.key, stopped.session)
	v.provider.reached(stopped.marker(0)+" is silent 2", "disconnected", 2*time.Second)
	command := laptop.nextTool(30 * time.Second)
	laptop.ends(command, 0, "", "")
	c.awaitIdleStops(v.key, silent.session, "retries_exhausted")
	c.awaitIdleStops(v.key, slow.session, "end_turn")
	c.awaitIdleStops(v.key, stopped.session, "end_turn")
	for turn, passed := range map[*repliesOfATurn]int{silent: 4, slow: 4, stopped: 1} {
		if ends := v.endsOfArrivals(turn.marker(0)); !slices.Equal(ends, turn.expected) {
			t.Errorf("the provider's requests for %s ended as\n%s\nwant\n%s", turn.name, strings.Join(ends, "\n"), strings.Join(turn.expected, "\n"))
		}
		c.passed(turn.session, "first_event", allowed, passed)
		v.answers(turn.session, "once more for "+turn.name)
	}
	c.awaitIdleStops(v.key, halted, "end_turn")
	if ends, want := v.endsOfArrivals("say all of it"), []string{"stops halfway cancelled", "says all finished"}; !slices.Equal(ends, want) {
		t.Errorf("the provider's requests for the reply that stops halfway ended as %q; want %q", ends, want)
	}
	c.passed(halted, "semantic_progress", progress, 1)
	v.answers(halted, "once more after the half")
}

func TestTheGatewayRefusesToStartOnLimitsOfAReplyItCannotKeepAndNamesThem(t *testing.T) {
	besideOtherTests(t)
	c := newEngineChain(t)
	c.init()
	const first, progress = "TETRAL_PROVIDER_GATEWAY_FIRST_EVENT_TIMEOUT_MS", "TETRAL_PROVIDER_GATEWAY_PROGRESS_TIMEOUT_MS"
	for _, settings := range [][]string{
		{first + "=0"}, {first + "=-1"}, {first + "=30s"}, {first + "=2147483648", progress + "=2147483648"}, {progress + "=0"}, {first + "=60001"}, {progress + "=29999"},
	} {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		output, err := c.command(ctx, nil, append(settings, "TETRAL_DATABASE_URL="+c.databaseURL), "exec", "gateway")
		cancel()
		if err == nil || ctx.Err() == context.DeadlineExceeded || !strings.Contains(output, first) || !strings.Contains(output, progress) {
			t.Errorf("with %v the Gateway ended with %v and said %q; want it to refuse the start and name both settings", settings, err, output)
		}
	}
}
