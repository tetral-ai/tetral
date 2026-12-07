package integration

import (
	"fmt"
	"math/rand/v2"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"

	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
	agentruntimev1 "github.com/tetral-ai/tetral/services/agent-runtime/gen/tetral/agent_runtime/v1"
)

const (
	postingOrderSeed             = 20261202
	toldThatViewImageIsRemoved   = "user: Your tools changed. Built-in tools removed: view_image; do not call them."
	toldThatExecCommandIsRemoved = "user: Your tools changed. Built-in tools removed: exec_command; do not call them."
)

func (v *conversation) reachTheRuntimeThroughARelay() *relay {
	v.c.t.Helper()
	toRuntime := newRelay(v.c.t, v.runtime.grpc)
	v.controller.rewrite("RegisterRuntimeProcess", func(request []byte) []byte {
		registration := decoded(v.c.t, request, &agentcontrollerv1.RegisterRuntimeProcessRequest{})
		registration.Address = toRuntime.address
		rewritten, err := proto.Marshal(registration)
		if err != nil {
			v.c.t.Error(err)
			return request
		}
		return rewritten
	})
	v.restartRuntime()
	return toRuntime
}

func configures(session string) func(request []byte) bool {
	return func(request []byte) bool {
		var configuration agentruntimev1.ApplyRuntimeConfigRequest
		return proto.Unmarshal(request, &configuration) == nil && configuration.GetSessionId() == session
	}
}

func TestOfTwoSessionsOnOneDeliveryPlaceTheWaitingOneGoesBeforeTheLaterWorkOfTheOneThatHeldIt(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t, "TETRAL_AGENT_CONTROLLER_DELIVERY_MAX_SESSIONS=1")
	c := v.c
	toRuntime := v.reachTheRuntimeThroughARelay()
	holder, waiter := c.createSession(v.key, v.agent), c.createSession(v.key, v.agent)
	v.provider.answers("first", "the holder's first message", "the holder's first reply")
	c.sendMessage(v.key, holder, "the holder's first message")
	holderEvents := append([]string{"session.thread_created"}, answered("the holder's first message", "the holder's first reply")...)
	c.awaitTranscript(v.key, holder, 30*time.Second, holderEvents...)
	first := c.inbox(holder)[0].acceptOrder

	configuration := toRuntime.hold("ApplyRuntimeConfig", beforeTheCall, configures(holder))
	changed := c.call(http.MethodPost, "/v1/sessions/"+holder, apiKey(v.key), map[string]any{"agent": map[string]any{"tools": []any{
		map[string]any{"type": "tetral_agent_toolset", "configs": []any{map[string]any{"name": "view_image", "enabled": false}}},
	}}})
	if changed.status != http.StatusOK {
		t.Fatalf("change the holder's tools: %d %s", changed.status, changed.body)
	}
	holderEvents = append(holderEvents, "session.updated")
	configuration.await(30 * time.Second)
	order := rand.New(rand.NewPCG(postingOrderSeed, postingOrderSeed)) //nolint:gosec
	overtaken := 1 + order.IntN(2)
	waiterBefore := order.IntN(overtaken + 1)
	held := []string{"messages committed"}
	for index := range overtaken + 1 {
		if index == waiterBefore {
			c.sendMessage(v.key, waiter, "the waiter's message")
		}
		if index < overtaken {
			text := fmt.Sprintf("an overtaken message %d", index)
			c.sendMessage(v.key, holder, text)
			holderEvents = append(holderEvents, "user.message "+text)
			held = append(held, "messages cancelled")
		}
	}
	c.interrupt(v.key, holder)
	c.sendMessage(v.key, holder, "the holder's later message")
	holderEvents = append(holderEvents, "user.interrupt")

	type standing struct {
		holder  []string
		config  configStanding
		waiter  []string
		placed  bool
		arrived int
	}
	stands := func() standing {
		_, placed := c.binding(waiter)
		return standing{holder: statuses(c.inbox(holder)), config: c.configStanding(holder), waiter: statuses(c.inbox(waiter)), placed: placed, arrived: len(v.provider.arrivals())}
	}
	waits := standing{
		holder: append(append([]string{}, held...), "interrupt_control committed", "messages queued"),
		config: configStanding{sessionGeneration: 2, bindingGeneration: 1, afterAcceptOrder: first, sent: true},
		waiter: []string{"messages queued"}, arrived: 1,
	}
	schedule := fmt.Sprintf("seed %d: %d overtaken, the waiter's message posted before the holder's item %d", postingOrderSeed, overtaken, waiterBefore)
	c.eventually("the interrupt is taken and committed by the Runtime beside the configuration call that is out while the waiter is given no place ("+schedule+")", 8*time.Second, func() (bool, string) {
		got := stands()
		return reflect.DeepEqual(got, waits), fmt.Sprintf("%+v; want %+v", got, waits)
	})
	interrupts, commits := toRuntime.callsOf("Interrupt"), v.interruptCommits(holder)
	if len(interrupts) != 1 || len(interrupts[0].answers) != 1 || len(commits) != 1 || commits[0].code != codes.OK || len(toRuntime.callsOf("ApplyRuntimeConfig")[0].answers) != 0 {
		t.Fatalf("with the configuration call held the Runtime was sent %d interrupts and committed %d; want the one interrupt answered and committed by a Runtime that runs, the configuration call not yet answered (%s)", len(interrupts), len(commits), schedule)
	}
	if answer, accepted := decoded(t, interrupts[0].answers[0], &agentruntimev1.InterruptResponse{}), (&agentruntimev1.InterruptResponse{Outcome: &agentruntimev1.InterruptResponse_Accepted{Accepted: &agentruntimev1.InterruptAccepted{}}}); !proto.Equal(answer, accepted) {
		t.Fatalf("the Runtime answered the interrupt %v; want %v (%s)", answer, accepted, schedule)
	}
	for until := time.Now().Add(2500 * time.Millisecond); time.Now().Before(until); time.Sleep(100 * time.Millisecond) {
		if got := stands(); !reflect.DeepEqual(got, waits) {
			t.Fatalf("while the holder's calls are out the Sessions stand as %+v; want %+v through a whole scan, with room for four Sessions on the Runtime (%s)", got, waits, schedule)
		}
	}

	v.provider.answers("waiter", "the waiter's message", "the waiter's reply")
	v.provider.answers("later", "the holder's later message", "the holder's later reply")
	placed := v.controller.hold("LoadContext", beforeTheCall, of(waiter))
	configuration.release()
	placed.await(30 * time.Second)
	if got := statuses(c.inbox(holder)); got[len(got)-1] != "messages queued" {
		t.Fatalf("with the waiter's message sent the holder's inputs are %v; want its later message still queued (%s)", got, schedule)
	}
	placed.release()
	later := v.provider.reached("later", "finished", 60*time.Second).asked(t)
	holderEvents = append(holderEvents, answered("the holder's later message", "the holder's later reply")...)
	c.awaitTranscript(v.key, holder, 30*time.Second, holderEvents...)
	c.awaitTranscript(v.key, waiter, 30*time.Second, append([]string{"session.thread_created"}, answered("the waiter's message", "the waiter's reply")...)...)
	if history := []string{"user: the holder's first message", "assistant: the holder's first reply", toldThatViewImageIsRemoved, "user: the holder's later message"}; !reflect.DeepEqual(later.history, history) {
		t.Fatalf("the holder's later turn asked the model %q; want %q (%s)", later.history, history, schedule)
	}

	rests := standing{
		holder: append(append([]string{}, held...), "interrupt_control committed", "messages committed"),
		config: configStanding{sessionGeneration: 2, bindingGeneration: 2},
		waiter: []string{"messages committed"}, placed: true, arrived: 3,
	}
	if got := stands(); !reflect.DeepEqual(got, rests) {
		t.Fatalf("at rest the Sessions stand as %+v; want %+v (%s)", got, rests, schedule)
	}
	third := c.createSession(v.key, v.agent)
	v.provider.answers("third", "a third Session's message", "a third Session's reply")
	c.sendMessage(v.key, third, "a third Session's message")
	c.awaitTranscript(v.key, third, 30*time.Second, append([]string{"session.thread_created"}, answered("a third Session's message", "a third Session's reply")...)...)
	for _, session := range []string{holder, waiter, third} {
		read := c.call(http.MethodGet, "/v1/sessions/"+session, apiKey(v.key), nil)
		listed := c.call(http.MethodGet, "/v1/sessions/"+session+"/events?limit=100", apiKey(v.key), nil)
		if read.status != http.StatusOK || listed.status != http.StatusOK || read.json(t)["status"] != "idle" {
			t.Fatalf("the Session %s reads %d %s and lists %d; want it idle", session, read.status, read.body, listed.status)
		}
		for _, word := range []string{"runtime", "delivery", "cleanup", "admission", "binding", "pod"} {
			if body := strings.ToLower(string(listed.body)); strings.Contains(body, word) {
				t.Fatalf("the events of the Session %s hold the internal word %q: %s", session, word, body)
			}
		}
	}
}
