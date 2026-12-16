package integration

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"

	internalgrpcauth "github.com/tetral-ai/tetral/internal/internalgrpc/auth"
	"github.com/tetral-ai/tetral/internal/launcher"
	"github.com/tetral-ai/tetral/internal/roletoken"
	providergatewayv1 "github.com/tetral-ai/tetral/services/gateway/gen/tetral/provider_gateway/v1"
)

type waitingTurns struct {
	*conversation
	keys, agents map[string]string
	sessions     map[string]string
}

func newWaitingTurns(t *testing.T, settings ...string) *waitingTurns {
	t.Helper()
	v := newRelayedConversationWithPlacesFor(t, 8, settings...)
	return &waitingTurns{conversation: v, keys: map[string]string{"A": v.key}, agents: map[string]string{"A": v.agent}, sessions: map[string]string{}}
}

func turnLimits(running, waiting, waitingBytes int) []string {
	return []string{
		fmt.Sprintf("TETRAL_PROVIDER_GATEWAY_MAX_CONCURRENT_TURNS=%d", running),
		fmt.Sprintf("TETRAL_PROVIDER_GATEWAY_MAX_QUEUED_TURNS=%d", waiting),
		fmt.Sprintf("TETRAL_PROVIDER_GATEWAY_MAX_QUEUED_BYTES=%d", waitingBytes),
		"TETRAL_PROVIDER_GATEWAY_MAX_QUEUE_WAIT_MS=60000",
	}
}

func asks(turn string) string { return "the question of " + turn }

func (w *waitingTurns) asksWith(turn, more string) {
	w.c.t.Helper()
	workspace := turn[:1]
	if w.keys[workspace] == "" {
		w.keys[workspace] = w.c.createWorkspace("workspace-" + strings.ToLower(workspace))
		w.agents[workspace] = w.c.createAgent(w.keys[workspace], "agent")
	}
	w.sessions[turn] = w.c.createSession(w.keys[workspace], w.agents[workspace])
	w.provider.holds(turn, asks(turn), "the answer to "+turn)
	w.c.sendMessage(w.keys[workspace], w.sessions[turn], asks(turn)+more)
}

func (w *waitingTurns) runs(turns ...string) {
	w.c.t.Helper()
	for _, turn := range turns {
		w.asksWith(turn, "")
		w.provider.reached(turn, "arrived", 30*time.Second)
	}
}

func (w *waitingTurns) awaitGauge(name string, want int) {
	w.c.t.Helper()
	w.c.eventually(fmt.Sprintf("%s is %d", name, want), 30*time.Second, func() (bool, string) {
		got := w.c.measured(13, name)
		return got == float64(want), fmt.Sprint(got)
	})
}

func (w *waitingTurns) waits(turns ...string) {
	w.c.t.Helper()
	for _, turn := range turns {
		before := int(w.c.measured(13, "providergateway_turns_queued"))
		w.asksWith(turn, "")
		w.awaitGauge("providergateway_turns_queued", before+1)
	}
}

func (w *waitingTurns) isRefused(turn, more string) {
	w.c.t.Helper()
	w.asksWith(turn, more)
	w.c.eventually(turn+" is refused and asked again later", 30*time.Second, func() (bool, string) {
		lines := transcript(w.c.sessionEvents(w.keys[turn[:1]], w.sessions[turn]))
		return len(lines) > 0 && lines[len(lines)-1] == "session.status_rescheduled", strings.Join(lines, "\n")
	})
}

func (w *waitingTurns) order() []string {
	w.c.t.Helper()
	var order []string
	for _, arrival := range w.provider.arrivals() {
		order = append(order, arrival.Expectation)
	}
	return order
}

func (w *waitingTurns) finishes(turn string, next string) {
	w.c.t.Helper()
	w.provider.release(turn)
	if next != "" {
		w.provider.reached(next, "arrived", 30*time.Second)
	}
}

func (w *waitingTurns) everyTurnIsAnsweredAndNothingIsHeld(want ...string) {
	t := w.c.t
	t.Helper()
	for _, turn := range want {
		w.c.eventually(turn+" is answered", 30*time.Second, func() (bool, string) {
			lines := strings.Join(transcript(w.c.sessionEvents(w.keys[turn[:1]], w.sessions[turn])), "\n")
			return strings.Contains(lines, "agent.message the answer to "+turn) && strings.HasSuffix(lines, "session.status_idle end_turn"), lines
		})
	}
	if got := w.order(); !reflect.DeepEqual(got, want) {
		t.Errorf("the provider was asked in the order %v; want %v, each turn once", got, want)
	}
	for _, gauge := range []string{"providergateway_turns_queued", "providergateway_turns_queued_bytes", "providergateway_turns_in_progress"} {
		w.awaitGauge(gauge, 0)
	}
}

func (w *waitingTurns) outcomesAre(want map[string]int) {
	w.c.t.Helper()
	for outcome, count := range want {
		if got := w.c.measured(13, "providergateway_turns_queue_outcomes_total", `outcome="`+outcome+`"`); got != float64(count) {
			w.c.t.Errorf("%v turns ended their wait as %s; want %d", got, outcome, count)
		}
	}
}

func TestABurstOfTurnsPastTheRunningLimitIsAnsweredInFullWithNoRequestFailed(t *testing.T) {
	besideOtherTests(t)
	w := newWaitingTurns(t, turnLimits(2, 8, 1<<26)...)
	burst := []string{"A1", "A2", "A3", "A4", "A5", "A6"}
	w.runs(burst[:2]...)
	for _, turn := range burst[2:] {
		w.asksWith(turn, "")
	}
	for _, turn := range burst[2:] {
		w.c.eventually("the Runtime asks for "+turn, 30*time.Second, func() (bool, string) {
			lines := transcript(w.c.sessionEvents(w.keys["A"], w.sessions[turn]))
			return slices.Contains(lines, "span.model_request_start"), strings.Join(lines, "\n")
		})
	}
	for _, turn := range burst {
		w.provider.release(turn)
	}
	for _, turn := range burst {
		want := append([]string{"session.thread_created"}, answered(asks(turn), "the answer to "+turn)...)
		w.c.awaitTranscript(w.keys["A"], w.sessions[turn], 30*time.Second, want...)
	}
	if got := len(w.order()); got != len(burst) {
		t.Errorf("the provider was asked %d times; want each of the %d turns once", got, len(burst))
	}
}

func TestAFreeTurnSlotGoesToTheWorkspaceWithFewerRunningTurnsAndWithinAWorkspaceToTheOldestTurn(t *testing.T) {
	besideOtherTests(t)
	w := newWaitingTurns(t, turnLimits(2, 8, 1<<26)...)
	w.runs("A1", "A2")
	w.waits("A3", "A4", "B1")
	w.finishes("A1", "B1")
	w.finishes("A2", "A3")
	w.finishes("B1", "A4")
	w.finishes("A3", "")
	w.finishes("A4", "")
	w.everyTurnIsAnsweredAndNothingIsHeld("A1", "A2", "B1", "A3", "A4")
	w.outcomesAre(map[string]int{"admitted": 3})
	for turn, session := range w.sessions {
		want := append([]string{"session.thread_created"}, answered(asks(turn), "the answer to "+turn)...)
		w.c.awaitTranscript(w.keys[turn[:1]], session, 10*time.Second, want...)
	}
}

func TestAWorkspaceThatFillsItsShareOfTheWaitingTurnsIsRefusedWhileAnothersSmallTurnStillWaitsAndRunsFirst(t *testing.T) {
	besideOtherTests(t)
	t.Run("by the number of its turns and then all workspaces together", func(t *testing.T) {
		besideOtherTests(t)
		w := newWaitingTurns(t, turnLimits(1, 3, 1<<26)...)
		w.runs("A1")
		w.waits("A2", "A3")
		w.isRefused("A4", "")
		w.waits("B1")
		w.isRefused("C1", "")
		if got := w.order(); !reflect.DeepEqual(got, []string{"A1"}) {
			t.Fatalf("with one slot held the provider was asked %v; want the held turn alone", got)
		}
		for _, turn := range []string{"A1", "B1", "A2", "A3", "A4", "C1"} {
			w.provider.release(turn)
		}
		for _, turn := range []string{"A1", "B1", "A2", "A3", "A4", "C1"} {
			w.provider.reached(turn, "finished", 60*time.Second)
		}
		if got := w.order(); !reflect.DeepEqual(got[:2], []string{"A1", "B1"}) || len(got) != 6 {
			t.Errorf("the provider was asked in the order %v; want B1 right after A1 and each turn once", got)
		}
		w.everyTurnIsAnsweredAndNothingIsHeld(w.order()...)
		if refused := w.c.measured(13, "providergateway_turns_rejected_total", `cause="capacity"`); refused < 2 {
			t.Errorf("the Gateway counted %v turns refused for capacity; want those of A4 and of C1", refused)
		}
	})
	t.Run("by the bytes of its turns", func(t *testing.T) {
		besideOtherTests(t)
		w := newWaitingTurns(t, turnLimits(1, 4, 400_000)...)
		large := " " + strings.Repeat("word ", 36_000)
		w.runs("A1")
		w.asksWith("A2", large)
		w.awaitGauge("providergateway_turns_queued", 1)
		if held := w.c.measured(13, "providergateway_turns_queued_bytes"); held < 180_000 || held > 250_000 {
			t.Fatalf("the waiting turn holds %v bytes; want its message of 180000 and little more", held)
		}
		w.isRefused("A3", large)
		w.waits("B1")
		if got := w.order(); !reflect.DeepEqual(got, []string{"A1"}) {
			t.Fatalf("with one slot held the provider was asked %v; want the held turn alone", got)
		}
		w.finishes("A1", "B1")
		w.provider.release("B1")
		w.provider.release("A2")
		w.provider.release("A3")
		w.provider.reached("A2", "finished", 60*time.Second)
		w.provider.reached("A3", "finished", 60*time.Second)
		w.everyTurnIsAnsweredAndNothingIsHeld("A1", "B1", "A2", "A3")
	})
}

func TestAWaitingTurnThatIsInterruptedIsNeverAskedOfTheProviderAndItsPlaceGoesToTheNext(t *testing.T) {
	besideOtherTests(t)
	w := newWaitingTurns(t, turnLimits(1, 4, 1<<26)...)
	w.runs("A1")
	w.asksUnanswered("A2")
	w.awaitGauge("providergateway_turns_queued", 1)
	w.waits("A3")
	w.c.interrupt(w.keys["A"], w.sessions["A2"])
	w.awaitGauge("providergateway_turns_queued", 1)
	w.finishes("A1", "A3")
	w.finishes("A3", "")
	w.everyTurnIsAnsweredAndNothingIsHeld("A1", "A3")
	w.outcomesAre(map[string]int{"admitted": 1, "cancelled": 1})
	w.provider.answers("next", "after the interrupt", "the next reply")
	w.c.sendMessage(w.keys["A"], w.sessions["A2"], "after the interrupt")
	next := w.provider.reached("next", "finished", 30*time.Second).asked(t)
	if want := []string{"user: " + asks("A2"), "user: after the interrupt"}; !reflect.DeepEqual(next.history, want) {
		t.Errorf("the turn after the interrupt asked the model %q; want %q", next.history, want)
	}
	w.c.awaitRest(w.keys["A"], w.sessions["A2"])
}

func (w *waitingTurns) asksUnanswered(turn string) {
	w.c.t.Helper()
	workspace := turn[:1]
	w.sessions[turn] = w.c.createSession(w.keys[workspace], w.agents[workspace])
	w.c.sendMessage(w.keys[workspace], w.sessions[turn], asks(turn))
}

func TestAWaitingTurnOfAGatewayToldToStopIsSentBackAtOnceAndAskedOnceThroughTheNextGateway(t *testing.T) {
	besideOtherTests(t)
	w := newWaitingTurns(t, turnLimits(1, 4, 1<<26)...)
	w.runs("A1")
	w.waits("A2")
	sentBack := func() int {
		count := 0
		for _, record := range w.c.logRecords("gateway") {
			if text, _ := record["error.message"].(string); strings.HasPrefix(text, "The Gateway stopped while the turn waited for provider capacity") && record["session.id"] == w.sessions["A2"] {
				count++
			}
		}
		return count
	}
	released := make(chan error, 1)
	go func() {
		for deadline := time.Now().Add(20 * time.Second); sentBack() == 0; time.Sleep(20 * time.Millisecond) {
			if time.Now().After(deadline) {
				released <- errors.New("the waiting turn was not sent back while the running one was held")
				return
			}
		}
		answer, err := http.Post(w.provider.url+"/_control/expectations/A1/release", "application/json", nil)
		if err == nil {
			err = answer.Body.Close()
		}
		released <- err
	}()
	w.c.replaces("gateway", syscall.SIGTERM)
	if err := <-released; err != nil {
		t.Fatal(err)
	}
	if got := w.order(); len(got) > 1 && got[1] != "A2" {
		t.Fatalf("the provider was asked %v; want the running turn and then the waiting one", got)
	}
	w.provider.release("A2")
	w.everyTurnIsAnsweredAndNothingIsHeld("A1", "A2")
	if count := sentBack(); count != 1 {
		t.Errorf("the stopped Gateway sent A2 back %d times; want once", count)
	}
}

func TestAWaitingTurnWhoseBindingTokenRunsOutIsNeverAskedOfTheProvider(t *testing.T) {
	besideOtherTests(t)
	w := newWaitingTurns(t, turnLimits(1, 4, 1<<26)...)
	w.runs("A1")
	running := w.gateway.callsOf("StreamProviderRequest")[0]
	request := decoded(t, running.request, &providergatewayv1.ProviderRequest{})
	request.RequestId, request.ModelRequestId = request.GetRequestId()+"_late", request.GetModelRequestId()+"_late"
	secrets, err := launcher.Home{Dir: w.c.home}.ReadSecrets()
	if err != nil {
		t.Fatal(err)
	}
	expires := time.Now().Add(3 * time.Second)
	request.RuntimeBindingToken = expiringAt(t, request.GetRuntimeBindingToken(), expires, secrets.BindingTokenKey)
	role, err := roletoken.Sign(secrets.RolePrivateKey, roletoken.RoleRuntime)
	if err != nil {
		t.Fatal(err)
	}
	conn, err := grpc.NewClient(w.c.address(12), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	t.Cleanup(cancel)
	stream, err := providergatewayv1.NewProviderGatewayServiceClient(conn).StreamProviderRequest(
		metadata.AppendToOutgoingContext(ctx, "authorization", "bearer "+role, internalgrpcauth.RuntimeIDMetadataKey, "runtime-1"), request)
	if err != nil {
		t.Fatal(err)
	}
	w.awaitGauge("providergateway_turns_queued", 1)
	w.c.eventually("the waiting turn's binding token has run out", 10*time.Second, func() (bool, string) {
		return time.Now().After(expires.Add(time.Second)), ""
	})
	w.finishes("A1", "")
	event, err := stream.Recv()
	if err != nil {
		t.Fatalf("the waiting turn ended with %v; want the Gateway's own refusal", err)
	}
	refused := event.GetProviderError().GetError()
	if refused.GetCode() != "provider_unavailable" || !refused.GetRetryable() || refused.GetMessage() != "The turn's binding token expired while it waited for Gateway provider capacity." {
		t.Errorf("the waiting turn was answered %v; want it refused for its binding token, to be asked again", event)
	}
	w.everyTurnIsAnsweredAndNothingIsHeld("A1")
	w.outcomesAre(map[string]int{"binding_expired": 1})
}

func expiringAt(t *testing.T, token string, at time.Time, key string) string {
	t.Helper()
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		t.Fatalf("the binding token has %d parts; want 3", len(parts))
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		t.Fatal(err)
	}
	var fields map[string]any
	decoder := json.NewDecoder(strings.NewReader(string(payload)))
	decoder.UseNumber()
	if err := decoder.Decode(&fields); err != nil {
		t.Fatal(err)
	}
	fields["exp"] = at.Unix()
	if payload, err = json.Marshal(fields); err != nil {
		t.Fatal(err)
	}
	signed := base64.RawURLEncoding.EncodeToString(payload)
	mac := hmac.New(sha256.New, []byte(key))
	_, _ = mac.Write([]byte(signed))
	return parts[0] + "." + signed + "." + base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
}
