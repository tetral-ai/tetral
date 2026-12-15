package runtimeapistore

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"

	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/runtimefixture"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

const answerOfAPagedLoad = 1 << 20

type callerOf struct {
	context.Context
	caller context.Context
}

func (c callerOf) Value(key any) any {
	if value := c.Context.Value(key); value != nil {
		return value
	}
	return c.caller.Value(key)
}

type servedStore struct {
	agentcontrollerv1.UnimplementedAgentControllerServiceServer
	store *PostgreSQLStore
}

func (s servedStore) LoadContext(ctx context.Context, request *agentcontrollerv1.LoadContextRequest) (*agentcontrollerv1.LoadContextResponse, error) {
	return s.store.LoadContext(ctx, request)
}

func (s servedStore) ReadInputContent(ctx context.Context, request *agentcontrollerv1.ReadInputContentRequest) (*agentcontrollerv1.ReadInputContentResponse, error) {
	return s.store.ReadInputContent(ctx, request)
}

func (b *engineBench) served() agentcontrollerv1.AgentControllerServiceClient {
	b.t.Helper()
	transport := b.store.loadAnswerLimitBytes
	listener := bufconn.Listen(transport * 2)
	server := grpc.NewServer(
		grpc.MaxRecvMsgSize(transport),
		grpc.MaxSendMsgSize(transport),
		grpc.UnaryInterceptor(func(ctx context.Context, request any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
			return handler(callerOf{ctx, b.caller}, request)
		}),
	)
	agentcontrollerv1.RegisterAgentControllerServiceServer(server, servedStore{store: b.store})
	go func() { _ = server.Serve(listener) }()
	b.t.Cleanup(server.Stop)
	connection, err := grpc.NewClient("passthrough:///the-runtime-api",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }),
		grpc.WithDefaultCallOptions(
			grpc.MaxCallRecvMsgSize(transport),
			grpc.MaxCallSendMsgSize(transport),
		),
	)
	if err != nil {
		b.t.Fatal(err)
	}
	b.t.Cleanup(func() { _ = connection.Close() })
	return agentcontrollerv1.NewAgentControllerServiceClient(connection)
}

type wholeLoad struct {
	first   *agentcontrollerv1.LoadContextResponse
	answers []int
	inputs  map[string]string
	entries map[int64][]string
	pages   []string
}

func (h *heldThread) loads(runtime agentcontrollerv1.AgentControllerServiceClient) wholeLoad {
	h.t.Helper()
	h.reportsItsProcess()
	first, err := runtime.LoadContext(context.Background(), &agentcontrollerv1.LoadContextRequest{Scope: h.scope})
	if err != nil {
		h.t.Fatalf("the load: %v", err)
	}
	load := wholeLoad{first: first, answers: []int{proto.Size(first)}, inputs: map[string]string{}, entries: map[int64][]string{}}
	for _, input := range first.GetInputs() {
		if input.ContentJson != nil {
			load.inputs[input.GetRuntimeInputId()] = input.GetContentJson()
		}
	}
	for _, entry := range first.GetEntries() {
		load.entries[entry.GetSequence()] = entry.GetPartsJson()
	}
	for continuation := first.GetContinuation(); continuation != ""; {
		load.pages = append(load.pages, continuation)
		h.reportsItsProcess()
		read, err := runtime.ReadInputContent(context.Background(), &agentcontrollerv1.ReadInputContentRequest{Scope: h.scope, Continuation: continuation})
		if err != nil || read.GetPage() == nil {
			h.t.Fatalf("the page %d of the load answered %T, %v; want a page", len(load.pages), read.GetOutcome(), err)
		}
		page := read.GetPage()
		load.answers = append(load.answers, proto.Size(read))
		for _, content := range page.GetContents() {
			if had := int64(len(load.inputs[content.GetRuntimeInputId()])); content.GetContentOffset() != had {
				h.t.Fatalf("the page %d holds the input %s from the byte %d; the load has %d bytes of it", len(load.pages), content.GetRuntimeInputId(), content.GetContentOffset(), had)
			}
			load.inputs[content.GetRuntimeInputId()] += content.GetContentJson()
		}
		for _, entry := range page.GetEntries() {
			if had := int64(len(load.entries[entry.GetSequence()])); entry.GetFirstPartIndex() != had {
				h.t.Fatalf("the page %d holds the entry %d from the part %d; the load has %d parts of it", len(load.pages), entry.GetSequence(), entry.GetFirstPartIndex(), had)
			}
			load.entries[entry.GetSequence()] = append(load.entries[entry.GetSequence()], entry.GetPartsJson()...)
		}
		continuation = page.GetContinuation()
	}
	for index, size := range load.answers {
		if size > h.store.loadAnswerLimitBytes {
			h.t.Fatalf("the answer %d of the load is %d bytes; want at most %d", index, size, h.store.loadAnswerLimitBytes)
		}
	}
	return load
}

func (l wholeLoad) calls() []string {
	calls := make([]string, 0, len(l.first.GetWaitingCalls()))
	for _, call := range l.first.GetWaitingCalls() {
		calls = append(calls, call.GetToolUseEventId())
	}
	return calls
}

func (l wholeLoad) declaredInputs(t *testing.T) map[string]string {
	t.Helper()
	inputs := map[string]string{}
	for sequence, parts := range l.entries {
		for index, raw := range parts {
			var part struct {
				Type            string          `json:"type"`
				ModelToolCallID string          `json:"modelToolCallId"`
				CanonicalInput  json.RawMessage `json:"canonicalInput"`
			}
			if err := json.Unmarshal([]byte(raw), &part); err != nil {
				t.Fatalf("the part %d of the entry %d is no JSON: %v", index, sequence, err)
			}
			if part.Type != "tool_call" {
				continue
			}
			if _, twice := inputs[part.ModelToolCallID]; twice {
				t.Fatalf("the load holds the call %s twice", part.ModelToolCallID)
			}
			inputs[part.ModelToolCallID] = string(part.CanonicalInput)
		}
	}
	return inputs
}

func (h *heldThread) denied(count int) (uses []string, words map[string]string) {
	h.t.Helper()
	h.startRun(h.say("build everything"))
	calls := make([]declared, count)
	for i := range calls {
		calls[i] = commandOn(h.laptop.ComputerID, fmt.Sprintf("toolu_%03d", i), fmt.Sprintf("make target-%03d", i), "ask")
	}
	uses = h.askedWith(calls...)
	h.rest("requires_action", uses...)
	words = map[string]string{}
	for i, use := range uses {
		words[use] = fmt.Sprintf("Denial %03d of %s: \"no\"\n\t", i, use) + strings.Repeat("never ", answerOfAPagedLoad/128/len("never ")+1)
		if len(words[use]) <= answerOfAPagedLoad/128 {
			h.t.Fatalf("the denial is %d bytes; want more than a 128th of the %d bytes of an answer", len(words[use]), answerOfAPagedLoad)
		}
		h.answer(use, "deny", words[use])
	}
	return uses, words
}

func (h *heldThread) asksWithLargeInputs(count int, provider bool) (uses []string, inputs map[string]string) {
	h.t.Helper()
	h.startRun(h.say("write everything"))
	calls := make([]declared, count)
	inputs = map[string]string{}
	for i := range calls {
		model := fmt.Sprintf("toolu_%03d", i)
		large := fmt.Sprintf(`{"cmd":"echo %03d \"quoted\" %s","computer_id":"%s"}`, i, strings.Repeat("payload ", answerOfAPagedLoad/18/len("payload ")+1), h.laptop.ComputerID)
		if len(large) <= answerOfAPagedLoad/18 || len(large) > runtimecontrol.RuntimeToolInputJSONMaxBytes {
			h.t.Fatalf("the input is %d bytes; want more than an eighteenth of the %d bytes of an answer and at most %d", len(large), answerOfAPagedLoad, runtimecontrol.RuntimeToolInputJSONMaxBytes)
		}
		calls[i] = declared{Model: model, Tool: "exec_command", Input: large, Permission: "ask", Route: "machine_tool"}
		if provider {
			calls[i].Input = fmt.Sprintf(`{"cmd":"echo %03d","computer_id":"%s"}`, i, h.laptop.ComputerID)
			calls[i].Provider = large
		}
		inputs[model] = large
	}
	uses = h.askedWith(calls...)
	h.rest("requires_action", uses...)
	return uses, inputs
}

func holdsTheDenials(t *testing.T, load wholeLoad, words map[string]string) {
	t.Helper()
	read := map[string]string{}
	for input, content := range load.inputs {
		var confirmations []struct {
			ToolUseID   string `json:"tool_use_id"`
			Result      string `json:"result"`
			DenyMessage string `json:"deny_message"`
		}
		if err := json.Unmarshal([]byte(content), &confirmations); err != nil || len(confirmations) != 1 || confirmations[0].Result != "deny" {
			t.Fatalf("the input %s is read as %.200s (%v); want one denial", input, content, err)
		}
		if _, twice := read[confirmations[0].ToolUseID]; twice {
			t.Fatalf("the load holds two denials of %s", confirmations[0].ToolUseID)
		}
		read[confirmations[0].ToolUseID] = confirmations[0].DenyMessage
	}
	if len(read) != len(words) {
		t.Fatalf("the load holds %d denials; want %d", len(read), len(words))
	}
	for use, want := range words {
		if read[use] != want {
			t.Fatalf("the denial of %s is read as %d bytes beginning %.60q; want %d bytes beginning %.60q", use, len(read[use]), read[use], len(want), want)
		}
	}
}

type heldQuery struct {
	mu      sync.Mutex
	text    string
	reached chan struct{}
	release chan struct{}
}

func (g *heldQuery) hold(text string) (reached <-chan struct{}, release chan<- struct{}) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.text, g.reached, g.release = text, make(chan struct{}), make(chan struct{})
	return g.reached, g.release
}

func (g *heldQuery) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	g.mu.Lock()
	held := g.text != "" && strings.Contains(data.SQL, g.text)
	reached, release := g.reached, g.release
	if held {
		g.text = ""
	}
	g.mu.Unlock()
	if held {
		close(reached)
		<-release
	}
	return ctx
}

func (*heldQuery) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func TestAContinuationCutByACancelledCallOrAskedAfterTheSessionWasLostGivesNoPartOfTheLoadAndTheLoadAskedAgainComesWhole(t *testing.T) {
	t.Parallel()
	gate := &heldQuery{}
	bench := newEngineBench(t, gate)
	bench.store.loadAnswerLimitBytes = answerOfAPagedLoad
	runtime := bench.served()
	h := bench.threadOf("cut")
	uses, words := h.denied(129)
	first, err := runtime.LoadContext(context.Background(), &agentcontrollerv1.LoadContextRequest{Scope: h.scope})
	if err != nil || first.GetContinuation() == "" {
		t.Fatalf("the load answered a continuation of %d bytes, %v; the test wants a load too large for one answer", len(first.GetContinuation()), err)
	}
	next := &agentcontrollerv1.ReadInputContentRequest{Scope: h.scope, Continuation: first.GetContinuation()}

	reached, release := gate.hold("lifecycle_state = 'deleted' FROM sessions")
	calling, cancel := context.WithCancel(context.Background())
	type answered struct {
		read *agentcontrollerv1.ReadInputContentResponse
		err  error
	}
	cut := make(chan answered, 1)
	go func() {
		read, err := runtime.ReadInputContent(calling, next)
		cut <- answered{read, err}
	}()
	<-reached
	cancel()
	got := <-cut
	close(release)
	if status.Code(got.err) != codes.Canceled || got.read != nil {
		t.Fatalf("the continuation whose call was cancelled while the store read it answered %v, %v; want Canceled and nothing", got.read.GetOutcome(), got.err)
	}
	again := h.loads(runtime)
	if calls := again.calls(); !slices.Equal(calls, uses) {
		t.Fatalf("the load asked again holds the calls\n%v\nwant them as declared\n%v", calls, uses)
	}
	holdsTheDenials(t, again, words)

	lost := h.scope
	runtimefixture.Unbind(h.ctx, t, h.client, "default", h.session, h.binding)
	h.binding = runtimefixture.Bind(h.ctx, t, h.client, "default", h.session)
	if h.binding.BindingGeneration == lost.GetBinding().GetBindingGeneration() {
		t.Fatalf("the Session is bound again at the generation %d it was held at", h.binding.BindingGeneration)
	}
	read, err := runtime.ReadInputContent(context.Background(), next)
	if err != nil || read.GetStale() == nil || read.GetPage() != nil {
		t.Fatalf("the continuation asked by the Runtime that lost the Session answered %T, %v; want stale and no page", read.GetOutcome(), err)
	}
	if answer, err := runtime.LoadContext(context.Background(), &agentcontrollerv1.LoadContextRequest{Scope: lost}); status.Code(err) != codes.FailedPrecondition || answer != nil {
		t.Fatalf("the load asked by the Runtime that lost the Session answered %d bytes, %v; want FailedPrecondition and nothing", proto.Size(answer), err)
	}
	h.scope = &agentcontrollerv1.RuntimeScope{WorkspaceId: "default", SessionId: h.session, SessionThreadId: h.thread,
		Binding: &agentcontrollerv1.RuntimeBindingRef{BindingId: h.binding.BindingID, BindingGeneration: h.binding.BindingGeneration, TargetRuntimeId: benchRuntime, RuntimeProcessId: benchProcess}}
	held := h.loads(runtime)
	if calls := held.calls(); !slices.Equal(calls, uses) {
		t.Fatalf("the load of the Runtime that holds the Session now holds the calls\n%v\nwant them as declared\n%v", calls, uses)
	}
	holdsTheDenials(t, held, words)
}

func TestALoadTooLargeForOneAnswerComesWholeInAnswersOfBoundedSize(t *testing.T) {
	t.Parallel()
	inAnswers := func(t *testing.T, load wholeLoad, uses []string, least int) {
		t.Helper()
		if len(load.answers) < least {
			t.Fatalf("the load came in the answers %v; the test wants a load too large for %d", load.answers, least-1)
		}
		if calls := load.calls(); !slices.Equal(calls, uses) {
			t.Fatalf("the load holds the calls\n%v\nwant them as declared\n%v", calls, uses)
		}
	}

	t.Run("129 accepted denials of more than a 128th of an answer each", func(t *testing.T) {
		t.Parallel()
		bench := newEngineBench(t)
		bench.store.loadAnswerLimitBytes = answerOfAPagedLoad
		h := bench.threadOf("denials")
		uses, words := h.denied(129)
		load := h.loads(bench.served())
		inAnswers(t, load, uses, 2)
		holdsTheDenials(t, load, words)
	})

	for name, shape := range map[string]struct {
		calls    int
		provider bool
		answers  int
	}{
		"35 calls with an execution input of more than an eighteenth of an answer each and no denial":            {35, false, 3},
		"18 calls with an input for the model of more than an eighteenth of an answer each that is not executed": {18, true, 2},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			bench := newEngineBench(t)
			bench.store.loadAnswerLimitBytes = answerOfAPagedLoad
			h := bench.threadOf(map[bool]string{false: "executed", true: "modelled"}[shape.provider])
			uses, inputs := h.asksWithLargeInputs(shape.calls, shape.provider)
			load := h.loads(bench.served())
			inAnswers(t, load, uses, shape.answers)
			read := load.declaredInputs(t)
			if len(read) != len(inputs) || len(load.inputs) != 0 {
				t.Fatalf("the load holds %d calls and %d inputs; want %d calls and no input", len(read), len(load.inputs), len(inputs))
			}
			for model, want := range inputs {
				if read[model] != want {
					t.Fatalf("the input of %s is read as %d bytes beginning %.80s; want %d bytes beginning %.80s", model, len(read[model]), read[model], len(want), want)
				}
			}
		})
	}
}
