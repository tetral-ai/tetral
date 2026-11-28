package integration

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/tetral-ai/tetral/integration/transporttest"
	"github.com/tetral-ai/tetral/internal/internalgrpc"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/sessionrpc"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
)

type bridgeCallSeen struct {
	method      string
	peer        string
	traceparent []string
	timeout     time.Duration
	hasDeadline bool
}

type bridgeHeldCall struct {
	method  string
	release chan struct{}
	ended   chan error
}

type probedBridge struct {
	bridgev1.UnimplementedAgentRuntimeBridgeServiceServer
	hold            atomic.Bool
	responseBytes   atomic.Int64
	writeEventBytes atomic.Int64
	writeEventText  atomic.Int64
	contents        atomic.Pointer[[]*bridgev1.InputContent]
	seen            chan bridgeCallSeen
	held            chan bridgeHeldCall
}

func (b *probedBridge) observe(ctx context.Context, method string) {
	call := bridgeCallSeen{method: method}
	if from, ok := peer.FromContext(ctx); ok {
		call.peer = from.Addr.String()
	}
	if incoming, ok := metadata.FromIncomingContext(ctx); ok {
		call.traceparent = incoming.Get("traceparent")
	}
	if deadline, ok := ctx.Deadline(); ok {
		call.hasDeadline = true
		call.timeout = time.Until(deadline)
	}
	b.seen <- call
}

func (b *probedBridge) wait(ctx context.Context, method string) error {
	if !b.hold.Load() {
		return nil
	}
	held := bridgeHeldCall{method: method, release: make(chan struct{}), ended: make(chan error, 1)}
	b.held <- held
	select {
	case <-held.release:
		held.ended <- nil
		return nil
	case <-ctx.Done():
		held.ended <- ctx.Err()
		return ctx.Err()
	}
}

func sizedTo(target int, build func(pad string) proto.Message) proto.Message {
	length := target
	for range 32 {
		message := build(strings.Repeat("p", max(length, 0)))
		size := proto.Size(message)
		if size == target {
			return message
		}
		length += target - size
	}
	panic("no message of the requested size")
}

func (b *probedBridge) LoadContext(ctx context.Context, _ *bridgev1.LoadContextRequest) (*bridgev1.LoadContextResponse, error) {
	b.observe(ctx, "LoadContext")
	if err := b.wait(ctx, "LoadContext"); err != nil {
		return nil, err
	}
	return &bridgev1.LoadContextResponse{}, nil
}

func (b *probedBridge) RegisterRuntimeProcess(ctx context.Context, _ *bridgev1.RegisterRuntimeProcessRequest) (*bridgev1.RegisterRuntimeProcessResponse, error) {
	b.observe(ctx, "RegisterRuntimeProcess")
	target := int(b.responseBytes.Load())
	if target == 0 {
		return &bridgev1.RegisterRuntimeProcessResponse{}, nil
	}
	return sizedTo(target, func(pad string) proto.Message {
		return &bridgev1.RegisterRuntimeProcessResponse{RuntimeProcessId: pad}
	}).(*bridgev1.RegisterRuntimeProcessResponse), nil
}

func (b *probedBridge) ListChildThreads(ctx context.Context, _ *bridgev1.ListChildThreadsRequest) (*bridgev1.ListChildThreadsResponse, error) {
	b.observe(ctx, "ListChildThreads")
	target := int(b.responseBytes.Load())
	if target == 0 {
		return &bridgev1.ListChildThreadsResponse{}, nil
	}
	return sizedTo(target, func(pad string) proto.Message {
		return &bridgev1.ListChildThreadsResponse{Outcome: &bridgev1.ListChildThreadsResponse_Completed{
			Completed: &bridgev1.ListChildThreadsCompleted{Children: []*bridgev1.ChildThreadFact{{ChildThreadId: pad}}},
		}}
	}).(*bridgev1.ListChildThreadsResponse), nil
}

func (b *probedBridge) ReadInputContent(ctx context.Context, _ *bridgev1.ReadInputContentRequest) (*bridgev1.ReadInputContentResponse, error) {
	b.observe(ctx, "ReadInputContent")
	if contents := b.contents.Load(); contents != nil {
		return &bridgev1.ReadInputContentResponse{Outcome: &bridgev1.ReadInputContentResponse_Page{
			Page: &bridgev1.InputContentPage{Contents: *contents},
		}}, nil
	}
	target := int(b.responseBytes.Load())
	if target == 0 {
		return &bridgev1.ReadInputContentResponse{}, nil
	}
	return sizedTo(target, func(pad string) proto.Message {
		return &bridgev1.ReadInputContentResponse{Outcome: &bridgev1.ReadInputContentResponse_Page{
			Page: &bridgev1.InputContentPage{Continuation: pad},
		}}
	}).(*bridgev1.ReadInputContentResponse), nil
}

var preallocatedEventIdentity = regexp.MustCompile(`^evt_[0-9a-f]{32}$`)

func agentMessageShapeError(request *bridgev1.WriteEventRequest) error {
	var payload struct {
		Type    string `json:"type"`
		Content []struct {
			Type string `json:"type"`
			Text string `json:"text"`
		} `json:"content"`
	}
	parts := request.GetAssistantContextDelta().GetParts()
	switch {
	case !preallocatedEventIdentity.MatchString(request.GetPreallocatedEventId()):
		return errors.New("the agent.message carries no valid preallocated event identity")
	case request.GetModelRequestId() == "" || request.GetEventType() != "agent.message" || request.GetRequestKind() != "":
		return errors.New("the agent.message names no model request, another event type or a request kind")
	case json.Unmarshal([]byte(request.GetPayloadJson()), &payload) != nil || payload.Type != "agent.message" || len(payload.Content) != 1 || payload.Content[0].Type != "text":
		return errors.New("the agent.message payload is not one text part of an agent.message")
	case len(parts) != 1 || parts[0].GetText() == nil || parts[0].GetText().GetText() != payload.Content[0].Text:
		return errors.New("the assistant context delta is not the payload's text")
	}
	return nil
}

func (b *probedBridge) WriteEvent(ctx context.Context, request *bridgev1.WriteEventRequest) (*bridgev1.WriteEventResponse, error) {
	b.observe(ctx, "WriteEvent")
	if err := agentMessageShapeError(request); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	b.writeEventBytes.Store(int64(proto.Size(request)))
	b.writeEventText.Store(int64(runtimecontrol.RuntimeJSONBytes(request.GetAssistantContextDelta().GetParts()[0].GetText().GetText())))
	if err := b.wait(ctx, "WriteEvent"); err != nil {
		return nil, err
	}
	sequence := int64(1)
	return &bridgev1.WriteEventResponse{Outcome: &bridgev1.WriteEventResponse_Committed{
		Committed: &bridgev1.WriteEventCommitted{EventId: request.GetPreallocatedEventId(), AssignedMessageSequence: &sequence},
	}}, nil
}

func largestProviderContextText(t *testing.T) int64 {
	t.Helper()
	var limits struct {
		MaxProviderContextTextJSONBytes int64 `json:"MaxProviderContextTextJsonBytes"`
	}
	raw := transporttest.Must(os.ReadFile(filepath.Join(transporttest.RepositoryRoot(t), "services/gateway/packages/protocol/src/content-limits.json")))
	if err := json.Unmarshal(raw, &limits); err != nil || limits.MaxProviderContextTextJSONBytes <= 0 {
		t.Fatalf("content-limits.json gives no MaxProviderContextTextJsonBytes: %v", err)
	}
	return limits.MaxProviderContextTextJSONBytes
}

func writeEventDeadlineMs(t *testing.T, requestBytes int64) float64 {
	t.Helper()
	var rows []struct {
		Method       string
		TimeoutMs    float64
		Kind         string
		PerMiBMs     float64
		MaxTimeoutMs float64
	}
	raw := transporttest.Must(os.ReadFile(filepath.Join(transporttest.RepositoryRoot(t), "services/agent-runtime/bridge-method-policy.json")))
	if err := json.Unmarshal(raw, &rows); err != nil {
		t.Fatalf("bridge-method-policy.json does not parse: %v", err)
	}
	for _, row := range rows {
		if row.Method == "WriteEvent" && row.Kind == "size_scaled" {
			scaled := math.Ceil(row.PerMiBMs * float64(requestBytes) / (1 << 20))
			return math.Min(row.TimeoutMs+scaled, math.Max(row.MaxTimeoutMs, row.TimeoutMs))
		}
	}
	t.Fatal("bridge-method-policy.json gives WriteEvent no size-scaled row")
	return 0
}

type connectionCount struct {
	mu      sync.Mutex
	started int
	ended   int
}

func (c *connectionCount) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context {
	return ctx
}
func (c *connectionCount) HandleRPC(context.Context, stats.RPCStats) {}
func (c *connectionCount) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context {
	return ctx
}

func (c *connectionCount) HandleConn(_ context.Context, event stats.ConnStats) {
	c.mu.Lock()
	defer c.mu.Unlock()
	switch event.(type) {
	case *stats.ConnBegin:
		c.started++
	case *stats.ConnEnd:
		c.ended++
	}
}

func (c *connectionCount) counts() [2]int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return [2]int{c.started, c.ended}
}

func startProbedBridge(t *testing.T) (*probedBridge, *connectionCount, string) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	connections := &connectionCount{}
	options := append(internalgrpc.SessionRPCServerOptions(),
		grpc.MaxRecvMsgSize(sessionrpc.MaxBridgeAPIGRPCMessageBytes),
		grpc.MaxSendMsgSize(sessionrpc.MaxBridgeAPIGRPCMessageBytes),
		grpc.StatsHandler(connections),
	)
	server := grpc.NewServer(options...)
	bridge := &probedBridge{seen: make(chan bridgeCallSeen, 64), held: make(chan bridgeHeldCall, 4)}
	bridgev1.RegisterAgentRuntimeBridgeServiceServer(server, bridge)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	return bridge, connections, listener.Addr().String()
}

func nextSeen(t *testing.T, bridge *probedBridge) bridgeCallSeen {
	t.Helper()
	select {
	case call := <-bridge.seen:
		return call
	case <-time.After(time.Minute):
		t.Fatal("the probed Bridge saw no call")
		return bridgeCallSeen{}
	}
}

func nextHeld(t *testing.T, bridge *probedBridge) bridgeHeldCall {
	t.Helper()
	select {
	case call := <-bridge.held:
		return call
	case <-time.After(time.Minute):
		t.Fatal("the probed Bridge holds no call")
		return bridgeHeldCall{}
	}
}

func ended(t *testing.T, call bridgeHeldCall) error {
	t.Helper()
	select {
	case err := <-call.ended:
		return err
	case <-time.After(time.Minute):
		t.Fatalf("the held %s did not end", call.method)
		return nil
	}
}

func TestTransportProbeBridgeCallsHoldTheirDeadlinesSizesAndConnectionAgainstBridgesServer(t *testing.T) {
	probe := startTransportProbe(t)
	bridge, connections, address := startProbedBridge(t)
	const held = 300
	probe.do(map[string]any{"id": "bridge", "step": "bridge", "address": address, "overrides": map[string]any{"LoadContext": held}})

	answer := probe.do(map[string]any{"id": "unary", "step": "call", "method": "LoadContext", "scope": "unary"})
	first := nextSeen(t, bridge)
	if answer["outcome"] != "answer" {
		t.Fatalf("a unary call ended %v; want an answer", answer)
	}
	trace, _ := answer["traceparent"].(string)
	if len(first.traceparent) != 1 || !strings.Contains(first.traceparent[0], "-"+trace+"-") {
		t.Fatalf("the server read traceparent %v; want one value of the probe's trace %q", first.traceparent, trace)
	}

	bridge.hold.Store(true)
	probe.send(map[string]any{"id": "held", "step": "call", "method": "LoadContext", "scope": "held"})
	nextSeen(t, bridge)
	call := nextHeld(t, bridge)
	probe.do(map[string]any{"id": "close-held", "step": "close", "scope": "held"})
	if err := ended(t, call); !errors.Is(err, context.Canceled) {
		t.Fatalf("the server observed the closed scope's call as %v; want a cancelled context", err)
	}
	if stopped := probe.await("held", time.Minute); stopped["outcome"] != "stopped" {
		t.Fatalf("the call of the closed scope ended %v; want stopped", stopped)
	}

	probe.send(map[string]any{"id": "late", "step": "call", "method": "LoadContext", "scope": "late"})
	late := nextSeen(t, bridge)
	call = nextHeld(t, bridge)
	failed := probe.await("late", time.Minute)
	if err := ended(t, call); err == nil {
		t.Fatal("the late call ended with the server's answer; want the end of its deadline")
	}
	if failed["outcome"] != "failure" || failed["grpc_code"] != "DeadlineExceeded" || failed["deadline_ms"] != float64(held) {
		t.Fatalf("the late call ended %v; want the typed failure DeadlineExceeded under its deadline of %d ms", failed, held)
	}
	if !late.hasDeadline || late.timeout <= 0 || late.timeout > held*time.Millisecond {
		t.Fatalf("the server's context had the deadline %v (set %t); want the call's deadline of at most %d ms", late.timeout, late.hasDeadline, held)
	}
	bridge.hold.Store(false)

	for _, class := range []struct {
		method  string
		largest int
	}{
		{method: "RegisterRuntimeProcess", largest: sessionrpc.MaxRuntimeCommandGRPCMessageBytes},
		{method: "ListChildThreads", largest: sessionrpc.MaxAttachmentGRPCMessageBytes},
		{method: "ReadInputContent", largest: sessionrpc.MaxBridgeAPIGRPCMessageBytes},
	} {
		for _, row := range []struct {
			name     string
			request  int
			response int
			outcome  string
		}{
			{name: "largest request", request: class.largest, outcome: "answer"},
			{name: "request one byte more", request: class.largest + 1, outcome: "failure"},
			{name: "largest response", response: class.largest, outcome: "answer"},
			{name: "response one byte more", response: class.largest + 1, outcome: "failure"},
		} {
			bridge.responseBytes.Store(int64(row.response))
			step := map[string]any{"id": class.method + " " + row.name, "step": "call", "method": class.method, "scope": "sizes"}
			if row.request > 0 {
				step["pad"] = row.request
			}
			got := probe.do(step)
			if got["outcome"] != row.outcome {
				t.Fatalf("%s of %s ended %v; want %s", row.name, class.method, got, row.outcome)
			}
			if row.outcome == "failure" && got["code"] == nil {
				t.Fatalf("%s of %s failed without a typed code: %v", row.name, class.method, got)
			}
			if row.request > 0 && got["request_bytes"] != float64(row.request) {
				t.Fatalf("%s of %s sent %v bytes; want %d", row.name, class.method, got["request_bytes"], row.request)
			}
			if row.outcome == "answer" {
				nextSeen(t, bridge)
			}
		}
	}
	bridge.responseBytes.Store(0)
	drainSeen(bridge)

	offset := func(value int64) *int64 { return &value }
	bridge.contents.Store(&[]*bridgev1.InputContent{
		{RuntimeInputId: "whole", ContentJson: `"abc"`},
		{RuntimeInputId: "first range", ContentJson: `"ab`, ContentOffset: offset(0)},
		{RuntimeInputId: "later range", ContentJson: `c"`, ContentOffset: offset(3)},
	})
	page := probe.do(map[string]any{"id": "contents", "step": "call", "method": "ReadInputContent", "scope": "contents"})
	bridge.contents.Store(nil)
	nextSeen(t, bridge)
	view, _ := page["answer"].(map[string]any)
	contents, _ := view["contents"].([]any)
	var offsets []any
	for _, content := range contents {
		entry, _ := content.(map[string]any)
		offsets = append(offsets, []any{entry["runtime_input_id"], entry["offset"]})
	}
	if want := []any{[]any{"whole", nil}, []any{"first range", float64(0)}, []any{"later range", float64(3)}}; !reflect.DeepEqual(offsets, want) {
		t.Fatalf("the probe read the contents %v; want %v", offsets, want)
	}

	bridge.hold.Store(true)
	probe.send(map[string]any{"id": "durable", "step": "write_event", "scope": "durable"})
	nextSeen(t, bridge)
	call = nextHeld(t, bridge)
	probe.send(map[string]any{"id": "close-durable", "step": "close", "scope": "durable"})
	select {
	case err := <-call.ended:
		t.Fatalf("the durable attempt ended %v before the server answered", err)
	case <-time.After(500 * time.Millisecond):
	}
	close(call.release)
	if err := ended(t, call); err != nil {
		t.Fatalf("the durable attempt ended %v; want the server's answer", err)
	}
	written := probe.await("durable", time.Minute)
	closed := probe.await("close-durable", time.Minute)
	if written["outcome"] != "answer" || closed["closed_after_ms"] == nil {
		t.Fatalf("the durable write ended %v and its scope's close %v; want the answer, then the close", written, closed)
	}
	bridge.hold.Store(false)

	largest := probe.do(map[string]any{"id": "largest text", "step": "write_event", "scope": "text", "text_bytes": runtimecontrol.RuntimeContextTextJSONMaxBytes})
	nextSeen(t, bridge)
	elapsed, _ := largest["elapsed_ms"].(float64)
	deadline, _ := largest["deadline_ms"].(float64)
	sent, _ := largest["request_bytes"].(float64)
	received, text := bridge.writeEventBytes.Load(), bridge.writeEventText.Load()
	want, limit := writeEventDeadlineMs(t, received), largestProviderContextText(t)
	if largest["outcome"] != "answer" || deadline < want || deadline > want+1 || elapsed >= deadline || int64(sent) != received || text != limit {
		t.Fatalf("the largest agent.message ended %v and Bridge received %d bytes with a text of %d JSON bytes; want an answer within the %v ms that %d bytes give, as sent, and a text of %d JSON bytes",
			largest, received, text, want, received, limit)
	}

	before := connections.counts()
	idle := idleKeepaliveTimes * sessionrpc.InternalClientKeepaliveTime
	probe.send(map[string]any{"id": "idle", "step": "sleep", "ms": idle.Milliseconds()})
	probe.await("idle", idle+time.Minute)
	again := probe.do(map[string]any{"id": "after idle", "step": "call", "method": "LoadContext", "scope": "unary"})
	reused := nextSeen(t, bridge)
	if again["outcome"] != "answer" || reused.peer != first.peer || connections.counts() != before || before != [2]int{1, 0} {
		t.Fatalf("after %d keepalive times the call ended %v from %s over connections %v (before %v); want an answer over the first connection %s, never ended",
			idleKeepaliveTimes, again, reused.peer, connections.counts(), before, first.peer)
	}
}

const idleKeepaliveTimes = 5

func drainSeen(bridge *probedBridge) {
	for {
		select {
		case <-bridge.seen:
		default:
			return
		}
	}
}
