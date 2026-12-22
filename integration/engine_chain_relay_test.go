package integration

import (
	"context"
	"errors"
	"io"
	"net"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/encoding"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/tetral-ai/tetral/internal/sessionrpc"
)

type relayedFrame struct{ data []byte }

type relayCodec struct{}

func (relayCodec) Marshal(value any) ([]byte, error) {
	frame, ok := value.(*relayedFrame)
	if !ok {
		return nil, errors.New("the relay sends frames only")
	}
	return frame.data, nil
}

func (relayCodec) Unmarshal(data []byte, value any) error {
	frame, ok := value.(*relayedFrame)
	if !ok {
		return errors.New("the relay receives frames only")
	}
	frame.data = append([]byte(nil), data...)
	return nil
}

func (relayCodec) Name() string { return "proto" }

var _ encoding.Codec = relayCodec{} //nolint:staticcheck

type relayedCall struct {
	method      string
	request     []byte
	answers     [][]byte
	code        codes.Code
	ended       bool
	sendStarted time.Time
	began       time.Time
	closed      time.Time
	allowed     time.Duration
}

type holdPoint int

const (
	beforeTheCall holdPoint = iota
	beforeItsAnswer
)

type heldCall struct {
	t        *testing.T
	method   string
	point    holdPoint
	matches  func(request []byte) bool
	arrived  chan struct{}
	verdict  chan bool
	every    bool
	opened   chan struct{}
	taken    bool
	decided  sync.Once
	arriving sync.Once
	ahead    func(request []byte)
	call     *relayedCall
	at       time.Time
}

func (h *heldCall) await(limit time.Duration) {
	h.t.Helper()
	select {
	case <-h.arrived:
	case <-time.After(limit):
		h.t.Fatalf("no call of %s reached its hold within %s", h.method, limit)
	}
}

func (h *heldCall) release() {
	h.decided.Do(func() {
		h.verdict <- true
		close(h.opened)
	})
}

func (h *heldCall) takes(method string, request []byte) bool {
	if h.method != method || h.taken && !h.every || h.matches != nil && !h.matches(request) {
		return false
	}
	select {
	case <-h.opened:
		return !h.every
	default:
		return true
	}
}

func (h *heldCall) lose() { h.decided.Do(func() { h.verdict <- false }) }

type relay struct {
	t       *testing.T
	address string
	conn    *grpc.ClientConn

	mu           sync.Mutex
	calls        []*relayedCall
	holds        []*heldCall
	rewrites     map[string]func(request []byte) []byte
	doors        map[string]func(request []byte) <-chan struct{}
	headersFirst bool
}

func (r *relay) passesWhenOpened(method string, door func(request []byte) <-chan struct{}) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.doors == nil {
		r.doors = map[string]func(request []byte) <-chan struct{}{}
	}
	r.doors[method] = door
}

func (r *relay) rewrite(method string, change func(request []byte) []byte) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.rewrites == nil {
		r.rewrites = map[string]func(request []byte) []byte{}
	}
	r.rewrites[method] = change
}

func newRelay(t *testing.T, target string) *relay {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	conn, err := grpc.NewClient(target, grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithConnectParams(grpc.ConnectParams{Backoff: backoff.Config{BaseDelay: 10 * time.Millisecond, Multiplier: 1, MaxDelay: 10 * time.Millisecond}, MinConnectTimeout: 20 * time.Second}),
		grpc.WithDefaultCallOptions(grpc.ForceCodec(relayCodec{}), grpc.MaxCallRecvMsgSize(sessionrpc.MaxAgentControllerGRPCMessageBytes), grpc.MaxCallSendMsgSize(sessionrpc.MaxAgentControllerGRPCMessageBytes))) //nolint:staticcheck
	if err != nil {
		t.Fatal(err)
	}
	r := &relay{t: t, address: listener.Addr().String(), conn: conn}
	server := grpc.NewServer(grpc.UnknownServiceHandler(r.serve), grpc.ForceServerCodec(relayCodec{}), //nolint:staticcheck
		grpc.MaxRecvMsgSize(sessionrpc.MaxAgentControllerGRPCMessageBytes), grpc.MaxSendMsgSize(sessionrpc.MaxAgentControllerGRPCMessageBytes))
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() {
		r.mu.Lock()
		holds := r.holds
		r.mu.Unlock()
		for _, hold := range holds {
			hold.lose()
		}
		server.Stop()
		_ = conn.Close()
	})
	return r
}

func (r *relay) hold(method string, point holdPoint, matches func(request []byte) bool) *heldCall {
	r.t.Helper()
	hold := &heldCall{t: r.t, method: method, point: point, matches: matches, arrived: make(chan struct{}), verdict: make(chan bool, 1), opened: make(chan struct{})}
	r.mu.Lock()
	r.holds = append(r.holds, hold)
	r.mu.Unlock()
	return hold
}

func (r *relay) holdAround(method string, point holdPoint, matches func(request []byte) bool, ahead func(request []byte)) *heldCall {
	r.t.Helper()
	hold := &heldCall{t: r.t, method: method, point: point, matches: matches, arrived: make(chan struct{}), verdict: make(chan bool, 1), opened: make(chan struct{}), ahead: ahead}
	r.mu.Lock()
	r.holds = append(r.holds, hold)
	r.mu.Unlock()
	return hold
}

func (r *relay) stateOf(hold *heldCall) (forwarded, ended bool, answers [][]byte) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if hold.call == nil {
		return false, false, nil
	}
	return !hold.call.sendStarted.IsZero(), hold.call.ended, append([][]byte(nil), hold.call.answers...)
}

func (r *relay) withdraw(hold *heldCall) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if hold.taken {
		return false
	}
	hold.taken = true
	r.holds = slices.DeleteFunc(r.holds, func(each *heldCall) bool { return each == hold })
	return true
}

func (r *relay) countOf(method string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	count := 0
	for _, call := range r.calls {
		if call.method == method {
			count++
		}
	}
	return count
}

func (h *heldCall) request() []byte {
	if h.call == nil {
		return nil
	}
	return h.call.request
}

func (r *relay) holdEvery(method string, matches func(request []byte) bool) *heldCall {
	r.t.Helper()
	hold := r.hold(method, beforeTheCall, matches)
	r.mu.Lock()
	hold.every = true
	r.mu.Unlock()
	return hold
}

func (v *conversation) reachTheScriptHostThroughARelay() *relay {
	v.c.t.Helper()
	toHost := newRelay(v.c.t, v.c.address(15))
	toHost.headersFirst = true
	v.settings = append(v.settings, "TETRAL_RUNTIME_SCRIPT_HOST_ADDR="+toHost.address)
	return toHost
}

func (r *relay) begin(ctx context.Context, method string, request []byte) (*relayedCall, *heldCall) {
	r.mu.Lock()
	defer r.mu.Unlock()
	call := &relayedCall{method: method, request: request, began: time.Now()}
	if deadline, ok := ctx.Deadline(); ok {
		call.allowed = deadline.Sub(call.began)
	}
	r.calls = append(r.calls, call)
	for _, hold := range r.holds {
		if hold.takes(method, request) {
			hold.taken = true
			if !hold.every {
				hold.call = call
			}
			return call, hold
		}
	}
	return call, nil
}

func (r *relay) held(ctx context.Context, hold *heldCall, point holdPoint) error {
	if hold == nil || hold.point != point {
		return nil
	}
	hold.arriving.Do(func() {
		hold.at = time.Now()
		close(hold.arrived)
	})
	select {
	case forwarded := <-hold.verdict:
		if !forwarded {
			return status.Error(codes.Unavailable, "the relay lost this call")
		}
		return nil
	case <-hold.opened:
		return nil
	case <-ctx.Done():
		return status.FromContextError(ctx.Err()).Err()
	}
}

func (r *relay) serve(_ any, stream grpc.ServerStream) error {
	full, _ := grpc.MethodFromServerStream(stream)
	method := full[strings.LastIndex(full, "/")+1:]
	ctx := stream.Context()
	if incoming, ok := metadata.FromIncomingContext(ctx); ok {
		ctx = metadata.NewOutgoingContext(ctx, incoming.Copy())
	}
	request := &relayedFrame{}
	if err := stream.RecvMsg(request); err != nil {
		return err
	}
	r.mu.Lock()
	change, door := r.rewrites[method], r.doors[method]
	r.mu.Unlock()
	if change != nil {
		request.data = change(request.data)
	}
	call, hold := r.begin(ctx, method, request.data)
	if hold != nil && hold.ahead != nil {
		hold.ahead(request.data)
	}
	end := func(err error) error {
		r.mu.Lock()
		call.code, call.ended, call.closed = status.Code(err), true, time.Now()
		r.mu.Unlock()
		return err
	}
	if door != nil {
		select {
		case <-door(request.data):
		case <-ctx.Done():
			return end(status.FromContextError(ctx.Err()).Err())
		}
	}
	if err := r.held(ctx, hold, beforeTheCall); err != nil {
		return end(err)
	}
	backend, err := r.conn.NewStream(ctx, &grpc.StreamDesc{ServerStreams: true, ClientStreams: true}, full)
	if err != nil {
		return end(err)
	}
	sendStarted := time.Now()
	if err := backend.SendMsg(request); err != nil {
		return end(err)
	}
	r.mu.Lock()
	call.sendStarted = sendStarted
	r.mu.Unlock()
	if err := backend.CloseSend(); err != nil {
		return end(err)
	}
	if r.headersFirst {
		if header, err := backend.Header(); err == nil {
			if err := stream.SendHeader(header); err != nil {
				return end(err)
			}
		}
	}
	for {
		answer := &relayedFrame{}
		err := backend.RecvMsg(answer)
		if errors.Is(err, io.EOF) {
			stream.SetTrailer(backend.Trailer())
			return end(nil)
		}
		if err != nil {
			if heldErr := r.held(ctx, hold, beforeItsAnswer); heldErr != nil {
				return end(heldErr)
			}
			return end(err)
		}
		r.mu.Lock()
		call.answers = append(call.answers, answer.data)
		first := len(call.answers) == 1
		r.mu.Unlock()
		if first {
			if err := r.held(ctx, hold, beforeItsAnswer); err != nil {
				return end(err)
			}
		}
		if err := stream.SendMsg(answer); err != nil {
			return end(err)
		}
	}
}

func (r *relay) callsOf(method string) []relayedCall {
	r.mu.Lock()
	defer r.mu.Unlock()
	var calls []relayedCall
	for _, call := range r.calls {
		if call.method == method {
			snapshot := *call
			snapshot.answers = slices.Clone(call.answers)
			calls = append(calls, snapshot)
		}
	}
	return calls
}

func (r *relay) callsNaming(text string) []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	var methods []string
	for _, call := range r.calls {
		if strings.Contains(string(call.request), text) {
			methods = append(methods, call.method)
		}
	}
	return methods
}

func decoded[M proto.Message](t *testing.T, data []byte, message M) M {
	t.Helper()
	if err := proto.Unmarshal(data, message); err != nil {
		t.Fatalf("a relayed message does not decode as %T: %v", message, err)
	}
	return message
}
