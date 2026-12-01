package jobrunner

import (
	"context"
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	agentruntimev1 "github.com/tetral-ai/tetral/services/agent-runtime/gen/tetral/agent_runtime/v1"
)

type policyRuntimeServer struct {
	agentruntimev1.UnimplementedAgentRuntimeServiceServer
}

var runtimeCommandTimeoutKeys = map[string]string{
	"TETRAL_RUNTIME_ACCEPT_INPUT_TIMEOUT_MS":              "AcceptInput",
	"TETRAL_RUNTIME_RECOVER_THREAD_TIMEOUT_MS":            "RecoverThread",
	"TETRAL_RUNTIME_ACCEPT_AGENT_MAIL_TIMEOUT_MS":         "AcceptAgentMail",
	"TETRAL_RUNTIME_ACCEPT_TASK_NOTIFICATION_TIMEOUT_MS":  "AcceptTaskNotification",
	"TETRAL_RUNTIME_INTERRUPT_TIMEOUT_MS":                 "Interrupt",
	"TETRAL_RUNTIME_RESOLVE_TOOL_CONFIRMATION_TIMEOUT_MS": "ResolveToolConfirmation",
	"TETRAL_RUNTIME_APPLY_RUNTIME_CONFIG_TIMEOUT_MS":      "ApplyRuntimeConfig",
	"TETRAL_RUNTIME_CLEANUP_SESSION_TIMEOUT_MS":           "CleanupSession",
	"TETRAL_RUNTIME_ACCEPT_NON_STARTING_INPUT_TIMEOUT_MS": "AcceptNonStartingInput",
}

func TestRuntimeCommandPolicyAndRetainedChannel(t *testing.T) {
	p, err := RuntimeCommandPolicyFromEnv(func(key string) string {
		if _, ok := runtimeCommandTimeoutKeys[key]; ok {
			return "25"
		}
		return ""
	})
	if err != nil {
		t.Fatal(err)
	}
	methods := agentruntimev1.File_tetral_agent_runtime_v1_agent_runtime_proto.Services().ByName("AgentRuntimeService").Methods()
	if methods.Len() != len(p.methods()) {
		t.Fatalf("unclassified command descriptor count %d != %d", methods.Len(), len(p.methods()))
	}
	for i := 0; i < methods.Len(); i++ {
		name := string(methods.Get(i).Name())
		if timeout, err := p.timeout(name); err != nil || timeout != 25*time.Millisecond {
			t.Fatalf("method %s not mapped to parsed timer: %s/%v", name, timeout, err)
		}
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	counts := map[string]int{}
	deadlineLimit := 25 * time.Millisecond
	exits := make(chan struct{}, 16)
	server := grpc.NewServer(grpc.UnaryInterceptor(func(ctx context.Context, _ any, info *grpc.UnaryServerInfo, _ grpc.UnaryHandler) (any, error) {
		mu.Lock()
		counts[info.FullMethod]++
		limit := deadlineLimit
		mu.Unlock()
		deadline, ok := ctx.Deadline()
		if remaining := time.Until(deadline); !ok || remaining > limit {
			t.Errorf("actual RPC lost the shorter of its parsed attempt timer and caller deadline (%s): %s has deadline=%t remaining=%s", limit, info.FullMethod, ok, remaining)
		}
		<-ctx.Done()
		exits <- struct{}{}

		return nil, status.Error(codes.DeadlineExceeded, "fixture observed attempt deadline")
	}))
	agentruntimev1.RegisterAgentRuntimeServiceServer(server, &policyRuntimeServer{})
	joined := make(chan struct{})
	go func() { defer close(joined); _ = server.Serve(listener) }()
	t.Cleanup(func() { server.Stop(); _ = listener.Close(); <-joined })
	_, portText, _ := net.SplitHostPort(listener.Addr().String())
	port, _ := strconv.Atoi(portText)
	client := NewRuntimeCommandClient(testJobRunnerCredentials(t))
	client.Policy = p
	t.Cleanup(func() { _ = client.Close() })
	target := RuntimeTarget{Address: net.JoinHostPort("127.0.0.1", strconv.Itoa(port))}
	calls := []func(context.Context) error{
		func(ctx context.Context) error {
			_, err := client.AcceptInput(ctx, target, &agentruntimev1.AcceptInputRequest{})
			return err
		},
		func(ctx context.Context) error {
			_, err := client.RecoverThread(ctx, target, &agentruntimev1.RecoverThreadRequest{})
			return err
		},
		func(ctx context.Context) error {
			_, err := client.AcceptAgentMail(ctx, target, &agentruntimev1.AcceptAgentMailRequest{})
			return err
		},
		func(ctx context.Context) error {
			_, err := client.AcceptTaskNotification(ctx, target, &agentruntimev1.AcceptTaskNotificationRequest{})
			return err
		},
		func(ctx context.Context) error {
			_, err := client.Interrupt(ctx, target, &agentruntimev1.InterruptRequest{})
			return err
		},
		func(ctx context.Context) error {
			_, err := client.ResolveToolConfirmation(ctx, target, &agentruntimev1.ResolveToolConfirmationRequest{})
			return err
		},
		func(ctx context.Context) error {
			_, err := client.ApplyRuntimeConfig(ctx, target, &agentruntimev1.ApplyRuntimeConfigRequest{})
			return err
		},
		func(ctx context.Context) error {
			_, err := client.CleanupSession(ctx, target, &agentruntimev1.CleanupSessionRequest{})
			return err
		},
	}
	for _, call := range calls {
		if err := call(context.Background()); status.Code(err) != codes.DeadlineExceeded {
			t.Fatalf("actual parsed attempt deadline: %v", err)
		}
		select {
		case <-exits:
		case <-time.After(time.Second):
			t.Fatal("RPC server context did not exit")
		}
	}
	mu.Lock()
	deadlineLimit = 5 * time.Millisecond
	mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Millisecond)
	defer cancel()
	if err := calls[0](ctx); status.Code(err) != codes.DeadlineExceeded {
		t.Fatalf("earlier caller deadline: %v", err)
	}
	select {
	case <-exits:
	case <-time.After(time.Second):
		t.Fatal("earlier caller did not cancel actual RPC")
	}
	mu.Lock()
	for method, count := range counts {
		want := 1
		if strings.HasSuffix(method, "/AcceptInput") {
			want = 2
		}
		if count != want {
			t.Errorf("method %s generically retried: %d", method, count)
		}
	}
	mu.Unlock()
	if len(client.channels) != 1 {
		t.Fatalf("direct target did not retain one channel: %d", len(client.channels))
	}
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
	if err := calls[0](context.Background()); err == nil {
		t.Fatal("closed client reopened a command channel")
	}
}

func TestRuntimeCommandClientDefaultInterruptDeadline(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	remaining := make(chan time.Duration, 1)
	server := grpc.NewServer(grpc.UnaryInterceptor(func(ctx context.Context, _ any, _ *grpc.UnaryServerInfo, _ grpc.UnaryHandler) (any, error) {
		deadline, ok := ctx.Deadline()
		if !ok {
			remaining <- 0
		} else {
			remaining <- time.Until(deadline)
		}
		return &agentruntimev1.InterruptResponse{}, nil
	}))
	agentruntimev1.RegisterAgentRuntimeServiceServer(server, &policyRuntimeServer{})
	joined := make(chan struct{})
	go func() { defer close(joined); _ = server.Serve(listener) }()
	t.Cleanup(func() { server.Stop(); _ = listener.Close(); <-joined })
	_, portText, _ := net.SplitHostPort(listener.Addr().String())
	port, _ := strconv.Atoi(portText)
	client := NewRuntimeCommandClient(testJobRunnerCredentials(t))
	t.Cleanup(func() { _ = client.Close() })
	if _, err := client.Interrupt(context.Background(), RuntimeTarget{Address: net.JoinHostPort("127.0.0.1", strconv.Itoa(port))}, &agentruntimev1.InterruptRequest{}); err != nil {
		t.Fatal(err)
	}
	if got := <-remaining; got <= 29*time.Second || got > 30*time.Second {
		t.Fatalf("default Interrupt attempt deadline=%s want about 30s", got)
	}
}
