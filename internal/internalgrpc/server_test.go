package internalgrpc

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/internalgrpc/auth"
	"github.com/tetral-ai/tetral/internal/roletoken"
	"github.com/tetral-ai/tetral/internal/workload"
	"github.com/tetral-ai/tetral/internal/workload/workloadtest"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthv1 "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/emptypb"
)

func newTestLogger(t *testing.T, buffer *bytes.Buffer) *slog.Logger {
	return workloadtest.Logger(t, buffer, "test-service", "")
}

func assertNothingAboveDebug(t *testing.T, output string) {
	t.Helper()
	for _, level := range []string{`"level":"INFO"`, `"level":"WARN"`, `"level":"ERROR"`} {
		if strings.Contains(output, level) {
			t.Fatalf("gRPC boundary wrote a record above DEBUG: %s", output)
		}
	}
}

const testMethod = "/tetral.test.v1.TestService/Call"

func TestInternalGRPCRegistersCallbackAndHealthService(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer func() { _ = listener.Close() }()
	var called bool
	server, err := NewServer(Config{
		ServiceName:   "test-service",
		Authenticator: &allowingAuthenticator{}, MethodAuthorizer: allowEveryMethod,
		Listener: listener,
		Register: func(server *grpc.Server) {
			called = true
			registerTestService(server, func(context.Context) error { return nil })
		},
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	if !called {
		t.Fatal("registration callback was not called")
	}
	if _, ok := server.GetServiceInfo()["grpc.health.v1.Health"]; !ok {
		t.Fatal("gRPC health service was not registered")
	}
}

func TestOnlyRunBindsAListener(t *testing.T) {
	binds := 0
	cfg := Config{
		ServiceName:   "test-service",
		Authenticator: &allowingAuthenticator{}, MethodAuthorizer: allowEveryMethod,
		Register: func(*grpc.Server) {},
		Listen: func(network, address string) (net.Listener, error) {
			binds++
			return net.Listen(network, "127.0.0.1:0")
		},
	}
	if _, err := NewServer(cfg); err != nil {
		t.Fatal(err)
	}
	if binds != 0 {
		t.Fatalf("NewServer bound %d listeners", binds)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cfg.OnServing = cancel
	if err := Run(ctx, cfg); err != nil {
		t.Fatal(err)
	}
	if binds != 1 {
		t.Fatalf("Run bound %d listeners; want 1", binds)
	}
}

func TestInternalGRPCRecordsHandlerFailuresOnlyAtDebug(t *testing.T) {
	for _, code := range []codes.Code{codes.Internal, codes.ResourceExhausted} {
		var buffer bytes.Buffer
		client, cleanup := newInternalGRPCClient(t, Config{
			ServiceName:   "test-service",
			Authenticator: &allowingAuthenticator{}, MethodAuthorizer: allowEveryMethod,
			Logger:  newTestLogger(t, &buffer),
			Metrics: workload.NewGRPCMetrics("agent-controller"),
			Register: func(server *grpc.Server) {
				registerTestService(server, func(context.Context) error { return status.Error(code, "handler failed") })
			},
		})
		ctx := metadata.NewOutgoingContext(context.Background(), metadata.Pairs("authorization", "Bearer token"))
		err := client.Invoke(ctx, testMethod, &emptypb.Empty{}, &emptypb.Empty{})
		output := buffer.String()
		cleanup()
		if status.Code(err) != code {
			t.Fatalf("call error = %v; want %s", err, code)
		}
		if !strings.Contains(output, `"grpc.code":"`+code.String()+`"`) || !strings.Contains(output, `"error.code":"`+StatusCodeName(code)+`"`) ||
			!strings.Contains(output, `"error.message":"rpc error: code = `+code.String()+` desc = handler failed"`) {
			t.Fatalf("no DEBUG call record with its code and cause for %s: %s", code, output)
		}
		assertNothingAboveDebug(t, output)
	}
}

func TestInternalGRPCAuthenticatesBeforeDispatchAndLogsSafely(t *testing.T) {
	var buffer bytes.Buffer
	metrics := workload.NewGRPCMetrics("agent-controller")
	dispatches := 0
	client, cleanup := newInternalGRPCClient(t, Config{
		ServiceName:   "test-service",
		Authenticator: &allowingAuthenticator{}, MethodAuthorizer: allowEveryMethod,
		Logger:  newTestLogger(t, &buffer),
		Metrics: metrics,
		Register: func(server *grpc.Server) {
			registerTestService(server, func(ctx context.Context) error {
				dispatches++
				identity, ok := auth.IdentityFromContext(ctx)
				if !ok || string(identity.Role) != "runtime" {
					t.Fatalf("identity = %#v ok=%v; want runtime/agent", identity, ok)
				}
				return status.Error(codes.Unimplemented, "not implemented")
			})
		},
	})
	defer cleanup()

	err := client.Invoke(context.Background(), testMethod, &emptypb.Empty{}, &emptypb.Empty{})
	if status.Code(err) != codes.Unauthenticated {
		t.Fatalf("unauthenticated call error = %v; want Unauthenticated", err)
	}
	if dispatches != 0 {
		t.Fatal("handler dispatched before auth")
	}

	ctx := metadata.NewOutgoingContext(context.Background(), metadata.Pairs("authorization", "Bearer secret-token-sentinel"))
	err = client.Invoke(ctx, testMethod, &emptypb.Empty{}, &emptypb.Empty{})
	if status.Code(err) != codes.Unimplemented {
		t.Fatalf("authenticated call error = %v; want Unimplemented", err)
	}
	if dispatches != 1 {
		t.Fatalf("dispatches = %d; want 1", dispatches)
	}
	logOutput := buffer.String()
	if strings.Contains(logOutput, "secret-token-sentinel") {
		t.Fatalf("gRPC boundary log leaked bearer token: %s", logOutput)
	}
	for _, want := range []string{
		`"msg":"internal.grpc.request"`,
		`"operation":"internal.grpc.request"`,
		`"event.kind":"grpc_request"`,
		`"component":"internal-grpc"`,
		`"grpc.method":"` + testMethod + `"`,
		`"grpc.code":"Unimplemented"`,
		`"caller.role":"runtime"`,
		`"retryable":false`,
		`"terminal":true`,
		`"error.class":"grpc_error"`,
		`"error.code":"unimplemented"`,
		`"error.message":"rpc error: code = Unimplemented desc = not implemented"`,
		`"error.message_safe":"internal gRPC request failed"`,
		`"duration.ms":`,
	} {
		if !strings.Contains(logOutput, want) {
			t.Fatalf("gRPC boundary log missing %s: %s", want, logOutput)
		}
	}
	assertNothingAboveDebug(t, logOutput)
	assertGRPCMetricCount(t, metrics, testMethod, codes.Unauthenticated.String(), 1)
	assertGRPCMetricCount(t, metrics, testMethod, codes.Unimplemented.String(), 1)
}

func TestInternalGRPCOKBoundaryLogOmitsFailureClassification(t *testing.T) {
	var buffer bytes.Buffer
	client, cleanup := newInternalGRPCClient(t, Config{
		ServiceName:   "test-service",
		Authenticator: &allowingAuthenticator{}, MethodAuthorizer: allowEveryMethod,
		Logger: newTestLogger(t, &buffer),
		Register: func(server *grpc.Server) {
			registerTestService(server, func(context.Context) error { return nil })
		},
	})
	defer cleanup()

	ctx := metadata.NewOutgoingContext(context.Background(), metadata.Pairs("authorization", "Bearer ok-token"))
	if err := client.Invoke(ctx, testMethod, &emptypb.Empty{}, &emptypb.Empty{}); err != nil {
		t.Fatalf("authenticated OK call: %v", err)
	}
	logOutput := buffer.String()
	for _, want := range []string{
		`"msg":"internal.grpc.request"`,
		`"operation":"internal.grpc.request"`,
		`"event.kind":"grpc_request"`,
		`"component":"internal-grpc"`,
		`"grpc.method":"` + testMethod + `"`,
		`"grpc.code":"OK"`,
		`"caller.role":"runtime"`,
		`"duration.ms":`,
	} {
		if !strings.Contains(logOutput, want) {
			t.Fatalf("OK gRPC boundary log missing %s: %s", want, logOutput)
		}
	}
	for _, forbidden := range []string{`"retryable":`, `"terminal":`, `"error.class":`, `"error.code":`, `"error.message_safe":`} {
		if strings.Contains(logOutput, forbidden) {
			t.Fatalf("OK gRPC boundary log contains failure field %s: %s", forbidden, logOutput)
		}
	}
}

func TestInternalGRPCAuthorizesMethodBeforeDispatchAndLogsSafely(t *testing.T) {
	var buffer bytes.Buffer
	dispatches := 0
	client, cleanup := newInternalGRPCClient(t, Config{
		ServiceName:   "test-service",
		Authenticator: &allowingAuthenticator{},
		Logger:        newTestLogger(t, &buffer),
		MethodAuthorizer: func(identity auth.Identity, method string) error {
			if string(identity.Role) != "runtime" {
				t.Fatalf("identity = %s; want runtime/agent", string(identity.Role))
			}
			if method != testMethod {
				t.Fatalf("method = %s; want %s", method, testMethod)
			}
			return status.Error(codes.PermissionDenied, "method not allowed")
		},
		Register: func(server *grpc.Server) {
			registerTestService(server, func(context.Context) error {
				dispatches++
				return nil
			})
		},
	})
	defer cleanup()

	ctx := metadata.NewOutgoingContext(context.Background(), metadata.Pairs("authorization", "Bearer secret-token-sentinel"))
	err := client.Invoke(ctx, testMethod, &emptypb.Empty{}, &emptypb.Empty{})
	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("authorized call error = %v; want PermissionDenied", err)
	}
	if dispatches != 0 {
		t.Fatalf("dispatches = %d; want 0", dispatches)
	}
	logOutput := buffer.String()
	if strings.Contains(logOutput, "secret-token-sentinel") {
		t.Fatalf("gRPC boundary log leaked bearer token: %s", logOutput)
	}
	for _, want := range []string{
		`"msg":"internal.grpc.request"`,
		`"operation":"internal.grpc.request"`,
		`"event.kind":"grpc_request"`,
		`"component":"internal-grpc"`,
		`"grpc.method":"` + testMethod + `"`,
		`"grpc.code":"PermissionDenied"`,
		`"caller.role":"runtime"`,
		`"retryable":false`,
		`"terminal":true`,
		`"error.class":"grpc_error"`,
		`"error.code":"permission_denied"`,
		`"error.message":"rpc error: code = PermissionDenied desc = method not allowed"`,
		`"error.message_safe":"internal gRPC request failed"`,
	} {
		if !strings.Contains(logOutput, want) {
			t.Fatalf("gRPC boundary log missing %s: %s", want, logOutput)
		}
	}
	assertNothingAboveDebug(t, logOutput)
}

func TestInternalGRPCAuthenticatesStreamingHealthWatch(t *testing.T) {
	client, cleanup := newInternalGRPCClient(t, Config{
		ServiceName:   "test-service",
		Authenticator: &allowingAuthenticator{}, MethodAuthorizer: allowEveryMethod,
		Register: func(server *grpc.Server) {
			registerTestService(server, func(context.Context) error { return nil })
		},
	})
	defer cleanup()
	healthClient := healthv1.NewHealthClient(client)

	stream, err := healthClient.Watch(context.Background(), &healthv1.HealthCheckRequest{})
	if err == nil {
		_, err = stream.Recv()
	}
	if status.Code(err) != codes.Unauthenticated {
		t.Fatalf("unauthenticated health Watch error = %v; want Unauthenticated", err)
	}

	ctx := metadata.NewOutgoingContext(context.Background(), metadata.Pairs("authorization", "Bearer health-token"))
	stream, err = healthClient.Watch(ctx, &healthv1.HealthCheckRequest{})
	if err != nil {
		t.Fatalf("authenticated health Watch: %v", err)
	}
	response, err := stream.Recv()
	if err != nil {
		t.Fatalf("authenticated health Watch Recv: %v", err)
	}
	if response.GetStatus() != healthv1.HealthCheckResponse_SERVING {
		t.Fatalf("health Watch status = %s; want SERVING", response.GetStatus())
	}
}

func TestInternalGRPCRecoveryCoversAuthenticatorPanics(t *testing.T) {
	var buffer bytes.Buffer
	client, cleanup := newInternalGRPCClient(t, Config{
		ServiceName:   "test-service",
		Authenticator: panicAuthenticator{}, MethodAuthorizer: allowEveryMethod,
		Logger: newTestLogger(t, &buffer),
		Register: func(server *grpc.Server) {
			registerTestService(server, func(context.Context) error { return nil })
		},
	})
	defer cleanup()

	ctx := metadata.NewOutgoingContext(context.Background(), metadata.Pairs("authorization", "Bearer panic-token-sentinel"))
	err := client.Invoke(ctx, testMethod, &emptypb.Empty{}, &emptypb.Empty{})
	if status.Code(err) != codes.Internal {
		t.Fatalf("panic auth error = %v; want Internal", err)
	}
	logOutput := buffer.String()
	if strings.Contains(logOutput, "panic-token-sentinel") {
		t.Fatalf("recovery log leaked bearer token: %s", logOutput)
	}
	for _, want := range []string{
		`"msg":"internal.grpc.recovered"`,
		`"operation":"internal.grpc.request"`,
		`"event.kind":"panic"`,
		`"component":"internal-grpc"`,
		`"grpc.method":"` + testMethod + `"`,
		`"grpc.code":"Internal"`,
		`"duration.ms":`,
		`"retryable":false`,
		`"terminal":true`,
		`"error.class":"panic"`,
		`"error.code":"internal_error"`,
		`"error.message":"panic: auth panic with raw token material"`,
		`"error.message_safe":"internal gRPC error"`,
	} {
		if !strings.Contains(logOutput, want) {
			t.Fatalf("recovery log missing %s: %s", want, logOutput)
		}
	}
}

func TestInternalGRPCHealthReportsNotServingBeforeGracefulStopCompletes(t *testing.T) {
	listener := bufconn.Listen(1024 * 1024)
	releaseHandler := make(chan struct{})
	handlerStarted := make(chan struct{})
	var startedOnce sync.Once
	runCtx, cancelRun := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() {
		runDone <- Run(runCtx, Config{
			ServiceName:   "test-service",
			Authenticator: &allowingAuthenticator{}, MethodAuthorizer: allowEveryMethod,
			Listener: listener,
			Register: func(server *grpc.Server) {
				registerTestService(server, func(ctx context.Context) error {
					startedOnce.Do(func() { close(handlerStarted) })
					select {
					case <-releaseHandler:
					case <-ctx.Done():
					}
					return nil
				})
			},
		})
	}()

	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer func() { _ = conn.Close() }()

	authCtx := metadata.NewOutgoingContext(context.Background(), metadata.Pairs("authorization", "Bearer health-token"))

	watchStream, err := healthv1.NewHealthClient(conn).Watch(authCtx, &healthv1.HealthCheckRequest{})
	if err != nil {
		t.Fatalf("health Watch: %v", err)
	}
	first, err := watchStream.Recv()
	if err != nil || first.GetStatus() != healthv1.HealthCheckResponse_SERVING {
		t.Fatalf("initial health status = %v err=%v; want SERVING", first.GetStatus(), err)
	}

	callDone := make(chan error, 1)
	go func() {
		callDone <- conn.Invoke(authCtx, testMethod, &emptypb.Empty{}, &emptypb.Empty{})
	}()
	select {
	case <-handlerStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("in-flight handler did not start")
	}

	cancelRun()
	for {
		next, recvErr := watchStream.Recv()
		if recvErr != nil {
			t.Fatalf("health Watch Recv during drain: %v", recvErr)
		}
		if next.GetStatus() == healthv1.HealthCheckResponse_NOT_SERVING {
			break
		}
	}

	select {
	case err := <-callDone:
		t.Fatalf("in-flight call completed before release; GracefulStop already finished: %v", err)
	default:
	}

	close(releaseHandler)
	if err := <-callDone; err != nil {
		t.Fatalf("in-flight call error after release: %v", err)
	}

	_ = conn.Close()
	select {
	case err := <-runDone:
		if err != nil {
			t.Fatalf("Run returned error: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Run did not return after drain completed")
	}
}

func TestALongWaitEndsUnavailableWhenTheDrainBeginsAndDoesNotHoldTheDrain(t *testing.T) {
	t.Parallel()
	listener := bufconn.Listen(1024 * 1024)
	waiting := make(chan struct{})
	var once sync.Once
	runCtx, cancelRun := context.WithCancel(context.Background())
	defer cancelRun()
	runDone := make(chan error, 1)
	go func() {
		runDone <- Run(runCtx, Config{
			ServiceName:   "test-service",
			Authenticator: &allowingAuthenticator{}, MethodAuthorizer: allowEveryMethod,
			Listener:        listener,
			ShutdownTimeout: time.Minute,
			LongWaits:       []string{testMethod},
			Register: func(server *grpc.Server) {
				registerTestService(server, func(ctx context.Context) error {
					once.Do(func() { close(waiting) })
					<-ctx.Done()
					return status.FromContextError(ctx.Err()).Err()
				})
			},
		})
	}()
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	authCtx := metadata.NewOutgoingContext(context.Background(), metadata.Pairs("authorization", "Bearer wait-token"))
	callDone := make(chan error, 1)
	go func() { callDone <- conn.Invoke(authCtx, testMethod, &emptypb.Empty{}, &emptypb.Empty{}) }()
	select {
	case <-waiting:
	case <-time.After(5 * time.Second):
		t.Fatal("the long wait did not start within 5 seconds")
	}
	cancelRun()
	select {
	case err := <-callDone:
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("the long wait ended with %v; want UNAVAILABLE", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the long wait was still open 10 seconds after the drain began; want it ended when the drain begins")
	}
	select {
	case err := <-runDone:
		if err != nil {
			t.Fatalf("Run returned %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the drain was still open 10 seconds after the long wait ended")
	}
}

func newInternalGRPCClient(t *testing.T, cfg Config) (*grpc.ClientConn, func()) {
	t.Helper()
	listener := bufconn.Listen(1024 * 1024)
	cfg.Listener = listener
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- Run(ctx, cfg)
	}()
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) {
			return listener.Dial()
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	cleanup := func() {
		_ = conn.Close()
		cancel()
		err := <-done
		if err != nil && !strings.Contains(err.Error(), "closed") {
			t.Fatalf("Run returned error: %v", err)
		}
	}
	return conn, cleanup
}

type allowingAuthenticator struct{}

func (a *allowingAuthenticator) Authenticate(context.Context, string) (auth.Identity, error) {
	return auth.Identity{Role: roletoken.RoleRuntime}, nil
}

type panicAuthenticator struct{}

func (panicAuthenticator) Authenticate(context.Context, string) (auth.Identity, error) {
	panic("auth panic with raw token material")
}

type testService interface{}

func registerTestService(server *grpc.Server, handler func(context.Context) error) {
	server.RegisterService(&grpc.ServiceDesc{
		ServiceName: "tetral.test.v1.TestService",
		HandlerType: (*testService)(nil),
		Methods: []grpc.MethodDesc{{
			MethodName: "Call",
			Handler: func(_ any, ctx context.Context, decode func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
				request := &emptypb.Empty{}
				if err := decode(request); err != nil {
					return nil, err
				}
				call := func(ctx context.Context, _ any) (any, error) {
					return &emptypb.Empty{}, handler(ctx)
				}
				if interceptor == nil {
					return call(ctx, request)
				}
				return interceptor(ctx, request, &grpc.UnaryServerInfo{FullMethod: testMethod}, call)
			},
		}},
	}, struct{}{})
}

func assertGRPCMetricCount(t *testing.T, metrics *workload.GRPCMetrics, method string, code string, want float64) {
	t.Helper()
	collected, err := metrics.Collector()(context.Background())
	if err != nil {
		t.Fatalf("collect gRPC metrics: %v", err)
	}
	for _, metric := range collected {
		if metric.Name != "grpc_server_request_duration_seconds_count" || metric.Value != want {
			continue
		}
		if hasMetricLabel(metric.Labels, "method", method) && hasMetricLabel(metric.Labels, "code", code) {
			return
		}
	}
	t.Fatalf("missing grpc_server_request_duration_seconds_count for method=%s code=%s value=%g in %+v", method, code, want, collected)
}

func hasMetricLabel(labels []workload.MetricLabel, name string, value string) bool {
	for _, label := range labels {
		if label.Name == name && label.Value == value {
			return true
		}
	}
	return false
}

var _ io.Writer = (*bytes.Buffer)(nil)

func TestHealthyAuthenticatedRPCsAreQuietAtDefaultLevel(t *testing.T) {
	var buffer bytes.Buffer
	client, cleanup := newInternalGRPCClient(t, Config{ServiceName: "test-service", Authenticator: &allowingAuthenticator{}, MethodAuthorizer: allowEveryMethod, Logger: workload.NewLogger(&buffer, "test-service", "test", "unit"), Register: func(server *grpc.Server) { registerTestService(server, func(context.Context) error { return nil }) }})
	defer cleanup()
	ctx := metadata.NewOutgoingContext(context.Background(), metadata.Pairs("authorization", "Bearer ok-token"))
	for n := 0; n < 1000; n++ {
		if err := client.Invoke(ctx, testMethod, &emptypb.Empty{}, &emptypb.Empty{}); err != nil {
			t.Fatalf("healthy RPC %d: %v", n, err)
		}
	}
	if buffer.Len() != 0 {
		t.Fatalf("healthy RPC chatter at default Info: %s", buffer.String())
	}
}

func TestInternalGRPCForcedStopJoinsAfterCancellationBudget(t *testing.T) {
	for _, scenario := range []struct {
		name                     string
		overrun, listenerFailure bool
	}{
		{name: "within_budget"},
		{name: "budget_exhausted", overrun: true},
		{name: "listener_failed", overrun: true, listenerFailure: true},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			listener := bufconn.Listen(1024 * 1024)
			entered, cancelled, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
			var releaseOnce sync.Once
			releaseHandler := func() { releaseOnce.Do(func() { close(release) }) }
			ctx, cancel := context.WithCancel(context.Background())
			finished := make(chan struct{})
			var runErr error
			observation := &joinBudgetLogWriter{reported: make(chan struct{})}
			joinBudget := time.Second
			if scenario.overrun {
				joinBudget = 10 * time.Millisecond
			}
			go func() {
				runErr = Run(ctx, Config{
					ServiceName: "test-forced-join", Authenticator: &allowingAuthenticator{}, MethodAuthorizer: allowEveryMethod, Listener: listener,
					ShutdownTimeout: 5 * time.Millisecond, CancelJoinTimeout: joinBudget,
					Logger: workload.NewLogger(observation, "test-forced-join", "test", "unit"),
					Register: func(server *grpc.Server) {
						registerTestService(server, func(ctx context.Context) error {
							close(entered)
							<-ctx.Done()
							close(cancelled)
							<-release
							return ctx.Err()
						})
					},
				})
				close(finished)
			}()
			defer func() { cancel(); releaseHandler(); <-finished }()
			conn, err := grpc.NewClient("passthrough:///bufnet",
				grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }),
				grpc.WithTransportCredentials(insecure.NewCredentials()))
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = conn.Close() }()
			callCtx, cancelCall := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancelCall()
			authCtx := metadata.NewOutgoingContext(callCtx, metadata.Pairs("authorization", "Bearer join-fixture"))
			callFinished := make(chan struct{})
			go func() { _ = conn.Invoke(authCtx, testMethod, &emptypb.Empty{}, &emptypb.Empty{}); close(callFinished) }()
			defer func() { cancelCall(); <-callFinished }()
			await := func(ch <-chan struct{}, boundary string) {
				t.Helper()
				select {
				case <-ch:
				case <-time.After(3 * time.Second):
					t.Fatalf("missing %s", boundary)
				}
			}
			await(entered, "handler admission")
			if scenario.listenerFailure {
				if err := listener.Close(); err != nil {
					t.Fatal(err)
				}
			} else {
				cancel()
			}
			await(cancelled, "forced handler cancellation")
			if scenario.overrun {
				await(observation.reported, "configured join budget observation")
				select {
				case <-finished:
					t.Fatalf("server released handler ownership before join: %v", runErr)
				case <-time.After(20 * time.Millisecond):
				}
			}
			releaseHandler()
			await(finished, "joined server")
			if scenario.overrun && !errors.Is(runErr, ErrCancelJoinTimeout) {
				t.Fatalf("join result = %v", runErr)
			}
			if !scenario.overrun && runErr != nil {
				t.Fatalf("within-budget join = %v", runErr)
			}
		})
	}
}

type joinBudgetLogWriter struct {
	reported chan struct{}
	once     sync.Once
}

func (w *joinBudgetLogWriter) Write(p []byte) (int, error) {
	if bytes.Contains(p, []byte(`"error.code":"cancellation_join_timeout"`)) && bytes.Contains(p, []byte(`"error.message":"handlers still running when the cancellation budget ended"`)) {
		w.once.Do(func() { close(w.reported) })
	}
	return len(p), nil
}

func allowEveryMethod(auth.Identity, string) error { return nil }
