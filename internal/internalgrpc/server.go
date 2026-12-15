package internalgrpc

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"runtime/debug"
	"sync"
	"time"

	"github.com/tetral-ai/tetral/internal/internalgrpc/auth"
	"github.com/tetral-ai/tetral/internal/workload"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health"
	healthv1 "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

type Authenticator interface {
	Authenticate(context.Context, string) (auth.Identity, error)
}

type MethodAuthorizer func(auth.Identity, string) error

type Config struct {
	ServiceName           string
	DeploymentEnvironment string
	ServiceVersion        string
	ListenAddress         string
	ListenConfigKey       string
	Listener              net.Listener
	Listen                func(network string, address string) (net.Listener, error)
	Authenticator         Authenticator
	MethodAuthorizer      MethodAuthorizer
	Register              func(*grpc.Server)
	OnServing             func()
	ShutdownTimeout       time.Duration
	LongWaits             []string

	CancelJoinTimeout time.Duration
	Logger            *slog.Logger
	Metrics           *workload.GRPCMetrics
	ServerOptions     []grpc.ServerOption
}

var ErrCancelJoinTimeout = errors.New("internal grpc cancellation join exceeded its budget")

var errServerStopping = errors.New("the server is stopping")

type longWaits struct {
	methods  map[string]bool
	stopping context.Context
	stop     context.CancelFunc
}

func newLongWaits(methods []string) *longWaits {
	waits := &longWaits{methods: map[string]bool{}}
	for _, method := range methods {
		waits.methods[method] = true
	}
	waits.stopping, waits.stop = context.WithCancel(context.Background()) //nolint:gosec
	return waits
}

func (w *longWaits) interceptor() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if !w.methods[info.FullMethod] {
			return handler(ctx, req)
		}
		waiting, cancel := context.WithCancelCause(ctx)
		defer cancel(nil)
		release := context.AfterFunc(w.stopping, func() { cancel(errServerStopping) })
		defer release()
		answer, err := handler(waiting, req)
		if err != nil && ctx.Err() == nil && errors.Is(context.Cause(waiting), errServerStopping) {
			return nil, status.Error(codes.Unavailable, "the server is stopping; send the call again")
		}
		return answer, err
	}
}

func Run(ctx context.Context, cfg Config) error {
	if cfg.Logger == nil {
		cfg.Logger = workload.ComponentLogger(cfg.ServiceName)
	}
	waits := newLongWaits(cfg.LongWaits)
	defer waits.stop()
	server, healthServer, err := buildServer(cfg, waits)
	if err != nil {
		return err
	}
	listener, err := listenerFor(cfg)
	if err != nil {
		return err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	done := make(chan error, 1)
	go func() {
		if cfg.OnServing != nil {
			cfg.OnServing()
		}
		if err := server.Serve(listener); err != nil {
			done <- err
		}
		close(done)
	}()
	select {
	case <-ctx.Done():
		workload.BeginProcessShutdown(ctx)

		drainStarted := time.Now()
		healthServer.SetServingStatus("", healthv1.HealthCheckResponse_NOT_SERVING)
		waits.stop()
		stopped := make(chan struct{})
		go func() {
			server.GracefulStop()
			close(stopped)
		}()
		timeout := cfg.ShutdownTimeout
		if timeout <= 0 {
			timeout = 10 * time.Second
		}
		timer := time.NewTimer(timeout)
		defer timer.Stop()
		var joinErr error
		select {
		case <-stopped:
			if cfg.Metrics != nil {
				cfg.Metrics.Operations.ObserveShutdown(cfg.Logger, "shutdown_grpc_drain", "success", time.Since(drainStarted))
			}
		case <-timer.C:
			if cfg.Metrics != nil {
				cfg.Metrics.Operations.ObserveShutdown(cfg.Logger, "shutdown_grpc_drain", "timeout", time.Since(drainStarted))
			}
			joinErr = forceStopAndJoin(server, cfg)
		}
		<-stopped
		<-done
		return joinErr
	case err := <-done:
		workload.BeginProcessShutdown(ctx)
		return errors.Join(err, forceStopAndJoin(server, cfg))
	}
}

func forceStopAndJoin(server *grpc.Server, cfg Config) error {
	stopped := make(chan struct{})
	go func() { server.Stop(); close(stopped) }()
	timeout := cfg.CancelJoinTimeout
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	started := time.Now()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-stopped:
		if cfg.Metrics != nil {
			cfg.Metrics.Operations.ObserveShutdown(cfg.Logger, "shutdown_grpc_cancel_join", "success", time.Since(started))
		}
		return nil
	case <-timer.C:
		workload.WriteFailure(context.Background(), cfg.Logger, "internal.grpc.cancellation_join_timeout", "cancellation_join_timeout",
			workload.CauseOf(errors.New("handlers still running when the cancellation budget ended")),
			"operation", "internal.grpc.shutdown", "event.kind", "shutdown", "component", "internal-grpc",
			"duration.ms", time.Since(started).Milliseconds())
		<-stopped
		if cfg.Metrics != nil {
			cfg.Metrics.Operations.ObserveShutdown(cfg.Logger, "shutdown_grpc_cancel_join", "timeout", time.Since(started))
		}
		return ErrCancelJoinTimeout
	}
}

func NewServer(cfg Config) (*grpc.Server, error) {
	server, _, err := buildServer(cfg, newLongWaits(nil))
	return server, err
}

func buildServer(cfg Config, waits *longWaits) (*grpc.Server, *health.Server, error) {
	if cfg.ServiceName == "" {
		return nil, nil, fmt.Errorf("service name is required")
	}
	if cfg.Authenticator == nil {
		return nil, nil, fmt.Errorf("authenticator is required")
	}
	if cfg.Register == nil {
		return nil, nil, fmt.Errorf("registration callback is required")
	}
	if cfg.Logger == nil {
		cfg.Logger = workload.ComponentLogger(cfg.ServiceName)
	}
	options := append(SessionRPCServerOptions(),
		grpc.WaitForHandlers(true),
		grpc.ChainUnaryInterceptor(recoveryUnaryInterceptor(cfg.Logger, cfg.Metrics), authUnaryInterceptor(cfg), waits.interceptor()),
		grpc.ChainStreamInterceptor(recoveryStreamInterceptor(cfg.Logger, cfg.Metrics), authStreamInterceptor(cfg)),
	)
	options = append(options, cfg.ServerOptions...)
	server := grpc.NewServer(options...)
	healthServer := health.NewServer()
	healthServer.SetServingStatus("", healthv1.HealthCheckResponse_SERVING)
	healthv1.RegisterHealthServer(server, healthServer)
	cfg.Register(server)
	if cfg.Metrics != nil {
		var methods []string
		for service, info := range server.GetServiceInfo() {
			for _, method := range info.Methods {
				methods = append(methods, "/"+service+"/"+method.Name)
			}
		}
		cfg.Metrics.SetMethods(methods)
	}
	return server, healthServer, nil
}

func listenerFor(cfg Config) (net.Listener, error) {
	if cfg.Listener != nil {
		return cfg.Listener, nil
	}
	address := cfg.ListenAddress
	if address == "" {
		address = ":9090"
	}
	return workload.ListenTCP(cfg.Listen, address)
}

func authUnaryInterceptor(cfg Config) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		started := time.Now()
		ctx, span := workload.StartServerSpan(withRequestFields(ctx, req), info.FullMethod, incomingTraceparent(ctx))
		defer span.End()
		token, err := auth.TokenFromIncomingContext(ctx)
		if err != nil {
			logBoundary(ctx, span, cfg.Logger, cfg.Metrics, info.FullMethod, "", codes.Unauthenticated, err, time.Since(started))
			return nil, err
		}
		identity, err := cfg.Authenticator.Authenticate(ctx, token)
		if err != nil {
			logBoundary(ctx, span, cfg.Logger, cfg.Metrics, info.FullMethod, "", status.Code(err), err, time.Since(started))
			return nil, err
		}
		if err := authorizeMethod(cfg, identity, info.FullMethod); err != nil {
			logBoundary(ctx, span, cfg.Logger, cfg.Metrics, info.FullMethod, string(identity.Role), status.Code(err), err, time.Since(started))
			return nil, err
		}
		response, err := handler(auth.ContextWithIdentity(ctx, identity), req)
		logBoundary(ctx, span, cfg.Logger, cfg.Metrics, info.FullMethod, string(identity.Role), status.Code(err), err, time.Since(started))
		return response, err
	}
}

func authStreamInterceptor(cfg Config) grpc.StreamServerInterceptor {
	return func(srv any, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		started := time.Now()
		ctx, span := workload.StartServerSpan(stream.Context(), info.FullMethod, incomingTraceparent(stream.Context()))
		defer span.End()
		token, err := auth.TokenFromIncomingContext(ctx)
		if err != nil {
			logBoundary(ctx, span, cfg.Logger, cfg.Metrics, info.FullMethod, "", codes.Unauthenticated, err, time.Since(started))
			return err
		}
		identity, err := cfg.Authenticator.Authenticate(ctx, token)
		if err != nil {
			logBoundary(ctx, span, cfg.Logger, cfg.Metrics, info.FullMethod, "", status.Code(err), err, time.Since(started))
			return err
		}
		if err := authorizeMethod(cfg, identity, info.FullMethod); err != nil {
			logBoundary(ctx, span, cfg.Logger, cfg.Metrics, info.FullMethod, string(identity.Role), status.Code(err), err, time.Since(started))
			return err
		}
		wrapped := &identityServerStream{
			ServerStream: stream,
			span:         span,
			ctx:          auth.ContextWithIdentity(ctx, identity),
		}
		err = handler(srv, wrapped)
		logBoundary(withFields(ctx, wrapped.requestFields()), span, cfg.Logger, cfg.Metrics, info.FullMethod, string(identity.Role), status.Code(err), err, time.Since(started))
		return err
	}
}

func incomingTraceparent(ctx context.Context) string {
	if values := metadata.ValueFromIncomingContext(ctx, "traceparent"); len(values) == 1 {
		return values[0]
	}
	return ""
}

var requestCorrelationFields = map[protoreflect.Name]string{"workspace_id": "workspace.id", "session_id": "session.id", "thread_id": "thread.id"}

func withRequestFields(ctx context.Context, req any) context.Context {
	return withFields(ctx, requestFields(req))
}

func requestFields(req any) []slog.Attr {
	message, ok := req.(proto.Message)
	if !ok {
		return nil
	}
	reflected := message.ProtoReflect()
	var fields []slog.Attr
	for name, field := range requestCorrelationFields {
		descriptor := reflected.Descriptor().Fields().ByName(name)
		if descriptor == nil || descriptor.Kind() != protoreflect.StringKind || descriptor.IsList() {
			continue
		}
		if value := reflected.Get(descriptor).String(); value != "" {
			fields = append(fields, slog.String(field, value))
		}
	}
	return fields
}

func withFields(ctx context.Context, fields []slog.Attr) context.Context {
	if len(fields) == 0 {
		return ctx
	}
	values := make([]any, len(fields))
	for i, field := range fields {
		values[i] = field
	}
	return workload.WithFields(ctx, values...)
}

func authorizeMethod(cfg Config, identity auth.Identity, method string) error {
	if cfg.MethodAuthorizer == nil {
		return auth.PermissionDenied()
	}
	return cfg.MethodAuthorizer(identity, method)
}

func recoveryUnaryInterceptor(logger *slog.Logger, metrics *workload.GRPCMetrics) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (response any, err error) {
		started := time.Now()
		defer func() {
			if recovered := recover(); recovered != nil {
				_ = debug.Stack()
				if metrics != nil {
					metrics.ObserveGRPCRequest(info.FullMethod, codes.Internal.String(), time.Since(started))
				}
				if logger != nil {
					elapsed := time.Since(started)
					workload.WriteFailure(ctx, logger, "internal.grpc.recovered", "internal_error", workload.CauseOf(fmt.Errorf("panic: %v", recovered)),
						slog.String("operation", "internal.grpc.request"),
						slog.String("event.kind", "panic"),
						slog.String("component", "internal-grpc"),
						slog.String("grpc.method", info.FullMethod),
						slog.String("grpc.code", codes.Internal.String()),
						slog.Int64("duration.ms", elapsed.Milliseconds()),
						slog.Bool("retryable", false),
						slog.Bool("terminal", true),
					)
				}
				response = nil
				err = status.Error(codes.Internal, "internal gRPC error")
			}
		}()
		return handler(ctx, req)
	}
}

func recoveryStreamInterceptor(logger *slog.Logger, metrics *workload.GRPCMetrics) grpc.StreamServerInterceptor {
	return func(srv any, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) (err error) {
		started := time.Now()
		defer func() {
			if recovered := recover(); recovered != nil {
				_ = debug.Stack()
				if metrics != nil {
					metrics.ObserveGRPCRequest(info.FullMethod, codes.Internal.String(), time.Since(started))
				}
				if logger != nil {
					elapsed := time.Since(started)
					workload.WriteFailure(stream.Context(), logger, "internal.grpc.recovered", "internal_error", workload.CauseOf(fmt.Errorf("panic: %v", recovered)),
						slog.String("operation", "internal.grpc.request"),
						slog.String("event.kind", "panic"),
						slog.String("component", "internal-grpc"),
						slog.String("grpc.method", info.FullMethod),
						slog.String("grpc.code", codes.Internal.String()),
						slog.Int64("duration.ms", elapsed.Milliseconds()),
						slog.Bool("retryable", false),
						slog.Bool("terminal", true),
					)
				}
				err = status.Error(codes.Internal, "internal gRPC error")
			}
		}()
		return handler(srv, stream)
	}
}

type identityServerStream struct {
	grpc.ServerStream
	span     *workload.Span
	mu       sync.Mutex
	ctx      context.Context
	fields   []slog.Attr
	received bool
}

func (s *identityServerStream) Context() context.Context {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.ctx
}

func (s *identityServerStream) RecvMsg(m any) error {
	if err := s.ServerStream.RecvMsg(m); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.received {
		return nil
	}
	s.received = true
	s.fields = requestFields(m)
	for _, field := range s.fields {
		s.span.SetString(field.Key, field.Value.String())
	}
	s.ctx = withFields(s.ctx, s.fields)
	return nil
}

func (s *identityServerStream) requestFields() []slog.Attr {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.fields
}

func logBoundary(ctx context.Context, span *workload.Span, logger *slog.Logger, metrics *workload.GRPCMetrics, method string, caller string, code codes.Code, err error, elapsed time.Duration) {
	if metrics != nil {
		metrics.ObserveGRPCRequest(method, statusName(code), elapsed)
	}
	span.SetString("rpc.grpc.status_name", statusName(code))
	if code != codes.OK {
		span.SetFailure("grpc_error", StatusCodeName(code))
	}
	if logger != nil {
		fields := []any{
			slog.String("operation", "internal.grpc.request"),
			slog.String("event.kind", "grpc_request"),
			slog.String("component", "internal-grpc"),
			slog.String("grpc.method", method),
			slog.String("grpc.code", statusName(code)),
			slog.String("caller.role", caller),
			slog.Int64("duration.ms", elapsed.Milliseconds()),
		}
		if code == codes.OK {
			logger.Log(ctx, slog.LevelDebug, "internal.grpc.request", fields...)
			return
		}
		retryable := retryableInternalGRPCCode(code)
		fields = append(fields, slog.Bool("retryable", retryable), slog.Bool("terminal", !retryable))
		workload.WriteFailure(ctx, logger, "internal.grpc.request", StatusCodeName(code), workload.CauseOf(err), fields...)
	}
}

func retryableInternalGRPCCode(code codes.Code) bool {
	switch code {
	case codes.DeadlineExceeded, codes.ResourceExhausted, codes.Aborted, codes.Unavailable:
		return true
	default:
		return false
	}
}
