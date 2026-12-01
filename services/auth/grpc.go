package tetralauth

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"time"

	authv3 "github.com/envoyproxy/go-control-plane/envoy/service/auth/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health"
	healthv1 "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"

	"github.com/tetral-ai/tetral/internal/roletoken"
	"github.com/tetral-ai/tetral/internal/workload"
)

type ExternalAuthorizationServer struct {
	server   *grpc.Server
	listener net.Listener
	health   *health.Server
	logger   *slog.Logger
	metrics  *workload.OperationMetrics
}

const externalAuthorizationCheckMethod = "/envoy.service.auth.v3.Authorization/Check"

func OpenExternalAuthorizationServer(ctx context.Context, cfg Config, adapter *ExternalAuthorization, logger *slog.Logger, metrics *workload.OperationMetrics) (*ExternalAuthorizationServer, error) {
	if adapter == nil {
		return nil, workload.NewConfigError("external authorization adapter is required")
	}
	if metrics == nil {
		return nil, workload.NewConfigError("external authorization operation metrics are required")
	}
	if logger == nil {
		logger = workload.ComponentLogger("auth")
	}
	owner := &ExternalAuthorizationServer{logger: logger, health: health.NewServer(), metrics: metrics}
	owner.metrics.SetOperations([]string{externalAuthorizationCheckMethod})
	options := []grpc.ServerOption{grpc.MaxRecvMsgSize(128 << 10), grpc.WaitForHandlers(true), grpc.ChainUnaryInterceptor(func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (response any, transportErr error) {
		if info.FullMethod == externalAuthorizationCheckMethod {
			started := time.Now()
			defer func() {
				owner.metrics.Observe(externalAuthorizationCheckMethod, externalAuthorizationOutcome(ctx, response, transportErr), time.Since(started))
			}()
		}
		return next(ctx, req)
	})}
	if cfg.CheckCallers == nil {
		return nil, workload.NewConfigError("the role authenticator for Check callers is required")
	}
	options = append(options, cfg.CheckCallers.RequireRole(roletoken.RoleEntry)...)
	owner.server = grpc.NewServer(options...)
	adapter.Register(owner.server)
	healthv1.RegisterHealthServer(owner.server, owner.health)
	if cfg.GRPCAddress == "" {
		_ = owner.Close()
		return nil, workload.NewConfigError(EnvGRPCAddress + " is required")
	}
	listener, err := net.Listen("tcp", cfg.GRPCAddress)
	if err != nil {
		_ = owner.Close()
		return nil, workload.WithStartupFailureCause(workload.StartupFailureCauseListener, err)
	}
	owner.listener = listener
	return owner, nil
}

func (s *ExternalAuthorizationServer) Close() error {
	s.server.Stop()
	if s.listener != nil {
		_ = s.listener.Close()
	}
	return nil
}

func (s *ExternalAuthorizationServer) Run(ctx context.Context, readiness *workload.Readiness) error {
	s.health.SetServingStatus("envoy.service.auth.v3.Authorization", healthv1.HealthCheckResponse_SERVING)
	s.logger.Info("auth.grpc.started", "component", "auth", "operation", "auth.external_authorization", "listener.transport", "grpc")
	served := make(chan error, 1)
	go func() { served <- s.server.Serve(s.listener) }()
	var serveErr error
	servedCompleted := false
	select {
	case <-ctx.Done():
	case serveErr = <-served:
		servedCompleted = true
	}
	if readiness != nil {
		readiness.BeginShutdown()
	}
	s.health.Shutdown()
	workload.BeginProcessShutdown(ctx)
	drainStarted := time.Now()
	drained := make(chan struct{})
	go func() { s.server.GracefulStop(); close(drained) }()
	timer := time.NewTimer(DefaultShutdownTimeout)
	defer timer.Stop()
	select {
	case <-drained:
		s.metrics.ObserveShutdown(s.logger, "shutdown_grpc_drain", "success", time.Since(drainStarted))
	case <-timer.C:
		s.metrics.ObserveShutdown(s.logger, "shutdown_grpc_drain", "timeout", time.Since(drainStarted))
		joinStarted := time.Now()
		s.server.Stop()
		<-drained
		s.metrics.ObserveShutdown(s.logger, "shutdown_grpc_cancel_join", "success", time.Since(joinStarted))
	}

	if !servedCompleted {
		serveErr = <-served
	}
	s.logger.Info("auth.grpc.shutdown.complete", "component", "auth", "operation", "auth.external_authorization", "listener.transport", "grpc")
	if errors.Is(serveErr, grpc.ErrServerStopped) {
		return nil
	}
	if serveErr != nil {
		workload.WriteStartupFailure(s.logger, "auth.grpc.failed", serveErr, "component", "auth", "listener.transport", "grpc")
	}
	return serveErr
}

func externalAuthorizationOutcome(ctx context.Context, response any, err error) string {
	if errors.Is(err, context.Canceled) || status.Code(err) == codes.Canceled || ctx.Err() == context.Canceled {
		return "cancelled"
	}
	if errors.Is(err, context.DeadlineExceeded) || status.Code(err) == codes.DeadlineExceeded || ctx.Err() == context.DeadlineExceeded {
		return "timeout"
	}
	if err != nil {
		return "error"
	}
	check, ok := response.(*authv3.CheckResponse)
	if !ok || check == nil {
		return "error"
	}
	if check.GetOkResponse() != nil && check.GetStatus() != nil && check.GetStatus().GetCode() == int32(codes.OK) {
		return "success"
	}
	if denied := check.GetDeniedResponse(); denied != nil {
		if code := int(denied.GetStatus().GetCode()); code >= 400 && code < 500 {
			return "rejected"
		}
	}
	return "error"
}
