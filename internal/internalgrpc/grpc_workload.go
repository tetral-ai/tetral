package internalgrpc

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"sync"
	"time"

	grpcauth "github.com/tetral-ai/tetral/internal/internalgrpc/auth"
	"github.com/tetral-ai/tetral/internal/workload"

	"google.golang.org/grpc"
)

type GRPCWorkloadParams struct {
	ServiceName       string
	HTTPListenEnvKey  string
	HTTPListenDefault string
	GRPCListenEnvKey  string
	GRPCListenDefault string
	Register          func(*grpc.Server)
	MethodAuthorizer  MethodAuthorizer
	ShutdownTimeout   time.Duration
	CancelJoinTimeout time.Duration
	LongWaits         []string
	DBStatsProvider   workload.DBStatsProvider
	MetricsCollectors map[string]workload.MetricsCollector
	ServerOptions     []grpc.ServerOption
	Logger            *slog.Logger

	RunWorkload     func(context.Context, workload.Config) error
	RunInternalGRPC func(context.Context, Config) error
	Listen          func(network string, address string) (net.Listener, error)
}

type EnvReader interface {
	Getenv(string) string
}

func RunGRPCWorkload(ctx context.Context, env EnvReader, params GRPCWorkloadParams) error {
	runWorkload := params.RunWorkload
	if runWorkload == nil {
		runWorkload = workload.Run
	}
	runInternalGRPC := params.RunInternalGRPC
	if runInternalGRPC == nil {
		runInternalGRPC = Run
	}
	listen := params.Listen
	if listen == nil {
		listen = net.Listen
	}
	shutdownTimeout := params.ShutdownTimeout
	if shutdownTimeout <= 0 {
		shutdownTimeout = 10 * time.Second
	}
	resource := workload.ResourceConfigFromEnv(env.Getenv)
	deploymentEnvironment, serviceVersion := resource.DeploymentEnvironment, resource.ServiceVersion
	logger := params.Logger
	if logger == nil {
		logger = workload.ComponentLogger(params.ServiceName)
	}
	httpMetrics := workload.NewHTTPMetrics(params.ServiceName)
	grpcMetrics := workload.NewGRPCMetrics(params.ServiceName)

	authenticator, err := grpcauth.AuthenticatorFromEnv(env)
	if err != nil {
		return logGRPCStartupFailure(params.ServiceName, logger, workload.StartupFailureCauseConfiguration, err)
	}
	httpAddress := valueOrDefault(env.Getenv(params.HTTPListenEnvKey), params.HTTPListenDefault)
	grpcAddress := valueOrDefault(env.Getenv(params.GRPCListenEnvKey), params.GRPCListenDefault)
	grpcListener, err := workload.ListenTCP(listen, grpcAddress)
	if err != nil {
		return logGRPCStartupFailure(params.ServiceName, logger, workload.StartupFailureCauseListener, err)
	}
	defer func() { _ = grpcListener.Close() }()
	httpListener, err := workload.ListenTCP(listen, httpAddress)
	if err != nil {
		return logGRPCStartupFailure(params.ServiceName, logger, workload.StartupFailureCauseListener, err)
	}
	defer func() { _ = httpListener.Close() }()

	readiness := workload.NewReadiness()
	serverCtx, cancelServers := context.WithCancel(ctx)
	defer cancelServers()
	grpcCtx, cancelGRPC := context.WithCancel(serverCtx)
	defer cancelGRPC()
	grpcServing := make(chan struct{})
	var markGRPCServing sync.Once
	grpcErr := make(chan error, 1)
	go func() {
		runErr := runInternalGRPC(grpcCtx, Config{
			ServiceName:           params.ServiceName,
			DeploymentEnvironment: deploymentEnvironment,
			ServiceVersion:        serviceVersion,
			Listener:              grpcListener,
			ListenConfigKey:       params.GRPCListenEnvKey,
			Authenticator:         authenticator,
			MethodAuthorizer:      params.MethodAuthorizer,
			Register:              params.Register,
			OnServing: func() {
				markGRPCServing.Do(func() { close(grpcServing) })
			},
			ShutdownTimeout:   shutdownTimeout,
			CancelJoinTimeout: params.CancelJoinTimeout,
			LongWaits:         params.LongWaits,
			Logger:            logger,
			Metrics:           grpcMetrics,
			ServerOptions:     params.ServerOptions,
		})
		if grpcCtx.Err() == nil {
			if runErr == nil {
				runErr = fmt.Errorf("internal grpc stopped unexpectedly")
			}
			readiness.BeginShutdown()
			cancelServers()
		}
		grpcErr <- runErr
	}()
	select {
	case <-grpcServing:
		readiness.MarkReady()
	case err = <-grpcErr:
		workload.BeginProcessShutdown(ctx)
		cancelGRPC()
		if err == nil {
			return fmt.Errorf("internal grpc stopped before serving")
		}
		return err
	case <-serverCtx.Done():
		readiness.BeginShutdown()
		workload.BeginProcessShutdown(ctx)
		cancelGRPC()

		if runErr := <-grpcErr; runErr != nil {
			return runErr
		}
		return serverCtx.Err()
	}
	metricsOptions := []workload.HealthRouterOption{
		workload.WithMetricsCollector("http", httpMetrics.Collector()),
		workload.WithMetricsCollector("grpc", grpcMetrics.Collector()),
		workload.WithMetricsCollector("diagnostics", workload.DiagnosticMetrics(logger)),
		workload.WithMetricsCollector("internal_errors", workload.InternalErrorMetrics()),
	}
	if params.DBStatsProvider != nil {
		metricsOptions = append(metricsOptions, workload.WithMetricsCollector("database", workload.DBStatsMetrics("runtime", params.DBStatsProvider)))
	}
	for name, collector := range params.MetricsCollectors {
		metricsOptions = append(metricsOptions, workload.WithMetricsCollector(name, collector))
	}
	err = runWorkload(serverCtx, workload.Config{
		ServiceName:           params.ServiceName,
		DeploymentEnvironment: deploymentEnvironment,
		ServiceVersion:        serviceVersion,
		ListenAddress:         httpAddress,
		ListenConfigKey:       params.HTTPListenEnvKey,
		Listener:              httpListener,
		Metrics:               httpMetrics.Operations,
		Handler:               workload.HealthRouter(readiness, metricsOptions...),
		Readiness:             readiness,
		ShutdownTimeout:       shutdownTimeout,
		Logger:                logger,
	})
	workload.BeginProcessShutdown(ctx)
	readiness.BeginShutdown()
	cancelGRPC()

	if grpcRunErr := <-grpcErr; err == nil {
		err = grpcRunErr
	}
	return err
}

func valueOrDefault(value string, fallback string) string {
	if value == "" {
		return fallback
	}
	return value
}

func logGRPCStartupFailure(serviceName string, logger *slog.Logger, cause workload.StartupFailureCause, err error) error {
	return workload.LogStartupFailure(logger, serviceName, workload.WithStartupFailureCause(cause, err))
}
