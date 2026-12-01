package main

import (
	"context"
	"net"
	"os"
	"os/signal"
	"syscall"

	authv3 "github.com/envoyproxy/go-control-plane/envoy/service/auth/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	internalgrpcauth "github.com/tetral-ai/tetral/internal/internalgrpc/auth"
	"github.com/tetral-ai/tetral/internal/workload"
	"github.com/tetral-ai/tetral/services/entry"
)

type osEnv struct{}

func (osEnv) Getenv(key string) string { return os.Getenv(key) }

func main() {
	if err := workload.RunProcess(func(ctx context.Context) error { return run(ctx, osEnv{}) }); err != nil {
		os.Exit(1)
	}
}

func run(ctx context.Context, env entry.Env) error {
	ctx, stop := signal.NotifyContext(ctx, syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	diagnostics, diagnosticErr := workload.DiagnosticConfigFromEnv(env.Getenv)
	owner := workload.NewProcessLogger(os.Stderr, entry.ServiceName, env.Getenv("TETRAL_DEPLOYMENT_ENVIRONMENT"), env.Getenv("TETRAL_SERVICE_VERSION"), diagnostics)
	defer owner.CloseWithBudget()
	logger := owner.Logger
	defer workload.InstallDefaultLogger(logger)()
	if diagnosticErr != nil {
		return workload.LogStartupFailure(logger, entry.ServiceName, diagnosticErr)
	}
	cfg, err := entry.ConfigFromEnv(env)
	if err != nil {
		return workload.LogStartupFailure(logger, entry.ServiceName, workload.WithStartupFailureCause(workload.StartupFailureCauseConfiguration, err))
	}
	credentials, err := internalgrpcauth.CredentialsFromEnv(env)
	if err != nil {
		return workload.LogStartupFailure(logger, entry.ServiceName, workload.WithStartupFailureCause(workload.StartupFailureCauseConfiguration, err))
	}
	conn, err := grpc.NewClient(cfg.AuthGRPCAddress, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithPerRPCCredentials(credentials))
	if err != nil {
		return workload.LogStartupFailure(logger, entry.ServiceName, workload.WithStartupFailureCause(workload.StartupFailureCauseConfiguration, err))
	}
	defer func() { _ = conn.Close() }()
	listener, err := workload.ListenTCP(net.Listen, cfg.HTTPAddress)
	if err != nil {
		return workload.LogStartupFailure(logger, entry.ServiceName, workload.WithStartupFailureCause(workload.StartupFailureCauseListener, err))
	}
	readiness := workload.NewReadiness()
	readiness.MarkReady()
	return workload.Run(ctx, workload.Config{
		ServiceName:           entry.ServiceName,
		DeploymentEnvironment: cfg.DeploymentEnvironment,
		ServiceVersion:        cfg.ServiceVersion,
		ListenAddress:         cfg.HTTPAddress,
		ListenConfigKey:       entry.EnvHTTPAddress,
		Listener:              listener,
		Handler:               entry.NewHandler(authv3.NewAuthorizationClient(conn), cfg.Upstreams, logger),
		Readiness:             readiness,
		Logger:                logger,
	})
}
