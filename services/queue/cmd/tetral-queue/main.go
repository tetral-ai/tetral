package main

import (
	"context"
	"net"
	"os"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	internalgrpcauth "github.com/tetral-ai/tetral/internal/internalgrpc/auth"
	"github.com/tetral-ai/tetral/internal/queue"
	"github.com/tetral-ai/tetral/internal/roletoken"
	"github.com/tetral-ai/tetral/internal/workload"
	tetralqueue "github.com/tetral-ai/tetral/services/queue"
)

var openDatabase = dbconnect.OpenDSNFromEnv
var runQueueService = tetralqueue.Run
var listenTCP = net.Listen
var verifySchema = func(ctx context.Context, client *dbconnect.Client) error { return client.VerifySchema(ctx) }

type osEnv struct{}

func (osEnv) Getenv(key string) string { return os.Getenv(key) }

func main() {
	if err := workload.RunProcess(func(ctx context.Context) error { return run(ctx, osEnv{}) }); err != nil {
		os.Exit(1)
	}
}

func run(ctx context.Context, env tetralqueue.Env) error {
	diagnostics, diagnosticErr := workload.DiagnosticConfigFromEnv(env.Getenv)
	diagnosticOwner := workload.NewProcessLogger(os.Stderr, "queue", env.Getenv("TETRAL_DEPLOYMENT_ENVIRONMENT"), env.Getenv("TETRAL_SERVICE_VERSION"), diagnostics)
	defer diagnosticOwner.CloseWithBudget()
	logger := diagnosticOwner.Logger
	defer workload.InstallDefaultLogger(logger)()
	coldStart := workload.BeginServiceColdStart(ctx)
	if diagnosticErr != nil {
		return workload.LogStartupFailure(logger, "queue", diagnosticErr)
	}
	cfg, err := tetralqueue.ConfigFromEnv(env)
	if err != nil {
		return workload.LogStartupFailure(logger, "queue", workload.WithStartupFailureCause(workload.StartupFailureCauseConfiguration, err))
	}
	workload.ConfigureProcessShutdown(ctx, cfg.DrainTimeout+cfg.CancelJoinTimeout, diagnosticOwner)
	coldStart.Advance(ctx)
	openResult, err := openDatabase(ctx)
	if err != nil {
		return workload.LogStartupFailure(logger, "queue", workload.WithStartupFailureCause(workload.StartupFailureCauseDependencyReadiness, err))
	}
	defer workload.ProcessCleanup(ctx, func() { _ = openResult.Client.Close() })
	if err := verifySchema(ctx, openResult.Client); err != nil {
		return workload.LogStartupFailure(logger, "queue", workload.WithStartupFailureCause(workload.StartupFailureCauseSchema, err))
	}
	if err := openResult.Client.VerifyRuntimeRole(ctx); err != nil {
		return workload.LogStartupFailure(logger, "queue", workload.WithStartupFailureCause(workload.StartupFailureCauseDependencyReadiness, err))
	}
	store := queue.NewPostgreSQLStoreWithRetryPolicy(openResult.Client, queue.RetryPolicy{
		BaseDelay:   cfg.RetryBaseDelay,
		MaxDelay:    cfg.RetryMaxDelay,
		MaxAttempts: cfg.RetryMaxAttempts,
	})
	store.ObserveQueueWaitIn(workload.CurrentTelemetry().Registry())
	if err := store.VerifyReady(ctx); err != nil {
		return workload.LogStartupFailure(logger, "queue", workload.WithStartupFailureCause(workload.StartupFailureCauseDependencyReadiness, err))
	}
	authenticator, err := internalgrpcauth.AuthenticatorFromEnv(env)
	if err != nil {
		return workload.LogStartupFailure(logger, "queue", workload.WithStartupFailureCause(workload.StartupFailureCauseConfiguration, err))
	}
	coldStart.Advance(ctx)
	return runQueueService(ctx, cfg, store, tetralqueue.RuntimeConfig{Listen: listenTCP, Logger: logger, DBStatsProvider: openResult.Client, MaintenanceStore: store, ServerOptions: authenticator.RequireRole(roletoken.RoleJobRunner)})
}
