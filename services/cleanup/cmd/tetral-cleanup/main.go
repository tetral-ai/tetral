package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/tetral-ai/tetral/internal/blob"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/workload"
	tetralcleanup "github.com/tetral-ai/tetral/services/cleanup"
)

var openDatabase = dbconnect.OpenDSNFromEnv
var verifySchema = func(ctx context.Context, client *dbconnect.Client) error { return client.VerifySchema(ctx) }
var loadBlobConfig = tetralcleanup.DriveBlobConfig
var openBlobStore = func(ctx context.Context, cfg *blob.Config) (driveBlobStore, error) {
	return blob.Open(ctx, cfg)
}

type driveBlobStore interface {
	blob.BlobStore
	io.Closer
}

type osEnv struct{}

func (osEnv) Getenv(key string) string { return os.Getenv(key) }

var runWorkload = workload.Run

func main() {
	if err := workload.RunProcess(func(ctx context.Context) error { return run(ctx, osEnv{}, os.Args[1:]) }); err != nil {
		os.Exit(1)
	}
}

func run(ctx context.Context, env tetralcleanup.Env, args []string) error {
	ctx, stopSignals := signal.NotifyContext(ctx, syscall.SIGINT, syscall.SIGTERM)
	defer stopSignals()
	diagnostics, diagnosticErr := workload.DiagnosticConfigFromEnv(env.Getenv)
	diagnosticOwner := workload.NewProcessLogger(os.Stderr, "cleanup", env.Getenv("TETRAL_DEPLOYMENT_ENVIRONMENT"), env.Getenv("TETRAL_SERVICE_VERSION"), diagnostics)
	defer diagnosticOwner.CloseWithBudget()
	logger := diagnosticOwner.Logger
	defer workload.InstallDefaultLogger(logger)()
	coldStart := workload.BeginServiceColdStart(ctx)
	if diagnosticErr != nil {
		return workload.LogStartupFailure(logger, "cleanup", diagnosticErr)
	}
	if len(args) != 0 {
		return workload.LogStartupFailure(logger, "cleanup", workload.NewConfigError("tetral-cleanup takes no argument"))
	}
	cfg, err := tetralcleanup.ConfigFromEnv(env)
	if err != nil {
		return workload.LogStartupFailure(logger, "cleanup", err)
	}
	coldStart.Advance(ctx)
	openResult, err := openDatabase(ctx)
	if err != nil {
		return workload.LogStartupFailure(logger, "cleanup", workload.WithStartupFailureCause(workload.StartupFailureCauseDependencyReadiness, err))
	}
	defer func() { _ = openResult.Client.Close() }()
	if err := verifySchema(ctx, openResult.Client); err != nil {
		return workload.LogStartupFailure(logger, "cleanup", workload.WithStartupFailureCause(workload.StartupFailureCauseSchema, err))
	}
	if err := openResult.Client.VerifyRuntimeRole(ctx); err != nil {
		return workload.LogStartupFailure(logger, "cleanup", workload.WithStartupFailureCause(workload.StartupFailureCauseDependencyReadiness, err))
	}
	blobConfig, err := loadBlobConfig()
	if err != nil {
		return workload.LogStartupFailure(logger, "cleanup", workload.WithStartupFailureCause(workload.StartupFailureCauseConfiguration, err))
	}
	store, err := openBlobStore(ctx, blobConfig)
	if err != nil {
		return workload.LogStartupFailure(logger, "cleanup", workload.WithStartupFailureCause(workload.StartupFailureCauseDependencyReadiness, fmt.Errorf("blob store: %w", err)))
	}
	defer func() { _ = store.Close() }()
	metrics := tetralcleanup.NewSchedulerMetrics()
	client := openResult.Client
	resident := tetralcleanup.Resident{
		PhasesInterval: cfg.PhasesInterval,
		DrivesInterval: cfg.DrivesInterval,
		Phases:         func(ctx context.Context) error { return runPhases(ctx, logger, client, cfg, metrics) },
		Drives:         func(ctx context.Context) error { return tetralcleanup.RunDrives(ctx, client, store, logger) },
		Logger:         logger,
	}
	readiness := workload.NewReadiness()
	readiness.MarkReady()
	coldStart.Complete(ctx)
	passes, stopPasses := context.WithCancel(ctx)
	defer stopPasses()
	done := make(chan struct{})
	go func() {
		defer close(done)
		resident.Run(passes)
	}()
	defer func() {
		stopPasses()
		<-done
	}()
	httpMetrics := workload.NewHTTPMetrics("cleanup")
	return runWorkload(ctx, workload.Config{
		ServiceName:           tetralcleanup.ServiceName,
		DeploymentEnvironment: env.Getenv("TETRAL_DEPLOYMENT_ENVIRONMENT"),
		ServiceVersion:        env.Getenv("TETRAL_SERVICE_VERSION"),
		ListenAddress:         cfg.HTTPAddress,
		ListenConfigKey:       tetralcleanup.EnvHTTPAddress,
		Metrics:               httpMetrics.Operations,
		Handler: workload.HealthRouter(readiness,
			workload.WithMetricsCollector("http", httpMetrics.Collector()),
			workload.WithMetricsCollector("cleanup", metrics.Collector()),
			workload.WithMetricsCollector("diagnostics", workload.DiagnosticMetrics(logger)),
			workload.WithMetricsCollector("database", workload.DBStatsMetrics("runtime", client)),
		),
		Readiness: readiness,
		Logger:    logger,
	})
}

func runPhases(ctx context.Context, logger *slog.Logger, client *dbconnect.Client, cfg tetralcleanup.Config, metrics *tetralcleanup.SchedulerMetrics) error {
	retention := tetralcleanup.NewRetention(client)
	cutoff, cutoffErr := retention.Cutoff(ctx)
	var errs []error

	computers := tetralcleanup.ComputerPhase{Client: client, ClaimTimeout: cfg.RequestClaimTimeout, PendingExpiry: cfg.RequestPendingExpiry, Logger: logger}
	computerResult, err := computers.Run(ctx)
	metrics.ObserveComputerPhase(computerResult)
	errs = append(errs, err)

	scheduler := tetralcleanup.NewScheduler(client, cfg.ClaimLimit)
	started := time.Now()
	result, err := scheduler.RunSchedulingPhase(ctx)
	duration := time.Since(started)
	metrics.ObserveClaimDue(result.Claimed, duration, err)
	logCleanupClaimDue(logger, result, err, cfg.ClaimLimit, duration)
	errs = append(errs, err)

	if cutoffErr != nil {
		return errors.Join(append(errs, cutoffErr)...)
	}
	for _, phase := range []func(context.Context, time.Time) (tetralcleanup.RetentionResult, error){
		retention.PruneIdempotencyReceipts,
		retention.PruneStreamChanges,
	} {
		if ctx.Err() != nil {
			return errors.Join(append(errs, ctx.Err())...)
		}
		started := time.Now()
		result, err := phase(ctx, cutoff)
		metrics.ObserveRetention(result)
		logCleanupRetention(logger, result, err, time.Since(started))
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

func logCleanupRetention(logger *slog.Logger, result tetralcleanup.RetentionResult, err error, duration time.Duration) {
	if logger == nil {
		return
	}
	outcome := "completed"
	switch {
	case err != nil:
		outcome = "failed"
	case result.BudgetExhausted:
		outcome = "budget_exhausted"
	}
	logger.Info("cleanup.retention.completed",
		slog.String("operation", "cleanup.retention"),
		slog.String("event.kind", "cleanup.retention.completed"),
		slog.String("component", tetralcleanup.ServiceName),
		slog.String("phase", result.Phase),
		slog.String("outcome", outcome),
		slog.Int64("duration.ms", duration.Milliseconds()),
		slog.Int("page.count", result.Batches),
		slog.Int("candidate.count", result.Examined),
		slog.Int("deleted.count", result.Deleted),
	)
}

func logCleanupClaimDue(logger *slog.Logger, result tetralcleanup.SchedulingResult, err error, limit int, duration time.Duration) {
	if logger == nil {
		return
	}
	outcome := "completed"
	switch {
	case err != nil:
		outcome = "failed"
	case !result.Elected:
		outcome = "not_elected"
	}
	logger.Info("cleanup.claim_due.completed",
		slog.String("operation", "cleanup.claim_due"),
		slog.String("event.kind", "cleanup.claim_due.completed"),
		slog.String("component", tetralcleanup.ServiceName),
		slog.String("outcome", outcome),
		slog.Int64("duration.ms", duration.Milliseconds()),
		slog.Int("candidate.count", result.Attempted),
		slog.Int("cleanup.jobs.claimed", result.Claimed),
		slog.Int("failed.count", result.Failed),
		slog.Int("cleanup.claim.limit", limit),
	)
}
