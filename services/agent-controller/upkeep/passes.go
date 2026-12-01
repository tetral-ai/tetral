package upkeep

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/tetral-ai/tetral/internal/upkeepstore"

	"github.com/tetral-ai/tetral/internal/blob"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	agentcontroller "github.com/tetral-ai/tetral/services/agent-controller"
)

type Dependencies struct {
	Database    *dbconnect.Client
	Blobs       blob.BlobStore
	Runtime     RuntimeTeller
	Config      Config
	Incarnation int64
	SessionIdle time.Duration
	Metrics     *Metrics
	Logger      *slog.Logger
}

func NewResident(dependencies Dependencies) Resident {
	return Resident{
		PhasesInterval: dependencies.Config.PhasesInterval,
		DrivesInterval: dependencies.Config.DrivesInterval,
		Phases:         func(ctx context.Context) error { return runPhases(ctx, dependencies) },
		Drives: func(ctx context.Context) error {
			return upkeepstore.RunDrives(ctx, dependencies.Database, dependencies.Blobs, dependencies.Logger)
		},
		Logger: dependencies.Logger,
	}
}

func runPhases(ctx context.Context, dependencies Dependencies) error {
	retention := upkeepstore.NewRetention(dependencies.Database)
	cutoff, cutoffErr := retention.Cutoff(ctx)
	var errs []error

	computers := upkeepstore.ComputerPhase{Client: dependencies.Database, ClaimTimeout: dependencies.Config.RequestClaimTimeout, PendingExpiry: dependencies.Config.RequestPendingExpiry, Logger: dependencies.Logger}
	computerResult, err := computers.Run(ctx)
	dependencies.Metrics.ObserveComputerPhase(computerResult)
	errs = append(errs, err)

	releaser := IdleReleaser{Client: dependencies.Database, Runtime: dependencies.Runtime, Incarnation: dependencies.Incarnation, SessionIdle: dependencies.SessionIdle, Logger: dependencies.Logger}
	started := time.Now()
	released, err := releaser.Run(ctx)
	duration := time.Since(started)
	dependencies.Metrics.ObserveIdleRelease(released.Released, duration, err)
	logIdleRelease(dependencies.Logger, released, err, duration)
	if errors.Is(err, runtimecontrol.ErrControllerReplaced) {
		return err
	}
	errs = append(errs, err)

	if cutoffErr != nil {
		return errors.Join(append(errs, cutoffErr)...)
	}
	for _, phase := range []func(context.Context, time.Time) (upkeepstore.RetentionResult, error){
		retention.PruneIdempotencyReceipts,
		retention.PruneStreamChanges,
	} {
		if ctx.Err() != nil {
			return errors.Join(append(errs, ctx.Err())...)
		}
		started := time.Now()
		result, err := phase(ctx, cutoff)
		dependencies.Metrics.ObserveRetention(result)
		logRetention(dependencies.Logger, result, err, time.Since(started))
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

func logRetention(logger *slog.Logger, result upkeepstore.RetentionResult, err error, duration time.Duration) {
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
	logger.Info("upkeep.retention.completed",
		slog.String("operation", "upkeep.retention"),
		slog.String("event.kind", "upkeep.retention.completed"),
		slog.String("component", agentcontroller.ServiceName),
		slog.String("phase", result.Phase),
		slog.String("outcome", outcome),
		slog.Int64("duration.ms", duration.Milliseconds()),
		slog.Int("page.count", result.Batches),
		slog.Int("candidate.count", result.Examined),
		slog.Int("deleted.count", result.Deleted),
	)
}

func logIdleRelease(logger *slog.Logger, result IdleReleaseResult, err error, duration time.Duration) {
	if logger == nil {
		return
	}
	outcome := "completed"
	if err != nil {
		outcome = "failed"
	}
	logger.Info("upkeep.idle_release.completed",
		slog.String("operation", "upkeep.idle_release"),
		slog.String("event.kind", "upkeep.idle_release.completed"),
		slog.String("component", agentcontroller.ServiceName),
		slog.String("outcome", outcome),
		slog.Int64("duration.ms", duration.Milliseconds()),
		slog.Int("candidate.count", result.Attempted),
		slog.Int("released.count", result.Released),
		slog.Int("postponed.count", result.Postponed),
		slog.Int("failed.count", result.Failed),
	)
}
