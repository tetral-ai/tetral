package upkeep

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/tetral-ai/tetral/internal/upkeepstore"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/workload"
	agentcontroller "github.com/tetral-ai/tetral/services/agent-controller"
)

const (
	idleReleasePageSize   = 100
	idleReleasePassBudget = 45 * time.Second
	idleReleasePassLimit  = 1000
)

type RuntimeTeller interface {
	TellReleased(ctx context.Context, workspaceID, sessionID string, binding runtimecontrol.Binding) error
}

type IdleReleaser struct {
	Client      *dbconnect.Client
	Runtime     RuntimeTeller
	Incarnation int64
	SessionIdle time.Duration
	Logger      *slog.Logger
}

type IdleReleaseResult struct {
	Attempted int
	Released  int
	Postponed int
	Failed    int
}

type idleReleaseFailuresError struct {
	failed int
	first  error
}

func (e *idleReleaseFailuresError) Error() string {
	return fmt.Sprintf("idle release: %d Sessions failed", e.failed)
}

func (e *idleReleaseFailuresError) Unwrap() error { return e.first }

func (r *IdleReleaser) Run(ctx context.Context) (IdleReleaseResult, error) {
	var result IdleReleaseResult
	if r == nil || r.Client == nil {
		return result, &upkeepstore.ValidationError{Message: "idle release store is required"}
	}
	passCtx, cancel := context.WithTimeout(ctx, idleReleasePassBudget)
	defer cancel()
	cutoff, err := upkeepstore.IdleReleaseCutoff(passCtx, r.Client)
	if err != nil {
		return result, err
	}
	var after *upkeepstore.DueSession
	var firstFailure error
	for result.Attempted < idleReleasePassLimit {
		page, err := upkeepstore.DiscoverDueSessions(passCtx, r.Client, cutoff, after, min(idleReleasePageSize, idleReleasePassLimit-result.Attempted))
		if err != nil {
			if errors.Is(passCtx.Err(), context.DeadlineExceeded) && ctx.Err() == nil {
				break
			}
			return result, err
		}
		for index := range page {
			if passCtx.Err() != nil {
				break
			}
			candidate := page[index]
			after = &candidate
			result.Attempted++
			release, err := upkeepstore.ReleaseIdleSession(passCtx, r.Client, candidate, r.Incarnation, r.SessionIdle)
			switch {
			case errors.Is(err, runtimecontrol.ErrControllerReplaced):
				return result, err
			case err != nil:
				result.Failed++
				if firstFailure == nil {
					firstFailure = err
				}
			case release.Released:
				result.Released++
				r.tell(ctx, candidate, release.Binding)
			case release.Postponed:
				result.Postponed++
			}
		}
		if len(page) < idleReleasePageSize || passCtx.Err() != nil {
			break
		}
	}
	if err := ctx.Err(); err != nil {
		return result, err
	}
	if result.Failed > 0 {
		return result, &idleReleaseFailuresError{failed: result.Failed, first: firstFailure}
	}
	return result, nil
}

func (r *IdleReleaser) tell(ctx context.Context, candidate upkeepstore.DueSession, binding runtimecontrol.Binding) {
	if r.Runtime == nil {
		return
	}
	err := r.Runtime.TellReleased(ctx, candidate.WorkspaceID, candidate.SessionID, binding)
	if err == nil || r.Logger == nil || ctx.Err() != nil {
		return
	}
	workload.WriteFailure(ctx, r.Logger, "upkeep.idle_release.runtime_not_told", "idle_release_runtime_not_told", workload.CauseOf(err),
		slog.String("operation", "upkeep.idle_release"),
		slog.String("event.kind", "upkeep.idle_release.runtime_not_told"),
		slog.String("component", agentcontroller.ServiceName),
		slog.String("workspace.id", candidate.WorkspaceID),
		slog.String("session.id", candidate.SessionID),
		slog.String("runtime.id", binding.RuntimeID),
		slog.String("runtime.process.id", binding.RuntimeProcessID),
		slog.Bool("retryable", false),
		slog.Bool("terminal", true),
	)
}
