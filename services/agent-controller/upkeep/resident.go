package upkeep

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/tetral-ai/tetral/internal/workload"
	agentcontroller "github.com/tetral-ai/tetral/services/agent-controller"
)

type Pass func(context.Context) error

type Resident struct {
	PhasesInterval time.Duration
	DrivesInterval time.Duration
	Phases         Pass
	Drives         Pass
	After          func(time.Duration) <-chan time.Time
	OnFailure      func(error)
	Logger         *slog.Logger
}

func (r Resident) Run(ctx context.Context) {
	after := r.After
	if after == nil {
		after = time.After
	}
	loops := []struct {
		kind  string
		pass  Pass
		every time.Duration
	}{
		{"phases", r.Phases, r.PhasesInterval},
		{"drives", r.Drives, r.DrivesInterval},
	}
	var running sync.WaitGroup
	for _, loop := range loops {
		running.Add(1)
		go func() {
			defer running.Done()
			for {
				if err := loop.pass(ctx); err != nil && ctx.Err() == nil {
					r.failed(ctx, loop.kind, err)
					if r.OnFailure != nil {
						r.OnFailure(err)
					}
				}
				select {
				case <-ctx.Done():
					return
				case <-after(loop.every):
				}
			}
		}()
	}
	running.Wait()
}

func (r Resident) failed(ctx context.Context, kind string, err error) {
	if r.Logger == nil {
		return
	}
	workload.WriteFailure(ctx, r.Logger, "upkeep.pass.failed", "upkeep_pass_failed", workload.CauseOf(err),
		slog.String("operation", "upkeep."+kind),
		slog.String("event.kind", "upkeep.pass.failed"),
		slog.String("component", agentcontroller.ServiceName),
		slog.Bool("retryable", true),
		slog.Bool("terminal", false),
	)
}
