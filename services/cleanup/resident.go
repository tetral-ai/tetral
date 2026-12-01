package tetralcleanup

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/tetral-ai/tetral/internal/workload"
)

type Pass func(context.Context) error

type Resident struct {
	PhasesInterval time.Duration
	DrivesInterval time.Duration
	Phases         Pass
	Drives         Pass
	After          func(time.Duration) <-chan time.Time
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
	workload.WriteFailure(ctx, r.Logger, "cleanup.pass.failed", "cleanup_pass_failed", workload.CauseOf(err),
		slog.String("operation", "cleanup."+kind),
		slog.String("event.kind", "cleanup.pass.failed"),
		slog.String("component", ServiceName),
		slog.Bool("retryable", true),
		slog.Bool("terminal", false),
	)
}
