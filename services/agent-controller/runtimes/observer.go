package runtimes

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/workload"
	agentcontroller "github.com/tetral-ai/tetral/services/agent-controller"
)

type Observer struct {
	Client   *dbconnect.Client
	Interval time.Duration
	Logger   *slog.Logger
	after    func(time.Duration) <-chan time.Time
}

func (o *Observer) Run(ctx context.Context) error {
	if o == nil || o.Client == nil || o.Interval <= 0 {
		return nil
	}
	after := o.after
	if after == nil {
		after = time.After
	}
	for {
		if _, err := o.Observe(ctx); errors.Is(err, runtimecontrol.ErrControllerReplaced) {
			return err
		}
		select {
		case <-ctx.Done():
			return nil
		case <-after(o.Interval):
		}
	}
}

func (o *Observer) Observe(ctx context.Context) (int, error) {
	authority := runtimecontrol.AuthorityFrom(ctx)
	if err := runtimecontrol.RequireControllerIncarnation(ctx, o.Client, authority.ControllerIncarnation); err != nil {
		if errors.Is(err, runtimecontrol.ErrControllerReplaced) {
			return 0, err
		}
		o.failed(ctx, err)
		return 0, nil
	}
	overdue, err := runtimecontrol.OverdueProcesses(ctx, o.Client, authority)
	if err != nil {
		o.failed(ctx, err)
		return 0, nil
	}
	retired := 0
	for _, identity := range overdue {
		done, retirement, err := runtimecontrol.RetireOverdueProcess(ctx, o.Client, identity, authority)
		if errors.Is(err, runtimecontrol.ErrControllerReplaced) {
			return retired, err
		}
		if err != nil {
			o.failed(ctx, err)
			continue
		}
		if done {
			retired++
			if o.Logger != nil {
				o.Logger.InfoContext(ctx, "runtimes.process.retired",
					slog.String("component", agentcontroller.ServiceName),
					slog.String("event.kind", "runtime_process_retired"),
					slog.String("operation", "runtimes.observer"),
					slog.String("runtime.id", identity.RuntimeID),
					slog.String("runtime.process.id", identity.ID),
					slog.Int("runtime.sessions", retirement.Sessions),
					slog.Int("runtime.inputs", retirement.HandedOff),
				)
			}
		}
	}
	return retired, nil
}

func (o *Observer) failed(ctx context.Context, err error) {
	if o.Logger != nil && ctx.Err() == nil {
		workload.WriteFailure(ctx, o.Logger, "runtimes.observer.failed", "runtime_observer_failed", workload.CauseOf(err),
			slog.String("operation", "runtimes.observer"),
			slog.String("event.kind", "runtime_observer_failed"),
			slog.String("component", agentcontroller.ServiceName),
			slog.Bool("retryable", true),
			slog.Bool("terminal", false),
		)
	}
}
