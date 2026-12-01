package jobrunner

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/tetral-ai/tetral/internal/queue"
	"github.com/tetral-ai/tetral/internal/workload"
)

func RunJobRunnerLoop(ctx context.Context, runner *JobRunner, logger *slog.Logger, wake *queue.WakeSignal) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if runner == nil {
		return nil
	}
	owned := *runner
	owned.AcquisitionContext = ctx
	owned.wake = wake
	owned.slots = nil
	if owned.Logger == nil {
		owned.Logger = logger
	}
	repairDone := make(chan struct{})
	if owned.Observer != nil {
		go func() {
			defer close(repairDone)
			owned.Observer.Run(ctx)
		}()
	} else {
		close(repairDone)
	}
	defer func() { <-repairDone }()
	workCtx, cancelWork := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelWork()
	done := make(chan error, 1)
	go func() {
		done <- runJobRunnerLoop(workCtx, &owned, logger)
	}()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
	}
	workload.BeginProcessShutdown(ctx)
	drain := owned.Config.DrainTimeout
	if drain <= 0 {
		drain = 30 * time.Second
	}
	join := owned.Config.CancelJoinTimeout
	if join <= 0 {
		join = 5 * time.Second
	}
	timer := time.NewTimer(drain)
	defer timer.Stop()
	select {
	case err := <-done:
		return err
	case <-timer.C:
		cancelWork()
	}
	joinTimer := time.NewTimer(join)
	defer joinTimer.Stop()
	select {
	case err := <-done:
		return err
	case <-joinTimer.C:

		if logger != nil {
			workload.WriteFailure(context.Background(), logger, "job_runner.shutdown.join_timeout", "operation_failed", workload.CauseOf(errJoinBudgetExceeded), slog.String("component", ServiceNameJobRunner))
		}
		<-done
		return errJoinBudgetExceeded
	}
}

func runJobRunnerLoop(ctx context.Context, runner *JobRunner, logger *slog.Logger) error {
	cfg := runner.effectiveConfig()
	slots := runner.jobSlots(cfg.MaxJobs)
	failures := 0
	for {
		free, _, _, closed := slots.snapshot()
		if closed {
			break
		}
		if free == 0 {

			if !runner.waitForAcquisition(ctx, slots, 0, queue.WakeSnapshot{}) {
				break
			}
			continue
		}
		acquisition, err := runner.AcquireAndDispatch(ctx)
		if errors.Is(err, ErrJobRunnerAcquisitionClosed) {
			break
		}
		delay := acquisition.RetryAfter
		if err != nil {
			if ctx.Err() != nil {
				break
			}
			logJobRunnerAcquisitionFailure(logger, err)
			delay = jobRunnerAcquisitionBackoff[min(failures, len(jobRunnerAcquisitionBackoff)-1)]
			failures++
		} else {
			failures = 0
			if acquisition.Dispatched > 0 {
				continue
			}
			if delay <= 0 {
				delay = jobRunnerDefaultRetryAfter
			}
		}
		if !runner.waitForAcquisition(ctx, slots, delay, acquisition.wake) {
			break
		}
	}

	_ = runner.JoinDispatched(context.WithoutCancel(ctx))
	return nil
}

var errJoinBudgetExceeded = errors.New("job runner cancellation join exceeded configured budget")

func logJobRunnerAcquisitionFailure(logger *slog.Logger, err error) {
	if logger == nil {
		return
	}
	workload.WriteFailure(context.Background(), logger, "job_runner.acquisition_failed", "acquisition_failed", workload.CauseOf(err),
		slog.String("operation", "job_runner.acquisition"),
		slog.String("event.kind", "acquisition_failed"),
		slog.String("component", ServiceNameJobRunner),
		slog.Bool("retryable", true),
		slog.Bool("terminal", false),
	)
}
