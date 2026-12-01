package jobrunner

import (
	"context"
	"log/slog"
	"time"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/id"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/workload"
)

type ProcessTargetResolver struct{}

func runtimeUnavailable(kind string) error {
	return runtimecontrol.PreparationError{Kind: kind, Message: "no Runtime admits this delivery now", Retryable: true}
}

func (r ProcessTargetResolver) ResolveRuntimeTarget(ctx context.Context, tx *dbconnect.Tx, job RuntimeJob) (runtimecontrol.Binding, error) {
	current, found, err := runtimecontrol.ReadOptionalRuntimeBindingForDeliveryTx(ctx, tx, job.WorkspaceID, job.SessionID)
	if err != nil {
		return runtimecontrol.Binding{}, err
	}
	if found {
		process, standing, err := runtimecontrol.ProcessStandingTx(ctx, tx, current.Process(), runtimecontrol.AuthorityFrom(ctx))
		switch {
		case err != nil:
			return runtimecontrol.Binding{}, err
		case standing == runtimecontrol.ProcessOverdue:
			return runtimecontrol.Binding{}, runtimecontrol.RetireThenRefuse(current.Process(), runtimecontrol.AuthorityFrom(ctx), runtimeUnavailable("runtime_binding_retired"))
		case standing == runtimecontrol.ProcessInTime && process.Phase == runtimecontrol.ProcessAccepting:
			return current, nil
		default:
			return runtimecontrol.Binding{}, runtimeUnavailable("runtime_binding_not_available")
		}
	}
	binding, placed, overdue, err := r.placeTx(ctx, tx, job)
	switch {
	case err != nil:
		return runtimecontrol.Binding{}, err
	case placed:
		return binding, nil
	case overdue != nil:
		return runtimecontrol.Binding{}, runtimecontrol.RetireThenRefuse(*overdue, runtimecontrol.AuthorityFrom(ctx), runtimeUnavailable("runtime_placement_unavailable"))
	default:
		return runtimecontrol.Binding{}, runtimeUnavailable("runtime_placement_unavailable")
	}
}

func (r ProcessTargetResolver) placeTx(ctx context.Context, tx *dbconnect.Tx, job RuntimeJob) (runtimecontrol.Binding, bool, *runtimecontrol.ProcessIdentity, error) {
	rows, err := tx.Query(ctx, `SELECT process.runtime_id, process.runtime_process_id
	  FROM runtime_processes process
	 WHERE process.is_current AND process.retired_at IS NULL AND process.phase = 'accepting'
	 ORDER BY process.runtime_id, process.runtime_process_id`)
	if err != nil {
		return runtimecontrol.Binding{}, false, nil, err
	}
	var candidates []runtimecontrol.ProcessIdentity
	for rows.Next() {
		var identity runtimecontrol.ProcessIdentity
		if err := rows.Scan(&identity.RuntimeID, &identity.ID); err != nil {
			_ = rows.Close()
			return runtimecontrol.Binding{}, false, nil, err
		}
		candidates = append(candidates, identity)
	}
	err = rows.Err()
	if closeErr := rows.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return runtimecontrol.Binding{}, false, nil, err
	}
	for _, candidate := range candidates {
		process, standing, admitted, err := r.admitTx(ctx, tx, candidate)
		if err != nil {
			return runtimecontrol.Binding{}, false, nil, err
		}
		if standing == runtimecontrol.ProcessOverdue {
			return runtimecontrol.Binding{}, false, &candidate, nil
		}
		if !admitted {
			continue
		}
		binding, err := bindSessionTx(ctx, tx, job, process)
		return binding, err == nil, nil, err
	}
	return runtimecontrol.Binding{}, false, nil, nil
}

func (r ProcessTargetResolver) admitTx(ctx context.Context, tx *dbconnect.Tx, candidate runtimecontrol.ProcessIdentity) (runtimecontrol.Process, runtimecontrol.ProcessStanding, bool, error) {
	var locked bool
	if err := tx.QueryRow(ctx, `SELECT TRUE FROM runtime_processes WHERE runtime_id=$1 AND runtime_process_id=$2 FOR UPDATE`, candidate.RuntimeID, candidate.ID).Scan(&locked); err != nil {
		if dbconnect.IsNoRows(err) {
			return runtimecontrol.Process{}, runtimecontrol.ProcessNotWriting, false, nil
		}
		return runtimecontrol.Process{}, runtimecontrol.ProcessNotWriting, false, err
	}
	process, standing, err := runtimecontrol.ProcessStandingTx(ctx, tx, candidate, runtimecontrol.AuthorityFrom(ctx))
	if err != nil || standing != runtimecontrol.ProcessInTime || process.Phase != runtimecontrol.ProcessAccepting {
		return runtimecontrol.Process{}, standing, false, err
	}
	var bound int
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM public.tetral_runtime_process_bindings($1, $2)`, candidate.RuntimeID, candidate.ID).Scan(&bound); err != nil {
		return runtimecontrol.Process{}, standing, false, err
	}
	return process, standing, bound < process.Capacity, nil
}

func bindSessionTx(ctx context.Context, tx *dbconnect.Tx, job RuntimeJob, process runtimecontrol.Process) (runtimecontrol.Binding, error) {
	var now time.Time
	if err := tx.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&now); err != nil {
		return runtimecontrol.Binding{}, err
	}
	var generation int64
	if err := tx.QueryRow(ctx, `SELECT nextval('session_runtime_binding_generation_seq')`).Scan(&generation); err != nil {
		return runtimecontrol.Binding{}, err
	}
	binding := runtimecontrol.Binding{
		BindingID:         id.New("bind_"),
		BindingGeneration: generation,
		RuntimeID:         process.RuntimeID,
		RuntimeProcessID:  process.ID,
		Address:           process.Address,
	}
	if _, err := tx.Exec(ctx,
		`INSERT INTO session_runtime_bindings (workspace_id, session_id, binding_id, binding_generation, runtime_id, runtime_process_id, bound_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $7)
		ON CONFLICT (workspace_id, session_id) DO UPDATE SET
			binding_id = EXCLUDED.binding_id,
			binding_generation = EXCLUDED.binding_generation,
			runtime_id = EXCLUDED.runtime_id,
			runtime_process_id = EXCLUDED.runtime_process_id,
			bound_at = EXCLUDED.bound_at,
			updated_at = EXCLUDED.updated_at`,
		job.WorkspaceID, job.SessionID, binding.BindingID, binding.BindingGeneration, binding.RuntimeID, binding.RuntimeProcessID, now,
	); err != nil {
		return runtimecontrol.Binding{}, err
	}
	if _, err := tx.Exec(ctx,
		`UPDATE session_runtime_status SET binding_id=$3, binding_generation=$4, updated_at=$5 WHERE workspace_id=$1 AND session_id=$2`,
		job.WorkspaceID, job.SessionID, binding.BindingID, binding.BindingGeneration, now,
	); err != nil {
		return runtimecontrol.Binding{}, err
	}
	if err := enqueueQueuedNonStartingInputsTx(ctx, tx, job.WorkspaceID, job.SessionID, now); err != nil {
		return runtimecontrol.Binding{}, err
	}
	return binding, nil
}

func (r ProcessTargetResolver) CleanupTargetProvenGone(ctx context.Context, tx *dbconnect.Tx, _ RuntimeJob, binding runtimecontrol.Binding) (bool, error) {
	_, standing, err := runtimecontrol.ProcessStandingTx(ctx, tx, binding.Process(), runtimecontrol.AuthorityFrom(ctx))
	switch {
	case err != nil:
		return false, err
	case standing == runtimecontrol.ProcessInTime:
		return false, nil
	case standing == runtimecontrol.ProcessOverdue:
		return false, runtimecontrol.RetireThenRefuse(binding.Process(), runtimecontrol.AuthorityFrom(ctx), runtimeUnavailable("runtime_binding_retired"))
	default:
		return true, nil
	}
}

type RuntimeObserver struct {
	Client   *dbconnect.Client
	Interval time.Duration
	Logger   *slog.Logger
	after    func(time.Duration) <-chan time.Time
}

func (o *RuntimeObserver) Run(ctx context.Context) {
	if o == nil || o.Client == nil || o.Interval <= 0 {
		return
	}
	after := o.after
	if after == nil {
		after = time.After
	}
	for {
		o.Observe(ctx)
		select {
		case <-ctx.Done():
			return
		case <-after(o.Interval):
		}
	}
}

func (o *RuntimeObserver) Observe(ctx context.Context) int {
	overdue, err := runtimecontrol.OverdueProcesses(ctx, o.Client, runtimecontrol.AuthorityFrom(ctx))
	if err != nil {
		o.failed(ctx, err)
		return 0
	}
	retired := 0
	for _, identity := range overdue {
		done, retirement, err := runtimecontrol.RetireOverdueProcess(ctx, o.Client, identity, runtimecontrol.AuthorityFrom(ctx))
		if err != nil {
			o.failed(ctx, err)
			continue
		}
		if done {
			retired++
			if o.Logger != nil {
				o.Logger.InfoContext(ctx, "job_runner.runtime_process.retired",
					slog.String("component", ServiceNameJobRunner),
					slog.String("event.kind", "runtime_process_retired"),
					slog.String("operation", "job_runner.runtime_observer"),
					slog.String("runtime.id", identity.RuntimeID),
					slog.String("runtime.process.id", identity.ID),
					slog.Int("runtime.sessions", retirement.Sessions),
					slog.Int("runtime.inputs", retirement.HandedOff),
				)
			}
		}
	}
	return retired
}

func (o *RuntimeObserver) failed(ctx context.Context, err error) {
	if o.Logger != nil && ctx.Err() == nil {
		workload.WriteFailure(ctx, o.Logger, "job_runner.runtime_observer.failed", "runtime_observer_failed", workload.CauseOf(err),
			slog.String("operation", "job_runner.runtime_observer"),
			slog.String("event.kind", "runtime_observer_failed"),
			slog.String("component", ServiceNameJobRunner),
			slog.Bool("retryable", true),
			slog.Bool("terminal", false),
		)
	}
}
