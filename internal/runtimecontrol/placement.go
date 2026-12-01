package runtimecontrol

import (
	"context"
	"time"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/dbnotify"
	"github.com/tetral-ai/tetral/internal/id"
	"github.com/tetral-ai/tetral/internal/runtimeinput"
)

func RuntimeUnavailable(kind string) error {
	return PreparationError{Kind: kind, Message: "no Runtime admits this delivery now", Retryable: true}
}

func ResolveRuntimeTargetTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID string) (Binding, error) {
	current, found, err := ReadOptionalRuntimeBindingForDeliveryTx(ctx, tx, workspaceID, sessionID)
	if err != nil {
		return Binding{}, err
	}
	if found {
		process, standing, err := ProcessStandingTx(ctx, tx, current.Process(), AuthorityFrom(ctx))
		switch {
		case err != nil:
			return Binding{}, err
		case standing == ProcessOverdue:
			return Binding{}, RetireThenRefuse(current.Process(), AuthorityFrom(ctx), RuntimeUnavailable("runtime_binding_retired"))
		case standing == ProcessInTime && process.Phase == ProcessAccepting:
			return current, nil
		default:
			return Binding{}, RuntimeUnavailable("runtime_binding_not_available")
		}
	}
	binding, placed, overdue, err := placeSessionTx(ctx, tx, workspaceID, sessionID)
	switch {
	case err != nil:
		return Binding{}, err
	case placed:
		return binding, nil
	case overdue != nil:
		return Binding{}, RetireThenRefuse(*overdue, AuthorityFrom(ctx), RuntimeUnavailable("runtime_placement_unavailable"))
	default:
		return Binding{}, RuntimeUnavailable("runtime_placement_unavailable")
	}
}

func placeSessionTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID string) (Binding, bool, *ProcessIdentity, error) {
	rows, err := tx.Query(ctx, `SELECT process.runtime_id, process.runtime_process_id
	  FROM runtime_processes process
	 WHERE process.is_current AND process.retired_at IS NULL AND process.phase = 'accepting'
	 ORDER BY process.runtime_id, process.runtime_process_id`)
	if err != nil {
		return Binding{}, false, nil, err
	}
	var candidates []ProcessIdentity
	for rows.Next() {
		var identity ProcessIdentity
		if err := rows.Scan(&identity.RuntimeID, &identity.ID); err != nil {
			_ = rows.Close()
			return Binding{}, false, nil, err
		}
		candidates = append(candidates, identity)
	}
	err = rows.Err()
	if closeErr := rows.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return Binding{}, false, nil, err
	}
	for _, candidate := range candidates {
		process, standing, admitted, err := admitProcessTx(ctx, tx, candidate)
		if err != nil {
			return Binding{}, false, nil, err
		}
		if standing == ProcessOverdue {
			return Binding{}, false, &candidate, nil
		}
		if !admitted {
			continue
		}
		binding, err := bindSessionTx(ctx, tx, workspaceID, sessionID, process)
		return binding, err == nil, nil, err
	}
	return Binding{}, false, nil, nil
}

func admitProcessTx(ctx context.Context, tx *dbconnect.Tx, candidate ProcessIdentity) (Process, ProcessStanding, bool, error) {
	var locked bool
	if err := tx.QueryRow(ctx, `SELECT TRUE FROM runtime_processes WHERE runtime_id=$1 AND runtime_process_id=$2 FOR UPDATE`, candidate.RuntimeID, candidate.ID).Scan(&locked); err != nil {
		if dbconnect.IsNoRows(err) {
			return Process{}, ProcessNotWriting, false, nil
		}
		return Process{}, ProcessNotWriting, false, err
	}
	process, standing, err := ProcessStandingTx(ctx, tx, candidate, AuthorityFrom(ctx))
	if err != nil || standing != ProcessInTime || process.Phase != ProcessAccepting {
		return Process{}, standing, false, err
	}
	var bound int
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM public.tetral_runtime_process_bindings($1, $2)`, candidate.RuntimeID, candidate.ID).Scan(&bound); err != nil {
		return Process{}, standing, false, err
	}
	return process, standing, bound < process.Capacity, nil
}

func bindSessionTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID string, process Process) (Binding, error) {
	var now time.Time
	if err := tx.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&now); err != nil {
		return Binding{}, err
	}
	var generation int64
	if err := tx.QueryRow(ctx, `SELECT nextval('session_runtime_binding_generation_seq')`).Scan(&generation); err != nil {
		return Binding{}, err
	}
	binding := Binding{
		BindingID:         id.New("bind_"),
		BindingGeneration: generation,
		RuntimeID:         process.RuntimeID,
		RuntimeProcessID:  process.ID,
		Address:           process.Address,
	}
	if _, err := tx.Exec(ctx,
		`INSERT INTO session_runtime_bindings (workspace_id, session_id, binding_id, binding_generation, runtime_id, runtime_process_id, config_generation, bound_at, updated_at)
		SELECT $1, $2, $3, $4, $5, $6, session.config_generation, $7, $7
		  FROM sessions session WHERE session.workspace_id = $1 AND session.id = $2
		ON CONFLICT (workspace_id, session_id) DO UPDATE SET
			config_generation = EXCLUDED.config_generation,
			config_call_id = NULL,
			binding_id = EXCLUDED.binding_id,
			binding_generation = EXCLUDED.binding_generation,
			runtime_id = EXCLUDED.runtime_id,
			runtime_process_id = EXCLUDED.runtime_process_id,
			bound_at = EXCLUDED.bound_at,
			updated_at = EXCLUDED.updated_at`,
		workspaceID, sessionID, binding.BindingID, binding.BindingGeneration, binding.RuntimeID, binding.RuntimeProcessID, now,
	); err != nil {
		return Binding{}, err
	}
	if _, err := tx.Exec(ctx,
		`UPDATE session_runtime_status SET binding_id=$3, binding_generation=$4, updated_at=$5 WHERE workspace_id=$1 AND session_id=$2`,
		workspaceID, sessionID, binding.BindingID, binding.BindingGeneration, now,
	); err != nil {
		return Binding{}, err
	}
	if _, err := tx.Exec(ctx,
		`UPDATE session_runtime_inbox SET delivery_tries = 0, updated_at = $3
		  WHERE workspace_id = $1 AND session_id = $2 AND status = 'queued' AND binding_id IS NULL
		    AND input_kind = ANY($4::text[]) AND delivery_tries >= $5`,
		workspaceID, sessionID, now, runtimeinput.NonStartingKinds(), runtimeinput.MaxDeliveryTries,
	); err != nil {
		return Binding{}, err
	}
	return binding, dbnotify.NotifyDeliveryTx(ctx, tx)
}

func RuntimeTargetProvenGoneTx(ctx context.Context, tx *dbconnect.Tx, binding Binding) (bool, error) {
	_, standing, err := ProcessStandingTx(ctx, tx, binding.Process(), AuthorityFrom(ctx))
	switch {
	case err != nil:
		return false, err
	case standing == ProcessInTime:
		return false, nil
	case standing == ProcessOverdue:
		return false, RetireThenRefuse(binding.Process(), AuthorityFrom(ctx), RuntimeUnavailable("runtime_binding_retired"))
	default:
		return true, nil
	}
}

const AgentControllerName = "agent-controller"

type RuntimeTarget struct {
	RuntimeID        string
	RuntimeProcessID string
	Address          string
}

func RuntimeTargetOf(binding Binding) RuntimeTarget {
	return RuntimeTarget{RuntimeID: binding.RuntimeID, RuntimeProcessID: binding.RuntimeProcessID, Address: binding.Address}
}
