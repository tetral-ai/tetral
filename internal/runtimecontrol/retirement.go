package runtimecontrol

import (
	"context"
	"time"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/dbnotify"
	"github.com/tetral-ai/tetral/internal/incharge"
)

type RescheduleBudgets struct {
	ProviderReschedule   int64
	CompactionReschedule int64
}

type Authority struct {
	Freshness   incharge.Limit
	Budgets     RescheduleBudgets
	SessionIdle time.Duration
}

func DefaultAuthority() Authority {
	return Authority{
		Freshness:   incharge.Controller{}.Limit(DefaultProcessPolicy().Freshness),
		Budgets:     RescheduleBudgets{ProviderReschedule: DefaultProviderRescheduleBudget, CompactionReschedule: DefaultCompactionRescheduleBudget},
		SessionIdle: DefaultSessionIdleCleanup,
	}
}

type Retirement struct {
	Sessions  int
	HandedOff int
}

func RetireProcessTx(ctx context.Context, tx *dbconnect.Tx, identity ProcessIdentity, authority Authority, now time.Time) (Retirement, error) {
	var retirement Retirement
	result, err := tx.Exec(ctx, `UPDATE runtime_processes SET is_current=FALSE, retired_at=$3 WHERE runtime_id=$1 AND runtime_process_id=$2 AND retired_at IS NULL`, identity.RuntimeID, identity.ID, now)
	if err != nil || !RowsAffected(result) {
		return retirement, err
	}
	var scoped string
	if err := tx.QueryRow(ctx, `SELECT COALESCE(current_setting('tetral.workspace_id', true), '')`).Scan(&scoped); err != nil {
		return retirement, err
	}
	rows, err := tx.Query(ctx, `SELECT workspace_id, session_id FROM public.tetral_runtime_process_bindings($1, $2)`, identity.RuntimeID, identity.ID)
	if err != nil {
		return retirement, err
	}
	type boundSession struct{ workspaceID, sessionID string }
	var sessions []boundSession
	for rows.Next() {
		var session boundSession
		if err := rows.Scan(&session.workspaceID, &session.sessionID); err != nil {
			_ = rows.Close()
			return retirement, err
		}
		sessions = append(sessions, session)
	}
	err = rows.Err()
	if closeErr := rows.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return retirement, err
	}
	for _, session := range sessions {
		if _, err := tx.Exec(ctx, `SELECT set_config('tetral.workspace_id', $1, true)`, session.workspaceID); err != nil {
			return retirement, err
		}
		handedOff, err := handBackLostBindingTx(ctx, tx, session.workspaceID, session.sessionID, identity, authority, now)
		if err != nil {
			return retirement, err
		}
		retirement.Sessions++
		retirement.HandedOff += handedOff
	}
	if _, err := tx.Exec(ctx, `SELECT set_config('tetral.workspace_id', $1, true)`, scoped); err != nil {
		return retirement, err
	}
	return retirement, dbnotify.NotifyDeliveryTx(ctx, tx)
}

func handBackLostBindingTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID string, identity ProcessIdentity, authority Authority, now time.Time) (int, error) {
	if _, err := LockSessionRuntimeArbitrationTx(ctx, tx, workspaceID, sessionID); err != nil {
		return 0, err
	}
	binding, found, err := ReadOptionalRuntimeBindingForDeliveryTx(ctx, tx, workspaceID, sessionID)
	if err != nil || !found || binding.RuntimeID != identity.RuntimeID || binding.RuntimeProcessID != identity.ID {
		return 0, err
	}
	var statusHeld bool
	if err := tx.QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM session_runtime_status
		  WHERE workspace_id=$1 AND session_id=$2 AND binding_id=$3 AND binding_generation=$4
		  FOR UPDATE)`,
		workspaceID, sessionID, binding.BindingID, binding.BindingGeneration,
	).Scan(&statusHeld); err != nil {
		return 0, err
	}
	handedOff := 0
	if statusHeld {
		if _, handedOff, err = repairLostBindingTx(ctx, tx, workspaceID, sessionID, binding, authority.Budgets, authority.SessionIdle, now); err != nil {
			return 0, err
		}
	} else if handedOff, err = HandBackRuntimeInputsTx(ctx, tx, workspaceID, sessionID, binding, now); err != nil {
		return 0, err
	}
	if _, err := tx.Exec(ctx,
		`DELETE FROM session_runtime_bindings
		  WHERE workspace_id=$1 AND session_id=$2 AND binding_id=$3 AND binding_generation=$4`,
		workspaceID, sessionID, binding.BindingID, binding.BindingGeneration,
	); err != nil {
		return 0, err
	}
	_, err = tx.Exec(ctx,
		`UPDATE session_runtime_status
		    SET cleanup_after=NULL, binding_id=NULL, binding_generation=NULL, updated_at=$5
		  WHERE workspace_id=$1 AND session_id=$2 AND binding_id=$3 AND binding_generation=$4`,
		workspaceID, sessionID, binding.BindingID, binding.BindingGeneration, now,
	)
	return handedOff, err
}

func RetireOverdueProcess(ctx context.Context, client *dbconnect.Client, identity ProcessIdentity, authority Authority) (bool, Retirement, error) {
	var retired bool
	var retirement Retirement
	err := client.WithTx(ctx, "runtimecontrol.retire_overdue_process", nil, func(tx *dbconnect.Tx) error {
		freshness, err := authority.Freshness.Tx(ctx, tx)
		if err != nil {
			return err
		}
		if err := tx.QueryRow(ctx, `SELECT 1 FROM runtime_identities WHERE runtime_id=$1 FOR UPDATE`, identity.RuntimeID).Scan(new(int)); err != nil {
			return err
		}
		if err := lockBoundSessionsTx(ctx, tx, identity); err != nil {
			return err
		}
		process, found, err := readProcessTx(ctx, tx, identity, "FOR UPDATE")
		if err != nil || !found || !process.Current || process.RetiredAt.Valid {
			return err
		}
		reportedAt, err := lockLivenessTx(ctx, tx, identity, "FOR UPDATE")
		if err != nil {
			return err
		}
		now, err := databaseNowTx(ctx, tx)
		if err != nil {
			return err
		}
		if !overdue(freshness, reportedAt, now) {
			return nil
		}
		retirement, err = RetireProcessTx(ctx, tx, identity, authority, now)
		retired = err == nil
		return err
	})
	return retired, retirement, err
}

func OverdueProcesses(ctx context.Context, client *dbconnect.Client, authority Authority) ([]ProcessIdentity, error) {
	var overdue []ProcessIdentity
	err := client.WithTx(ctx, "runtimecontrol.overdue_processes", nil, func(tx *dbconnect.Tx) error {
		freshness, err := authority.Freshness.Tx(ctx, tx)
		if err != nil {
			return err
		}
		rows, err := tx.Query(ctx, `SELECT process.runtime_id, process.runtime_process_id
	  FROM runtime_processes process JOIN runtime_process_liveness live USING (runtime_id, runtime_process_id)
	 WHERE process.is_current AND process.retired_at IS NULL
	   AND (live.reported_at IS NULL OR live.reported_at + make_interval(secs => $1) < clock_timestamp())
	 ORDER BY process.runtime_id`, freshness.Seconds())
		if err != nil {
			return err
		}
		defer func() { _ = rows.Close() }()
		overdue = overdue[:0]
		for rows.Next() {
			var identity ProcessIdentity
			if err := rows.Scan(&identity.RuntimeID, &identity.ID); err != nil {
				return err
			}
			overdue = append(overdue, identity)
		}
		return rows.Err()
	})
	return overdue, err
}

type authorityKey struct{}

func ContextWithAuthority(ctx context.Context, authority Authority) context.Context {
	return context.WithValue(ctx, authorityKey{}, authority)
}

func AuthorityFrom(ctx context.Context) Authority {
	if authority, ok := ctx.Value(authorityKey{}).(Authority); ok {
		return authority
	}
	return DefaultAuthority()
}

func lockBoundSessionsTx(ctx context.Context, tx *dbconnect.Tx, identity ProcessIdentity) error {
	var scoped string
	if err := tx.QueryRow(ctx, `SELECT COALESCE(current_setting('tetral.workspace_id', true), '')`).Scan(&scoped); err != nil {
		return err
	}
	rows, err := tx.Query(ctx, `SELECT workspace_id, session_id FROM public.tetral_runtime_process_bindings($1, $2) ORDER BY workspace_id, session_id`, identity.RuntimeID, identity.ID)
	if err != nil {
		return err
	}
	type boundSession struct{ workspaceID, sessionID string }
	var sessions []boundSession
	for rows.Next() {
		var session boundSession
		if err := rows.Scan(&session.workspaceID, &session.sessionID); err != nil {
			_ = rows.Close()
			return err
		}
		sessions = append(sessions, session)
	}
	err = rows.Err()
	if closeErr := rows.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	for _, session := range sessions {
		if _, err := tx.Exec(ctx, `SELECT set_config('tetral.workspace_id', $1, true)`, session.workspaceID); err != nil {
			return err
		}
		if _, err := LockSessionRuntimeArbitrationTx(ctx, tx, session.workspaceID, session.sessionID); err != nil && !IsScopeSupersededError(err) {
			return err
		}
	}
	_, err = tx.Exec(ctx, `SELECT set_config('tetral.workspace_id', $1, true)`, scoped)
	return err
}
