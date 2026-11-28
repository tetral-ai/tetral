package runtimecontrol

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgtype"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/id"
	"github.com/tetral-ai/tetral/internal/sessioneventwrite"
)

func RefreshSessionStatusTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID string, sessionIdle time.Duration, now time.Time) error {
	var stored, sessionStatus string
	if err := tx.QueryRow(ctx, `SELECT srs.status,s.status FROM session_runtime_status srs
		JOIN sessions s ON s.workspace_id=srs.workspace_id AND s.id=srs.session_id
		WHERE srs.workspace_id=$1 AND srs.session_id=$2 FOR UPDATE OF srs`, workspaceID, sessionID).Scan(&stored, &sessionStatus); err != nil {
		return err
	}
	if sessionStatus == "terminated" {
		return nil
	}
	var active bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM session_threads
		WHERE workspace_id=$1 AND session_id=$2 AND status IN ('running','rescheduling'))`, workspaceID, sessionID).Scan(&active); err != nil {
		return err
	}
	switch {
	case stored == "idle" && active:
		eventID, err := insertSessionStatusEventTx(ctx, tx, workspaceID, sessionID, "session.status_running", `{"type":"session.status_running"}`, now)
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `UPDATE session_runtime_status SET status='running',status_event_id=$3,running_since=$4,idle_since=NULL,
			cleanup_after=NULL,cleanup_enqueued_at=NULL,cleanup_claimed_at=NULL,cleanup_job_id=NULL,updated_at=$4
			WHERE workspace_id=$1 AND session_id=$2`, workspaceID, sessionID, eventID, now)
		return err
	case stored == "running" && !active:
		if sessionIdle <= 0 {
			return errSessionIdleTimeMissing
		}
		eventID, err := insertSessionIdleEventTx(ctx, tx, workspaceID, sessionID, now)
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `UPDATE session_runtime_status SET status='idle',status_event_id=$3,idle_since=$4,
			active_seconds_total=active_seconds_total+CASE WHEN running_since IS NULL THEN 0 ELSE GREATEST(0,EXTRACT(EPOCH FROM ($4-running_since))) END,
			running_since=NULL,cleanup_after=$5,cleanup_enqueued_at=NULL,cleanup_claimed_at=NULL,cleanup_job_id=NULL,updated_at=$4
			WHERE workspace_id=$1 AND session_id=$2`, workspaceID, sessionID, eventID, now, now.Add(sessionIdle))
		return err
	}
	return nil
}

type sessionIdleStopReason func(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID string) (string, error)

func WriteFurtherSessionIdleTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID string, now time.Time) error {
	return writeFurtherSessionIdleTx(ctx, tx, workspaceID, sessionID, now, sessionIdleStopReasonTx)
}

func writeFurtherSessionIdleTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID string, now time.Time, stopReason sessionIdleStopReason) error {
	var published bool
	err := tx.QueryRow(ctx, `SELECT srs.status_event_id IS NOT NULL FROM session_runtime_status srs
		JOIN sessions s ON s.workspace_id=srs.workspace_id AND s.id=srs.session_id
		WHERE srs.workspace_id=$1 AND srs.session_id=$2 AND srs.status='idle' AND s.status<>'terminated'
		AND NOT EXISTS (SELECT 1 FROM session_threads thread
		  WHERE thread.workspace_id=$1 AND thread.session_id=$2 AND thread.status IN ('running','rescheduling'))
		FOR UPDATE OF srs`, workspaceID, sessionID).Scan(&published)
	if dbconnect.IsNoRows(err) || (err == nil && !published) {
		return nil
	}
	if err != nil {
		return err
	}
	eventID, err := insertSessionIdleEventOfTx(ctx, tx, workspaceID, sessionID, now, stopReason)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `UPDATE session_runtime_status SET status_event_id=$3,updated_at=$4 WHERE workspace_id=$1 AND session_id=$2`,
		workspaceID, sessionID, eventID, now)
	return err
}

func insertSessionIdleEventTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID string, now time.Time) (string, error) {
	return insertSessionIdleEventOfTx(ctx, tx, workspaceID, sessionID, now, sessionIdleStopReasonTx)
}

func insertSessionIdleEventOfTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID string, now time.Time, reason sessionIdleStopReason) (string, error) {
	stopReason, err := reason(ctx, tx, workspaceID, sessionID)
	if err != nil {
		return "", err
	}
	payload, err := IdleStatusPayloadJSON(stopReason)
	if err != nil {
		return "", err
	}
	return insertSessionStatusEventTx(ctx, tx, workspaceID, sessionID, "session.status_idle", payload, now)
}

func sessionIdleStopReasonTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID string) (string, error) {
	rows, err := tx.Query(ctx, `SELECT role, status, COALESCE(stop_reason, ''), stop_reason_event_ids FROM session_threads
		WHERE workspace_id=$1 AND session_id=$2 AND role IN ('main','subagent')
		ORDER BY role='main' DESC, storage_sequence`, workspaceID, sessionID)
	if err != nil {
		return "", err
	}
	defer func() { _ = rows.Close() }()
	mainStopReason := StopReasonEndTurn
	var waiting []string
	requiresAction := false
	for rows.Next() {
		var role, threadStatus, stopReason string
		var eventIDs []string
		if err := rows.Scan(&role, &threadStatus, &stopReason, pgtype.NewMap().SQLScanner(&eventIDs)); err != nil {
			return "", err
		}
		if role == "main" && stopReason != "" && stopReason != StopReasonRequiresAction {
			mainStopReason = stopReason
		}
		if threadStatus == "idle" && stopReason == StopReasonRequiresAction {
			requiresAction = true
			waiting = append(waiting, eventIDs...)
		}
	}
	if err := rows.Err(); err != nil {
		return "", err
	}
	if !requiresAction {
		return StopReasonJSON(mainStopReason, nil)
	}
	return StopReasonJSON(StopReasonRequiresAction, waiting)
}

func insertSessionStatusEventTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID, eventType, payloadJSON string, now time.Time) (string, error) {
	var sequence int64
	if err := tx.QueryRow(ctx, `SELECT COALESCE(MAX(sequence),0)+1 FROM session_events
		WHERE workspace_id=$1 AND session_id=$2 AND session_thread_id IS NULL`, workspaceID, sessionID).Scan(&sequence); err != nil {
		return "", err
	}
	eventID := id.New("evt_")
	_, err := sessioneventwrite.InsertInitialTx(ctx, tx, sessioneventwrite.InitialEvent{
		WorkspaceID: workspaceID, SessionID: sessionID, EventID: eventID, Sequence: sequence, Type: eventType,
		PayloadJSON: payloadJSON, Visibility: "public", SessionVisible: true,
		CreatedAt: now, ProcessedAt: &now,
	})
	return eventID, err
}
