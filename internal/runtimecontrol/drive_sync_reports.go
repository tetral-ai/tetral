package runtimecontrol

import (
	"context"
	"encoding/json"
	"time"

	"github.com/tetral-ai/tetral/internal/childcontrol"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/id"
	"github.com/tetral-ai/tetral/internal/queue"
	"github.com/tetral-ai/tetral/internal/workspace"
)

type DriveSyncReport struct {
	SessionID     string
	ConnectionID  string
	MessageID     string
	BindingID     string
	ComputerID    string
	TaskID        string
	DriveSyncJSON string
}

func DriveSyncThreadTx(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, sessionID, taskID string) (string, bool, error) {
	var mainThreadID string
	if err := tx.QueryRow(ctx, `SELECT main_thread_id FROM sessions WHERE workspace_id=$1 AND id=$2`, string(ws), sessionID).Scan(&mainThreadID); dbconnect.IsNoRows(err) {
		return "", false, nil
	} else if err != nil {
		return "", false, err
	}
	if taskID == "" {
		return mainThreadID, true, nil
	}
	var threadID, threadStatus string
	err := tx.QueryRow(ctx, `SELECT d.session_thread_id,t.status FROM session_tool_dispatches d
		JOIN session_threads t ON t.workspace_id=d.workspace_id AND t.session_id=d.session_id AND t.id=d.session_thread_id
		WHERE d.workspace_id=$1 AND d.session_id=$2 AND d.task_id=$3 AND d.type='tool.execute'`, string(ws), sessionID, taskID).Scan(&threadID, &threadStatus)
	if dbconnect.IsNoRows(err) {
		return "", false, nil
	}
	if err != nil || threadID == mainThreadID {
		return mainThreadID, err == nil, err
	}
	if threadStatus == "failed" || threadStatus == "terminated" {
		return mainThreadID, true, nil
	}
	closed, err := childcontrol.ThreadOrAncestorClosingOrClosedTx(ctx, tx, string(ws), sessionID, threadID)
	if err != nil {
		return "", false, err
	}
	if closed {
		return mainThreadID, true, nil
	}
	return threadID, true, nil
}

func StoreDriveSyncReportTx(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, report DriveSyncReport, threadID string, now time.Time) error {
	runtimeInputID := queue.RuntimeInputKindDriveSync + ":" + id.New("dsr_")
	if _, err := tx.Exec(ctx, `INSERT INTO session_drive_sync_reports (workspace_id,session_id,connection_id,message_id,binding_id,computer_id,task_id,
		session_thread_id,runtime_input_id,drive_sync_json,created_at) VALUES ($1,$2,$3,$4,$5,$6,NULLIF($7,''),$8,$9,$10,$11)`,
		string(ws), report.SessionID, report.ConnectionID, report.MessageID, report.BindingID, report.ComputerID, report.TaskID,
		threadID, runtimeInputID, report.DriveSyncJSON, now); err != nil {
		return err
	}
	return AppendNonStartingInputTx(ctx, tx, string(ws), report.SessionID, threadID, runtimeInputID, queue.RuntimeInputKindDriveSync, now)
}

func MoveDriveSyncToMainThreadTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID string, threadIDs []string, now time.Time) error {
	rows, err := tx.Query(ctx, `WITH moved AS (
		SELECT inbox.runtime_input_id FROM session_runtime_inbox inbox
		 WHERE inbox.workspace_id=$1 AND inbox.session_id=$2 AND inbox.session_thread_id=ANY($3)
		   AND inbox.input_kind=$4 AND inbox.status IN ('queued','delivering','accepted')
		 FOR UPDATE
	)
	UPDATE session_runtime_inbox inbox
	   SET session_thread_id=sessions.main_thread_id,status='queued',binding_id=NULL,binding_generation=NULL,target_runtime_id=NULL,updated_at=$5
	  FROM moved, sessions
	 WHERE inbox.workspace_id=$1 AND inbox.runtime_input_id=moved.runtime_input_id
	   AND sessions.workspace_id=$1 AND sessions.id=$2
	RETURNING inbox.session_thread_id,inbox.runtime_input_id`,
		workspaceID, sessionID, threadIDs, queue.RuntimeInputKindDriveSync, now)
	if err != nil {
		return err
	}
	var inputs []AcceptedRuntimeInput
	for rows.Next() {
		input := AcceptedRuntimeInput{InputKind: queue.RuntimeInputKindDriveSync, EventIDsJSON: "[]"}
		if err := rows.Scan(&input.SessionThreadID, &input.RuntimeInputID); err != nil {
			_ = rows.Close()
			return err
		}
		inputs = append(inputs, input)
	}
	if err := rows.Close(); err != nil {
		return err
	}
	movedInputIDs := make([]string, 0, len(inputs))
	for _, input := range inputs {
		movedInputIDs = append(movedInputIDs, input.RuntimeInputID)
	}
	if err := queue.CancelActiveRuntimeInputJobsTx(ctx, tx, workspaceID, sessionID, movedInputIDs, now); err != nil {
		return err
	}
	for _, input := range inputs {
		request, err := RuntimeInputEnqueueRequest(workspaceID, sessionID, input, now)
		if err != nil {
			return err
		}
		if _, err := queue.EnqueueTx(ctx, tx, request); err != nil {
			return err
		}
	}
	return nil
}

func DriveSyncPayloadTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID, runtimeInputID string) (string, bool, error) {
	var payload struct {
		TaskID     *string         `json:"task_id"`
		ComputerID string          `json:"computer_id"`
		DriveSync  json.RawMessage `json:"drive_sync"`
	}
	var driveSync string
	err := tx.QueryRow(ctx, `SELECT task_id,computer_id,drive_sync_json FROM session_drive_sync_reports
		WHERE workspace_id=$1 AND session_id=$2 AND runtime_input_id=$3`, workspaceID, sessionID, runtimeInputID).Scan(&payload.TaskID, &payload.ComputerID, &driveSync)
	if dbconnect.IsNoRows(err) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	payload.DriveSync = json.RawMessage(driveSync)
	encoded, err := json.Marshal(payload)
	return string(encoded), err == nil, err
}
