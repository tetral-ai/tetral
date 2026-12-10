package runtimecontrol

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/tetral-ai/tetral/internal/childcontrol"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/dbnotify"
	"github.com/tetral-ai/tetral/internal/id"
	"github.com/tetral-ai/tetral/internal/protocol"
	"github.com/tetral-ai/tetral/internal/runtimeinput"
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
	runtimeInputID := runtimeinput.KindDriveSync + ":" + id.New("dsr_")
	if _, err := tx.Exec(ctx, `INSERT INTO session_drive_sync_reports (workspace_id,session_id,connection_id,message_id,binding_id,computer_id,task_id,
		session_thread_id,runtime_input_id,drive_sync_json,created_at) VALUES ($1,$2,$3,$4,$5,$6,NULLIF($7,''),$8,$9,$10,$11)`,
		string(ws), report.SessionID, report.ConnectionID, report.MessageID, report.BindingID, report.ComputerID, report.TaskID,
		threadID, runtimeInputID, report.DriveSyncJSON, now); err != nil {
		return err
	}
	return AppendNonStartingInputTx(ctx, tx, string(ws), report.SessionID, threadID, runtimeInputID, runtimeinput.KindDriveSync, now)
}

func MoveDriveSyncToMainThreadTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID string, threadIDs []string, now time.Time) error {
	rows, err := tx.Query(ctx, `WITH moved AS (
		SELECT inbox.runtime_input_id FROM session_runtime_inbox inbox
		 WHERE inbox.workspace_id=$1 AND inbox.session_id=$2 AND inbox.session_thread_id=ANY($3)
		   AND inbox.input_kind=$4 AND inbox.status IN ('queued','delivering','accepted')
		 FOR UPDATE
	)
	UPDATE session_runtime_inbox inbox
	   SET session_thread_id=sessions.main_thread_id,status='queued',binding_id=NULL,binding_generation=NULL,target_runtime_id=NULL,
	       delivery_tries=0,delivery_refused=FALSE,delivery_call_id=NULL,updated_at=$5
	  FROM moved, sessions
	 WHERE inbox.workspace_id=$1 AND inbox.runtime_input_id=moved.runtime_input_id
	   AND sessions.workspace_id=$1 AND sessions.id=$2
	RETURNING inbox.runtime_input_id`,
		workspaceID, sessionID, threadIDs, runtimeinput.KindDriveSync, now)
	if err != nil {
		return err
	}
	moved := false
	for rows.Next() {
		moved = true
	}
	if err := rows.Close(); err != nil {
		return err
	}
	if !moved {
		return nil
	}
	return dbnotify.NotifyDeliveryTx(ctx, tx)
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

func DriveSyncNoticeTextTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID, runtimeInputID string) (string, bool, error) {
	var computerID, driveSync string
	err := tx.QueryRow(ctx, `SELECT computer_id,drive_sync_json FROM session_drive_sync_reports
		WHERE workspace_id=$1 AND session_id=$2 AND runtime_input_id=$3`, workspaceID, sessionID, runtimeInputID).Scan(&computerID, &driveSync)
	if dbconnect.IsNoRows(err) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	outcome, err := protocol.DecodeDriveSyncOutcome([]byte(driveSync))
	if err != nil {
		return "", false, fmt.Errorf("stored drive sync report %s: %w", runtimeInputID, err)
	}
	return DriveSyncBlock("Drive sync of earlier writes on computer "+computerID, sessionID, outcome), true, nil
}

func DriveSyncBlock(opening, sessionID string, outcome protocol.DriveSyncOutcome) string {
	lines := driveSyncLines{RejectedTotal: outcome.RejectedTotal, NotSyncedTotal: outcome.NotSyncedTotal, DownloadingTotal: outcome.DownloadingTotal}
	for _, failure := range outcome.Unmounted.Value {
		lines.Unmounted = append(lines.Unmounted, driveMountFailureLine(failure))
	}
	for _, rejection := range outcome.Rejected {
		lines.Rejected = append(lines.Rejected, driveRejectionLine(sessionID, rejection))
	}
	for _, path := range outcome.NotSynced {
		lines.NotSynced = append(lines.NotSynced, driveNotSyncedLine(path))
	}
	for _, download := range outcome.Downloading.Value {
		lines.Downloading = append(lines.Downloading, fmt.Sprintf("%s: %d of %d bytes", download.Path, download.DownloadedBytes, download.SizeBytes))
	}
	return driveSyncBlockText(opening, outcome.Committed, outcome.Deleted, lines)
}

type driveSyncLines struct {
	Unmounted        []string
	UnmountedTotal   protocol.Optional[int64]
	Rejected         []string
	RejectedTotal    protocol.Optional[int64]
	NotSynced        []string
	NotSyncedTotal   protocol.Optional[int64]
	Downloading      []string
	DownloadingTotal protocol.Optional[int64]
}

func driveMountFailureLine(failure protocol.DriveMountFailure) string {
	return failure.DriveID + ": " + failure.Error
}

func driveRejectionLine(sessionID string, rejection protocol.DriveRejection) string {
	return rejection.Path + ": " + driveRejectionText(sessionID, rejection)
}

func driveNotSyncedLine(path protocol.DriveNotSynced) string {
	return path.Path + ": " + driveNotSyncedText(path.Reason)
}

func driveSyncBlockText(opening string, committed, deleted int64, lines driveSyncLines) string {
	var block strings.Builder
	fmt.Fprintf(&block, "%s: saved %d written and %d deleted files to the drives", opening, committed, deleted)
	section := func(heading string, entries []string, total protocol.Optional[int64]) {
		if len(entries) == 0 && !total.Set {
			return
		}
		block.WriteString("\n" + heading)
		for _, entry := range entries {
			block.WriteString("\n" + entry)
		}
		if total.Set {
			fmt.Fprintf(&block, "\n... and %d more", total.Value-int64(len(entries)))
		}
	}
	section("Drives that failed to mount; $TETRAL_DRIVES/<drive_id> is missing on the computer until a later command there mounts it:", lines.Unmounted, lines.UnmountedTotal)
	section("Not saved; each path again holds the drive's version, or no file where the drive has none:", lines.Rejected, lines.RejectedTotal)
	section("Not synced to the drives:", lines.NotSynced, lines.NotSyncedTotal)
	section("Still downloading; a command reading these files waits until they arrive:", lines.Downloading, lines.DownloadingTotal)
	return block.String()
}

func driveRejectionText(sessionID string, rejection protocol.DriveRejection) string {
	switch rejection.Reason {
	case "path_rule":
		return "breaks a drive path rule: " + rejection.Rule.Value
	case "limit":
		return "exceeds a drive limit: " + rejection.Rule.Value
	}
	changed := "the drive changed first"
	if rejection.CurrentVersionID.Set {
		changed += " and holds version " + rejection.CurrentVersionID.Value + " by " + driveWriterText(sessionID, rejection.CurrentWriter.Value)
	}
	if rejection.Change == "delete" {
		return changed + "; the file was not deleted."
	}
	return changed + "; your change is lost. Read the file again and redo it if it still applies."
}

func driveWriterText(sessionID string, writer protocol.DriveWriter) string {
	switch writer.Type {
	case "api_actor":
		return "API key " + writer.APIKeyID
	case "user_actor":
		return "user " + writer.UserID
	case "service_account_actor":
		return "service account " + writer.ServiceAccountID
	}
	if writer.SessionID == sessionID {
		return "this session on computer " + writer.ComputerID
	}
	return "session " + writer.SessionID + " on computer " + writer.ComputerID
}

func driveNotSyncedText(reason string) string {
	switch reason {
	case "git_repository":
		return "Git repository; it stays on the computer"
	case "symlink":
		return "symbolic link; it stays on the computer"
	case "special_file":
		return "special file; it stays on the computer"
	case "uploading":
		return "still uploading; it is saved when its upload ends, and a later drive sync report tells you if the drive rejects it"
	}
	return "upload failed; the change stays on the computer until it is tried again"
}
