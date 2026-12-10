package runtimecontrol

import (
	"context"
	"database/sql"
	"encoding/json"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/sessioneventwrite"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

type MailboxRow struct {
	SessionThreadID     string
	RuntimeInputID      string
	AcceptOrder         int64
	InputKind           string
	Status              string
	RunID               sql.NullString
	ContentJSON         sql.NullString
	RejectionReasonCode sql.NullString
	EventIDs            []string
	BindingID           sql.NullString
	BindingGeneration   sql.NullInt64
	TargetRuntimeID     sql.NullString
}

const mailboxColumnsSQL = `session_thread_id, runtime_input_id, accept_order, input_kind, status, run_id,
	content_json, rejection_reason_code, event_ids_json, binding_id, binding_generation, target_runtime_id`

func scanMailboxRow(row interface{ Scan(...any) error }) (MailboxRow, error) {
	var mailbox MailboxRow
	var eventIDsJSON string
	if err := row.Scan(&mailbox.SessionThreadID, &mailbox.RuntimeInputID, &mailbox.AcceptOrder, &mailbox.InputKind, &mailbox.Status,
		&mailbox.RunID, &mailbox.ContentJSON, &mailbox.RejectionReasonCode, &eventIDsJSON,
		&mailbox.BindingID, &mailbox.BindingGeneration, &mailbox.TargetRuntimeID); err != nil {
		return MailboxRow{}, err
	}
	if err := json.Unmarshal([]byte(DefaultString(eventIDsJSON, "[]")), &mailbox.EventIDs); err != nil {
		return MailboxRow{}, status.Error(codes.FailedPrecondition, "runtime inbox payload is invalid")
	}
	return mailbox, nil
}

func LockMailboxRowTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID, runtimeInputID string) (MailboxRow, bool, error) {
	mailbox, err := scanMailboxRow(tx.QueryRow(ctx,
		`SELECT `+mailboxColumnsSQL+` FROM session_runtime_inbox
		  WHERE workspace_id = $1 AND session_id = $2 AND runtime_input_id = $3 FOR UPDATE`,
		workspaceID, sessionID, runtimeInputID))
	if dbconnect.IsNoRows(err) {
		return MailboxRow{}, false, nil
	}
	return mailbox, err == nil, err
}

func MailboxRowsTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID, where string, args ...any) ([]MailboxRow, error) {
	rows, err := tx.Query(ctx,
		`SELECT `+mailboxColumnsSQL+` FROM session_runtime_inbox
		  WHERE workspace_id = $1 AND session_id = $2 AND (`+where+`)
		  ORDER BY accept_order`,
		append([]any{workspaceID, sessionID}, args...)...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	result := make([]MailboxRow, 0)
	for rows.Next() {
		mailbox, err := scanMailboxRow(rows)
		if err != nil {
			return nil, err
		}
		result = append(result, mailbox)
	}
	return result, rows.Err()
}

func MarkEventsProcessedTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID string, eventIDs []string, now time.Time) error {
	for _, eventID := range eventIDs {
		if _, _, err := sessioneventwrite.RecordProcessedRevisionTx(ctx, tx, sessioneventwrite.ProcessedRevision{
			WorkspaceID: workspaceID, SessionID: sessionID, EventID: eventID, ProcessedAt: now,
		}); err != nil {
			return err
		}
	}
	return nil
}

type CommittedInput struct {
	RuntimeInputID string
	Sequences      []int64
	Inserted       bool
}

func CommitInputRowTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, runtimeInputID, runID string, now time.Time) (bool, error) {
	result, err := tx.Exec(ctx,
		`UPDATE session_runtime_inbox
		    SET status = 'committed', committed_at = COALESCE(committed_at, $5), updated_at = $5,
		        run_id = COALESCE(run_id, NULLIF($6, ''))
		  WHERE workspace_id = $1 AND session_id = $2 AND session_thread_id = $3 AND runtime_input_id = $4
		    AND status IN ('queued', 'delivering', 'accepted')`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), runtimeInputID, now, runID,
	)
	if err != nil {
		return false, err
	}
	return RowsAffected(result), nil
}

func CommitInputTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, mailbox MailboxRow, now time.Time) (CommittedInput, error) {
	committed := CommittedInput{RuntimeInputID: mailbox.RuntimeInputID}
	switch mailbox.Status {
	case "queued", "delivering", "accepted", "committed":
	default:
		return CommittedInput{}, errRuntimeInputNotDeliverable
	}
	if mailbox.InputKind == "task_notification" {
		if mailbox.Status == "committed" {
			return committed, nil
		}
		sequence, err := claimedTaskNotificationEntryTx(ctx, tx, scope, mailbox.RuntimeInputID, now)
		if err != nil {
			return CommittedInput{}, err
		}
		committed.Sequences = append(committed.Sequences, sequence)
	} else if err := insertInputEntriesTx(ctx, tx, scope, mailbox, now, &committed); err != nil {
		return CommittedInput{}, err
	}
	if mailbox.Status == "committed" {
		return committed, nil
	}
	runID, err := ThreadRunIDTx(ctx, tx, scope)
	if err != nil {
		return CommittedInput{}, err
	}
	moved, err := CommitInputRowTx(ctx, tx, scope, mailbox.RuntimeInputID, runID, now)
	if err != nil {
		return CommittedInput{}, err
	}
	if !moved {
		return CommittedInput{}, errRuntimeInputNotDeliverable
	}
	if mailbox.InputKind == "custom_tool_result" {
		if err := resolveAnsweredCustomToolCallTx(ctx, tx, scope, mailbox, now); err != nil {
			return CommittedInput{}, err
		}
	}
	if err := MarkEventsProcessedTx(ctx, tx, scope.GetWorkspaceId(), scope.GetSessionId(), mailbox.EventIDs, now); err != nil {
		return CommittedInput{}, err
	}
	committed.Inserted = true
	return committed, nil
}

func insertInputEntriesTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, mailbox MailboxRow, now time.Time, committed *CommittedInput) error {
	content := mailbox.ContentJSON.String
	if !mailbox.ContentJSON.Valid {
		content = "[]"
	}
	if mailbox.InputKind == "tool_confirmation" {
		ofAScript, err := answersAScriptCallTx(ctx, tx, scope, content)
		if err != nil || ofAScript {
			return err
		}
	}
	entries, err := InputEntries(scope, mailbox.InputKind, mailbox.RuntimeInputID, content, now)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		sequence, inserted, err := InsertHistoryEntryTx(ctx, tx, entry)
		if err != nil {
			return err
		}
		committed.Sequences = append(committed.Sequences, sequence)
		committed.Inserted = committed.Inserted || inserted
	}
	return nil
}

func answersAScriptCallTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, contentJSON string) (bool, error) {
	var confirmations []struct {
		ToolUseID string `json:"tool_use_id"`
	}
	if json.Unmarshal([]byte(contentJSON), &confirmations) != nil || len(confirmations) != 1 {
		return false, status.Error(codes.FailedPrecondition, "tool confirmation source is malformed")
	}
	var ofAScript bool
	err := tx.QueryRow(ctx,
		`SELECT model_request_id IS NULL FROM session_tool_calls
		  WHERE workspace_id = $1 AND session_id = $2 AND session_thread_id = $3 AND tool_use_event_id = $4`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), confirmations[0].ToolUseID,
	).Scan(&ofAScript)
	if dbconnect.IsNoRows(err) {
		return false, nil
	}
	return ofAScript, err
}

func CommitClaimedInputsTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, runID string, now time.Time) ([]CommittedInput, error) {
	rows, err := MailboxRowsTx(ctx, tx, scope.GetWorkspaceId(), scope.GetSessionId(),
		`session_thread_id = $3 AND run_id = $4 AND status IN ('queued', 'delivering', 'accepted')`,
		scope.GetSessionThreadId(), runID)
	if err != nil {
		return nil, err
	}
	committed := make([]CommittedInput, 0, len(rows))
	for _, row := range rows {
		if row.InputKind == "interrupt_control" {
			continue
		}
		input, err := CommitInputTx(ctx, tx, scope, row, now)
		if err != nil {
			return nil, err
		}
		committed = append(committed, input)
	}
	return committed, nil
}

func commitHeldQueuedInputsTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, runID string, now time.Time) error {
	rows, err := MailboxRowsTx(ctx, tx, scope.GetWorkspaceId(), scope.GetSessionId(),
		`session_thread_id = $3 AND run_id = $4 AND status = 'queued' AND binding_id IS NULL AND input_kind IN ('messages', 'rejection')`,
		scope.GetSessionThreadId(), runID)
	if err != nil {
		return err
	}
	for _, row := range rows {
		if _, err := CommitInputTx(ctx, tx, scope, row, now); err != nil {
			return err
		}
	}
	return nil
}
