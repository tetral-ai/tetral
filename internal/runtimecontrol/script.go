package runtimecontrol

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

const (
	ScriptCauseEnded     = "ended"
	ScriptCauseInterrupt = "interrupt"
	ScriptCauseTurnEnd   = "turn_end"
	ScriptCauseLost      = "lost"

	RouteScript     = "script"
	RouteCustomTool = "custom_tool"
	RouteMachineMCP = "machine_mcp"
	RouteMCPExecute = "mcp_execute"
	RouteUnrouted   = "unrouted"

	ToolExecute = "execute"
	ToolWait    = "wait"

	CancelScriptEnd = "script_end"

	MessageOutcomeUnknownScriptEnd = "Tool execution outcome is unknown because its script ended."
	MessageScriptCallUnreturned    = "The script ended before this call returned: the call may have run; check effects before retrying."

	ScriptStatusFailed     = "Script failed"
	ScriptStatusTerminated = "Script terminated"

	scriptStopAdvice       = "Tool calls it already made may have completed; inspect their results before retrying. You may continue with a fresh execute call."
	scriptCallListEntries  = 40
	scriptCallInputBytes   = 400
	scriptCallResultTokens = 250
)

type Script struct {
	ExecutionID           string
	ExecuteToolUseEventID string
	CellID                string
	Status                string
	CallEventIDs          []string
	Notice                string
}

type ScriptNotice struct {
	ExecutionID string
	Notice      string
}

type ScriptCallResult struct {
	Data    json.RawMessage
	Thrown  string
	IsError bool
}

func ScriptStopText(cause string) string {
	switch cause {
	case ScriptCauseInterrupt:
		return "The script was stopped because the turn was interrupted. " + scriptStopAdvice
	case ScriptCauseTurnEnd:
		return "The script was stopped because the turn ended. " + scriptStopAdvice
	}
	return "The script stopped before it finished. Values saved with store() were cleared. " + scriptStopAdvice
}

func ScriptStatusItem(scriptStatus string, wall time.Duration) string {
	milliseconds := wall.Milliseconds()
	if milliseconds < 0 {
		milliseconds = 0
	}
	tenths := (milliseconds + 50) / 100
	return scriptStatus + "\nWall time " + strconv.FormatInt(tenths/10, 10) + "." + strconv.FormatInt(tenths%10, 10) + " seconds\nOutput:\n"
}

func ScriptCellStatus(cellID, scriptStatus string) string {
	return "Script with cell ID " + cellID + strings.TrimPrefix(scriptStatus, "Script")
}

func ScriptErrorItem(message string) string {
	return "Script error:\n" + message
}

func ScriptNotRunningMessage(cellID string) string {
	return "No script with cell ID " + cellID + " is running."
}

func InsertScriptTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, executionID, executeToolUseEventID string, now time.Time) error {
	if executionID == "" {
		return status.Error(codes.InvalidArgument, "script execution id is required")
	}
	_, err := tx.Exec(ctx,
		`INSERT INTO session_scripts (
			workspace_id, session_id, execution_id, session_thread_id, execute_tool_use_event_id, status, created_at, updated_at
		) VALUES ($1, $2, $3, $4, $5, 'running', $6, $6)`,
		scope.GetWorkspaceId(), scope.GetSessionId(), executionID, scope.GetSessionThreadId(), executeToolUseEventID, now,
	)
	var pgError *pgconn.PgError
	if errors.As(err, &pgError) && pgError.Code == "23505" {
		return status.Error(codes.InvalidArgument, "script execution id is already used")
	}
	return err
}

func ScriptRunningTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, executionID string) (bool, error) {
	var running bool
	err := tx.QueryRow(ctx,
		`SELECT status = 'running' FROM session_scripts
		  WHERE workspace_id = $1 AND session_id = $2 AND execution_id = $3 AND session_thread_id = $4
		  FOR UPDATE`,
		scope.GetWorkspaceId(), scope.GetSessionId(), executionID, scope.GetSessionThreadId(),
	).Scan(&running)
	if dbconnect.IsNoRows(err) {
		return false, nil
	}
	return running, err
}

func AppendScriptCallTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, executionID, toolUseEventID string, now time.Time) error {
	result, err := tx.Exec(ctx,
		`UPDATE session_scripts
		    SET call_event_ids = array_append(call_event_ids, $5), updated_at = $6
		  WHERE workspace_id = $1 AND session_id = $2 AND execution_id = $3 AND session_thread_id = $4 AND status = 'running'`,
		scope.GetWorkspaceId(), scope.GetSessionId(), executionID, scope.GetSessionThreadId(), toolUseEventID, now,
	)
	if err != nil {
		return err
	}
	if !RowsAffected(result) {
		return status.Error(codes.FailedPrecondition, "script is not running")
	}
	return nil
}

func SetScriptCellTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, executionID, toolUseEventID, cellID string, now time.Time) error {
	if cellID == "" {
		return status.Error(codes.InvalidArgument, "running script names no cell")
	}
	script, found, err := LockScriptTx(ctx, tx, scope, executionID)
	if err != nil {
		return err
	}
	if !found || script.Status != "running" || (script.CellID != "" && script.CellID != cellID) {
		return status.Error(codes.FailedPrecondition, "script result does not fit its script")
	}
	if script.CellID == "" && script.ExecuteToolUseEventID != toolUseEventID {
		return status.Error(codes.FailedPrecondition, "script result does not fit its script")
	}
	_, err = tx.Exec(ctx,
		`UPDATE session_scripts SET cell_id = $4, updated_at = $5
		  WHERE workspace_id = $1 AND session_id = $2 AND execution_id = $3`,
		scope.GetWorkspaceId(), scope.GetSessionId(), executionID, cellID, now,
	)
	return err
}

func LockScriptTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, executionID string) (Script, bool, error) {
	script := Script{ExecutionID: executionID}
	var cellID, notice sql.NullString
	err := tx.QueryRow(ctx,
		`SELECT execute_tool_use_event_id, cell_id, status, call_event_ids, notice FROM session_scripts
		  WHERE workspace_id = $1 AND session_id = $2 AND execution_id = $3 AND session_thread_id = $4
		  FOR UPDATE`,
		scope.GetWorkspaceId(), scope.GetSessionId(), executionID, scope.GetSessionThreadId(),
	).Scan(&script.ExecuteToolUseEventID, &cellID, &script.Status, pgtype.NewMap().SQLScanner(&script.CallEventIDs), &notice)
	if dbconnect.IsNoRows(err) {
		return Script{}, false, nil
	}
	script.CellID, script.Notice = cellID.String, notice.String
	return script, err == nil, err
}

func RunningScriptsTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope) ([]string, error) {
	rows, err := tx.Query(ctx,
		`SELECT execution_id FROM session_scripts
		  WHERE workspace_id = $1 AND session_id = $2 AND session_thread_id = $3 AND status = 'running'
		  ORDER BY created_at, execution_id
		  FOR UPDATE`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(),
	)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var executionIDs []string
	for rows.Next() {
		var executionID string
		if err := rows.Scan(&executionID); err != nil {
			return nil, err
		}
		executionIDs = append(executionIDs, executionID)
	}
	return executionIDs, rows.Err()
}

func ReadRunningScriptsTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope) ([]string, error) {
	executionIDs := []string{}
	err := tx.QueryRow(ctx,
		`SELECT COALESCE(array_agg(execution_id ORDER BY created_at, execution_id), '{}') FROM session_scripts
		  WHERE workspace_id = $1 AND session_id = $2 AND session_thread_id = $3 AND status = 'running'`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(),
	).Scan(pgtype.NewMap().SQLScanner(&executionIDs))
	return executionIDs, err
}

func ThreadInterruptAcceptedTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope) (bool, error) {
	var accepted bool
	err := tx.QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM session_runtime_inbox
		                 WHERE workspace_id = $1 AND session_id = $2 AND session_thread_id = $3
		                   AND input_kind = 'interrupt_control' AND status IN ('queued', 'delivering', 'accepted'))`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(),
	).Scan(&accepted)
	return accepted, err
}

func ScriptNoticesTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope) ([]ScriptNotice, error) {
	rows, err := tx.Query(ctx,
		`SELECT execution_id, notice FROM session_scripts
		  WHERE workspace_id = $1 AND session_id = $2 AND session_thread_id = $3 AND notice IS NOT NULL
		  ORDER BY updated_at, execution_id`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(),
	)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var notices []ScriptNotice
	for rows.Next() {
		var notice ScriptNotice
		if err := rows.Scan(&notice.ExecutionID, &notice.Notice); err != nil {
			return nil, err
		}
		notices = append(notices, notice)
	}
	return notices, rows.Err()
}

func TakeScriptNoticeTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, executionID string, now time.Time) (string, bool, error) {
	script, found, err := LockScriptTx(ctx, tx, scope, executionID)
	if err != nil || !found || script.Notice == "" {
		return "", false, err
	}
	_, err = tx.Exec(ctx,
		`UPDATE session_scripts SET notice = NULL, updated_at = $4
		  WHERE workspace_id = $1 AND session_id = $2 AND execution_id = $3`,
		scope.GetWorkspaceId(), scope.GetSessionId(), executionID, now,
	)
	return script.Notice, err == nil, err
}

func ScriptOwnResultsTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, executionID string) ([]ClosedCall, string, bool, error) {
	script, found, err := LockScriptTx(ctx, tx, scope, executionID)
	if err != nil || !found {
		return nil, "", false, err
	}
	owned := []string{script.ExecuteToolUseEventID}
	if script.CellID != "" {
		waits, err := scriptWaitCallsTx(ctx, tx, scope, script, true)
		if err != nil {
			return nil, "", false, err
		}
		owned = append(owned, waits...)
	}
	results := make([]ClosedCall, 0, len(owned))
	for _, toolUseEventID := range owned {
		stored, found, err := StoredToolResultTx(ctx, tx, scope, toolUseEventID)
		if err != nil {
			return nil, "", false, err
		}
		if found {
			results = append(results, ClosedCall{ToolUseEventID: toolUseEventID, Result: stored})
		}
	}
	return results, script.Notice, true, nil
}

func ScriptOpenOwnCallsTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, executionID string) ([]string, error) {
	script, found, err := LockScriptTx(ctx, tx, scope, executionID)
	if err != nil || !found {
		return nil, err
	}
	var open []string
	var executeSettled bool
	if err := tx.QueryRow(ctx,
		`SELECT result_event_id IS NOT NULL FROM session_tool_calls
		  WHERE workspace_id = $1 AND session_id = $2 AND session_thread_id = $3 AND tool_use_event_id = $4`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), script.ExecuteToolUseEventID,
	).Scan(&executeSettled); err != nil {
		return nil, err
	}
	if !executeSettled {
		open = append(open, script.ExecuteToolUseEventID)
	}
	if script.CellID == "" {
		return open, nil
	}
	waits, err := scriptWaitCallsTx(ctx, tx, scope, script, false)
	return append(open, waits...), err
}

func ScriptOwnsResultTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, executionID, toolUseEventID string) (bool, error) {
	script, found, err := LockScriptTx(ctx, tx, scope, executionID)
	if err != nil || !found {
		return false, err
	}
	if script.ExecuteToolUseEventID == toolUseEventID {
		return true, nil
	}
	if script.CellID == "" {
		return false, nil
	}
	waits, err := scriptWaitCallsTx(ctx, tx, scope, script, false)
	return slices.Contains(waits, toolUseEventID), err
}

func ScriptCallListOfTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, executionID string) (string, error) {
	script, found, err := LockScriptTx(ctx, tx, scope, executionID)
	if err != nil || !found {
		return "", err
	}
	return ScriptCallListTx(ctx, tx, scope, script.CallEventIDs)
}

func scriptWaitCallsTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, script Script, settled bool) ([]string, error) {
	rows, err := tx.Query(ctx,
		`SELECT call.tool_use_event_id
		   FROM session_tool_calls call
		   JOIN session_events declared
		     ON declared.workspace_id = call.workspace_id AND declared.session_id = call.session_id AND declared.event_id = call.tool_use_event_id
		   JOIN session_events executed
		     ON executed.workspace_id = call.workspace_id AND executed.session_id = call.session_id AND executed.event_id = $8
		  WHERE call.workspace_id = $1 AND call.session_id = $2 AND call.session_thread_id = $3
		    AND call.tool_name = $4 AND call.route_capability = $5 AND call.model_request_id IS NOT NULL
		    AND (call.result_event_id IS NOT NULL) = $7
		    AND call.canonical_execution_input::jsonb ->> 'cell_id' = $6
		    AND declared.sequence > executed.sequence
		  ORDER BY declared.sequence
		  FOR UPDATE OF call`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), ToolWait, RouteScript, script.CellID, settled, script.ExecuteToolUseEventID,
	)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var waits []string
	for rows.Next() {
		var toolUseEventID string
		if err := rows.Scan(&toolUseEventID); err != nil {
			return nil, err
		}
		waits = append(waits, toolUseEventID)
	}
	return waits, rows.Err()
}

func CloseThreadScriptsTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, thread ThreadMutationScope, cause string, now time.Time) ([]string, error) {
	executionIDs, err := RunningScriptsTx(ctx, tx, scope)
	if err != nil {
		return nil, err
	}
	for _, executionID := range executionIDs {
		if _, err := CloseScriptTx(ctx, tx, scope, thread, executionID, cause, now); err != nil {
			return nil, err
		}
	}
	return executionIDs, nil
}

func CloseLostThreadScriptsTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, thread ThreadMutationScope, now time.Time) ([]string, error) {
	interrupted, err := ThreadInterruptAcceptedTx(ctx, tx, scope)
	if err != nil || interrupted {
		return nil, err
	}
	return CloseThreadScriptsTx(ctx, tx, scope, thread, ScriptCauseLost, now)
}

func CloseScriptTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, thread ThreadMutationScope, executionID, cause string, now time.Time) (bool, error) {
	switch cause {
	case ScriptCauseEnded, ScriptCauseInterrupt, ScriptCauseTurnEnd, ScriptCauseLost:
	default:
		return false, status.Error(codes.Internal, "script closeout cause is invalid")
	}
	script, found, err := LockScriptTx(ctx, tx, scope, executionID)
	if err != nil || !found || script.Status != "running" {
		return false, err
	}
	for _, toolUseEventID := range script.CallEventIDs {
		if err := closeScriptCallTx(ctx, tx, scope, thread, toolUseEventID, cause, now); err != nil {
			return false, err
		}
	}
	notice := ""
	if cause != ScriptCauseEnded {
		if notice, err = tellScriptStopTx(ctx, tx, scope, thread, script, cause, now); err != nil {
			return false, err
		}
	}
	closed := "ended"
	if cause == ScriptCauseLost {
		closed = "lost"
	}
	_, err = tx.Exec(ctx,
		`UPDATE session_scripts SET status = $4, notice = NULLIF($5, ''), updated_at = $6
		  WHERE workspace_id = $1 AND session_id = $2 AND execution_id = $3`,
		scope.GetWorkspaceId(), scope.GetSessionId(), executionID, closed, notice, now,
	)
	return err == nil, err
}

func tellScriptStopTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, thread ThreadMutationScope, script Script, cause string, now time.Time) (string, error) {
	stopText := ScriptStopText(cause)
	callList, err := ScriptCallListTx(ctx, tx, scope, script.CallEventIDs)
	if err != nil {
		return "", err
	}
	var executeSettled bool
	var executeCreatedAt time.Time
	if err := tx.QueryRow(ctx,
		`SELECT call.result_event_id IS NOT NULL, declared.created_at
		   FROM session_tool_calls call
		   JOIN session_events declared
		     ON declared.workspace_id = call.workspace_id AND declared.session_id = call.session_id AND declared.event_id = call.tool_use_event_id
		  WHERE call.workspace_id = $1 AND call.session_id = $2 AND call.session_thread_id = $3 AND call.tool_use_event_id = $4
		  FOR UPDATE OF call`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), script.ExecuteToolUseEventID,
	).Scan(&executeSettled, &executeCreatedAt); err != nil {
		return "", err
	}
	if !executeSettled {
		scriptStatus := ScriptStatusTerminated
		if cause == ScriptCauseLost {
			scriptStatus = ScriptStatusFailed
		}
		items := []ResultItem{{Text: ScriptStatusItem(scriptStatus, now.Sub(executeCreatedAt))}, {Text: ScriptErrorItem(stopText)}}
		if callList != "" {
			items = append(items, ResultItem{Text: callList})
		}
		_, err := WriteToolResultTx(ctx, tx, ToolResultWrite{
			Scope: scope, Thread: thread, ToolUseEventID: script.ExecuteToolUseEventID, Result: ToolResult{Items: items, IsError: true},
			CallStatus: ToolCallResolved, RuntimeWriteID: "script:" + script.ExecutionID, Now: now,
		})
		return "", err
	}
	if script.CellID == "" {
		return "", nil
	}
	waits, err := scriptWaitCallsTx(ctx, tx, scope, script, false)
	if err != nil {
		return "", err
	}
	for _, toolUseEventID := range waits {
		var createdAt time.Time
		if err := tx.QueryRow(ctx,
			`SELECT created_at FROM session_events WHERE workspace_id = $1 AND session_id = $2 AND event_id = $3`,
			scope.GetWorkspaceId(), scope.GetSessionId(), toolUseEventID,
		).Scan(&createdAt); err != nil {
			return "", err
		}
		if _, err := WriteToolResultTx(ctx, tx, ToolResultWrite{
			Scope: scope, Thread: thread, ToolUseEventID: toolUseEventID,
			Result: ToolResult{IsError: true, Items: []ResultItem{
				{Text: ScriptStatusItem(ScriptStatusFailed, now.Sub(createdAt))},
				{Text: ScriptErrorItem(ScriptNotRunningMessage(script.CellID))},
			}},
			CallStatus: ToolCallResolved, RuntimeWriteID: "script:" + script.ExecutionID, Now: now,
		}); err != nil {
			return "", err
		}
	}
	notice := "Script with cell ID " + script.CellID + " is no longer running.\n" + stopText
	if callList != "" {
		notice += "\n" + callList
	}
	return notice, nil
}

type scriptCallRow struct {
	ToolUseEventID      string
	ToolName            string
	RouteCapability     string
	EvaluatedPermission string
	Status              string
	Decision            sql.NullString
	DenyMessage         sql.NullString
	MCPServerName       string
}

func closeScriptCallTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, thread ThreadMutationScope, toolUseEventID, cause string, now time.Time) error {
	call := scriptCallRow{ToolUseEventID: toolUseEventID}
	err := tx.QueryRow(ctx,
		`SELECT tool_name, route_capability, evaluated_permission, status, decision, deny_message, COALESCE(mcp_server_name, '')
		   FROM session_tool_calls
		  WHERE workspace_id = $1 AND session_id = $2 AND session_thread_id = $3 AND tool_use_event_id = $4
		    AND model_request_id IS NULL
		  FOR UPDATE`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), toolUseEventID,
	).Scan(&call.ToolName, &call.RouteCapability, &call.EvaluatedPermission, &call.Status, &call.Decision, &call.DenyMessage, &call.MCPServerName)
	if dbconnect.IsNoRows(err) {
		return status.Error(codes.Internal, "script names a call that has no row")
	}
	if err != nil {
		return err
	}
	if call.Status != "pending" && call.Status != "resolving" {
		return nil
	}
	if call.RouteCapability == RouteCustomTool {
		return closeCustomToolCallTx(ctx, tx, scope, call, now)
	}
	answerWaits := false
	if call.Status == "resolving" && call.EvaluatedPermission == "ask" {
		if answerWaits, err = cancelUndeliveredAnswerTx(ctx, tx, scope, "tool_confirmation", "tool_use_id", toolUseEventID, now); err != nil {
			return err
		}
	}
	allowed := call.Status == "resolving" && call.Decision.String == "allow"
	if allowed && !answerWaits && call.RouteCapability == RouteMCPExecute {
		return closeRemoteMCPCallTx(ctx, tx, scope, thread, toolUseEventID, now)
	}
	machineCause := CancelScriptEnd
	if cause == ScriptCauseTurnEnd || cause == ScriptCauseInterrupt {
		machineCause = cause
	}
	_, err = CloseOutCallTx(ctx, tx, scope, thread, UnfinishedCall{
		ToolUseEventID: toolUseEventID, RouteCapability: call.RouteCapability, Status: call.Status,
		Decision: call.Decision, DenyMessage: call.DenyMessage,
	}, machineCause, true, "", now)
	return err
}

func cancelUndeliveredAnswerTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, inputKind, identityField, toolUseEventID string, now time.Time) (bool, error) {
	var runtimeInputID, eventIDsJSON, answerStatus string
	var runID sql.NullString
	err := tx.QueryRow(ctx,
		`SELECT runtime_input_id, run_id, event_ids_json, status FROM session_runtime_inbox
		  WHERE workspace_id = $1 AND session_id = $2 AND session_thread_id = $3 AND input_kind = $4
		    AND status <> 'committed'
		    AND content_json::jsonb -> 0 ->> $5 = $6
		  FOR UPDATE`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), inputKind, identityField, toolUseEventID,
	).Scan(&runtimeInputID, &runID, &eventIDsJSON, &answerStatus)
	if dbconnect.IsNoRows(err) {
		return false, nil
	}
	if err != nil || runID.Valid || answerStatus == "cancelled" || answerStatus == "dead_lettered" {
		return err == nil, err
	}
	if _, err := tx.Exec(ctx,
		`UPDATE session_runtime_inbox SET status = 'cancelled', updated_at = $3
		  WHERE workspace_id = $1 AND runtime_input_id = $2`,
		scope.GetWorkspaceId(), runtimeInputID, now,
	); err != nil {
		return false, err
	}
	var eventIDs []string
	if err := json.Unmarshal([]byte(eventIDsJSON), &eventIDs); err != nil {
		return false, status.Error(codes.Internal, "the events of a cancelled answer are malformed")
	}
	return true, MarkEventsProcessedTx(ctx, tx, scope.GetWorkspaceId(), scope.GetSessionId(), eventIDs, now)
}

func closeCustomToolCallTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, call scriptCallRow, now time.Time) error {
	if call.Status == "pending" {
		_, err := tx.Exec(ctx,
			`UPDATE session_tool_calls SET status = 'cancelled', updated_at = $5
			  WHERE workspace_id = $1 AND session_id = $2 AND session_thread_id = $3 AND tool_use_event_id = $4`,
			scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), call.ToolUseEventID, now,
		)
		return err
	}
	if _, err := cancelUndeliveredAnswerTx(ctx, tx, scope, "custom_tool_result", "custom_tool_use_id", call.ToolUseEventID, now); err != nil {
		return err
	}
	return ResolveCustomToolCallTx(ctx, tx, scope, call.ToolUseEventID, now)
}

func resolveAnsweredCustomToolCallTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, mailbox MailboxRow, now time.Time) error {
	var answers []struct {
		CustomToolUseID string `json:"custom_tool_use_id"`
	}
	if json.Unmarshal([]byte(mailbox.ContentJSON.String), &answers) != nil || len(answers) != 1 || answers[0].CustomToolUseID == "" {
		return status.Error(codes.Internal, "custom tool answer is malformed")
	}
	var callStatus string
	err := tx.QueryRow(ctx,
		`SELECT status FROM session_tool_calls
		  WHERE workspace_id = $1 AND session_id = $2 AND session_thread_id = $3 AND tool_use_event_id = $4 AND route_capability = $5
		  FOR UPDATE`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), answers[0].CustomToolUseID, RouteCustomTool,
	).Scan(&callStatus)
	if dbconnect.IsNoRows(err) {
		return status.Error(codes.Internal, "custom tool answer names no custom tool call")
	}
	if err != nil {
		return err
	}
	switch callStatus {
	case "resolving":
		return ResolveCustomToolCallTx(ctx, tx, scope, answers[0].CustomToolUseID, now)
	case "resolved":
		return nil
	default:
		return status.Error(codes.FailedPrecondition, "custom tool call does not wait for its committed answer")
	}
}

func ResolveCustomToolCallTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, toolUseEventID string, now time.Time) error {
	var eventIDsJSON, contentJSON string
	err := tx.QueryRow(ctx,
		`SELECT event_ids_json, COALESCE(content_json, '[]') FROM session_runtime_inbox
		  WHERE workspace_id = $1 AND session_id = $2 AND session_thread_id = $3 AND input_kind = 'custom_tool_result'
		    AND content_json::jsonb -> 0 ->> 'custom_tool_use_id' = $4
		  ORDER BY accept_order LIMIT 1`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), toolUseEventID,
	).Scan(&eventIDsJSON, &contentJSON)
	if dbconnect.IsNoRows(err) {
		return status.Error(codes.Internal, "answered custom tool call holds no answer")
	}
	if err != nil {
		return err
	}
	var eventIDs []string
	var answers []struct {
		Content json.RawMessage `json:"content"`
		IsError bool            `json:"is_error"`
	}
	if json.Unmarshal([]byte(eventIDsJSON), &eventIDs) != nil || len(eventIDs) != 1 ||
		json.Unmarshal([]byte(contentJSON), &answers) != nil || len(answers) != 1 {
		return status.Error(codes.Internal, "custom tool answer is malformed")
	}
	content := answers[0].Content
	if len(content) == 0 {
		content = json.RawMessage("[]")
	}
	resultJSON, err := MarshalDataJSON(struct {
		Output  any  `json:"output"`
		IsError bool `json:"is_error"`
	}{struct {
		Content json.RawMessage `json:"content"`
		IsError bool            `json:"is_error"`
	}{content, answers[0].IsError}, answers[0].IsError})
	if err != nil {
		return err
	}
	result, err := tx.Exec(ctx,
		`UPDATE session_tool_calls SET status = 'resolved', result_event_id = $5, result_json = $6, updated_at = $7
		  WHERE workspace_id = $1 AND session_id = $2 AND session_thread_id = $3 AND tool_use_event_id = $4
		    AND route_capability = $8 AND status = 'resolving'`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), toolUseEventID, eventIDs[0], resultJSON, now, RouteCustomTool,
	)
	if err != nil {
		return err
	}
	if !RowsAffected(result) {
		return status.Error(codes.FailedPrecondition, "custom tool call does not wait for its committed answer")
	}
	return nil
}

func closeRemoteMCPCallTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, thread ThreadMutationScope, toolUseEventID string, now time.Time) error {
	stored, found, err := SealMCPToolResultTx(ctx, tx, scope, toolUseEventID, now)
	if err != nil {
		return err
	}
	write := ToolResultWrite{Scope: scope, Thread: thread, ToolUseEventID: toolUseEventID, Now: now}
	if found {
		rendered, err := RenderMCPResult(stored)
		if err != nil {
			return err
		}
		write.Result, write.Script, write.CallStatus = rendered.Result, &rendered.Script, ToolCallResolved
	} else {
		write.Result, write.CallStatus = ErrorToolResult(MessageScriptCallUnreturned), ToolCallCancelled
	}
	_, err = WriteToolResultTx(ctx, tx, write)
	return err
}

func ScriptCallListTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, callEventIDs []string) (string, error) {
	if len(callEventIDs) == 0 {
		return "", nil
	}
	first := 0
	if len(callEventIDs) > scriptCallListEntries {
		first = len(callEventIDs) - scriptCallListEntries
	}
	var list strings.Builder
	list.WriteString("Tool calls made by this script:")
	if first > 0 {
		list.WriteString("\n... and " + strconv.Itoa(first) + " earlier calls")
	}
	for index := first; index < len(callEventIDs); index++ {
		var toolName, routeCapability, mcpServerName, inputJSON string
		var resultJSON sql.NullString
		if err := tx.QueryRow(ctx,
			`SELECT tool_name, route_capability, COALESCE(mcp_server_name, ''), canonical_execution_input, result_json
			   FROM session_tool_calls
			  WHERE workspace_id = $1 AND session_id = $2 AND session_thread_id = $3 AND tool_use_event_id = $4`,
			scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), callEventIDs[index],
		).Scan(&toolName, &routeCapability, &mcpServerName, &inputJSON, &resultJSON); err != nil {
			return "", err
		}
		switch {
		case mcpServerName != "":
			toolName = mcpServerName + "." + toolName
		case routeCapability == RouteCustomTool:
			toolName = "custom." + toolName
		}
		state, text := "failed", MessageScriptCallUnreturned
		if resultJSON.Valid {
			var stored struct {
				Output  json.RawMessage `json:"output"`
				IsError bool            `json:"is_error"`
			}
			if err := json.Unmarshal([]byte(resultJSON.String), &stored); err != nil {
				return "", status.Error(codes.FailedPrecondition, "stored script call result is malformed")
			}
			if !stored.IsError {
				state = "completed"
			}
			shown, err := scriptCallResultText(stored.Output)
			if err != nil {
				return "", status.Error(codes.FailedPrecondition, "stored script call result is malformed")
			}
			text = shown
		}
		list.WriteString("\n" + strconv.Itoa(index+1) + ". " + toolName + " " + cutScriptCallInput(inputJSON) + ": " + state + "\n" + headAndTail(text, scriptCallResultTokens*bytesPerToken))
	}
	return list.String(), nil
}

func cutScriptCallInput(inputJSON string) string {
	if len(inputJSON) <= scriptCallInputBytes {
		return inputJSON
	}
	end := scriptCallInputBytes
	for end > 0 && !utf8.RuneStart(inputJSON[end]) {
		end--
	}
	return inputJSON[:end] + "…"
}

func scriptCallResultText(output json.RawMessage) (string, error) {
	decoder := json.NewDecoder(strings.NewReader(string(output)))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		return "", err
	}
	if text, ok := value.(string); ok {
		return text, nil
	}
	shown := withoutScriptCallMedia(value)
	if text, ok := shown.(string); ok {
		return text, nil
	}
	return MarshalDataJSON(shown)
}

func withoutScriptCallMedia(value any) any {
	switch typed := value.(type) {
	case map[string]any:
		if _, held := typed["attachment_ref"]; held {
			mediaType, _ := typed["mimeType"].(string)
			if mediaType == "" {
				mediaType, _ = typed["media_type"].(string)
			}
			return "[" + mediaType + " omitted]"
		}
		kept := make(map[string]any, len(typed))
		for key, member := range typed {
			kept[key] = withoutScriptCallMedia(member)
		}
		return kept
	case []any:
		kept := make([]any, 0, len(typed))
		for _, member := range typed {
			kept = append(kept, withoutScriptCallMedia(member))
		}
		return kept
	}
	return value
}
