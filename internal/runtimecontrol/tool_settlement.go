package runtimecontrol

import (
	"context"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/runtimecontrol/resultnotify"
	"github.com/tetral-ai/tetral/internal/workspace"
)

// Tool kinds of a machine-bound call's session_runtime_tool_results row: a
// call of exec_command, edit or view_image, and a write_stdin.
const (
	ToolKindMachineTool    = "machine_tool"
	ToolKindMachineControl = "machine_control"
)

// Codes and messages of the calls Engine settles as not executed itself.
const (
	CodeComputerOffline      = "computer_offline"
	CodeMachineNotProvided   = "machine_not_provided"
	CodeMachineNotStarted    = "machine_not_started"
	CodeConnectionEnded      = "connection_ended"
	CodeCancelledBeforeStart = "cancelled_before_start"
	CodeCapabilityMissing    = "capability_missing"

	MessageComputerOffline      = "computer offline"
	MessageMachineNotProvided   = "No machine could be provided for the computer."
	MessageMachineNotStarted    = "The computer's machine could not be started."
	MessageConnectionEnded      = "The command's machine connection has ended; the command cannot be controlled."
	MessageCancelledBeforeStart = "Tool execution was cancelled before it started."
	MessageToolMissing          = "The computer's CLI does not provide this tool."
	MessagePolicyUnenforceable  = "The computer's CLI cannot enforce this call's sandbox policy."
	MessageSandboxNotProvided   = "The computer's CLI runs in container mode and does not provide this computer's sandbox."
)

// MessageComputerOfflineResultUnknown is the unknown-outcome text of a call,
// and the result of a background command, that a connection's end leaves
// without a stored final report.
const MessageComputerOfflineResultUnknown = "computer offline, result unknown"

// ToolCallKey names one machine-bound call's tool result row.
type ToolCallKey struct {
	WorkspaceID     workspace.ID
	SessionID       string
	SessionThreadID string
	ToolUseEventID  string
}

// NotExecutedSettlement is the settlement record of a call Engine confirmed
// not executed.
func NotExecutedSettlement(code, message string) (string, error) {
	return MarshalDataJSON(struct {
		Settlement string `json:"settlement"`
		Code       string `json:"code"`
		Message    string `json:"message"`
	}{"not_executed", code, message})
}

// UnknownOutcomeSettlement is the settlement record of a call that may have
// run.
func UnknownOutcomeSettlement(message string) (string, error) {
	return MarshalDataJSON(struct {
		Settlement string `json:"settlement"`
		Message    string `json:"message"`
	}{"unknown_outcome", message})
}

// SettleToolCallTx is the one writer that moves a machine_tool or
// machine_control row from pending to terminal_unconsumed with its
// settlement record. A row that is not pending changes nothing, so every
// call settles once; it reports whether this call settled the row. Settling
// issues the call's result notice in the same transaction, so RuntimeAPI's
// waiters wake at its commit.
func SettleToolCallTx(ctx context.Context, tx *dbconnect.Tx, key ToolCallKey, record string) (bool, error) {
	result, err := tx.Exec(ctx,
		`UPDATE session_runtime_tool_results
		    SET execution_state='terminal_unconsumed', result_json=$5, updated_at=clock_timestamp()
		  WHERE workspace_id=$1 AND session_id=$2 AND session_thread_id=$3 AND tool_use_event_id=$4
		    AND tool_kind IN ('machine_tool','machine_control') AND execution_state='pending'`,
		string(key.WorkspaceID), key.SessionID, key.SessionThreadID, key.ToolUseEventID, record)
	if err != nil || !RowsAffected(result) {
		return false, err
	}
	return true, resultnotify.NotifyExecutionResultTx(ctx, tx, resultnotify.ExecutionResultHint{WorkspaceID: string(key.WorkspaceID),
		SessionID: key.SessionID, SessionThreadID: key.SessionThreadID, ToolUseEventID: key.ToolUseEventID})
}

// settleNotExecutedTx settles key not executed with code and message.
func settleNotExecutedTx(ctx context.Context, tx *dbconnect.Tx, key ToolCallKey, code, message string) error {
	record, err := NotExecutedSettlement(code, message)
	if err != nil {
		return err
	}
	_, err = SettleToolCallTx(ctx, tx, key, record)
	return err
}

func consumeMachineCallTx(ctx context.Context, tx *dbconnect.Tx, key ToolCallKey, resultEventID string) error {
	var state string
	err := tx.QueryRow(ctx,
		`SELECT execution_state FROM session_runtime_tool_results
		  WHERE workspace_id=$1 AND session_id=$2 AND session_thread_id=$3 AND tool_use_event_id=$4
		    AND tool_kind IN ('machine_tool','machine_control')
		  FOR UPDATE`,
		string(key.WorkspaceID), key.SessionID, key.SessionThreadID, key.ToolUseEventID).Scan(&state)
	if dbconnect.IsNoRows(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if state != "terminal_unconsumed" {
		return status.Error(codes.FailedPrecondition, "machine tool call is not settled")
	}
	_, err = tx.Exec(ctx,
		`UPDATE session_runtime_tool_results
		    SET execution_state='consumed', consumed_by_terminal_event_id=$5, consumption_reason='conversation_tool_result',
		        result_json=NULL, updated_at=clock_timestamp()
		  WHERE workspace_id=$1 AND session_id=$2 AND session_thread_id=$3 AND tool_use_event_id=$4`,
		string(key.WorkspaceID), key.SessionID, key.SessionThreadID, key.ToolUseEventID, resultEventID)
	return err
}
