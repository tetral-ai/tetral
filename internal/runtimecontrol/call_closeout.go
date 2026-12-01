package runtimecontrol

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/id"
	"github.com/tetral-ai/tetral/internal/sessioneventwrite"
	"github.com/tetral-ai/tetral/internal/workspace"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

const (
	MessageNoEffect         = "Tool execution was cancelled; the call took no effect."
	MessageArchivedNoEffect = "Tool execution was cancelled because the session was archived; the call took no effect."
	MessageClientDenied     = "The user denied this tool call."
	messageResultUncommited = "Tool execution may have completed, but its result did not commit before interruption."

	closeoutErrorNoEffect       = "tool_cancelled"
	closeoutErrorDenied         = "tool_denied"
	closeoutErrorNotExecuted    = "tool_dispatch_failed"
	closeoutErrorOutcomeUnknown = "tool_outcome_unknown"
)

type UnfinishedCall struct {
	ToolUseEventID string
	ModelRequestID string
	MCPServerName  string
	Status         string
	Decision       sql.NullString
	DenyMessage    sql.NullString
}

type ClosedCall struct {
	ToolUseEventID string
	ResultEventID  string
	Settlement     *agentcontrollerv1.RuntimeToolSettlement
}

func MachineCallKey(scope *agentcontrollerv1.RuntimeScope, toolUseEventID string) ToolCallKey {
	return ToolCallKey{WorkspaceID: workspace.ID(scope.GetWorkspaceId()), SessionID: scope.GetSessionId(),
		SessionThreadID: scope.GetSessionThreadId(), ToolUseEventID: toolUseEventID}
}

func UnfinishedCallsTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, toolUseEventIDs []string) ([]UnfinishedCall, error) {
	rows, err := tx.Query(ctx,
		`SELECT tool_use_event_id, COALESCE(model_request_id, ''), COALESCE(mcp_server_name, ''), status, decision, deny_message
		   FROM session_tool_calls
		  WHERE workspace_id = $1 AND session_id = $2 AND session_thread_id = $3
		    AND status IN ('pending', 'resolving') AND result_event_id IS NULL
		    AND ($4::text[] IS NULL OR tool_use_event_id = ANY($4::text[]))
		  ORDER BY created_at, tool_use_event_id
		  FOR UPDATE`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), toolUseEventIDs,
	)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	calls := make([]UnfinishedCall, 0)
	for rows.Next() {
		var call UnfinishedCall
		if err := rows.Scan(&call.ToolUseEventID, &call.ModelRequestID, &call.MCPServerName, &call.Status, &call.Decision, &call.DenyMessage); err != nil {
			return nil, err
		}
		calls = append(calls, call)
	}
	return calls, rows.Err()
}

func CloseOutCallTx(
	ctx context.Context,
	tx *dbconnect.Tx,
	scope *agentcontrollerv1.RuntimeScope,
	thread ThreadMutationScope,
	call UnfinishedCall,
	cause string,
	waiting bool,
	runtimeWriteID string,
	now time.Time,
) (ClosedCall, error) {
	settlement, message, consumeMachineCall, resolved, err := closeoutOutcomeTx(ctx, tx, scope, call, cause, waiting)
	if err != nil {
		return ClosedCall{}, err
	}
	resultEventType := "agent.tool_result"
	identityField := "tool_use_id"
	if call.MCPServerName != "" {
		resultEventType = "agent.mcp_tool_result"
		identityField = "mcp_tool_use_id"
	}
	payloadJSON, err := MarshalJSON(map[string]any{
		"type": resultEventType, identityField: call.ToolUseEventID,
		"content":  []map[string]string{{"type": "text", "text": message}},
		"is_error": true,
	})
	if err != nil {
		return ClosedCall{}, err
	}
	if _, err := settleToolPartTx(ctx, tx, scope, call.ModelRequestID, settlement, now, resolved); err != nil {
		return ClosedCall{}, err
	}
	visibility, sessionVisible := thread.PublicProjection(resultEventType)
	resultEventID := id.New("evt_")
	sequence, err := NextSessionEventSequenceTx(ctx, tx, scope)
	if err != nil {
		return ClosedCall{}, err
	}
	if _, err := sessioneventwrite.InsertInitialTx(ctx, tx, sessioneventwrite.InitialEvent{
		WorkspaceID: scope.GetWorkspaceId(), SessionID: scope.GetSessionId(), SessionThreadID: scope.GetSessionThreadId(),
		EventID: resultEventID, Sequence: sequence, Type: resultEventType,
		PayloadJSON: payloadJSON, Visibility: visibility, SessionVisible: sessionVisible,
		RuntimeWriteID: StableRuntimeID("call_closeout", runtimeWriteID, call.ToolUseEventID),
		ModelRequestID: call.ModelRequestID, ToolUseEventID: call.ToolUseEventID, CreatedAt: now, ProcessedAt: &now,
	}); err != nil {
		return ClosedCall{}, ToolRelationInsertError(err)
	}
	callStatus := "cancelled"
	if resolved {
		callStatus = "resolved"
	}
	if _, err := tx.Exec(ctx,
		`UPDATE session_tool_calls SET status = $5, result_event_id = $6, updated_at = $7
		  WHERE workspace_id = $1 AND session_id = $2 AND session_thread_id = $3
		    AND tool_use_event_id = $4 AND status IN ('pending', 'resolving')`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), call.ToolUseEventID, callStatus, resultEventID, now,
	); err != nil {
		return ClosedCall{}, err
	}
	if consumeMachineCall {
		if err := ConsumeToolCallTx(ctx, tx, MachineCallKey(scope, call.ToolUseEventID), resultEventID, "conversation_tool_result"); err != nil {
			return ClosedCall{}, err
		}
	}
	return ClosedCall{ToolUseEventID: call.ToolUseEventID, ResultEventID: resultEventID, Settlement: settlement}, nil
}

func closeoutOutcomeTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, call UnfinishedCall, cause string, waiting bool) (*agentcontrollerv1.RuntimeToolSettlement, string, bool, bool, error) {
	key := MachineCallKey(scope, call.ToolUseEventID)
	state, _, found, err := machineCallSettlementTx(ctx, tx, scope, call.ToolUseEventID)
	if err != nil {
		return nil, "", false, false, err
	}
	if found {
		if state == "pending" {
			if _, err := CancelToolCallTx(ctx, tx, key, cause); err != nil {
				return nil, "", false, false, err
			}
		}
		state, record, _, err := machineCallSettlementTx(ctx, tx, scope, call.ToolUseEventID)
		if err != nil {
			return nil, "", false, false, err
		}
		if state != "terminal_unconsumed" {
			return nil, "", false, false, status.Error(codes.Internal, "closed machine call is not settled")
		}
		errorType, message, runningReport, err := closeoutMachineCallError(record)
		if err != nil {
			return nil, "", false, false, err
		}
		if runningReport {
			if err := CancelRunningTaskTx(ctx, tx, key); err != nil {
				return nil, "", false, false, err
			}
		}
		settlement, err := closeoutErrorSettlement(call.ToolUseEventID, errorType, message)
		return settlement, message, true, false, err
	}
	switch {
	case call.Status == "resolving" && call.Decision.String == "deny":
		message := call.DenyMessage.String
		if message == "" {
			message = MessageClientDenied
		}
		settlement, err := closeoutErrorSettlement(call.ToolUseEventID, closeoutErrorDenied, message)
		return settlement, message, false, true, err
	case call.Status == "pending" || waiting:
		message := MessageNoEffect
		if cause == CancelArchive {
			message = MessageArchivedNoEffect
		}
		errorJSON, err := MarshalJSON(map[string]any{"type": closeoutErrorNoEffect, "message": message})
		if err != nil {
			return nil, "", false, false, err
		}
		return &agentcontrollerv1.RuntimeToolSettlement{
			ToolUseEventId: call.ToolUseEventID,
			Outcome:        &agentcontrollerv1.RuntimeToolSettlement_Cancelled{Cancelled: &agentcontrollerv1.RuntimeToolCancelled{ErrorJson: &errorJSON}},
		}, message, false, false, nil
	default:
		message := MessageOutcomeUnknownTurnEnd
		if cause == CancelInterrupt {
			message = MessageOutcomeUnknownInterrupt
		}
		settlement, err := closeoutErrorSettlement(call.ToolUseEventID, closeoutErrorOutcomeUnknown, message)
		return settlement, message, false, false, err
	}
}

func closeoutErrorSettlement(toolUseEventID, errorType, message string) (*agentcontrollerv1.RuntimeToolSettlement, error) {
	errorJSON, err := StoredJSON(map[string]any{"type": errorType, "message": message})
	if err != nil {
		return nil, err
	}
	return &agentcontrollerv1.RuntimeToolSettlement{
		ToolUseEventId: toolUseEventID,
		Outcome:        &agentcontrollerv1.RuntimeToolSettlement_Error{Error: &agentcontrollerv1.RuntimeToolError{ErrorJson: errorJSON}},
	}, nil
}

func machineCallSettlementTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, toolUseEventID string) (string, string, bool, error) {
	var state string
	var record sql.NullString
	err := tx.QueryRow(ctx,
		`SELECT execution_state, result_json FROM session_runtime_tool_results
		  WHERE workspace_id = $1 AND session_id = $2 AND session_thread_id = $3 AND tool_use_event_id = $4
		    AND tool_kind IN ('machine_tool', 'machine_control') AND execution_state <> 'consumed'
		  FOR UPDATE`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), toolUseEventID,
	).Scan(&state, &record)
	if dbconnect.IsNoRows(err) {
		return "", "", false, nil
	}
	if err != nil {
		return "", "", false, err
	}
	return state, record.String, true, nil
}

func closeoutMachineCallError(record string) (string, string, bool, error) {
	var settled struct {
		Settlement string `json:"settlement"`
		Phase      string `json:"phase"`
		Code       string `json:"code"`
		Message    string `json:"message"`
	}
	if err := json.Unmarshal([]byte(record), &settled); err != nil {
		return "", "", false, status.Error(codes.Internal, "machine tool settlement record is invalid")
	}
	switch settled.Settlement {
	case "not_executed":
		return closeoutErrorNotExecuted, "The tool call was not executed: " + settled.Message, false, nil
	case "rejected":
		return closeoutErrorNotExecuted, fmt.Sprintf("The tool call was not executed (%s): %s", settled.Code, settled.Message), false, nil
	case "unknown_outcome":
		return closeoutErrorOutcomeUnknown, outcomeUnknownMessage(settled.Message), false, nil
	case "report", "reply":
		return closeoutErrorOutcomeUnknown, outcomeUnknownMessage(messageResultUncommited), settled.Settlement == "report" && settled.Phase == "running", nil
	}
	return "", "", false, status.Error(codes.Internal, "machine tool settlement record is invalid")
}

func outcomeUnknownMessage(message string) string {
	return strings.TrimSuffix(message, ".") + ": the call may have run; check effects before retrying."
}
