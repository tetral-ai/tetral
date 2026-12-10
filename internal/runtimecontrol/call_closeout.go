package runtimecontrol

import (
	"context"
	"database/sql"
	"strings"
	"time"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/workspace"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

const (
	MessageNoEffect         = "Tool execution was cancelled; the call took no effect."
	MessageArchivedNoEffect = "Tool execution was cancelled because the session was archived; the call took no effect."
	MessageClientDenied     = "The user denied this tool call."
)

type UnfinishedCall struct {
	ToolUseEventID  string
	ModelRequestID  string
	RouteCapability string
	Status          string
	Decision        sql.NullString
	DenyMessage     sql.NullString
}

type ClosedCall struct {
	ToolUseEventID string
	Result         *agentcontrollerv1.RuntimeContextToolResult
}

func MachineCallKey(scope *agentcontrollerv1.RuntimeScope, toolUseEventID string) ToolCallKey {
	return ToolCallKey{WorkspaceID: workspace.ID(scope.GetWorkspaceId()), SessionID: scope.GetSessionId(),
		SessionThreadID: scope.GetSessionThreadId(), ToolUseEventID: toolUseEventID}
}

func UnfinishedCallsTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, toolUseEventIDs []string) ([]UnfinishedCall, error) {
	rows, err := tx.Query(ctx,
		`SELECT call.tool_use_event_id, COALESCE(call.model_request_id, ''), call.route_capability, call.status, call.decision, call.deny_message
		   FROM session_tool_calls call
		   JOIN session_events declared
		     ON declared.workspace_id = call.workspace_id AND declared.session_id = call.session_id AND declared.event_id = call.tool_use_event_id
		  WHERE call.workspace_id = $1 AND call.session_id = $2 AND call.session_thread_id = $3
		    AND call.status IN ('pending', 'resolving') AND call.result_event_id IS NULL
		    AND (($4::text[] IS NULL AND call.model_request_id IS NOT NULL) OR call.tool_use_event_id = ANY($4::text[]))
		  ORDER BY declared.sequence
		  FOR UPDATE OF call`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), toolUseEventIDs,
	)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	calls := make([]UnfinishedCall, 0)
	for rows.Next() {
		var call UnfinishedCall
		if err := rows.Scan(&call.ToolUseEventID, &call.ModelRequestID, &call.RouteCapability, &call.Status, &call.Decision, &call.DenyMessage); err != nil {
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
	key := MachineCallKey(scope, call.ToolUseEventID)
	machine, found, err := readMachineCallTx(ctx, tx, key, false)
	if err != nil {
		return ClosedCall{}, err
	}
	if found && (machine.Kind == ToolKindMachineTool || machine.Kind == ToolKindMachineControl || machine.Kind == ToolKindMachineMCP) {
		cancelled, err := CancelToolCallTx(ctx, tx, key, cause)
		if err != nil {
			return ClosedCall{}, err
		}
		callStatus := ToolCallResolved
		if cancelled {
			callStatus = ToolCallCancelled
		}
		settled, err := SettleMachineCallResultTx(ctx, tx, MachineCallResultWrite{
			Scope: scope, Thread: thread, ToolUseEventID: call.ToolUseEventID, CallStatus: callStatus,
			RuntimeWriteID: runtimeWriteID, Now: now,
		})
		if err != nil {
			return ClosedCall{}, err
		}
		return ClosedCall{ToolUseEventID: call.ToolUseEventID, Result: settled.Result}, nil
	}
	if IsSubAgentRoute(call.RouteCapability) && call.Status == "resolving" && call.Decision.String != "deny" {
		noEffect := MessageNoEffect
		if cause == CancelArchive {
			noEffect = MessageArchivedNoEffect
		}
		result, err := SettleSubAgentCallTx(ctx, tx, SubAgentCallSettlement{
			Scope: scope, Thread: thread, ToolUseEventID: call.ToolUseEventID, Turn: SubAgentTurnStops,
			NoEffectMessage: noEffect, RuntimeWriteID: runtimeWriteID, Now: now,
		})
		if err != nil {
			return ClosedCall{}, err
		}
		return ClosedCall{ToolUseEventID: call.ToolUseEventID, Result: result}, nil
	}
	message, callStatus := closeoutText(call, cause, waiting)
	written, err := WriteToolResultTx(ctx, tx, ToolResultWrite{
		Scope: scope, Thread: thread, ToolUseEventID: call.ToolUseEventID, Result: ErrorToolResult(message),
		CallStatus: callStatus, RuntimeWriteID: runtimeWriteID, Now: now,
	})
	if err != nil {
		return ClosedCall{}, err
	}
	return ClosedCall{ToolUseEventID: call.ToolUseEventID, Result: written.Result}, nil
}

func closeoutText(call UnfinishedCall, cause string, waiting bool) (string, string) {
	machineRoute := call.RouteCapability == "machine_tool" || call.RouteCapability == "machine_control" || call.RouteCapability == RouteMachineMCP
	switch {
	case call.Status == "resolving" && call.Decision.String == "deny":
		if call.DenyMessage.String != "" {
			return call.DenyMessage.String, ToolCallResolved
		}
		return MessageClientDenied, ToolCallResolved
	case call.Status == "pending" || waiting || machineRoute:
		if cause == CancelArchive {
			return MessageArchivedNoEffect, ToolCallCancelled
		}
		return MessageNoEffect, ToolCallCancelled
	case cause == CancelInterrupt:
		return outcomeUnknownMessage(MessageOutcomeUnknownInterrupt), ToolCallCancelled
	}
	return outcomeUnknownMessage(MessageOutcomeUnknownTurnEnd), ToolCallCancelled
}

func outcomeUnknownMessage(message string) string {
	return strings.TrimSuffix(message, ".") + ": the call may have run; check effects before retrying."
}
