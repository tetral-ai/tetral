package runtimecontrol

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

const (
	RouteChildCreate    = "child_create"
	RouteChildMessage   = "child_message"
	RouteChildWait      = "child_wait"
	RouteChildInterrupt = "child_interrupt"
	RouteChildClose     = "child_close"
	RouteChildResume    = "child_resume"
	RouteChildList      = "child_list"

	MessageSubAgentOutcomeUnknown = "The call's outcome is unknown: the call may have run; check effects before retrying."
)

type SubAgentSettlementTurn int

const (
	SubAgentTurnStops SubAgentSettlementTurn = iota
	SubAgentTurnGoesOn
)

type SubAgentCallSettlement struct {
	Scope           *agentcontrollerv1.RuntimeScope
	Thread          ThreadMutationScope
	ToolUseEventID  string
	Turn            SubAgentSettlementTurn
	NoEffectMessage string
	RuntimeWriteID  string
	Now             time.Time
}

var errNoSubAgentCall = status.Error(codes.FailedPrecondition, "tool call is not a sub-agent call")

var errSubAgentCallEffectInvalid = errors.New("the control rows of a sub-agent call hold no valid effect")

func IsSubAgentRoute(capability string) bool {
	switch capability {
	case RouteChildCreate, RouteChildMessage, RouteChildWait, RouteChildInterrupt, RouteChildClose, RouteChildResume, RouteChildList:
		return true
	}
	return false
}

func SubAgentRouteChangesAChild(capability string) bool {
	return IsSubAgentRoute(capability) && capability != RouteChildWait && capability != RouteChildList
}

type SubAgentDelivered struct {
	TaskName        string `json:"task_name"`
	SessionThreadID string `json:"session_thread_id"`
	Status          string `json:"status"`
}

func SubAgentDeliveredText(taskName, childThreadID string) string {
	return "task_name: " + taskName + "\nsession_thread_id: " + childThreadID + "\nstatus: delivered"
}

func SettleSubAgentCallTx(ctx context.Context, tx *dbconnect.Tx, settlement SubAgentCallSettlement) (*agentcontrollerv1.RuntimeContextToolResult, error) {
	scope := settlement.Scope
	var toolName, capability string
	var resultEventID sql.NullString
	if err := tx.QueryRow(ctx,
		`SELECT tool_name, route_capability, result_event_id FROM session_tool_calls
		  WHERE workspace_id = $1 AND session_id = $2 AND session_thread_id = $3 AND tool_use_event_id = $4
		  FOR UPDATE`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), settlement.ToolUseEventID,
	).Scan(&toolName, &capability, &resultEventID); dbconnect.IsNoRows(err) {
		return nil, errNoSubAgentCall
	} else if err != nil {
		return nil, err
	}
	if !IsSubAgentRoute(capability) {
		return nil, errNoSubAgentCall
	}
	if resultEventID.Valid {
		if script, err := ScriptCallTx(ctx, tx, scope, settlement.ToolUseEventID); err != nil || script {
			return nil, err
		}
		stored, found, err := StoredToolResultTx(ctx, tx, scope, settlement.ToolUseEventID)
		if err != nil {
			return nil, err
		}
		if !found {
			return nil, errNoSubAgentCall
		}
		return stored, nil
	}
	result, callStatus, err := subAgentCallResultTx(ctx, tx, settlement, toolName, capability)
	if err != nil {
		return nil, err
	}
	written, err := WriteToolResultTx(ctx, tx, ToolResultWrite{
		Scope: scope, Thread: settlement.Thread, ToolUseEventID: settlement.ToolUseEventID, Result: result,
		CallStatus: callStatus, RuntimeWriteID: settlement.RuntimeWriteID, Now: settlement.Now,
	})
	if err != nil {
		return nil, err
	}
	return written.Result, nil
}

func subAgentCallResultTx(ctx context.Context, tx *dbconnect.Tx, settlement SubAgentCallSettlement, toolName, capability string) (ToolResult, string, error) {
	noEffect := settlement.NoEffectMessage
	if noEffect == "" {
		noEffect = MessageNoEffect
	}
	action, rowKind := "", "interrupt_control"
	switch capability {
	case RouteChildInterrupt:
		action = ChildCommandInterrupt
	case RouteChildClose:
		action = ChildCommandClose
	case RouteChildResume:
		action, rowKind = ChildCommandResume, "resume_control"
	default:
		return ErrorToolResult(noEffect), ToolCallCancelled, nil
	}
	scope := settlement.Scope
	rows, err := tx.Query(ctx,
		`SELECT target.input_kind, target.control_operation_id, target.control_action, thread.id, thread.role,
		        COALESCE(thread.parent_thread_id, ''), COALESCE(thread.task_name, '')
		   FROM session_runtime_inbox target
		   JOIN session_threads thread
		     ON thread.workspace_id = target.workspace_id AND thread.session_id = target.session_id AND thread.id = target.session_thread_id
		  WHERE target.workspace_id = $1 AND target.session_id = $2 AND target.control_source_tool_use_event_id = $3
		  ORDER BY target.accept_order`,
		scope.GetWorkspaceId(), scope.GetSessionId(), settlement.ToolUseEventID,
	)
	if err != nil {
		return ToolResult{}, "", err
	}
	defer func() { _ = rows.Close() }()
	targets, valid := 0, true
	operationID, childThreadID, taskName := "", "", ""
	for rows.Next() {
		var kind, operation, rowAction, threadID, role, parentThreadID, name string
		if err := rows.Scan(&kind, &operation, &rowAction, &threadID, &role, &parentThreadID, &name); err != nil {
			return ToolResult{}, "", err
		}
		targets++
		valid = valid && kind == rowKind && rowAction == action && operation != "" && (operationID == "" || operationID == operation)
		operationID = operation
		if role == "subagent" && parentThreadID == scope.GetSessionThreadId() {
			valid = valid && childThreadID == "" && name != ""
			childThreadID, taskName = threadID, name
		}
	}
	if err := rows.Err(); err != nil {
		return ToolResult{}, "", err
	}
	if targets == 0 {
		return ErrorToolResult(noEffect), ToolCallCancelled, nil
	}
	if !valid || childThreadID == "" || (action != ChildCommandClose && targets != 1) {
		RecordInternalErrorTx(ctx, tx, "sub_agent_call_effect_invalid", errSubAgentCallEffectInvalid,
			scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), slog.String("tool_use.id", settlement.ToolUseEventID))
		return ErrorToolResult(MessageSubAgentOutcomeUnknown), ToolCallCancelled, nil
	}
	accepted := " was accepted before the turn stopped."
	if settlement.Turn == SubAgentTurnGoesOn {
		accepted = " was accepted."
	}
	text := "task_name: " + taskName + "\nsession_thread_id: " + childThreadID + "\n" +
		toolName + accepted + " Use list_agents to read the sub-agent's current status."
	return TextToolResult(text), ToolCallResolved, nil
}
