package runtimecontrol

import (
	"context"
	"database/sql"
	"encoding/json"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

type ThreadMutationScope struct {
	Visibility string
	Role       string
	Status     string
	TaskName   sql.NullString
}

func (s ThreadMutationScope) PublicProjection(eventType string) (string, bool) {
	if s.Visibility != "public" || s.Role == "approval_reviewer" {
		return "internal", false
	}
	if s.Role == "main" {
		if eventType == "session.status_running" || eventType == "session.status_idle" {
			return "public", false
		}
		return "public", true
	}
	switch eventType {
	case "agent.thread_message_sent",
		"agent.thread_message_received",
		"session.thread_created",
		"session.thread_status_running",
		"session.thread_status_idle",
		"session.thread_status_rescheduled",
		"session.thread_status_terminated":
		return "public", true
	default:
		return "public", false
	}
}

func (s ThreadMutationScope) PublicProjectionOfACall(eventType string, evaluatedPermission string) (string, bool) {
	visibility, sessionVisible := s.PublicProjection(eventType)
	return visibility, sessionVisible || (visibility == "public" && evaluatedPermission == "ask")
}

func LockThreadMutationTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope) (ThreadMutationScope, error) {
	if err := RequireThreadMutationAllowedTx(ctx, tx, scope); err != nil {
		return ThreadMutationScope{}, err
	}
	return LockThreadMutationRowTx(ctx, tx, scope)
}

func LockThreadMutationRowTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope) (ThreadMutationScope, error) {
	row := tx.QueryRow(ctx,
		`SELECT visibility, role, status, task_name
		   FROM session_threads
		  WHERE workspace_id = $1
		    AND session_id = $2
		    AND id = $3
		  FOR UPDATE`,
		scope.GetWorkspaceId(),
		scope.GetSessionId(),
		scope.GetSessionThreadId(),
	)
	var result ThreadMutationScope
	if err := row.Scan(&result.Visibility, &result.Role, &result.Status, &result.TaskName); dbconnect.IsNoRows(err) {
		return ThreadMutationScope{}, CloseoutUnrepairableError(status.Error(codes.FailedPrecondition, "runtime thread is stale"))
	} else if err != nil {
		return ThreadMutationScope{}, err
	}
	return result, nil
}

func SessionThreadCallableTaskNameTx(
	ctx context.Context,
	tx *dbconnect.Tx,
	scope *agentcontrollerv1.RuntimeScope,
	threadID string,
) (sql.NullString, error) {
	var role string
	var taskName sql.NullString
	err := tx.QueryRow(ctx,
		`SELECT role, task_name
		   FROM session_threads
		  WHERE workspace_id = $1
		    AND session_id = $2
		    AND id = $3`,
		scope.GetWorkspaceId(),
		scope.GetSessionId(),
		threadID,
	).Scan(&role, &taskName)
	if dbconnect.IsNoRows(err) {
		return sql.NullString{}, status.Error(codes.FailedPrecondition, "inter-agent message endpoint thread is stale")
	}
	if err != nil {
		return sql.NullString{}, err
	}
	if role == "main" {
		return sql.NullString{}, nil
	}
	if !taskName.Valid || taskName.String == "" {
		return sql.NullString{}, status.Error(codes.FailedPrecondition, "inter-agent message endpoint has no callable task name")
	}
	return taskName, nil
}

func NextSessionEventSequenceTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope) (int64, error) {
	var sequence int64
	err := tx.QueryRow(ctx,
		`SELECT COALESCE(MAX(sequence), 0) + 1
		   FROM session_events
		  WHERE workspace_id = $1
		    AND session_id = $2
		    AND session_thread_id IS NOT DISTINCT FROM $3`,
		scope.GetWorkspaceId(),
		scope.GetSessionId(),
		scope.GetSessionThreadId(),
	).Scan(&sequence)
	return sequence, err
}

type ToolProjection struct {
	EventType               string                                       `json:"event_type"`
	EvaluatedPermission     string                                       `json:"evaluated_permission"`
	MCPServerName           string                                       `json:"mcp_server_name,omitempty"`
	ModelToolCallID         string                                       `json:"model_tool_call_id"`
	ToolName                string                                       `json:"tool_name"`
	ProviderInput           json.RawMessage                              `json:"provider_input"`
	RouteCapability         string                                       `json:"route_capability"`
	CanonicalExecutionInput json.RawMessage                              `json:"canonical_execution_input"`
	Evaluation              json.RawMessage                              `json:"evaluation"`
	DenyMessage             string                                       `json:"deny_message"`
	LeadingReasoning        []*agentcontrollerv1.RuntimeContextReasoning `json:"-"`
}

func DeclaredToolDecision(evaluatedPermission string, evaluationJSON *string, denyMessage *string) (json.RawMessage, string, error) {
	invalid := status.Error(codes.InvalidArgument, "Tool declaration decision is invalid")
	if (evaluatedPermission == "deny") != (denyMessage != nil) {
		return nil, "", invalid
	}
	if denyMessage != nil && !DenyMessageWithinBound(*denyMessage) {
		return nil, "", invalid
	}
	if evaluationJSON == nil {
		if evaluatedPermission != "deny" {
			return nil, "", invalid
		}
		return nil, *denyMessage, nil
	}
	var evaluation struct {
		Type                string `json:"type"`
		EvaluatedPermission *struct {
			Type       string  `json:"type"`
			ReasonCode *string `json:"reason_code"`
		} `json:"evaluated_permission"`
	}
	decoder := json.NewDecoder(strings.NewReader(*evaluationJSON))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&evaluation) != nil {
		return nil, "", invalid
	}
	judged := evaluation.EvaluatedPermission
	valid := false
	switch evaluation.Type {
	case "always_allow":
		valid = judged == nil && evaluatedPermission == "allow"
	case "always_ask":
		valid = judged == nil && evaluatedPermission == "ask"
	case "auto":
		switch {
		case judged == nil:
		case judged.Type == "allow":
			valid = judged.ReasonCode == nil && evaluatedPermission == "allow"
		case judged.Type == "deny":
			valid = judged.ReasonCode != nil && (*judged.ReasonCode == "indeterminate" || *judged.ReasonCode == "high_risk") && evaluatedPermission == "deny"
		}
	}
	if !valid {
		return nil, "", invalid
	}
	canonical, err := CanonicalRunToolJSON(*evaluationJSON)
	if err != nil {
		return nil, "", invalid
	}
	if denyMessage != nil {
		return json.RawMessage(canonical), *denyMessage, nil
	}
	return json.RawMessage(canonical), "", nil
}

func DenyMessageWithinBound(denyMessage string) bool {
	return RuntimeJSONBytes(map[string]any{"error": map[string]any{"type": "tool_denied", "message": denyMessage}}) <= RuntimeToolOutputJSONMaxBytes
}

func RuntimeToolRouteCapabilityAllowed(value string) bool {
	switch value {
	case RouteMCPExecute, RouteScript, RouteCustomTool, RouteMachineMCP, RouteUnrouted,
		"machine_tool", "machine_control", "child_create", "child_message", "child_wait", "child_interrupt", "child_close", "child_resume", "child_list":
		return true
	default:
		return false
	}
}

func ResolveSettledToolRouteTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, toolUseEventID string, resultEventID string, now time.Time) error {
	result, err := tx.Exec(ctx,
		`UPDATE session_tool_calls
		    SET status = 'resolved',
		        result_event_id = $5,
		        updated_at = $6
		  WHERE workspace_id = $1
		    AND session_id = $2
		    AND session_thread_id = $3
		    AND tool_use_event_id = $4
		    AND (status = 'cancelled' OR (status = 'resolving' AND decision IN ('allow','deny')))
		    AND result_event_id IS NULL`,
		scope.GetWorkspaceId(),
		scope.GetSessionId(),
		scope.GetSessionThreadId(),
		toolUseEventID,
		resultEventID,
		now,
	)
	if err != nil {
		return err
	}
	if !RowsAffected(result) {
		return status.Error(codes.FailedPrecondition, "durable Tool route settlement did not close its exact route")
	}
	return nil
}
