package runtimecontrol

import (
	"context"
	"encoding/json"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

type RuntimeTerminationResult struct {
	FailureEventID  string `json:"failure_event_id"`
	CloseoutEventID string `json:"closeout_event_id"`
	Repeated        bool   `json:"-"`
}

func SettleRuntimeTerminationTx(
	ctx context.Context,
	tx *dbconnect.Tx,
	scope *agentcontrollerv1.RuntimeScope,
	threadScope ThreadMutationScope,
	runtimeWriteID string,
	failure RuntimeTerminationFailure,
	failureJSON string,
	sessionIdle time.Duration,
	now time.Time,
) (RuntimeTerminationResult, RuntimeTerminationCustodyTransitions, error) {
	if threadScope.Status == "failed" || threadScope.Status == "terminated" {
		first, err := firstRuntimeTerminationTx(ctx, tx, scope)
		return first, RuntimeTerminationCustodyTransitions{}, err
	}
	if err := closeRuntimeTerminationSpansTx(ctx, tx, scope, failure, now); err != nil {
		return RuntimeTerminationResult{}, RuntimeTerminationCustodyTransitions{}, err
	}
	if err := settleRuntimeTerminationDurableFactsTx(ctx, tx, scope, threadScope, runtimeWriteID, failure, now); err != nil {
		return RuntimeTerminationResult{}, RuntimeTerminationCustodyTransitions{}, err
	}
	remaining, err := UnfinishedCallsTx(ctx, tx, scope, nil)
	if err != nil {
		return RuntimeTerminationResult{}, RuntimeTerminationCustodyTransitions{}, err
	}
	if len(remaining) != 0 {
		return RuntimeTerminationResult{}, RuntimeTerminationCustodyTransitions{}, status.Error(codes.FailedPrecondition, "runtime termination has a live Tool use after derived settlement")
	}
	if threadScope.Role == "main" {
		if err := closeRuntimeTerminatedSessionSiblingsTx(ctx, tx, scope, runtimeWriteID, now); err != nil {
			return RuntimeTerminationResult{}, RuntimeTerminationCustodyTransitions{}, err
		}
	}
	transitions, err := cancelRuntimeTerminationInputsTx(
		ctx, tx, scope, threadScope.Role == "main", true, now,
	)
	if err != nil {
		return RuntimeTerminationResult{}, RuntimeTerminationCustodyTransitions{}, err
	}
	errorStamp, err := appendRuntimeTerminationErrorTx(ctx, tx, scope, threadScope, runtimeWriteID, failureJSON, now)
	if err != nil {
		return RuntimeTerminationResult{}, RuntimeTerminationCustodyTransitions{}, err
	}
	statusStamp, err := appendRuntimeTerminatedStatusTx(ctx, tx, scope, threadScope, runtimeWriteID, sessionIdle, now)
	if err != nil {
		return RuntimeTerminationResult{}, RuntimeTerminationCustodyTransitions{}, err
	}
	return RuntimeTerminationResult{
		FailureEventID: errorStamp.EventID, CloseoutEventID: statusStamp.EventID,
	}, transitions, nil
}

func ScopeForThread(scope *agentcontrollerv1.RuntimeScope, threadID string) *agentcontrollerv1.RuntimeScope {
	return &agentcontrollerv1.RuntimeScope{
		WorkspaceId:     scope.GetWorkspaceId(),
		SessionId:       scope.GetSessionId(),
		SessionThreadId: threadID,
		Binding: &agentcontrollerv1.RuntimeBindingRef{
			BindingId:         scope.GetBinding().GetBindingId(),
			BindingGeneration: scope.GetBinding().GetBindingGeneration(),
			TargetRuntimeId:   scope.GetBinding().GetTargetRuntimeId(),
			RuntimeProcessId:  scope.GetBinding().GetRuntimeProcessId(),
		},
	}
}

func NormalizeRequestKind(value string) (string, error) {
	switch DefaultString(value, RequestKindAgentProviderRequest) {
	case RequestKindAgentProviderRequest:
		return RequestKindAgentProviderRequest, nil
	case RequestKindCompactionSummary:
		return RequestKindCompactionSummary, nil
	case RequestKindApprovalReviewer:
		return RequestKindApprovalReviewer, nil
	default:
		return "", status.Error(codes.InvalidArgument, "request_kind is invalid")
	}
}

func IdleStatusPayloadJSON(stopReasonJSON string) (string, error) {
	return MarshalJSON(map[string]any{
		"type":        "session.status_idle",
		"stop_reason": json.RawMessage(stopReasonJSON),
	})
}

func ThreadStatusPayloadJSON(eventType string, scope *agentcontrollerv1.RuntimeScope, threadScope ThreadMutationScope, stopReasonJSON string) (string, error) {
	payload := map[string]any{
		"type":              eventType,
		"session_thread_id": scope.GetSessionThreadId(),
		"task_name":         NullableJSONString(threadScope.TaskName),
	}
	if stopReasonJSON != "" {
		payload["stop_reason"] = json.RawMessage(stopReasonJSON)
	}
	return MarshalJSON(payload)
}

type Usage struct {
	InputTotal      int64
	InputUncached   int64
	InputCacheRead  *int64
	InputCacheWrite *int64
	OutputTotal     int64
	OutputReasoning *int64
	Total           *int64
}

func firstRuntimeTerminationTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope) (RuntimeTerminationResult, error) {
	result := RuntimeTerminationResult{Repeated: true}
	err := tx.QueryRow(ctx,
		`SELECT closeout.event_id, failure.event_id
		   FROM session_events closeout
		   JOIN session_events failure
		     ON failure.workspace_id = closeout.workspace_id AND failure.session_id = closeout.session_id
		    AND failure.session_thread_id = closeout.session_thread_id AND failure.type = 'session.error'
		    AND failure.runtime_write_id = closeout.runtime_write_id || ':error'
		  WHERE closeout.workspace_id = $1 AND closeout.session_id = $2 AND closeout.session_thread_id = $3
		    AND closeout.type IN ('session.thread_status_terminated', 'session.status_terminated')
		  ORDER BY closeout.sequence
		  LIMIT 1`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(),
	).Scan(&result.CloseoutEventID, &result.FailureEventID)
	if dbconnect.IsNoRows(err) {
		return RuntimeTerminationResult{}, status.Error(codes.FailedPrecondition, "runtime thread ended without a termination of its own")
	}
	return result, err
}
