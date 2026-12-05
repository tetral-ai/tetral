package runtimeapistore

import (
	"context"
	"database/sql"
	"encoding/json"

	"github.com/tetral-ai/tetral/internal/runtimecontrol"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

func (s *PostgreSQLStore) SettleToolResult(
	ctx context.Context,
	request *agentcontrollerv1.SettleToolResultRequest,
) (response *agentcontrollerv1.SettleToolResultResponse, resultErr error) {
	settlement := request.GetSettlement()
	evidence := runtimeDeclarationRejectionEvidence{
		Kind:          "identity",
		Operation:     runtimeAPIOpSettleToolResult,
		OperationID:   settlement.GetToolUseEventId(),
		MessageOrPart: "tool",
	}
	defer func() { logRuntimeDeclarationRejected(s.Logger, request.GetScope(), evidence, resultErr) }()
	if settlement == nil || settlement.GetToolUseEventId() == "" {
		return nil, status.Error(codes.InvalidArgument, "Tool settlement target is required")
	}
	evidence.Kind = "schema"
	var declared *runtimecontrol.ToolResult
	var canonicalOutput any
	if settlement.OutputJson != nil {
		result, err := runtimecontrol.DeclaredToolResult(settlement.GetOutputJson(), settlement.GetIsError())
		if err != nil {
			return nil, err
		}
		canonical, err := runtimecontrol.CanonicalRunToolJSON(settlement.GetOutputJson())
		if err != nil {
			return nil, status.Error(codes.InvalidArgument, "runtime tool result is invalid")
		}
		declared, canonicalOutput = &result, json.RawMessage(canonical)
	}
	requestJSON, err := json.Marshal(map[string]any{
		"operation_kind":    runtimeAPIOpSettleToolResult,
		"tool_use_event_id": settlement.GetToolUseEventId(),
		"output":            canonicalOutput,
		"is_error":          settlement.GetIsError(),
	})
	if err != nil {
		return nil, err
	}
	requestHash := runtimecontrol.RequestHash(string(requestJSON))
	toolUseEventID := settlement.GetToolUseEventId()
	now := s.now()
	var outcome string
	var stored *agentcontrollerv1.RuntimeContextToolResult
	var stagedMCPResult stagedMCPResultIdentity
	var stagedMCPResultUsed bool
	if err := s.withScopeTx(ctx, request.GetScope(), "runtimeapi.settle_tool_result", func(tx *dbconnect.Tx) error {
		if err := runtimecontrol.LockRuntimeMutationSessionTx(ctx, tx, request.GetScope().GetWorkspaceId(), request.GetScope().GetSessionId()); err != nil {
			return err
		}
		evidence.Kind = "authorization"
		if err := verifyRuntimeDeclarationCaller(ctx, request.GetScope()); err != nil {
			return err
		}
		evidence.Kind = "transaction"
		proof, err := lockRuntimeReceiptScopeTx(ctx, tx, request.GetScope())
		if err != nil {
			return err
		}
		if existing, ok, err := readRuntimeAPIOperationTx(ctx, tx, request.GetScope(), runtimeAPIOpSettleToolResult, toolUseEventID); err != nil {
			return err
		} else if ok {
			if existing.RequestHash != requestHash {
				return status.Error(codes.AlreadyExists, "Tool settlement idempotency conflict")
			}
			outcome = "duplicate"
			stored, err = storedToolResultTx(ctx, tx, request.GetScope(), toolUseEventID)
			return err
		}
		if err := proof.requireCurrent(tx); err != nil {
			return err
		}
		threadScope, err := runtimecontrol.LockThreadMutationRowTx(ctx, tx, request.GetScope())
		if err != nil {
			return err
		}
		evidence.ThreadRole = threadScope.Role

		toolEventType, _, err := loadDurableToolSettlementTargetTx(ctx, tx, request.GetScope(), toolUseEventID)
		if err != nil {
			return err
		}
		if machine, found, err := readRuntimeToolResultTx(ctx, tx, request.GetScope(), toolUseEventID); err != nil {
			return err
		} else if found && (machine.ToolKind == runtimeAPIToolKindMachineTool || machine.ToolKind == runtimeAPIToolKindMachineControl) {
			return status.Error(codes.FailedPrecondition, "a machine call's result is written from its settlement")
		}
		alreadySettled, err := durableToolResultExistsTx(ctx, tx, request.GetScope(), toolUseEventID)
		if err != nil {
			return err
		}
		if alreadySettled {
			outcome = "duplicate"
			stored, err = storedToolResultTx(ctx, tx, request.GetScope(), toolUseEventID)
			return err
		}
		denial, err := lockSettleableToolRouteTx(ctx, tx, request.GetScope(), toolUseEventID)
		if err != nil {
			return err
		}
		if (denial != nil) != (declared == nil) {
			return status.Error(codes.FailedPrecondition, "Tool settlement does not fit the call's decision")
		}
		result := denial
		if declared != nil {
			result = declared
		}
		written, err := runtimecontrol.WriteToolResultTx(ctx, tx, runtimecontrol.ToolResultWrite{
			Scope: request.GetScope(), Thread: threadScope, ToolUseEventID: toolUseEventID, Result: *result,
			CallStatus: runtimecontrol.ToolCallResolved, Now: now,
		})
		if err != nil {
			return err
		}
		stored = written.Result
		if toolEventType == "agent.mcp_tool_use" && !result.IsError {
			stagedMCPResult, err = consumeStagedMCPResultTx(ctx, tx, request.GetScope(), "agent.mcp_tool_result", toolUseEventID, now)
			if err != nil {
				return err
			}
			stagedMCPResultUsed = stagedMCPResult.ToolUseEventID != ""
		}
		if err := runtimecontrol.InsertOperationTx(ctx, tx, request.GetScope(), runtimecontrol.OperationInsert{
			Operation: runtimeAPIOpSettleToolResult, SourceKind: runtimeAPIOpSettleToolResult,
			IdempotencyKey: toolUseEventID, RequestHash: requestHash, AckStatus: runtimecontrol.AckCommitted,
			RuntimeWriteID: sql.NullString{}, ResultJSON: "{}", Now: now,
		}); err != nil {
			return err
		}
		outcome = "committed"
		return nil
	}); err != nil {
		if runtimecontrol.IsScopeSupersededError(err) {
			return toolSettlementStaleResponse(), nil
		}
		return nil, err
	}
	if stagedMCPResultUsed {
		logStagedMCPResultConsumed(s.Logger, request.GetScope(), stagedMCPResult)
	}
	switch outcome {
	case "committed":
		return &agentcontrollerv1.SettleToolResultResponse{Outcome: &agentcontrollerv1.SettleToolResultResponse_Committed{Committed: &agentcontrollerv1.ToolResultCommitted{Result: stored}}}, nil
	case "duplicate":
		return &agentcontrollerv1.SettleToolResultResponse{Outcome: &agentcontrollerv1.SettleToolResultResponse_Duplicate{Duplicate: &agentcontrollerv1.ToolResultDuplicate{Result: stored}}}, nil
	default:
		return nil, status.Error(codes.FailedPrecondition, "Tool settlement outcome is missing")
	}
}

func storedToolResultTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, toolUseEventID string) (*agentcontrollerv1.RuntimeContextToolResult, error) {
	stored, found, err := runtimecontrol.StoredToolResultTx(ctx, tx, scope, toolUseEventID)
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, status.Error(codes.FailedPrecondition, "durable tool result is missing")
	}
	return stored, nil
}

func (s *PostgreSQLStore) SettleMachineCallResult(
	ctx context.Context,
	request *agentcontrollerv1.SettleMachineCallResultRequest,
) (*agentcontrollerv1.SettleMachineCallResultResponse, error) {
	scope := request.GetScope()
	if err := validateDurableToolTarget(scope, request.GetToolUseEventId()); err != nil {
		return nil, err
	}
	now := s.now()
	var settled runtimecontrol.MachineCallResult
	if err := s.withScopeTx(ctx, scope, "runtimeapi.settle_machine_call_result", func(tx *dbconnect.Tx) error {
		if err := runtimecontrol.LockRuntimeMutationSessionTx(ctx, tx, scope.GetWorkspaceId(), scope.GetSessionId()); err != nil {
			return err
		}
		if err := verifyRuntimeDeclarationCaller(ctx, scope); err != nil {
			return err
		}
		proof, err := lockRuntimeReceiptScopeTx(ctx, tx, scope)
		if err != nil {
			return err
		}
		if err := proof.requireCurrent(tx); err != nil {
			return err
		}
		threadScope, err := runtimecontrol.LockThreadMutationRowTx(ctx, tx, scope)
		if err != nil {
			return err
		}
		settled, err = runtimecontrol.SettleMachineCallResultTx(ctx, tx, runtimecontrol.MachineCallResultWrite{
			Scope: scope, Thread: threadScope, ToolUseEventID: request.GetToolUseEventId(),
			CallStatus: runtimecontrol.ToolCallResolved, Now: now,
		})
		return err
	}); err != nil {
		if runtimecontrol.IsScopeSupersededError(err) {
			return &agentcontrollerv1.SettleMachineCallResultResponse{Outcome: &agentcontrollerv1.SettleMachineCallResultResponse_Stale{Stale: &agentcontrollerv1.ToolCallStale{}}}, nil
		}
		return nil, err
	}
	answer := &agentcontrollerv1.MachineCallResultSettled{Result: settled.Result}
	if settled.ModelSessionID != 0 {
		answer.ModelSessionId = &settled.ModelSessionID
	}
	return &agentcontrollerv1.SettleMachineCallResultResponse{Outcome: &agentcontrollerv1.SettleMachineCallResultResponse_Settled{Settled: answer}}, nil
}

func (s *PostgreSQLStore) CloseOutApprovalReviewerCall(
	ctx context.Context,
	request *agentcontrollerv1.CloseOutApprovalReviewerCallRequest,
) (*agentcontrollerv1.CloseOutApprovalReviewerCallResponse, error) {
	scope := request.GetScope()
	if err := validateDurableToolTarget(scope, request.GetToolUseEventId()); err != nil {
		return nil, err
	}
	now := s.now()
	var result *agentcontrollerv1.RuntimeContextToolResult
	if err := s.withScopeTx(ctx, scope, "runtimeapi.close_out_approval_reviewer_call", func(tx *dbconnect.Tx) error {
		if err := runtimecontrol.LockRuntimeMutationSessionTx(ctx, tx, scope.GetWorkspaceId(), scope.GetSessionId()); err != nil {
			return err
		}
		if err := verifyRuntimeDeclarationCaller(ctx, scope); err != nil {
			return err
		}
		proof, err := lockRuntimeReceiptScopeTx(ctx, tx, scope)
		if err != nil {
			return err
		}
		if err := proof.requireCurrent(tx); err != nil {
			return err
		}
		threadScope, err := runtimecontrol.LockThreadMutationRowTx(ctx, tx, scope)
		if err != nil {
			return err
		}
		if threadScope.Role != "approval_reviewer" || threadScope.Visibility != "internal" {
			return status.Error(codes.FailedPrecondition, "the call is not a reviewer thread's")
		}
		unfinished, err := runtimecontrol.UnfinishedCallsTx(ctx, tx, scope, []string{request.GetToolUseEventId()})
		if err != nil {
			return err
		}
		if len(unfinished) == 1 {
			closed, err := runtimecontrol.CloseOutCallTx(ctx, tx, scope, threadScope, unfinished[0], runtimecontrol.CancelTurnEnd, false, "", now)
			result = closed.Result
			return err
		}
		stored, found, err := runtimecontrol.StoredToolResultTx(ctx, tx, scope, request.GetToolUseEventId())
		if err != nil {
			return err
		}
		if !found {
			return status.Error(codes.FailedPrecondition, "tool call is missing")
		}
		result = stored
		return nil
	}); err != nil {
		if runtimecontrol.IsScopeSupersededError(err) {
			return &agentcontrollerv1.CloseOutApprovalReviewerCallResponse{Outcome: &agentcontrollerv1.CloseOutApprovalReviewerCallResponse_Stale{Stale: &agentcontrollerv1.ToolCallStale{}}}, nil
		}
		return nil, err
	}
	return &agentcontrollerv1.CloseOutApprovalReviewerCallResponse{Outcome: &agentcontrollerv1.CloseOutApprovalReviewerCallResponse_ClosedOut{
		ClosedOut: &agentcontrollerv1.ApprovalReviewerCallClosedOut{Result: result},
	}}, nil
}

func (s *PostgreSQLStore) SettleSubAgentCall(
	ctx context.Context,
	request *agentcontrollerv1.SettleSubAgentCallRequest,
) (*agentcontrollerv1.SettleSubAgentCallResponse, error) {
	scope := request.GetScope()
	if err := validateDurableToolTarget(scope, request.GetToolUseEventId()); err != nil {
		return nil, err
	}
	now := s.now()
	var result *agentcontrollerv1.RuntimeContextToolResult
	if err := s.withScopeTx(ctx, scope, "runtimeapi.settle_sub_agent_call", func(tx *dbconnect.Tx) error {
		if err := runtimecontrol.LockRuntimeMutationSessionTx(ctx, tx, scope.GetWorkspaceId(), scope.GetSessionId()); err != nil {
			return err
		}
		if err := verifyRuntimeDeclarationCaller(ctx, scope); err != nil {
			return err
		}
		proof, err := lockRuntimeReceiptScopeTx(ctx, tx, scope)
		if err != nil {
			return err
		}
		if err := proof.requireCurrent(tx); err != nil {
			return err
		}
		threadScope, err := runtimecontrol.LockThreadMutationRowTx(ctx, tx, scope)
		if err != nil {
			return err
		}
		result, err = runtimecontrol.SettleSubAgentCallTx(ctx, tx, runtimecontrol.SubAgentCallSettlement{
			Scope: scope, Thread: threadScope, ToolUseEventID: request.GetToolUseEventId(),
			Turn: runtimecontrol.SubAgentTurnGoesOn, Now: now,
		})
		return err
	}); err != nil {
		if runtimecontrol.IsScopeSupersededError(err) {
			return &agentcontrollerv1.SettleSubAgentCallResponse{Outcome: &agentcontrollerv1.SettleSubAgentCallResponse_Stale{Stale: &agentcontrollerv1.ToolCallStale{}}}, nil
		}
		return nil, err
	}
	return &agentcontrollerv1.SettleSubAgentCallResponse{Outcome: &agentcontrollerv1.SettleSubAgentCallResponse_Settled{
		Settled: &agentcontrollerv1.SubAgentCallSettled{Result: result}}}, nil
}

func durableToolResultExistsTx(
	ctx context.Context,
	tx *dbconnect.Tx,
	scope *agentcontrollerv1.RuntimeScope,
	toolUseEventID string,
) (bool, error) {
	var exists bool
	err := tx.QueryRow(ctx,
		`SELECT EXISTS (
			SELECT 1 FROM session_tool_calls
			 WHERE workspace_id=$1 AND session_id=$2 AND session_thread_id=$3
			   AND tool_use_event_id = $4 AND result_event_id IS NOT NULL
		)`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), toolUseEventID,
	).Scan(&exists)
	return exists, err
}

func toolSettlementStaleResponse() *agentcontrollerv1.SettleToolResultResponse {
	return &agentcontrollerv1.SettleToolResultResponse{Outcome: &agentcontrollerv1.SettleToolResultResponse_Stale{Stale: &agentcontrollerv1.ToolResultStale{}}}
}

func loadDurableToolSettlementTargetTx(
	ctx context.Context,
	tx *dbconnect.Tx,
	scope *agentcontrollerv1.RuntimeScope,
	toolUseEventID string,
) (string, runtimecontrol.DurableToolExecution, error) {
	var mcpServerName string
	if err := tx.QueryRow(ctx,
		`SELECT COALESCE(mcp_server_name, '') FROM session_tool_calls
		  WHERE workspace_id = $1 AND session_id = $2 AND session_thread_id = $3
		    AND tool_use_event_id = $4
		  FOR UPDATE`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), toolUseEventID,
	).Scan(&mcpServerName); dbconnect.IsNoRows(err) {
		return "", runtimecontrol.DurableToolExecution{}, status.Error(codes.FailedPrecondition, "durable Tool settlement target is missing")
	} else if err != nil {
		return "", runtimecontrol.DurableToolExecution{}, err
	}
	eventType := runtimecontrol.ToolUseEventType(mcpServerName)
	tool, err := runtimecontrol.LoadDurableToolExecutionTx(ctx, tx, scope, toolUseEventID, eventType, false)
	return eventType, tool, err
}
