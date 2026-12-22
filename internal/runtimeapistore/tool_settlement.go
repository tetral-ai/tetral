package runtimeapistore

import (
	"context"
	"database/sql"
	"encoding/json"
	"math"
	"strings"
	"time"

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
	defer func() { logRuntimeDeclarationRejected(ctx, s.Logger, request.GetScope(), evidence, resultErr) }()
	if settlement == nil || settlement.GetToolUseEventId() == "" {
		return nil, status.Error(codes.InvalidArgument, "Tool settlement target is required")
	}
	evidence.Kind = "schema"
	script, err := declaredScriptSettlement(request)
	if err != nil {
		return nil, err
	}
	var declared *runtimecontrol.ToolResult
	var canonicalOutput any
	if settlement.OutputJson != nil {
		canonical, err := runtimecontrol.CanonicalRunToolJSON(settlement.GetOutputJson())
		if err != nil {
			return nil, status.Error(codes.InvalidArgument, "runtime tool result is invalid")
		}
		canonicalOutput = json.RawMessage(canonical)
	}
	requestJSON, err := json.Marshal(map[string]any{
		"operation_kind":    runtimeAPIOpSettleToolResult,
		"tool_use_event_id": settlement.GetToolUseEventId(),
		"output":            canonicalOutput,
		"is_error":          settlement.GetIsError(),
		"script":            script.digest(),
	})
	if err != nil {
		return nil, err
	}
	requestHash := runtimecontrol.RequestHash(string(requestJSON))
	toolUseEventID := settlement.GetToolUseEventId()
	now := s.now()
	var outcome string
	var stored settledToolResult
	var stagedMCPResult stagedMCPResultIdentity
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
			stored, err = settledToolResultTx(ctx, tx, request.GetScope(), toolUseEventID)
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

		toolEventType, tool, err := loadDurableToolSettlementTargetTx(ctx, tx, request.GetScope(), toolUseEventID)
		if err != nil {
			return err
		}
		scriptCall := tool.ModelRequestID == ""
		if (script.state != nil && (scriptCall || tool.RouteCapability != runtimecontrol.RouteScript)) || (script.data != nil && !scriptCall) ||
			tool.RouteCapability == runtimecontrol.RouteCustomTool {
			return status.Error(codes.FailedPrecondition, "Tool settlement does not fit the call")
		}
		if settlement.OutputJson != nil {
			declare := runtimecontrol.DeclaredToolResult
			if tool.RouteCapability == runtimecontrol.RouteScript {
				declare = runtimecontrol.DeclaredScriptResult
			}
			result, err := declare(settlement.GetOutputJson(), settlement.GetIsError())
			if err != nil {
				evidence.Kind = "schema"
				return err
			}
			if script.cut != nil && !script.cut.Marks(result) {
				evidence.Kind = "schema"
				return status.Error(codes.InvalidArgument, "script result is invalid")
			}
			declared = &result
		}
		if machine, found, err := readRuntimeToolResultTx(ctx, tx, request.GetScope(), toolUseEventID); err != nil {
			return err
		} else if found && machine.ToolKind != runtimeAPIToolKindMCP {
			return status.Error(codes.FailedPrecondition, "a machine call's result is written from its settlement")
		}
		alreadySettled, err := durableToolResultExistsTx(ctx, tx, request.GetScope(), toolUseEventID)
		if err != nil {
			return err
		}
		if alreadySettled {
			outcome = "duplicate"
			stored, err = settledToolResultTx(ctx, tx, request.GetScope(), toolUseEventID)
			return err
		}
		denial, err := lockSettleableToolRouteTx(ctx, tx, request.GetScope(), toolUseEventID)
		if err != nil {
			return err
		}
		write := runtimecontrol.ToolResultWrite{
			Scope: request.GetScope(), Thread: threadScope, ToolUseEventID: toolUseEventID,
			CallStatus: runtimecontrol.ToolCallResolved, Now: now,
		}
		switch {
		case denial != nil:
			if declared != nil || script.data != nil {
				return status.Error(codes.FailedPrecondition, "Tool settlement does not fit the call's decision")
			}
			write.Result = *denial
		case toolEventType == "agent.mcp_tool_use" && tool.RouteCapability == runtimecontrol.RouteMCPExecute:
			staged, found, err := runtimecontrol.SealMCPToolResultTx(ctx, tx, request.GetScope(), toolUseEventID, now)
			if err != nil {
				return err
			}
			switch {
			case found:
				rendered, err := runtimecontrol.RenderMCPResult(staged)
				if err != nil {
					return status.Error(codes.Internal, "stored mcp tool result is invalid")
				}
				write.Result, write.Script = rendered.Result, &rendered.Script
				stagedMCPResult = stagedMCPResultIdentity{ToolUseEventID: toolUseEventID, MCPServerName: tool.MCPServerName, ToolName: tool.ToolName}
			case declared != nil && declared.IsError && script.data == nil:
				write.Result = *declared
			default:
				return status.Error(codes.FailedPrecondition, "mcp tool result is not staged")
			}
		default:
			if declared == nil {
				return status.Error(codes.FailedPrecondition, "Tool settlement does not fit the call's decision")
			}
			if err := runtimecontrol.ResolveResultMediaTx(ctx, tx, request.GetScope(), declared); err != nil {
				return err
			}
			write.Result = *declared
			if script.data != nil {
				write.Script = &runtimecontrol.ScriptCallResult{Data: script.data, IsError: declared.IsError}
			}
		}
		if script.state != nil {
			if err := applyScriptResultStateTx(ctx, tx, request.GetScope(), threadScope, toolUseEventID, script, &write.Result, now); err != nil {
				return err
			}
		}
		runtimecontrol.FitStatedResultText(&write.Result, script.cut)
		written, err := runtimecontrol.WriteToolResultTx(ctx, tx, write)
		if err != nil {
			return err
		}
		stored = settledToolResult{result: written.Result, script: written.Script}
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
	if stagedMCPResult.ToolUseEventID != "" {
		logStagedMCPResultConsumed(s.Logger, request.GetScope(), stagedMCPResult)
	}
	switch outcome {
	case "committed":
		return &agentcontrollerv1.SettleToolResultResponse{Outcome: &agentcontrollerv1.SettleToolResultResponse_Committed{
			Committed: &agentcontrollerv1.ToolResultCommitted{Result: stored.result, ScriptOutcome: stored.outcome()},
		}}, nil
	case "duplicate":
		return &agentcontrollerv1.SettleToolResultResponse{Outcome: &agentcontrollerv1.SettleToolResultResponse_Duplicate{
			Duplicate: &agentcontrollerv1.ToolResultDuplicate{Result: stored.result, ScriptOutcome: stored.outcome()},
		}}, nil
	default:
		return nil, status.Error(codes.FailedPrecondition, "Tool settlement outcome is missing")
	}
}

type settledToolResult struct {
	result *agentcontrollerv1.RuntimeContextToolResult
	script *runtimecontrol.StoredScriptCallResult
}

func (r settledToolResult) outcome() *agentcontrollerv1.ScriptCallOutcome {
	if r.script == nil {
		return nil
	}
	return r.script.Outcome()
}

func settledToolResultTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, toolUseEventID string) (settledToolResult, error) {
	script, found, err := runtimecontrol.StoredScriptCallResultTx(ctx, tx, scope, toolUseEventID)
	if err != nil {
		return settledToolResult{}, err
	}
	if found {
		return settledToolResult{script: &script}, nil
	}
	stored, err := storedToolResultTx(ctx, tx, scope, toolUseEventID)
	return settledToolResult{result: stored}, err
}

type scriptSettlement struct {
	state     *agentcontrollerv1.ScriptResultState
	driveSync *runtimecontrol.ScriptDriveSync
	data      json.RawMessage
	cut       *runtimecontrol.StatedCut
}

func declaredScriptSettlement(request *agentcontrollerv1.SettleToolResultRequest) (scriptSettlement, error) {
	invalid := status.Error(codes.InvalidArgument, "script result is invalid")
	script := scriptSettlement{state: request.GetScriptState(), driveSync: runtimecontrol.ScriptDriveSyncFromWire(request.GetScriptDriveSync())}
	if script.state != nil {
		running := script.state.GetRunning()
		if script.state.GetScriptExecutionId() == "" || (running == nil) == (script.state.GetEnded() == nil) || (running != nil && running.GetCellId() == "") {
			return scriptSettlement{}, invalid
		}
	}
	if (script.driveSync != nil && script.state == nil) || (script.state != nil && request.GetSettlement().OutputJson == nil) {
		return scriptSettlement{}, invalid
	}
	if cut := request.GetScriptOutputCut(); cut != nil {
		stated, fits := statedCutFromWire(cut)
		if script.state == nil || !fits {
			return scriptSettlement{}, invalid
		}
		script.cut = stated
	}
	if request.ScriptDataJson != nil {
		canonical, err := runtimecontrol.CanonicalRunToolJSON(request.GetScriptDataJson())
		var object map[string]json.RawMessage
		if err != nil || json.Unmarshal([]byte(canonical), &object) != nil || object == nil || request.GetSettlement().OutputJson == nil || script.state != nil {
			return scriptSettlement{}, invalid
		}
		script.data = json.RawMessage(canonical)
	}
	return script, nil
}

func statedCutFromWire(cut *agentcontrollerv1.ScriptOutputCut) (*runtimecontrol.StatedCut, bool) {
	if cut.GetItem() > math.MaxInt32 || cut.GetMarkerOffset() > math.MaxInt32 || cut.GetWarningBytes() > math.MaxInt32 ||
		cut.GetRemovedBytes() == 0 || cut.GetRemovedBytes() > math.MaxInt64 {
		return nil, false
	}
	return &runtimecontrol.StatedCut{
		Item: int(cut.GetItem()), MarkerOffset: int(cut.GetMarkerOffset()),
		RemovedBytes: int64(cut.GetRemovedBytes()), WarningBytes: int(cut.GetWarningBytes()),
	}, true
}

func statedCutDigest(cut *runtimecontrol.StatedCut) []int64 {
	return []int64{int64(cut.Item), int64(cut.MarkerOffset), cut.RemovedBytes, int64(cut.WarningBytes)}
}

func (s scriptSettlement) digest() any {
	if s.state == nil && s.data == nil {
		return nil
	}
	digest := map[string]any{"data": s.data, "drive_sync": s.driveSync}
	if s.cut != nil {
		digest["cut"] = statedCutDigest(s.cut)
	}
	if s.state != nil {
		digest["execution_id"] = s.state.GetScriptExecutionId()
		digest["cell_id"] = s.state.GetRunning().GetCellId()
		digest["ended"] = s.state.GetEnded() != nil
	}
	return digest
}

func applyScriptResultStateTx(
	ctx context.Context,
	tx *dbconnect.Tx,
	scope *agentcontrollerv1.RuntimeScope,
	thread runtimecontrol.ThreadMutationScope,
	toolUseEventID string,
	script scriptSettlement,
	result *runtimecontrol.ToolResult,
	now time.Time,
) error {
	executionID := script.state.GetScriptExecutionId()
	if err := appendScriptDriveSync(scope, script.driveSync, result); err != nil {
		return err
	}
	if running := script.state.GetRunning(); running != nil {
		return runtimecontrol.SetScriptCellTx(ctx, tx, scope, executionID, toolUseEventID, running.GetCellId(), now)
	}
	owned, err := runtimecontrol.ScriptOwnsResultTx(ctx, tx, scope, executionID, toolUseEventID)
	if err != nil {
		return err
	}
	if !owned {
		return status.Error(codes.FailedPrecondition, "script result does not fit its script")
	}
	closed, err := runtimecontrol.CloseScriptTx(ctx, tx, scope, thread, executionID, runtimecontrol.ScriptCauseEnded, now)
	if err != nil {
		return err
	}
	if !closed {
		return status.Error(codes.FailedPrecondition, "script result does not fit its script")
	}
	if first := firstText(result); !strings.HasPrefix(first, runtimecontrol.ScriptStatusFailed+"\n") && !strings.HasPrefix(first, runtimecontrol.ScriptStatusTerminated+"\n") {
		return nil
	}
	return appendScriptCallListTx(ctx, tx, scope, executionID, result)
}

func appendScriptDriveSync(scope *agentcontrollerv1.RuntimeScope, driveSync *runtimecontrol.ScriptDriveSync, result *runtimecontrol.ToolResult) error {
	if driveSync == nil {
		return nil
	}
	block, err := runtimecontrol.ScriptDriveSyncBlock(scope.GetSessionId(), driveSync)
	if err != nil {
		return status.Error(codes.InvalidArgument, "script result is invalid")
	}
	result.Items = append(result.Items, runtimecontrol.ResultItem{Text: block})
	return nil
}

func firstText(result *runtimecontrol.ToolResult) string {
	if len(result.Items) == 0 || result.Items[0].Media != nil {
		return ""
	}
	return result.Items[0].Text
}

func appendScriptCallListTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, executionID string, result *runtimecontrol.ToolResult) error {
	callList, err := runtimecontrol.ScriptCallListOfTx(ctx, tx, scope, executionID)
	if err != nil || callList == "" {
		return err
	}
	result.Items = append(result.Items, runtimecontrol.ResultItem{Text: callList})
	return nil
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
	if settled.Script != nil {
		answer.ScriptOutcome = settled.Script.Outcome()
	}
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
	var scriptOutcome *agentcontrollerv1.ScriptCallOutcome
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
		if err != nil || result != nil {
			return err
		}
		script, found, err := runtimecontrol.StoredScriptCallResultTx(ctx, tx, scope, request.GetToolUseEventId())
		if err != nil {
			return err
		}
		if !found {
			return status.Error(codes.FailedPrecondition, "tool call is not a sub-agent call")
		}
		scriptOutcome = script.Outcome()
		return nil
	}); err != nil {
		if runtimecontrol.IsScopeSupersededError(err) {
			return &agentcontrollerv1.SettleSubAgentCallResponse{Outcome: &agentcontrollerv1.SettleSubAgentCallResponse_Stale{Stale: &agentcontrollerv1.ToolCallStale{}}}, nil
		}
		return nil, err
	}
	return &agentcontrollerv1.SettleSubAgentCallResponse{Outcome: &agentcontrollerv1.SettleSubAgentCallResponse_Settled{
		Settled: &agentcontrollerv1.SubAgentCallSettled{Result: result, ScriptOutcome: scriptOutcome}}}, nil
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
