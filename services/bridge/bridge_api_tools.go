package agentruntimebridge

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"io"
	"strconv"
	"time"

	"github.com/tetral-ai/tetral/internal/runtimecontrol"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/id"
	"github.com/tetral-ai/tetral/internal/sessioneventwrite"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
)

// This file owns the Bridge tools protocol-family boundary.

func validateDurableToolTarget(scope *bridgev1.RuntimeScope, toolUseEventID string) error {
	if err := validateRuntimeScope(scope); err != nil {
		return err
	}
	if toolUseEventID == "" {
		return status.Error(codes.InvalidArgument, "tool use event id is required")
	}
	return nil
}

func lockSandboxExecutionThreadTx(ctx context.Context, tx *dbconnect.Tx, scope *bridgev1.RuntimeScope) error {
	var threadID string
	if err := tx.QueryRow(ctx,
		`SELECT id FROM session_threads
		  WHERE workspace_id = $1 AND session_id = $2 AND id = $3
		  FOR UPDATE`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(),
	).Scan(&threadID); dbconnect.IsNoRows(err) {
		return runtimecontrol.CloseoutUnrepairableError(status.Error(codes.FailedPrecondition, "runtime thread is stale"))
	} else if err != nil {
		return err
	}
	return nil
}

// lockExecutableToolRouteTx is the mechanical first-effect gate shared by
// Bridge-owned executors. It locks the exact durable route and its Runtime-
// declared endpoint capability without interpreting Tool identity, arguments,
// or policy.
func lockExecutableToolRouteTx(
	ctx context.Context,
	tx *dbconnect.Tx,
	scope *bridgev1.RuntimeScope,
	toolUseEventID string,
	expectedCapabilities ...string,
) error {
	var statusValue string
	var decision sql.NullString
	var resultEventID sql.NullString
	var routeCapability string
	var terminalResultExists bool
	err := tx.QueryRow(ctx,
		`SELECT route.status, route.decision, route.result_event_id,
		        source.projection_json::jsonb ->> 'route_capability',
		        EXISTS (
		          SELECT 1 FROM session_events result
		           WHERE result.workspace_id=route.workspace_id
		             AND result.session_id=route.session_id
		             AND result.session_thread_id=route.session_thread_id
		             AND result.type IN ('agent.tool_result','agent.mcp_tool_result')
		             AND result.tool_use_event_id = route.tool_use_event_id
		        )
		   FROM session_pending_tool_uses route
		   JOIN session_events source
		     ON source.workspace_id=route.workspace_id AND source.session_id=route.session_id
		    AND source.session_thread_id=route.session_thread_id AND source.event_id=route.tool_use_event_id
		  WHERE route.workspace_id = $1 AND route.session_id = $2 AND route.session_thread_id = $3
		    AND route.tool_use_event_id = $4
		  FOR UPDATE`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), toolUseEventID,
	).Scan(&statusValue, &decision, &resultEventID, &routeCapability, &terminalResultExists)
	if dbconnect.IsNoRows(err) {
		return status.Error(codes.FailedPrecondition, "durable Tool route is missing")
	}
	if err != nil {
		return err
	}
	if statusValue != "resolving" || !decision.Valid || decision.String != "allow" ||
		resultEventID.Valid || terminalResultExists {
		return status.Error(codes.FailedPrecondition, "durable Tool route is not executable")
	}
	if len(expectedCapabilities) > 0 {
		matched := false
		for _, expected := range expectedCapabilities {
			matched = matched || routeCapability == expected
		}
		if !matched {
			return status.Error(codes.FailedPrecondition, "durable Tool route capability does not match the effect endpoint")
		}
	}
	return nil
}

// AuthorizeWebToolExecution is the final durable first-effect gate before
// Runtime dispatches an exact Web Tool identity to Web Connector. Web input
// remains owned and validated by Runtime and Web Connector.
func (s *PostgreSQLBridgeAPIStore) AuthorizeWebToolExecution(ctx context.Context, request *bridgev1.AuthorizeWebToolExecutionRequest) (*bridgev1.AuthorizeWebToolExecutionResponse, error) {
	if err := validateDurableToolTarget(request.GetScope(), request.GetToolUseEventId()); err != nil {
		return nil, err
	}
	var response *bridgev1.AuthorizeWebToolExecutionResponse
	err := s.withScopeTx(ctx, request.GetScope(), "agentruntimebridge.authorize_web_tool_execution", func(tx *dbconnect.Tx) error {
		if err := verifyRuntimeScopeTx(ctx, tx, request.GetScope()); err != nil {
			return err
		}
		if err := lockExecutableToolRouteTx(ctx, tx, request.GetScope(), request.GetToolUseEventId(), "web_execute"); err != nil {
			if status.Code(err) == codes.FailedPrecondition {
				response = &bridgev1.AuthorizeWebToolExecutionResponse{Outcome: &bridgev1.AuthorizeWebToolExecutionResponse_Stale{Stale: &bridgev1.WebToolExecutionStale{}}}
				return nil
			}
			return err
		}
		response = &bridgev1.AuthorizeWebToolExecutionResponse{Outcome: &bridgev1.AuthorizeWebToolExecutionResponse_Authorized{Authorized: &bridgev1.WebToolExecutionAuthorized{}}}
		return nil
	})
	if err != nil {
		if runtimecontrol.IsScopeSupersededError(err) {
			return &bridgev1.AuthorizeWebToolExecutionResponse{Outcome: &bridgev1.AuthorizeWebToolExecutionResponse_Stale{Stale: &bridgev1.WebToolExecutionStale{}}}, nil
		}
		return nil, err
	}
	return response, nil
}

// lockSettleableToolRouteTx separates terminal Result authority from executor
// admission. Both an allowed execution and a policy-owned denial may settle,
// but a pending, cancelled, resolved, missing, or conflicting route may not.
func lockSettleableToolRouteTx(
	ctx context.Context,
	tx *dbconnect.Tx,
	scope *bridgev1.RuntimeScope,
	toolUseEventID string,
) error {
	var statusValue string
	var decision sql.NullString
	var resultEventID sql.NullString
	err := tx.QueryRow(ctx,
		`SELECT status, decision, result_event_id
		   FROM session_pending_tool_uses
		  WHERE workspace_id=$1 AND session_id=$2 AND session_thread_id=$3
		    AND tool_use_event_id=$4
		  FOR UPDATE`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), toolUseEventID,
	).Scan(&statusValue, &decision, &resultEventID)
	if dbconnect.IsNoRows(err) {
		return status.Error(codes.FailedPrecondition, "durable Tool settlement route is missing")
	}
	if err != nil {
		return err
	}
	if statusValue != "resolving" || !decision.Valid ||
		(decision.String != "allow" && decision.String != "deny") || resultEventID.Valid {
		return status.Error(codes.FailedPrecondition, "durable Tool route is not settleable")
	}
	return nil
}

func (s *PostgreSQLBridgeAPIStore) CommitInternalToolRepair(ctx context.Context, request *bridgev1.CommitInternalToolRepairRequest) (*bridgev1.CommitInternalToolRepairResponse, error) {
	if err := validateInternalToolRepairRequest(request); err != nil {
		return nil, err
	}
	repairKey := request.GetRepairKey()
	declarationDigest, err := internalToolRepairDeclarationDigest(request, repairKey)
	if err != nil {
		return nil, err
	}
	now := s.now()
	var (
		facts     internalToolRepairDurableFacts
		duplicate bool
	)
	if err := s.withScopeTx(ctx, request.GetScope(), "agentruntimebridge.commit_internal_tool_repair", func(tx *dbconnect.Tx) error {
		if err := runtimecontrol.LockRuntimeMutationSessionTx(
			ctx,
			tx,
			request.GetScope().GetWorkspaceId(),
			request.GetScope().GetSessionId(),
		); err != nil {
			return err
		}
		if err := verifyRuntimeDeclarationCaller(ctx, request.GetScope()); err != nil {
			return err
		}
		proof, err := lockRuntimeReceiptScopeTx(ctx, tx, request.GetScope())
		if err != nil {
			return err
		}
		if existing, ok, err := readBridgeDeclarationOperationTx(
			ctx,
			tx,
			request.GetScope(),
			bridgeOpCommitInternalToolRepair,
			"internal_tool_repair",
			repairKey,
		); err != nil {
			return err
		} else if ok {
			if existing.DeclarationDigest == "" || existing.ReceiptJSON == "" {
				return status.Error(codes.FailedPrecondition, "stored internal tool repair result is invalid")
			}
			if existing.DeclarationDigest != declarationDigest {
				return status.Error(codes.AlreadyExists, "internal tool repair idempotency conflict")
			}
			if err := json.Unmarshal([]byte(existing.ReceiptJSON), &facts); err != nil || facts.RepairEventID == "" || facts.AssignedMessageSequence <= 0 {
				return status.Error(codes.FailedPrecondition, "stored internal tool repair result is invalid")
			}
			duplicate = true
			return nil
		}
		if err := proof.requireCurrent(tx); err != nil {
			return err
		}
		if _, err := runtimecontrol.LockThreadMutationTx(ctx, tx, request.GetScope()); err != nil {
			return err
		}
		if err := verifyModelRequestAcceptsMembersTx(ctx, tx, request.GetScope(), request.GetModelRequestId()); err != nil {
			return err
		}
		eventID, _, err := insertInternalToolRepairEventTx(ctx, tx, request, repairKey, now)
		if err != nil {
			return err
		}
		facts, err = commitInternalToolRepairContextTx(
			ctx,
			tx,
			request.GetScope(),
			eventID,
			request.GetModelRequestId(),
			request.GetModelToolCallId(),
			request.GetToolName(),
			request.GetCanonicalInputJson(),
			request.GetError(),
			request.GetReasoningPrefixContextDelta(),
			now,
		)
		if err != nil {
			return err
		}
		resultJSON, err := runtimecontrol.MarshalJSON(facts)
		if err != nil {
			return err
		}
		return insertBridgeDeclarationOperationTx(
			ctx,
			tx,
			request.GetScope(),
			bridgeOpCommitInternalToolRepair,
			"internal_tool_repair",
			repairKey,
			declarationDigest,
			resultJSON,
			now,
		)
	}); err != nil {
		if runtimecontrol.IsConversationMutationStaleError(err) {
			return &bridgev1.CommitInternalToolRepairResponse{Outcome: &bridgev1.CommitInternalToolRepairResponse_Stale{Stale: &bridgev1.CommitInternalToolRepairStale{}}}, nil
		}
		return nil, err
	}
	if facts.RepairEventID == "" || facts.AssignedMessageSequence <= 0 {
		return nil, status.Error(codes.FailedPrecondition, "internal tool repair result is invalid")
	}
	observation, err := s.declarationApplicationObservation(ctx, request.GetScope())
	if err != nil {
		return nil, err
	}
	logRuntimeDeclaration(
		s.Logger,
		request.GetScope(),
		bridgeOpCommitInternalToolRepair,
		"internal_tool_repair",
		repairKey,
		declarationDigest,
		duplicate,
		observation,
	)
	if !observation.Current {
		return &bridgev1.CommitInternalToolRepairResponse{Outcome: &bridgev1.CommitInternalToolRepairResponse_Stale{Stale: &bridgev1.CommitInternalToolRepairStale{}}}, nil
	}
	if duplicate {
		return &bridgev1.CommitInternalToolRepairResponse{Outcome: &bridgev1.CommitInternalToolRepairResponse_Duplicate{Duplicate: &bridgev1.CommitInternalToolRepairDuplicate{
			RepairEventId: facts.RepairEventID, AssignedMessageSequence: facts.AssignedMessageSequence,
		}}}, nil
	}
	return &bridgev1.CommitInternalToolRepairResponse{Outcome: &bridgev1.CommitInternalToolRepairResponse_Committed{Committed: &bridgev1.CommitInternalToolRepairCommitted{
		RepairEventId: facts.RepairEventID, AssignedMessageSequence: facts.AssignedMessageSequence,
	}}}, nil
}

func validateInternalToolRepairRequest(request *bridgev1.CommitInternalToolRepairRequest) error {
	if err := validateRuntimeScope(request.GetScope()); err != nil {
		return err
	}
	if request.GetModelRequestId() == "" || request.GetModelToolCallId() == "" || request.GetToolName() == "" || request.GetCanonicalInputJson() == "" || request.GetError() == nil || request.GetRepairKey() == "" {
		return status.Error(codes.InvalidArgument, "invalid internal tool repair request")
	}
	if len([]byte(request.GetModelToolCallId())) > internalToolRepairIDMaxBytes || len([]byte(request.GetToolName())) > internalToolRepairIDMaxBytes {
		return status.Error(codes.InvalidArgument, "internal tool repair identifiers are too large")
	}
	if request.GetRepairKey() != internalToolRepairKey(request.GetModelRequestId(), request.GetModelToolCallId(), request.GetToolName()) {
		return status.Error(codes.InvalidArgument, "internal tool repair key is invalid")
	}
	if _, err := runtimecontrol.CanonicalRunToolJSON(request.GetCanonicalInputJson()); err != nil {
		return status.Error(codes.InvalidArgument, "internal tool repair canonical input is invalid")
	}
	if _, err := canonicalRuntimeToolError(request.GetError()); err != nil {
		return err
	}
	if _, err := canonicalInternalToolRepairPrefix(request.GetReasoningPrefixContextDelta()); err != nil {
		return err
	}
	return nil
}

func insertInternalToolRepairEventTx(
	ctx context.Context,
	tx *dbconnect.Tx,
	request *bridgev1.CommitInternalToolRepairRequest,
	repairKey string,
	now time.Time,
) (string, int64, error) {
	scope := request.GetScope()
	payloadJSON, err := runtimecontrol.MarshalJSON(map[string]any{
		"type":               "agent.tool_result",
		"model_tool_call_id": request.GetModelToolCallId(),
		"tool_name":          request.GetToolName(),
		"repair_kind":        "invalid_tool",
	})
	if err != nil {
		return "", 0, err
	}
	eventID := id.New("evt_")
	sequence, err := runtimecontrol.NextSessionEventSequenceTx(ctx, tx, scope)
	if err != nil {
		return "", 0, err
	}
	errorValue, err := canonicalRuntimeToolError(request.GetError())
	if err != nil {
		return "", 0, err
	}
	projection := runtimecontrol.RuntimeToolProjectionFromDurableTool(runtimecontrol.DurableToolExecution{
		ModelRequestID:    request.GetModelRequestId(),
		ModelToolCallID:   request.GetModelToolCallId(),
		ToolName:          request.GetToolName(),
		ProviderInputJSON: request.GetCanonicalInputJson(),
		InputJSON:         request.GetCanonicalInputJson(),
	}, map[string]any{"type": "error", "error": errorValue})
	projectionJSON, err := runtimecontrol.MarshalJSON(projection)
	if err != nil {
		return "", 0, err
	}
	// The synthetic result owns the call ID and references no Tool Use: the
	// call was never a public Tool Use, so no developer sees its result. The
	// Thread's call-ID index rejects a call ID that any earlier declaration or
	// repair already used.
	if _, err := sessioneventwrite.InsertInitialTx(ctx, tx, sessioneventwrite.InitialEvent{
		WorkspaceID: scope.GetWorkspaceId(), SessionID: scope.GetSessionId(), SessionThreadID: scope.GetSessionThreadId(),
		EventID: eventID, Sequence: sequence, Type: "agent.tool_result",
		PayloadJSON: payloadJSON, ProjectionJSON: projectionJSON, Visibility: "internal", SessionVisible: false,
		RuntimeWriteID: repairKey, ModelRequestID: request.GetModelRequestId(), ModelToolCallID: request.GetModelToolCallId(),
		CreatedAt: now, ProcessedAt: &now,
	}); err != nil {
		return "", 0, runtimecontrol.ToolRelationInsertError(err)
	}
	return eventID, sequence, nil
}

func internalToolRepairKey(modelRequestID string, modelToolCallID string, toolName string) string {
	hash := sha256.New()
	for _, value := range []string{modelRequestID, modelToolCallID, toolName} {
		_, _ = io.WriteString(hash, strconv.Itoa(len([]byte(value))))
		_, _ = io.WriteString(hash, ":")
		_, _ = io.WriteString(hash, value)
	}
	return "internal_invalid_tool_" + hex.EncodeToString(hash.Sum(nil))
}
