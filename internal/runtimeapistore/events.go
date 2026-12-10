package runtimeapistore

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/tetral-ai/tetral/internal/runtimecontrol"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/eventwire"
	"github.com/tetral-ai/tetral/internal/id"
	"github.com/tetral-ai/tetral/internal/sessioneventwrite"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

func (s *PostgreSQLStore) WriteEvent(ctx context.Context, request *agentcontrollerv1.WriteEventRequest) (response *agentcontrollerv1.WriteEventResponse, resultErr error) {
	evidence := runtimeDeclarationRejectionEvidence{
		Kind:        "identity",
		Operation:   runtimeAPIOpWriteEvent,
		OperationID: request.GetRuntimeWriteId(),
	}
	if request.GetToolDeclaration() != nil {
		evidence.MessageOrPart = "tool_call"
	} else if delta := request.GetAssistantContextDelta(); delta != nil && len(delta.GetParts()) > 0 && delta.GetParts()[0] != nil {
		evidence.MessageOrPart = runtimeContextPartKind(delta.GetParts()[0])
	}
	defer func() { logRuntimeDeclarationRejected(s.Logger, request.GetScope(), evidence, resultErr) }()
	if request.GetRuntimeWriteId() == "" {
		return nil, status.Error(codes.InvalidArgument, "invalid write event request")
	}
	if err := validatePreallocatedEventIdentity(request); err != nil {
		return nil, err
	}
	evidence.Kind = "schema"
	var toolProjection runtimecontrol.ToolProjection
	var preparedTool *preparedRuntimeToolDeclaration
	toolDeclaration := request.GetToolDeclaration()
	scriptCall := declaresScriptCall(toolDeclaration)
	if toolDeclaration != nil {
		if (request.GetModelRequestId() == "") != scriptCall || request.GetEventType() != "" || request.GetPayloadJson() != "" ||
			request.GetAssistantContextDelta() != nil || request.ContextThroughMessageSequence != nil ||
			request.GetRequestKind() != "" || len(request.GetCountedInputIds()) > 0 {
			return nil, status.Error(codes.InvalidArgument, "Tool declaration carries unrelated write event fields")
		}
		var err error
		prepared, prepareErr := normalizeRuntimeToolDeclaration(toolDeclaration)
		err = prepareErr
		toolProjection = prepared.projection
		preparedTool = &prepared
		if err != nil {
			return nil, err
		}
	} else {
		if request.GetEventType() == "" || request.GetPayloadJson() == "" || !writeEventTypeAllowed(request.GetEventType()) {
			return nil, status.Error(codes.InvalidArgument, "event type is not writable through WriteEvent")
		}
	}
	if request.GetEventType() == "span.model_request_start" && request.GetModelRequestId() == "" {
		return nil, status.Error(codes.InvalidArgument, "model request id is required")
	}
	requestStart, err := normalizeRequestStartFact(request)
	if err != nil {
		return nil, err
	}
	if toolDeclaration == nil && !json.Valid([]byte(request.GetPayloadJson())) {
		return nil, status.Error(codes.InvalidArgument, "event payload must be JSON")
	}
	review, err := parseReviewRecord(request)
	if err != nil {
		return nil, err
	}
	if toolDeclaration == nil && slices.Contains(eventwire.PublicEventTypes(), request.GetEventType()) {
		key, err := eventwire.UnservedStoredKey(request.GetEventType(), json.RawMessage(request.GetPayloadJson()))
		if err != nil {
			return nil, status.Error(codes.InvalidArgument, "event payload must be a JSON object")
		}
		if key != "" {
			return nil, status.Errorf(codes.InvalidArgument, "event payload holds %s, which its public event does not serve", key)
		}
	}
	payloadJSON := request.GetPayloadJson()
	assistantContextDelta := request.GetAssistantContextDelta()
	eventType := request.GetEventType()
	if toolDeclaration != nil {
		eventType = toolProjection.EventType
		payloadJSON, err = runtimeToolEventPayloadJSON(toolProjection)
		if err != nil {
			return nil, err
		}
		if !scriptCall {
			assistantContextDelta = runtimeToolContextDelta(toolProjection)
		}
	}
	switch eventType {
	case "agent.message":
		if request.GetAssistantContextDelta() == nil {
			return nil, status.Error(codes.InvalidArgument, "Assistant member event requires one part append")
		}
	case "agent.tool_use", "agent.mcp_tool_use", "agent.custom_tool_use":
		if toolDeclaration == nil {
			return nil, status.Error(codes.InvalidArgument, "Tool Use requires one Tool declaration")
		}
	default:
		if assistantContextDelta != nil {
			return nil, status.Errorf(codes.InvalidArgument, "event type %q does not accept a Runtime declaration", eventType)
		}
	}
	evidence.Kind = "canonicality"
	var declarationDigest string
	if toolDeclaration != nil {
		declarationDigest, err = writeToolDeclarationDigest(request, *preparedTool)
	} else {
		declarationDigest, err = writeEventDeclarationDigest(request, payloadJSON)
	}
	if err != nil {
		return nil, err
	}
	key := request.GetRuntimeWriteId()
	now := s.now()
	var (
		facts        writeEventDurableFacts
		duplicate    bool
		scriptClosed bool
	)
	if err := s.withScopeTx(ctx, request.GetScope(), "runtimeapi.write_event", func(tx *dbconnect.Tx) error {
		if err := runtimecontrol.LockRuntimeMutationSessionTx(
			ctx,
			tx,
			request.GetScope().GetWorkspaceId(),
			request.GetScope().GetSessionId(),
		); err != nil {
			return err
		}
		evidence.Kind = "authorization"
		if err := verifyRuntimeDeclarationCaller(ctx, request.GetScope()); err != nil {
			return err
		}
		proof, err := lockRuntimeReceiptScopeTx(ctx, tx, request.GetScope())
		if err != nil {
			return err
		}
		evidence.Kind = "transaction"
		if existing, ok, err := readRuntimeAPIDeclarationOperationTx(
			ctx,
			tx,
			request.GetScope(),
			runtimeAPIOpWriteEvent,
			runtimeAPIOpWriteEvent,
			key,
		); err != nil {
			return err
		} else if ok {
			if existing.DeclarationDigest == "" || existing.ReceiptJSON == "" {
				return status.Error(codes.FailedPrecondition, "stored write event result is invalid")
			}
			if existing.DeclarationDigest != declarationDigest {
				return status.Error(codes.AlreadyExists, "write event idempotency conflict")
			}
			if err := json.Unmarshal([]byte(existing.ReceiptJSON), &facts); err != nil || !validWriteEventDurableFacts(facts) {
				return status.Error(codes.FailedPrecondition, "stored write event result is invalid")
			}
			if request.PreallocatedEventId != nil && facts.EventID != request.GetPreallocatedEventId() {
				return status.Error(codes.FailedPrecondition, "stored write event identity is invalid")
			}
			duplicate = true
			return nil
		}
		if err := proof.requireCurrent(tx); err != nil {
			return err
		}
		if requestStart != nil {
			if err := runtimecontrol.RequireModelRequestStartAllowedTx(ctx, tx, request.GetScope()); err != nil {
				return err
			}
		}
		threadScope, err := runtimecontrol.LockThreadMutationRowTx(ctx, tx, request.GetScope())
		if err != nil {
			return err
		}
		evidence.ThreadRole = threadScope.Role
		if threadScope.Status == "closed_for_runtime" || threadScope.Status == "failed" || threadScope.Status == "terminated" {
			return status.Error(codes.FailedPrecondition, "thread does not accept new Runtime events")
		}
		if review != nil {
			if err := requireReviewRecordScopeTx(ctx, tx, request.GetScope(), threadScope, review); err != nil {
				evidence.Kind = "lineage"
				return err
			}
		}
		if requestStart != nil && requestStart.RequestKind == runtimecontrol.RequestKindApprovalReviewer && threadScope.Role != "approval_reviewer" {
			evidence.Kind = "lineage"
			return status.Error(codes.FailedPrecondition, "a reviewer request starts only in a reviewer thread")
		}
		if toolDeclaration != nil && threadScope.Role == "approval_reviewer" {
			if toolDeclaration.ScriptExecutionId != nil {
				evidence.Kind = "lineage"
				return status.Error(codes.FailedPrecondition, "a reviewer thread runs no script")
			}
			if err := requireReviewerCommandDeclarationTx(ctx, tx, request.GetScope(), request.GetModelRequestId(), toolProjection); err != nil {
				evidence.Kind = "lineage"
				return err
			}
		}
		if scriptCall {
			running, err := runtimecontrol.ScriptRunningTx(ctx, tx, request.GetScope(), toolDeclaration.GetScriptExecutionId())
			if err != nil {
				return err
			}
			if !running {
				scriptClosed = true
				return nil
			}
		}
		if assistantContextDelta != nil || eventType == "agent.thinking" {
			if err := runtimecontrol.RequireModelRequestOpenTx(ctx, tx, request.GetScope(), request.GetModelRequestId()); err != nil {
				return err
			}
		}
		if requestStart != nil {
			if err := verifyRequestStartMessageBoundaryTx(ctx, tx, request.GetScope(), requestStart.ContextThroughMessageSequence); err != nil {
				return err
			}
		}
		if len(request.GetRunInputIds()) > 0 && request.GetEventType() != "session.status_running" {
			return status.Error(codes.InvalidArgument, "run inputs require a running event")
		}
		durableEventType := eventType
		if toolDeclaration == nil {
			durableEventType = writeEventDurableEventType(request.GetEventType(), threadScope)
		}
		eventID := request.GetPreallocatedEventId()
		if request.PreallocatedEventId == nil {
			eventID = id.New("evt_")
		}
		runOpened := false
		eventPayloadJSON := payloadJSON
		if durableEventType != request.GetEventType() && toolDeclaration == nil {
			eventPayloadJSON, err = runtimecontrol.ThreadStatusPayloadJSON(durableEventType, request.GetScope(), threadScope, "")
			if err != nil {
				return err
			}
			if err := runtimecontrol.OpenThreadRunTx(ctx, tx, request.GetScope(), eventID, request.GetRunInputIds(), now); err != nil {
				return err
			}
			if err := runtimecontrol.RefreshSessionStatusTx(ctx, tx, request.GetScope().GetWorkspaceId(), request.GetScope().GetSessionId(), s.SessionIdleCleanup, now); err != nil {
				return err
			}
			runOpened = true
		}
		visibility, sessionVisible := threadScope.PublicProjection(durableEventType)
		if toolDeclaration != nil {
			visibility, sessionVisible = threadScope.PublicProjectionOfACall(durableEventType, toolProjection.EvaluatedPermission)
		}
		sequence, err := runtimecontrol.NextSessionEventSequenceTx(ctx, tx, request.GetScope())
		if err != nil {
			return err
		}
		modelToolCallID := ""
		if toolDeclaration != nil {
			modelToolCallID = toolProjection.ModelToolCallID
		}
		streamPosition, err := sessioneventwrite.InsertInitialTx(ctx, tx, sessioneventwrite.InitialEvent{
			WorkspaceID: request.GetScope().GetWorkspaceId(), SessionID: request.GetScope().GetSessionId(),
			SessionThreadID: request.GetScope().GetSessionThreadId(), EventID: eventID, Sequence: sequence, Type: durableEventType,
			PayloadJSON: eventPayloadJSON, Visibility: visibility, SessionVisible: sessionVisible,
			RuntimeWriteID: key, ModelRequestID: request.GetModelRequestId(), ModelToolCallID: modelToolCallID,
			CreatedAt: now, ProcessedAt: &now,
		})
		if err != nil {
			var pgError *pgconn.PgError
			if toolDeclaration != nil && errors.As(err, &pgError) && strings.HasPrefix(pgError.Code, "22") {
				return status.Error(codes.InvalidArgument, "Tool declaration is not storable")
			}
			return runtimecontrol.ToolRelationInsertError(err)
		}
		if requestStart != nil {
			if err := runtimecontrol.StartModelRequestTx(ctx, tx, runtimecontrol.ModelRequestStart{
				Scope: request.GetScope(), ModelRequestID: request.GetModelRequestId(), RequestKind: requestStart.RequestKind,
				ContextThroughMessageSequence: requestStart.ContextThroughMessageSequence,
				StartEventID:                  eventID, StartSequence: streamPosition,
				CountedInputIDs: requestStart.CountedInputIDs, Now: now,
			}); err != nil {
				return err
			}
		}
		if request.GetEventType() == "session.status_running" && !runOpened {
			if err := runtimecontrol.OpenThreadRunTx(ctx, tx, request.GetScope(), eventID, request.GetRunInputIds(), now); err != nil {
				return err
			}
		}
		facts, err = commitWriteEventContextTx(
			ctx,
			tx,
			request.GetScope(),
			eventType,
			eventID,
			request.GetModelRequestId(),
			assistantContextDelta,
			preparedTool,
			now,
		)
		if err != nil {
			return err
		}
		if toolDeclaration != nil {
			if err := applyToolUseBookkeepingTx(
				ctx,
				tx,
				request.GetScope(),
				eventID,
				request.GetModelRequestId(),
				toolProjection,
				now,
			); err != nil {
				return err
			}
			if err := applyScriptDeclarationTx(ctx, tx, request.GetScope(), eventID, toolDeclaration, scriptCall, toolProjection, s.SessionIdleCleanup, now); err != nil {
				return err
			}
		}
		if threadScope.Role == "main" && durableEventType == "session.status_running" {
			if err := markPublicSessionRunningTx(ctx, tx, request.GetScope(), s.SessionIdleCleanup, now); err != nil {
				return err
			}
		}
		resultJSON, err := runtimecontrol.MarshalJSON(facts)
		if err != nil {
			return err
		}
		return insertRuntimeAPIDeclarationOperationTx(
			ctx,
			tx,
			request.GetScope(),
			runtimeAPIOpWriteEvent,
			runtimeAPIOpWriteEvent,
			key,
			declarationDigest,
			resultJSON,
			now,
		)
	}); err != nil {
		return nil, err
	}
	if scriptClosed {
		return &agentcontrollerv1.WriteEventResponse{Outcome: &agentcontrollerv1.WriteEventResponse_RefusedByClosedScript{
			RefusedByClosedScript: &agentcontrollerv1.WriteRefusedByClosedScript{},
		}}, nil
	}
	if !validWriteEventDurableFacts(facts) {
		return nil, status.Error(codes.FailedPrecondition, "write event result is invalid")
	}
	logRuntimeDeclaration(
		s.Logger,
		request.GetScope(),
		runtimeAPIOpWriteEvent,
		eventType,
		key,
		declarationDigest,
		duplicate,
		heldBindingObservation(request.GetScope()),
	)
	if duplicate {
		return &agentcontrollerv1.WriteEventResponse{Outcome: &agentcontrollerv1.WriteEventResponse_Duplicate{Duplicate: &agentcontrollerv1.WriteEventDuplicate{
			EventId: facts.EventID, AssignedMessageSequence: facts.MessageSequence,
		}}}, nil
	}
	return &agentcontrollerv1.WriteEventResponse{Outcome: &agentcontrollerv1.WriteEventResponse_Committed{Committed: &agentcontrollerv1.WriteEventCommitted{
		EventId: facts.EventID, AssignedMessageSequence: facts.MessageSequence,
	}}}, nil
}

func validWriteEventDurableFacts(facts writeEventDurableFacts) bool {
	return facts.EventID != ""
}

func validatePreallocatedEventIdentity(request *agentcontrollerv1.WriteEventRequest) error {
	modelContent := request.GetToolDeclaration() == nil && (request.GetEventType() == "agent.message" || request.GetEventType() == "agent.thinking")
	if !modelContent {
		if request.PreallocatedEventId != nil {
			return status.Error(codes.InvalidArgument, "event type does not accept a preallocated identity")
		}
		return nil
	}
	if request.GetModelRequestId() == "" || !validEventIdentity(request.GetPreallocatedEventId()) {
		return status.Error(codes.InvalidArgument, "model content requires a valid preallocated event identity")
	}
	return nil
}

func validEventIdentity(value string) bool {
	if len(value) != 36 || !strings.HasPrefix(value, "evt_") {
		return false
	}
	for _, digit := range value[4:] {
		if (digit < '0' || digit > '9') && (digit < 'a' || digit > 'f') {
			return false
		}
	}
	return true
}

func writeEventDurableEventType(eventType string, threadScope runtimecontrol.ThreadMutationScope) string {
	if eventType == "session.status_running" && threadScope.Role != "main" {
		return "session.thread_status_running"
	}
	return eventType
}

type stagedMCPResultIdentity struct {
	ToolUseEventID string
	MCPServerName  string
	ToolName       string
}

func consumeStagedMCPResultTx(
	ctx context.Context,
	tx *dbconnect.Tx,
	scope *agentcontrollerv1.RuntimeScope,
	eventType string,
	toolUseEventID string,
	now time.Time,
) (stagedMCPResultIdentity, error) {
	if eventType != "agent.mcp_tool_result" {
		return stagedMCPResultIdentity{}, status.Error(codes.InvalidArgument, "stored MCP result requires an mcp tool result")
	}
	if toolUseEventID == "" {
		return stagedMCPResultIdentity{}, status.Error(codes.InvalidArgument, "mcp tool result target is invalid")
	}
	stored, ok, err := readRuntimeToolResultTx(ctx, tx, scope, toolUseEventID)
	if err != nil {
		return stagedMCPResultIdentity{}, err
	}
	if !ok {
		return stagedMCPResultIdentity{}, nil
	}
	if stored.ToolKind != runtimeAPIToolKindMCP || stored.MCPClaimStatus.String != mcpClaimStatusStored {
		return stagedMCPResultIdentity{}, status.Error(codes.FailedPrecondition, "mcp tool result is not staged")
	}
	mcpServerName, toolName, ok := strings.Cut(stored.ToolName, "/")
	if !ok || mcpServerName == "" || toolName == "" {
		return stagedMCPResultIdentity{}, status.Error(codes.Internal, "stored mcp tool identity is invalid")
	}
	attachmentRefs, err := stagedMCPResultAttachmentRefs(stored.ResultJSON)
	if err != nil {
		return stagedMCPResultIdentity{}, err
	}
	for _, attachmentRef := range attachmentRefs {
		update, err := tx.Exec(ctx,
			`UPDATE session_transient_attachments
			    SET status = 'active',
			        updated_at = $6
			  WHERE workspace_id = $1
			    AND session_id = $2
			    AND session_thread_id = $3
			    AND source_tool_use_event_id = $4
			    AND attachment_ref = $5
			    AND status = 'staged'`,
			scope.GetWorkspaceId(),
			scope.GetSessionId(),
			scope.GetSessionThreadId(),
			toolUseEventID,
			attachmentRef,
			now,
		)
		if err != nil {
			return stagedMCPResultIdentity{}, err
		}
		if !runtimecontrol.RowsAffected(update) {
			return stagedMCPResultIdentity{}, status.Error(codes.FailedPrecondition, "mcp result attachment is not staged")
		}
	}
	consumed, err := runtimecontrol.ConsumeStoredMCPToolResultTx(ctx, tx, scope, toolUseEventID, now)
	if err != nil {
		return stagedMCPResultIdentity{}, err
	}
	if !consumed {
		return stagedMCPResultIdentity{}, status.Error(codes.FailedPrecondition, "staged mcp result consume failed")
	}
	return stagedMCPResultIdentity{
		ToolUseEventID: toolUseEventID,
		MCPServerName:  mcpServerName,
		ToolName:       toolName,
	}, nil
}

func stagedMCPResultAttachmentRefs(resultJSON string) ([]string, error) {
	var stored struct {
		Response struct {
			Attachments []struct {
				AttachmentRef string `json:"attachment_ref"`
			} `json:"attachments"`
		} `json:"response"`
	}
	if err := json.Unmarshal([]byte(resultJSON), &stored); err != nil {
		return nil, status.Error(codes.Internal, "stored mcp tool result is invalid")
	}
	refs := make([]string, 0, len(stored.Response.Attachments))
	seen := make(map[string]struct{}, len(stored.Response.Attachments))
	for _, attachment := range stored.Response.Attachments {
		if attachment.AttachmentRef == "" {
			return nil, status.Error(codes.Internal, "stored mcp attachment reference is invalid")
		}
		if _, duplicate := seen[attachment.AttachmentRef]; duplicate {
			return nil, status.Error(codes.Internal, "stored mcp attachment reference is duplicated")
		}
		seen[attachment.AttachmentRef] = struct{}{}
		refs = append(refs, attachment.AttachmentRef)
	}
	return refs, nil
}

func logStagedMCPResultConsumed(
	logger *slog.Logger,
	scope *agentcontrollerv1.RuntimeScope,
	identity stagedMCPResultIdentity,
) {
	if logger == nil || scope == nil {
		return
	}
	defer func() { _ = recover() }()
	logger.Info("runtimeapi.mcp_result_consumed",
		slog.String("operation", "mcp_result_consume"),
		slog.String("event.kind", "mcp_result_consumed"),
		slog.String("component", runtimecontrol.AgentControllerName),
		slog.String("workspace.id", scope.GetWorkspaceId()),
		slog.String("session.id", scope.GetSessionId()),
		slog.String("thread.id", scope.GetSessionThreadId()),
		slog.String("mcp.tool_use_event_id", identity.ToolUseEventID),
		slog.String("mcp.server.name", identity.MCPServerName),
		slog.String("mcp.tool.name", identity.ToolName),
		slog.String("outcome", "committed"),
	)
}

var runtimeWritableEventTypes = []string{
	"agent.message",
	"agent.thinking",
	"approval_review.decision",
	"approval_review.failure",
	"session.status_running",
	"session.error",
	"span.model_request_start",
}

func writeEventTypeAllowed(eventType string) bool {
	return slices.Contains(runtimeWritableEventTypes, eventType)
}

type requestStartFact struct {
	RequestKind                   string
	ContextThroughMessageSequence int64
	CountedInputIDs               []string
}

func normalizeRequestStartFact(request *agentcontrollerv1.WriteEventRequest) (*requestStartFact, error) {
	if request.GetEventType() != "span.model_request_start" {
		if request.ContextThroughMessageSequence != nil || request.GetRequestKind() != "" || len(request.GetCountedInputIds()) > 0 {
			return nil, status.Error(codes.InvalidArgument, "request-start metadata requires a model request start")
		}
		return nil, nil
	}
	if request.ContextThroughMessageSequence == nil || request.GetContextThroughMessageSequence() < 0 || request.GetRequestKind() == "" {
		return nil, status.Error(codes.InvalidArgument, "model request start metadata is required")
	}
	requestKind, err := runtimecontrol.NormalizeRequestKind(request.GetRequestKind())
	if err != nil {
		return nil, err
	}
	if len(request.GetCountedInputIds()) > 0 && requestKind != runtimecontrol.RequestKindCompactionSummary {
		return nil, status.Error(codes.InvalidArgument, "counted inputs belong to the start of a summary request")
	}
	if err := runtimecontrol.ValidateCountedInputIDs(request.GetCountedInputIds()); err != nil {
		return nil, err
	}
	return &requestStartFact{
		RequestKind:                   requestKind,
		ContextThroughMessageSequence: request.GetContextThroughMessageSequence(),
		CountedInputIDs:               request.GetCountedInputIds(),
	}, nil
}

func verifyRequestStartMessageBoundaryTx(
	ctx context.Context,
	tx *dbconnect.Tx,
	scope *agentcontrollerv1.RuntimeScope,
	boundary int64,
) error {
	var current int64
	if err := tx.QueryRow(ctx,
		`SELECT COALESCE(MAX(sequence), 0)
		   FROM session_messages
		  WHERE workspace_id = $1
		    AND session_id = $2
		    AND session_thread_id = $3`,
		scope.GetWorkspaceId(),
		scope.GetSessionId(),
		scope.GetSessionThreadId(),
	).Scan(&current); err != nil {
		return err
	}
	if boundary > current {
		return status.Error(codes.InvalidArgument, "model request start message boundary exceeds durable history")
	}
	return nil
}

func incrementSessionUsageTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, usage runtimecontrol.Usage, now time.Time) error {
	var current string
	if err := tx.QueryRow(ctx,
		`SELECT usage_json
		   FROM sessions
		  WHERE workspace_id = $1
		    AND id = $2
		  FOR UPDATE`,
		scope.GetWorkspaceId(),
		scope.GetSessionId(),
	).Scan(&current); dbconnect.IsNoRows(err) {
		return status.Error(codes.FailedPrecondition, "runtime session is stale")
	} else if err != nil {
		return err
	}
	next, err := incrementSessionUsageJSON(current, usage)
	if err != nil {
		return err
	}
	result, err := tx.Exec(ctx,
		`UPDATE sessions
		    SET usage_json = $3,
		        updated_at = $4
		  WHERE workspace_id = $1
		    AND id = $2`,
		scope.GetWorkspaceId(),
		scope.GetSessionId(),
		next,
		now,
	)
	if err != nil {
		return err
	}
	if !runtimecontrol.RowsAffected(result) {
		return status.Error(codes.FailedPrecondition, "runtime session is stale")
	}
	return nil
}

func markPublicSessionRunningTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, sessionIdle time.Duration, now time.Time) error {
	result, err := tx.Exec(ctx,
		`UPDATE sessions
		    SET status = CASE WHEN status = 'rescheduling' THEN 'running' ELSE status END,
		        updated_at = $3
		  WHERE workspace_id = $1
		    AND id = $2
		    AND status <> 'terminated'`,
		scope.GetWorkspaceId(),
		scope.GetSessionId(),
		now,
	)
	if err != nil {
		return err
	}
	if !runtimecontrol.RowsAffected(result) {
		return status.Error(codes.FailedPrecondition, "runtime session is stale")
	}
	if err := updateRuntimeStatusBindingTx(ctx, tx, scope, now); err != nil {
		return err
	}
	return runtimecontrol.RefreshSessionStatusTx(ctx, tx, scope.GetWorkspaceId(), scope.GetSessionId(), sessionIdle, now)
}

func updateRuntimeStatusBindingTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, now time.Time) error {
	_, err := tx.Exec(ctx,
		`UPDATE session_runtime_status
		    SET binding_id = $3,
		        binding_generation = $4,
		        updated_at = $5
		  WHERE workspace_id = $1
		    AND session_id = $2`,
		scope.GetWorkspaceId(),
		scope.GetSessionId(),
		scope.GetBinding().GetBindingId(),
		scope.GetBinding().GetBindingGeneration(),
		now,
	)
	return err
}

func markPublicSessionReschedulingTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, sessionIdle time.Duration, now time.Time) error {
	result, err := tx.Exec(ctx,
		`UPDATE sessions
		    SET status = 'rescheduling',
		        updated_at = $3
		  WHERE workspace_id = $1
		    AND id = $2`,
		scope.GetWorkspaceId(),
		scope.GetSessionId(),
		now,
	)
	if err != nil {
		return err
	}
	if !runtimecontrol.RowsAffected(result) {
		return status.Error(codes.FailedPrecondition, "runtime session is stale")
	}
	return runtimecontrol.RefreshSessionStatusTx(ctx, tx, scope.GetWorkspaceId(), scope.GetSessionId(), sessionIdle, now)
}

func runtimeToolEventPayloadJSON(projection runtimecontrol.ToolProjection) (string, error) {
	if projection.EventType == "agent.custom_tool_use" {
		return runtimecontrol.MarshalJSON(map[string]any{
			"input": projection.CanonicalExecutionInput,
			"name":  projection.ToolName,
			"type":  projection.EventType,
		})
	}
	payload := map[string]any{
		"evaluated_permission": projection.EvaluatedPermission,
		"input":                projection.CanonicalExecutionInput,
		"name":                 projection.ToolName,
		"type":                 projection.EventType,
	}
	if len(projection.Evaluation) > 0 {
		payload["evaluation"] = projection.Evaluation
	}
	if projection.EventType == "agent.mcp_tool_use" {
		payload["mcp_server_name"] = projection.MCPServerName
	}
	return runtimecontrol.MarshalJSON(payload)
}

type preparedRuntimeToolDeclaration struct {
	projection          runtimecontrol.ToolProjection
	contextParts        []map[string]any
	rawInputsNormalized bool
}

func declaresScriptCall(declaration *agentcontrollerv1.RuntimeToolDeclaration) bool {
	if declaration == nil || declaration.ScriptExecutionId == nil {
		return false
	}
	return declaration.GetRouteCapability() != runtimecontrol.RouteScript || declaration.GetToolName() != runtimecontrol.ToolExecute ||
		declaration.GetEventKind() != agentcontrollerv1.RuntimeToolEventKind_RUNTIME_TOOL_EVENT_KIND_TOOL
}

func normalizeRuntimeToolDeclaration(declaration *agentcontrollerv1.RuntimeToolDeclaration) (preparedRuntimeToolDeclaration, error) {
	scriptCall := declaresScriptCall(declaration)
	if declaration == nil || scriptCall == runtimecontrol.RuntimeAlreadyCanonicalIdentifier(declaration.GetModelToolCallId()) ||
		!runtimecontrol.RuntimeAlreadyCanonicalIdentifier(declaration.GetToolName()) ||
		!runtimecontrol.RuntimeToolRouteCapabilityAllowed(declaration.GetRouteCapability()) ||
		(declaration.ScriptExecutionId != nil && !runtimecontrol.RuntimeAlreadyCanonicalIdentifier(declaration.GetScriptExecutionId())) ||
		(scriptCall && (declaration.GetModelToolCallId() != "" || declaration.DistinctProviderInputJson != nil || len(declaration.GetLeadingReasoning()) > 0 ||
			declaration.GetRouteCapability() == runtimecontrol.RouteScript)) ||
		((declaration.GetRouteCapability() == runtimecontrol.RouteCustomTool) !=
			(declaration.GetEventKind() == agentcontrollerv1.RuntimeToolEventKind_RUNTIME_TOOL_EVENT_KIND_CUSTOM)) ||
		(declaration.GetRouteCapability() == runtimecontrol.RouteCustomTool && !scriptCall) {
		return preparedRuntimeToolDeclaration{}, status.Error(codes.InvalidArgument, "Tool declaration identity is invalid")
	}
	inputJSON, err := runtimecontrol.CanonicalRunToolJSON(declaration.GetPublicExecutionInputJson())
	if err != nil || len(inputJSON) > runtimecontrol.RuntimeToolInputJSONMaxBytes {
		return preparedRuntimeToolDeclaration{}, status.Error(codes.InvalidArgument, "Tool declaration input is invalid")
	}
	var inputObject map[string]json.RawMessage
	if json.Unmarshal([]byte(inputJSON), &inputObject) != nil || inputObject == nil {
		return preparedRuntimeToolDeclaration{}, status.Error(codes.InvalidArgument, "Tool declaration input must be an object")
	}
	providerInputJSON := inputJSON
	if declaration.DistinctProviderInputJson != nil {
		providerInputJSON, err = runtimecontrol.CanonicalRunToolJSON(declaration.GetDistinctProviderInputJson())
		if err != nil || len(providerInputJSON) > runtimecontrol.RuntimeToolInputJSONMaxBytes {
			return preparedRuntimeToolDeclaration{}, status.Error(codes.InvalidArgument, "Tool declaration Provider input is invalid")
		}
	}
	if declaration.GetEvaluatedPermission() != "allow" && declaration.GetEvaluatedPermission() != "ask" && declaration.GetEvaluatedPermission() != "deny" {
		return preparedRuntimeToolDeclaration{}, status.Error(codes.InvalidArgument, "Tool declaration permission is invalid")
	}
	var evaluation json.RawMessage
	denyMessage := ""
	if declaration.GetEventKind() == agentcontrollerv1.RuntimeToolEventKind_RUNTIME_TOOL_EVENT_KIND_CUSTOM {
		if declaration.GetEvaluatedPermission() != "ask" || declaration.EvaluationJson != nil || declaration.DenyMessage != nil {
			return preparedRuntimeToolDeclaration{}, status.Error(codes.InvalidArgument, "Tool declaration decision is invalid")
		}
	} else if evaluation, denyMessage, err = runtimecontrol.DeclaredToolDecision(declaration.GetEvaluatedPermission(), declaration.EvaluationJson, declaration.DenyMessage); err != nil {
		return preparedRuntimeToolDeclaration{}, err
	}
	eventType := "agent.tool_use"
	mcpServerName := ""
	switch declaration.GetEventKind() {
	case agentcontrollerv1.RuntimeToolEventKind_RUNTIME_TOOL_EVENT_KIND_CUSTOM:
		if declaration.McpServerName != nil {
			return preparedRuntimeToolDeclaration{}, status.Error(codes.InvalidArgument, "custom Tool declaration has an MCP server")
		}
		eventType = "agent.custom_tool_use"
	case agentcontrollerv1.RuntimeToolEventKind_RUNTIME_TOOL_EVENT_KIND_TOOL:
		if declaration.McpServerName != nil {
			return preparedRuntimeToolDeclaration{}, status.Error(codes.InvalidArgument, "ordinary Tool declaration has an MCP server")
		}
	case agentcontrollerv1.RuntimeToolEventKind_RUNTIME_TOOL_EVENT_KIND_MCP:
		mcpServerName = declaration.GetMcpServerName()
		if !runtimecontrol.RuntimeAlreadyCanonicalIdentifier(mcpServerName) {
			return preparedRuntimeToolDeclaration{}, status.Error(codes.InvalidArgument, "MCP Tool declaration server is invalid")
		}
		eventType = "agent.mcp_tool_use"
	default:
		return preparedRuntimeToolDeclaration{}, status.Error(codes.InvalidArgument, "Tool declaration kind is invalid")
	}
	projection := runtimecontrol.ToolProjection{
		EventType:               eventType,
		EvaluatedPermission:     declaration.GetEvaluatedPermission(),
		MCPServerName:           mcpServerName,
		ModelToolCallID:         declaration.GetModelToolCallId(),
		ToolName:                declaration.GetToolName(),
		ProviderInput:           json.RawMessage(providerInputJSON),
		RouteCapability:         declaration.GetRouteCapability(),
		CanonicalExecutionInput: json.RawMessage(inputJSON),
		Evaluation:              evaluation,
		DenyMessage:             denyMessage,
		LeadingReasoning:        declaration.GetLeadingReasoning(),
	}
	if scriptCall {
		return preparedRuntimeToolDeclaration{projection: projection, contextParts: []map[string]any{}, rawInputsNormalized: true}, nil
	}
	parts, err := canonicalRuntimeContextParts(runtimeToolContextDelta(projection))
	if err != nil {
		return preparedRuntimeToolDeclaration{}, err
	}
	return preparedRuntimeToolDeclaration{projection: projection, contextParts: parts, rawInputsNormalized: true}, nil
}

func applyScriptDeclarationTx(
	ctx context.Context,
	tx *dbconnect.Tx,
	scope *agentcontrollerv1.RuntimeScope,
	eventID string,
	declaration *agentcontrollerv1.RuntimeToolDeclaration,
	scriptCall bool,
	projection runtimecontrol.ToolProjection,
	sessionIdle time.Duration,
	now time.Time,
) error {
	if declaration.ScriptExecutionId == nil {
		return nil
	}
	if !scriptCall {
		return runtimecontrol.InsertScriptTx(ctx, tx, scope, declaration.GetScriptExecutionId(), eventID, now)
	}
	if err := runtimecontrol.AppendScriptCallTx(ctx, tx, scope, declaration.GetScriptExecutionId(), eventID, now); err != nil {
		return err
	}
	if projection.EvaluatedPermission != "ask" {
		return nil
	}
	return runtimecontrol.AddWaitingCallToIdleTx(ctx, tx, scope, eventID, sessionIdle, now)
}

func runtimeToolContextDelta(projection runtimecontrol.ToolProjection) *agentcontrollerv1.RuntimeContextDelta {
	parts := make([]*agentcontrollerv1.RuntimeContextPart, 0, len(projection.LeadingReasoning)+1)
	for _, reasoning := range projection.LeadingReasoning {
		parts = append(parts, &agentcontrollerv1.RuntimeContextPart{Content: &agentcontrollerv1.RuntimeContextPart_Reasoning{Reasoning: reasoning}})
	}
	parts = append(parts, &agentcontrollerv1.RuntimeContextPart{Content: &agentcontrollerv1.RuntimeContextPart_ToolCall{ToolCall: &agentcontrollerv1.RuntimeContextToolCall{
		ModelToolCallId:   projection.ModelToolCallID,
		ToolName:          projection.ToolName,
		ProviderInputJson: string(projection.ProviderInput),
	}}})
	return &agentcontrollerv1.RuntimeContextDelta{Parts: parts}
}

func applyToolUseBookkeepingTx(
	ctx context.Context,
	tx *dbconnect.Tx,
	scope *agentcontrollerv1.RuntimeScope,
	eventID string,
	modelRequestID string,
	projection runtimecontrol.ToolProjection,
	now time.Time,
) error {
	if (projection.ModelToolCallID == "") != (modelRequestID == "") || projection.ToolName == "" || len(projection.CanonicalExecutionInput) == 0 {
		return status.Error(codes.FailedPrecondition, "tool use declaration is missing its tool part")
	}
	switch projection.EvaluatedPermission {
	case "ask", "allow", "deny":
		return insertToolCallRowTx(ctx, tx, scope, eventID, modelRequestID, projection, now)
	default:
		return status.Error(codes.FailedPrecondition, "tool use permission is invalid")
	}
}

func insertToolCallRowTx(
	ctx context.Context,
	tx *dbconnect.Tx,
	scope *agentcontrollerv1.RuntimeScope,
	eventID string,
	modelRequestID string,
	projection runtimecontrol.ToolProjection,
	now time.Time,
) error {
	return runtimecontrol.InsertToolCallTx(ctx, tx, scope, eventID, modelRequestID, projection, now)
}
