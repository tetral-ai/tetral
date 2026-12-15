package runtimeapistore

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"time"

	"github.com/tetral-ai/tetral/internal/imagestore"
	"github.com/tetral-ai/tetral/internal/internalgrpc"
	"github.com/tetral-ai/tetral/internal/workspace"

	"github.com/tetral-ai/tetral/internal/runtimecontrol"

	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/tetral-ai/tetral/internal/dbconnect"
)

func (s *PostgreSQLStore) ClaimMcpToolResult(ctx context.Context, request *agentcontrollerv1.ClaimMcpToolResultRequest) (*agentcontrollerv1.ClaimMcpToolResultResponse, error) {
	if err := validateMCPClaimTarget(request.GetScope(), request.GetToolUseEventId(), request.GetClaimId()); err != nil {
		return nil, err
	}
	now := s.now()
	var response *agentcontrollerv1.ClaimMcpToolResultResponse
	if err := s.withScopeTx(ctx, request.GetScope(), "runtimeapi.claim_mcp_tool_result", func(tx *dbconnect.Tx) error {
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
		tool, err := runtimecontrol.LoadDurableToolExecutionTx(ctx, tx, request.GetScope(), request.GetToolUseEventId(), "agent.mcp_tool_use", true)
		if err != nil {
			return err
		}
		if tool.MCPServerName == "" {
			return status.Error(codes.FailedPrecondition, "durable tool is not an MCP operation")
		}
		if existing, ok, err := readRuntimeToolResultTx(ctx, tx, request.GetScope(), request.GetToolUseEventId()); err != nil {
			return err
		} else if ok {
			response, err = claimExistingMCPToolResultTx(ctx, tx, proof, request, tool, existing, now)
			return err
		}
		if err := proof.requireCurrent(tx); err != nil {
			return err
		}
		if err := lockExecutableToolRouteTx(ctx, tx, request.GetScope(), request.GetToolUseEventId(), "mcp_execute"); err != nil {
			return err
		}
		response, err = claimMCPToolResultTx(ctx, tx, proof, request, tool, now)
		return err
	}); err != nil {
		if runtimecontrol.IsScopeSupersededError(err) {
			return &agentcontrollerv1.ClaimMcpToolResultResponse{Outcome: &agentcontrollerv1.ClaimMcpToolResultResponse_Stale{Stale: &agentcontrollerv1.McpToolClaimStale{}}}, nil
		}
		return nil, err
	}
	return response, nil
}

func (s *PostgreSQLStore) RelinquishMcpToolResult(ctx context.Context, request *agentcontrollerv1.RelinquishMcpToolResultRequest) (*agentcontrollerv1.RelinquishMcpToolResultResponse, error) {
	if err := validateMCPClaimTarget(request.GetScope(), request.GetToolUseEventId(), request.GetClaimId()); err != nil {
		return nil, err
	}
	declarationDigest, err := mcpToolRelinquishDeclarationDigest(request)
	if err != nil {
		return nil, err
	}
	var response *agentcontrollerv1.RelinquishMcpToolResultResponse
	err = s.withScopeTx(ctx, request.GetScope(), "runtimeapi.relinquish_mcp_tool_result", func(tx *dbconnect.Tx) error {
		if err := runtimecontrol.LockRuntimeMutationSessionTx(ctx, tx, request.GetScope().GetWorkspaceId(), request.GetScope().GetSessionId()); err != nil {
			return err
		}
		if err := verifyRuntimeDeclarationCaller(ctx, request.GetScope()); err != nil {
			return err
		}
		proof, err := lockRuntimeReceiptScopeTx(ctx, tx, request.GetScope())
		if err != nil {
			return err
		}
		existingOperation, ok, err := readRuntimeAPIDeclarationOperationTx(
			ctx,
			tx,
			request.GetScope(),
			runtimeAPIOpRelinquishMcpToolResult,
			"mcp_tool_execution",
			request.GetClaimId(),
		)
		if err != nil {
			return err
		}
		if ok {
			if existingOperation.DeclarationDigest != declarationDigest {
				return status.Error(codes.AlreadyExists, "mcp tool relinquish idempotency conflict")
			}
			response = duplicateMCPRelinquishResponse()
			return nil
		}
		if err := proof.requireCurrent(tx); err != nil {
			return err
		}
		tool, err := runtimecontrol.LoadDurableToolExecutionTx(ctx, tx, request.GetScope(), request.GetToolUseEventId(), "agent.mcp_tool_use", true)
		if err != nil {
			return err
		}
		if tool.MCPServerName == "" {
			return status.Error(codes.FailedPrecondition, "durable tool is not an MCP operation")
		}
		existing, ok, err := readRuntimeToolResultTx(ctx, tx, request.GetScope(), request.GetToolUseEventId())
		if err != nil {
			return err
		}
		if !ok || !sameMCPToolResult(existing, tool) ||
			existing.MCPClaimStatus.String != mcpClaimStatusInFlight ||
			!existing.MCPClaimID.Valid || existing.MCPClaimID.String != request.GetClaimId() {
			response = staleMCPRelinquishResponse()
			return nil
		}
		relinquished, err := runtimecontrol.RelinquishMCPToolResultClaimTx(ctx, tx, request.GetScope(), request.GetToolUseEventId(), request.GetClaimId())
		if err != nil {
			return err
		}
		if !relinquished {
			response = staleMCPRelinquishResponse()
			return nil
		}
		if err := insertRuntimeAPIDeclarationOperationTx(
			ctx,
			tx,
			request.GetScope(),
			runtimeAPIOpRelinquishMcpToolResult,
			"mcp_tool_execution",
			request.GetClaimId(),
			declarationDigest,
			`{}`,
			s.now(),
		); err != nil {
			return err
		}
		response = &agentcontrollerv1.RelinquishMcpToolResultResponse{Outcome: &agentcontrollerv1.RelinquishMcpToolResultResponse_Relinquished{Relinquished: &agentcontrollerv1.McpToolRelinquishRelinquished{}}}
		return nil
	})
	if err != nil {
		if runtimecontrol.IsScopeSupersededError(err) {
			return staleMCPRelinquishResponse(), nil
		}
		return nil, err
	}
	return response, nil
}

func (s *PostgreSQLStore) CommitMcpToolResult(ctx context.Context, request *agentcontrollerv1.CommitMcpToolResultRequest) (*agentcontrollerv1.CommitMcpToolResultResponse, error) {
	if err := validateMCPClaimTarget(request.GetScope(), request.GetToolUseEventId(), request.GetClaimId()); err != nil {
		return nil, err
	}
	pending, err := pendingMCPResultOf(request)
	if err != nil {
		return nil, err
	}
	sourceID := request.GetClaimId()
	declarationDigest, err := mcpToolCommitDeclarationDigest(request)
	if err != nil {
		return nil, err
	}
	var response *agentcontrollerv1.CommitMcpToolResultResponse
	if err := s.withScopeTx(ctx, request.GetScope(), "runtimeapi.commit_mcp_tool_result_preflight", func(tx *dbconnect.Tx) error {
		var err error
		response, err = s.commitMCPToolResultTx(ctx, tx, request, sourceID, declarationDigest, nil)
		return err
	}); err != nil || response != nil {
		if runtimecontrol.IsScopeSupersededError(err) {
			return staleMCPCommitResponse(), nil
		}
		return response, err
	}
	if len(request.GetInlineMedia()) > 0 && (s == nil || s.AttachmentBlobStore == nil) {
		return nil, status.Error(codes.FailedPrecondition, "attachment blob store is unavailable")
	}
	ws := workspace.ID(request.GetScope().GetWorkspaceId())
	uploads := make([]imagestore.Uploaded, 0, len(request.GetInlineMedia()))
	release := func() {
		for _, upload := range uploads {
			_ = imagestore.Release(context.WithoutCancel(ctx), s.Client, s.AttachmentBlobStore, ws, upload)
		}
	}
	for _, media := range request.GetInlineMedia() {
		upload, err := imagestore.Upload(ctx, s.Client, s.AttachmentBlobStore, ws, media.GetMime(), media.GetData(), nil)
		if err != nil {
			release()
			return nil, internalgrpc.StatusWithCause(codes.Unavailable, "mcp image upload failed", err)
		}
		uploads = append(uploads, upload)
	}
	stored := false
	err = s.withScopeTx(ctx, request.GetScope(), "runtimeapi.commit_mcp_tool_result", func(tx *dbconnect.Tx) error {
		stored = false
		var err error
		response, err = s.commitMCPToolResultTx(ctx, tx, request, sourceID, declarationDigest, func() (string, error) {
			references := make([]imagestore.Reference, 0, len(uploads))
			for _, upload := range uploads {
				reference, err := imagestore.Store(ctx, tx, ws, upload, request.GetScope().GetSessionId(), request.GetScope().GetSessionThreadId())
				if err != nil {
					return "", err
				}
				references = append(references, reference)
			}
			stored = true
			return pending.completed(references)
		})
		return err
	})
	if err != nil || !stored {
		release()
	}
	if err != nil {
		if runtimecontrol.IsScopeSupersededError(err) {
			return staleMCPCommitResponse(), nil
		}
		return nil, err
	}
	return response, nil
}

func (s *PostgreSQLStore) commitMCPToolResultTx(
	ctx context.Context,
	tx *dbconnect.Tx,
	request *agentcontrollerv1.CommitMcpToolResultRequest,
	sourceID string,
	declarationDigest string,
	complete func() (string, error),
) (*agentcontrollerv1.CommitMcpToolResultResponse, error) {
	if err := runtimecontrol.LockRuntimeMutationSessionTx(ctx, tx, request.GetScope().GetWorkspaceId(), request.GetScope().GetSessionId()); err != nil {
		return nil, err
	}
	if err := verifyRuntimeDeclarationCaller(ctx, request.GetScope()); err != nil {
		return nil, err
	}
	proof, err := lockRuntimeReceiptScopeTx(ctx, tx, request.GetScope())
	if err != nil {
		return nil, err
	}
	if response, replayed, err := replayMCPCommitTx(ctx, tx, request, sourceID, declarationDigest); err != nil || replayed {
		return response, err
	}
	if err := proof.requireCurrent(tx); err != nil {
		return nil, err
	}
	tool, err := runtimecontrol.LoadDurableToolExecutionTx(ctx, tx, request.GetScope(), request.GetToolUseEventId(), "agent.mcp_tool_use", true)
	if err != nil {
		return nil, err
	}
	existing, ok, err := readRuntimeToolResultTx(ctx, tx, request.GetScope(), request.GetToolUseEventId())
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, status.Error(codes.FailedPrecondition, "mcp tool claim is missing")
	}
	if !sameMCPToolResult(existing, tool) {
		return nil, status.Error(codes.AlreadyExists, "mcp tool use id conflicts with existing result")
	}
	switch existing.MCPClaimStatus.String {
	case mcpClaimStatusStored, mcpClaimStatusConsumed:
		return staleMCPCommitResponse(), nil
	case mcpClaimStatusInFlight:
		if !existing.MCPClaimID.Valid || existing.MCPClaimID.String != request.GetClaimId() {
			return staleMCPCommitResponse(), nil
		}
	default:
		return nil, status.Error(codes.Internal, "invalid mcp claim state")
	}
	if complete == nil {
		return nil, nil
	}
	resultJSON, err := complete()
	if err != nil {
		return nil, err
	}
	now := s.now()
	if err := storeMCPToolResultTx(ctx, tx, request.GetScope(), request.GetToolUseEventId(), request.GetClaimId(), resultJSON, now); err != nil {
		return nil, err
	}
	receiptJSON, err := runtimecontrol.MarshalDataJSON(mcpToolCommitResult{ResultJSON: resultJSON})
	if err != nil {
		return nil, err
	}
	if err := insertRuntimeAPIDeclarationOperationTx(ctx, tx, request.GetScope(), runtimeAPIOpCommitMcpToolResult, "mcp_tool_execution", sourceID, declarationDigest, receiptJSON, now); err != nil {
		return nil, err
	}
	return &agentcontrollerv1.CommitMcpToolResultResponse{Outcome: &agentcontrollerv1.CommitMcpToolResultResponse_Committed{Committed: &agentcontrollerv1.McpToolCommitCommitted{ResultJson: resultJSON}}}, nil
}

type mcpToolCommitResult struct {
	ResultJSON string `json:"result_json"`
}

func replayMCPCommitTx(
	ctx context.Context,
	tx *dbconnect.Tx,
	request *agentcontrollerv1.CommitMcpToolResultRequest,
	sourceID string,
	declarationDigest string,
) (*agentcontrollerv1.CommitMcpToolResultResponse, bool, error) {
	existingOperation, ok, err := readRuntimeAPIDeclarationOperationTx(
		ctx,
		tx,
		request.GetScope(),
		runtimeAPIOpCommitMcpToolResult,
		"mcp_tool_execution",
		sourceID,
	)
	if err != nil || !ok {
		return nil, false, err
	}
	if existingOperation.DeclarationDigest == "" {
		return nil, false, status.Error(codes.FailedPrecondition, "mcp tool commit operation is invalid")
	}
	if existingOperation.DeclarationDigest != declarationDigest {
		return nil, false, status.Error(codes.AlreadyExists, "mcp tool commit idempotency conflict")
	}
	var result mcpToolCommitResult
	if existingOperation.ReceiptJSON == "" || json.Unmarshal([]byte(existingOperation.ReceiptJSON), &result) != nil || !storedMCPResultComplete(result.ResultJSON) {
		return nil, false, status.Error(codes.FailedPrecondition, "mcp tool commit result is invalid")
	}
	return &agentcontrollerv1.CommitMcpToolResultResponse{
		Outcome: &agentcontrollerv1.CommitMcpToolResultResponse_Duplicate{Duplicate: &agentcontrollerv1.McpToolCommitDuplicate{ResultJson: result.ResultJSON}},
	}, true, nil
}

const mcpResultMediaMaxBytes = 10 * 1024 * 1024

var mcpStoredImageTypes = map[string]bool{"image/png": true, "image/jpeg": true, "image/gif": true, "image/webp": true}

type pendingMCPResult struct {
	root     map[string]any
	carriers []map[string]any
}

func decodeMCPResult(resultJSON string) (map[string]any, []any, bool) {
	if !json.Valid([]byte(resultJSON)) {
		return nil, nil, false
	}
	decoder := json.NewDecoder(strings.NewReader(resultJSON))
	decoder.UseNumber()
	var root map[string]any
	if err := decoder.Decode(&root); err != nil || root == nil {
		return nil, nil, false
	}
	content, ok := root["content"].([]any)
	return root, content, ok
}

func mcpImageCarrier(block map[string]any) (map[string]any, bool) {
	switch block["type"] {
	case "image":
		return block, true
	case "resource":
		resource, ok := block["resource"].(map[string]any)
		return resource, ok
	}
	return nil, false
}

func pendingMCPResultOf(request *agentcontrollerv1.CommitMcpToolResultRequest) (pendingMCPResult, error) {
	invalid := func(message string) error { return status.Error(codes.InvalidArgument, message) }
	root, content, ok := decodeMCPResult(request.GetResultJson())
	if !ok {
		return pendingMCPResult{}, invalid("mcp tool result must be a JSON object with content")
	}
	pending := pendingMCPResult{root: root}
	for _, value := range content {
		block, ok := value.(map[string]any)
		if !ok {
			return pendingMCPResult{}, invalid("mcp tool result content block is invalid")
		}
		if _, held := block["data"]; held && (block["type"] == "image" || block["type"] == "audio") {
			return pendingMCPResult{}, invalid("mcp tool result still holds binary content")
		}
		carrier, isCarrier := mcpImageCarrier(block)
		if !isCarrier {
			continue
		}
		if _, held := carrier["blob"]; held {
			return pendingMCPResult{}, invalid("mcp tool result still holds binary content")
		}
		ref, held := carrier["attachment_ref"]
		if !held {
			continue
		}
		if ref != "" {
			return pendingMCPResult{}, invalid("mcp attachment ref must be assigned by the Agent Controller")
		}
		pending.carriers = append(pending.carriers, carrier)
	}
	media := request.GetInlineMedia()
	if len(media) != len(pending.carriers) {
		return pendingMCPResult{}, invalid("mcp inline media do not match the image blocks of the result")
	}
	total := 0
	for index, image := range media {
		if image == nil || len(image.GetData()) == 0 {
			return pendingMCPResult{}, invalid("mcp inline media is empty")
		}
		if !mcpStoredImageTypes[image.GetMime()] || pending.carriers[index]["mimeType"] != image.GetMime() {
			return pendingMCPResult{}, invalid("mcp inline media type is invalid")
		}
		if http.DetectContentType(image.GetData()) != image.GetMime() {
			return pendingMCPResult{}, invalid("mcp inline media bytes are not of their declared type")
		}
		total += len(image.GetData())
	}
	if total > mcpResultMediaMaxBytes {
		return pendingMCPResult{}, invalid("mcp inline media exceed their bound")
	}
	return pending, nil
}

func (p pendingMCPResult) completed(references []imagestore.Reference) (string, error) {
	if len(references) != len(p.carriers) {
		return "", status.Error(codes.Internal, "mcp image references do not match the result")
	}
	for index, carrier := range p.carriers {
		carrier["attachment_ref"] = references[index].AttachmentID
		carrier["size_bytes"] = references[index].SizeBytes
	}
	return runtimecontrol.MarshalDataJSON(p.root)
}

func storedMCPResultComplete(resultJSON string) bool {
	_, content, ok := decodeMCPResult(resultJSON)
	if !ok {
		return false
	}
	for _, value := range content {
		block, ok := value.(map[string]any)
		if !ok {
			return false
		}
		carrier, isCarrier := mcpImageCarrier(block)
		if !isCarrier {
			continue
		}
		if ref, held := carrier["attachment_ref"]; held {
			if text, isString := ref.(string); !isString || text == "" {
				return false
			}
		}
	}
	return true
}

func claimMCPToolResultTx(ctx context.Context, tx *dbconnect.Tx, proof lockedRuntimeScope, request *agentcontrollerv1.ClaimMcpToolResultRequest, tool runtimecontrol.DurableToolExecution, now time.Time) (*agentcontrollerv1.ClaimMcpToolResultResponse, error) {
	existing, ok, err := readRuntimeToolResultTx(ctx, tx, request.GetScope(), request.GetToolUseEventId())
	if err != nil {
		return nil, err
	}
	if ok {
		return claimExistingMCPToolResultTx(ctx, tx, proof, request, tool, existing, now)
	}
	inserted, err := insertMCPToolResultClaimTx(ctx, tx, request, tool, now)
	if err != nil {
		return nil, err
	}
	if inserted {
		return acquiredMCPClaimResponse(tool), nil
	}
	existing, ok, err = readRuntimeToolResultTx(ctx, tx, request.GetScope(), request.GetToolUseEventId())
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, status.Error(codes.Internal, "mcp tool claim race was not stored")
	}
	return claimExistingMCPToolResultTx(ctx, tx, proof, request, tool, existing, now)
}

func claimExistingMCPToolResultTx(ctx context.Context, tx *dbconnect.Tx, proof lockedRuntimeScope, request *agentcontrollerv1.ClaimMcpToolResultRequest, tool runtimecontrol.DurableToolExecution, existing runtimeToolResult, now time.Time) (*agentcontrollerv1.ClaimMcpToolResultResponse, error) {
	if !sameMCPToolResult(existing, tool) {
		return nil, status.Error(codes.AlreadyExists, "mcp tool use id conflicts with existing result")
	}
	switch existing.MCPClaimStatus.String {
	case mcpClaimStatusStored, mcpClaimStatusConsumed:
		if !runtimecontrol.MCPToolResultHeld(existing.MCPClaimStatus.String, existing.ResultJSON) {
			return &agentcontrollerv1.ClaimMcpToolResultResponse{Outcome: &agentcontrollerv1.ClaimMcpToolResultResponse_Stale{Stale: &agentcontrollerv1.McpToolClaimStale{}}}, nil
		}
		if !storedMCPResultComplete(existing.ResultJSON) {
			return nil, status.Error(codes.FailedPrecondition, "stored mcp tool result is invalid")
		}
		return &agentcontrollerv1.ClaimMcpToolResultResponse{Outcome: &agentcontrollerv1.ClaimMcpToolResultResponse_AlreadyCompleted{AlreadyCompleted: &agentcontrollerv1.McpToolAlreadyCompleted{ResultJson: existing.ResultJSON}}}, nil
	case mcpClaimStatusInFlight:
		if err := proof.requireCurrent(tx); err != nil {
			return nil, err
		}
		if existing.MCPClaimID.Valid && existing.MCPClaimID.String == request.GetClaimId() {
			if err := renewMCPToolResultClaimTx(ctx, tx, request.GetScope(), request.GetToolUseEventId(), request.GetClaimId(), now); err != nil {
				return nil, err
			}
			return acquiredMCPClaimResponse(tool), nil
		}
		active, err := mcpClaimLeaseActive(existing, now)
		if err != nil {
			return nil, err
		}
		if active {
			return &agentcontrollerv1.ClaimMcpToolResultResponse{Outcome: &agentcontrollerv1.ClaimMcpToolResultResponse_InFlight{InFlight: &agentcontrollerv1.McpToolClaimInFlight{}}}, nil
		}
		if err := lockExecutableToolRouteTx(ctx, tx, request.GetScope(), request.GetToolUseEventId(), "mcp_execute"); err != nil {
			if status.Code(err) == codes.FailedPrecondition {
				return &agentcontrollerv1.ClaimMcpToolResultResponse{Outcome: &agentcontrollerv1.ClaimMcpToolResultResponse_Stale{Stale: &agentcontrollerv1.McpToolClaimStale{}}}, nil
			}
			return nil, err
		}
		if err := renewMCPToolResultClaimTx(ctx, tx, request.GetScope(), request.GetToolUseEventId(), request.GetClaimId(), now); err != nil {
			return nil, err
		}
		return acquiredMCPClaimResponse(tool), nil
	default:
		return nil, status.Error(codes.Internal, "invalid mcp claim state")
	}
}

func acquiredMCPClaimResponse(tool runtimecontrol.DurableToolExecution) *agentcontrollerv1.ClaimMcpToolResultResponse {
	return &agentcontrollerv1.ClaimMcpToolResultResponse{Outcome: &agentcontrollerv1.ClaimMcpToolResultResponse_Acquired{Acquired: &agentcontrollerv1.McpToolClaimAcquired{
		McpServerName: tool.MCPServerName,
		ToolName:      tool.ToolName,
		InputJson:     tool.InputJSON,
	}}}
}

func insertMCPToolResultClaimTx(ctx context.Context, tx *dbconnect.Tx, request *agentcontrollerv1.ClaimMcpToolResultRequest, tool runtimecontrol.DurableToolExecution, now time.Time) (bool, error) {
	return runtimecontrol.InsertMCPToolResultClaimTx(ctx, tx, request.GetScope(), runtimecontrol.MCPToolResultClaim{
		ToolUseEventID: request.GetToolUseEventId(), ClaimID: request.GetClaimId(),
		NormalizedInputHash: tool.NormalizedInputHash, ToolName: mcpRuntimeToolName(tool.MCPServerName, tool.ToolName), InputJSON: tool.InputJSON,
		LeaseExpiresAt: now.Add(mcpClaimLeaseTTL), Now: now,
	})
}

func renewMCPToolResultClaimTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, toolUseEventID string, claimID string, now time.Time) error {
	renewed, err := runtimecontrol.RenewMCPToolResultClaimTx(ctx, tx, scope, toolUseEventID, claimID, now.Add(mcpClaimLeaseTTL), now)
	if err != nil {
		return err
	}
	if !renewed {
		return status.Error(codes.FailedPrecondition, "mcp tool claim renewal failed")
	}
	return nil
}

func storeMCPToolResultTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, toolUseEventID string, claimID string, resultJSON string, now time.Time) error {
	stored, err := runtimecontrol.StoreMCPToolResultTx(ctx, tx, scope, toolUseEventID, claimID, resultJSON, now)
	if err != nil {
		return err
	}
	if !stored {
		return status.Error(codes.FailedPrecondition, "mcp tool result commit failed")
	}
	return nil
}

func mcpClaimLeaseActive(existing runtimeToolResult, now time.Time) (bool, error) {
	if !existing.MCPClaimLeaseExpiresAt.Valid {
		return false, status.Error(codes.Internal, "mcp claim lease is missing")
	}
	expiresAt, err := time.Parse(time.RFC3339Nano, existing.MCPClaimLeaseExpiresAt.String)
	if err != nil {
		return false, status.Error(codes.Internal, "invalid mcp claim lease")
	}
	return now.Before(expiresAt), nil
}

func validateMCPClaimTarget(scope *agentcontrollerv1.RuntimeScope, toolUseEventID string, claimID string) error {
	if err := validateRuntimeScope(scope); err != nil {
		return err
	}
	if toolUseEventID == "" || claimID == "" {
		return status.Error(codes.InvalidArgument, "invalid mcp tool result request")
	}
	return nil
}

func sameMCPToolResult(existing runtimeToolResult, tool runtimecontrol.DurableToolExecution) bool {
	return existing.ToolKind == runtimeAPIToolKindMCP &&
		existing.NormalizedInputHash == tool.NormalizedInputHash &&
		existing.ToolName == mcpRuntimeToolName(tool.MCPServerName, tool.ToolName) &&
		existing.InputJSON == tool.InputJSON
}

func staleMCPCommitResponse() *agentcontrollerv1.CommitMcpToolResultResponse {
	return &agentcontrollerv1.CommitMcpToolResultResponse{Outcome: &agentcontrollerv1.CommitMcpToolResultResponse_Stale{Stale: &agentcontrollerv1.McpToolCommitStale{}}}
}

func duplicateMCPRelinquishResponse() *agentcontrollerv1.RelinquishMcpToolResultResponse {
	return &agentcontrollerv1.RelinquishMcpToolResultResponse{Outcome: &agentcontrollerv1.RelinquishMcpToolResultResponse_Duplicate{Duplicate: &agentcontrollerv1.McpToolRelinquishDuplicate{}}}
}

func staleMCPRelinquishResponse() *agentcontrollerv1.RelinquishMcpToolResultResponse {
	return &agentcontrollerv1.RelinquishMcpToolResultResponse{Outcome: &agentcontrollerv1.RelinquishMcpToolResultResponse_Stale{Stale: &agentcontrollerv1.McpToolRelinquishStale{}}}
}

func mcpRuntimeToolName(mcpServerName string, toolName string) string {
	return mcpServerName + "/" + toolName
}
