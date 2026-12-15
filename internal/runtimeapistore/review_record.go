package runtimeapistore

import (
	"bytes"
	"context"
	"encoding/json"
	"slices"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

const (
	reviewDecisionEventType = "approval_review.decision"
	reviewFailureEventType  = "approval_review.failure"
	reviewerCommandTool     = "exec_command"
)

var (
	reviewOutcomes           = []string{"allow", "deny"}
	reviewRiskLevels         = []string{"low", "medium", "high", "critical"}
	reviewUserAuthorizations = []string{"unknown", "low", "medium", "high"}
	reviewFailureKinds       = []string{"timeout", "parse_failure", "runtime_failure"}
)

type reviewRecord struct {
	Type                  *string `json:"type"`
	ReviewID              *string `json:"review_id"`
	ParentThreadID        *string `json:"parent_thread_id"`
	TargetModelRequestID  *string `json:"target_model_request_id"`
	TargetModelToolCallID *string `json:"target_model_tool_call_id"`
	TargetToolName        *string `json:"target_tool_name"`
	Outcome               *string `json:"outcome,omitempty"`
	RiskLevel             *string `json:"risk_level,omitempty"`
	UserAuthorization     *string `json:"user_authorization,omitempty"`
	Rationale             *string `json:"rationale,omitempty"`
	FailureKind           *string `json:"failure_kind,omitempty"`
	Message               *string `json:"message,omitempty"`
}

func isReviewRecord(eventType string) bool {
	return eventType == reviewDecisionEventType || eventType == reviewFailureEventType
}

func parseReviewRecord(request *agentcontrollerv1.WriteEventRequest) (*reviewRecord, error) {
	if !isReviewRecord(request.GetEventType()) {
		return nil, nil
	}
	invalid := status.Error(codes.InvalidArgument, "approval review record is invalid")
	decoder := json.NewDecoder(bytes.NewReader([]byte(request.GetPayloadJson())))
	decoder.DisallowUnknownFields()
	var record reviewRecord
	if err := decoder.Decode(&record); err != nil || decoder.More() {
		return nil, invalid
	}
	if record.Type == nil || *record.Type != request.GetEventType() {
		return nil, invalid
	}
	for _, identity := range []*string{record.ReviewID, record.ParentThreadID, record.TargetModelRequestID, record.TargetModelToolCallID, record.TargetToolName} {
		if identity == nil || !validActorIdentity(*identity) {
			return nil, invalid
		}
	}
	decision := []*string{record.Outcome, record.RiskLevel, record.UserAuthorization, record.Rationale}
	failure := []*string{record.FailureKind, record.Message}
	suffix, held, absent := "_decision", decision, failure
	if request.GetEventType() == reviewFailureEventType {
		suffix, held, absent = "_failure", failure, decision
	}
	if slices.ContainsFunc(held, func(field *string) bool { return field == nil || *field == "" }) ||
		slices.ContainsFunc(absent, func(field *string) bool { return field != nil }) {
		return nil, invalid
	}
	if request.GetEventType() == reviewDecisionEventType {
		if !slices.Contains(reviewOutcomes, *record.Outcome) || !slices.Contains(reviewRiskLevels, *record.RiskLevel) ||
			!slices.Contains(reviewUserAuthorizations, *record.UserAuthorization) {
			return nil, invalid
		}
	} else if !slices.Contains(reviewFailureKinds, *record.FailureKind) {
		return nil, invalid
	}
	if request.GetRuntimeWriteId() != "rwrite_"+*record.ReviewID+suffix {
		return nil, status.Error(codes.InvalidArgument, "approval review record is not written under its review")
	}
	if request.GetModelRequestId() != "" || request.GetAssistantContextDelta() != nil || len(request.GetRunInputIds()) != 0 {
		return nil, invalid
	}
	return &record, nil
}

func requireReviewRecordScopeTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, thread runtimecontrol.ThreadMutationScope, record *reviewRecord) error {
	if thread.Role != "approval_reviewer" || thread.Visibility != "internal" {
		return status.Error(codes.FailedPrecondition, "approval review record must be written in an internal reviewer thread")
	}
	var parentThreadID string
	if err := tx.QueryRow(ctx,
		`SELECT COALESCE(parent_thread_id, '') FROM session_threads WHERE workspace_id = $1 AND session_id = $2 AND id = $3`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(),
	).Scan(&parentThreadID); err != nil {
		return err
	}
	if parentThreadID != *record.ParentThreadID {
		return status.Error(codes.FailedPrecondition, "approval review record names another reviewed thread")
	}
	return nil
}

func requireReviewerCommandDeclarationTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, modelRequestID string, projection runtimecontrol.ToolProjection) error {
	if projection.EventType != "agent.tool_use" || projection.ToolName != reviewerCommandTool || projection.RouteCapability != "machine_tool" ||
		string(projection.Evaluation) != `{"type":"always_allow"}` {
		return status.Error(codes.FailedPrecondition, "a reviewer thread declares only its own allowed read-only command")
	}
	request, found, err := runtimecontrol.ReadModelRequestTx(ctx, tx, scope, modelRequestID, false)
	if err != nil {
		return err
	}
	if !found || request.RequestKind != runtimecontrol.RequestKindApprovalReviewer {
		return status.Error(codes.FailedPrecondition, "a reviewer thread declares a call only on its reviewer request")
	}
	return nil
}
