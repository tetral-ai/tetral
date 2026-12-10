package runtimeapistore

import (
	"context"
	"database/sql"
	"encoding/json"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/tetral-ai/tetral/internal/runtimecontrol"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/tetral-ai/tetral/internal/childcontrol"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/id"
	"github.com/tetral-ai/tetral/internal/runtimeconfig"
	"github.com/tetral-ai/tetral/internal/sessioneventwrite"
	"github.com/tetral-ai/tetral/internal/threadagent"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

const (
	childCreateSourceSubagent        = "subagent_spawn"
	childCreateSourceReviewerTrunk   = "reviewer_trunk_ensure"
	childCreateSourceReviewerSidecar = "reviewer_sidecar_ensure"
	actorTaskNameMaxCharacters       = 128
	actorParentMessageRefsMax        = 8192
	DefaultMaxOpenSubagents          = 3
)

func (s *PostgreSQLStore) CreateSubagentThread(ctx context.Context, request *agentcontrollerv1.CreateSubagentThreadRequest) (response *agentcontrollerv1.CreateSubagentThreadResponse, resultErr error) {
	phase := "validate"
	defer func() {
		logActorBoundaryRejected(s.Logger, request.GetScope(), "create_subagent_thread", request.GetSourceToolUseEventId(), phase, resultErr)
	}()
	if request.GetScope() == nil || request.GetSourceToolUseEventId() == "" || !validActorTaskName(request.GetTaskName()) ||
		!validRequestedAgent(request) || !validAgentMailText(request.GetInitialPrompt()) {
		return nil, status.Error(codes.InvalidArgument, "sub-agent source Tool, task name, agent, initial prompt, and scope are required")
	}
	if !validParentMessageSequences(request.GetParentMessageSequences()) {
		return nil, status.Error(codes.InvalidArgument, "invalid sub-agent parent Message references")
	}
	parentMessageSequencesJSON, _ := json.Marshal(request.GetParentMessageSequences())
	requestHash := runtimecontrol.RequestHash(runtimeAPIOpCreateChildThread, childCreateSourceSubagent, request.GetSourceToolUseEventId(), request.GetTaskName(), requestedAgentIdentity(request), request.GetInitialPrompt(), string(parentMessageSequencesJSON))
	now := s.now()
	phase = "durable_transaction"
	err := s.withScopeTx(ctx, request.GetScope(), "runtimeapi.create_subagent_thread", func(tx *dbconnect.Tx) error {
		if err := runtimecontrol.LockRuntimeMutationSessionTx(ctx, tx, request.GetScope().GetWorkspaceId(), request.GetScope().GetSessionId()); err != nil {
			return err
		}
		proof, err := lockRuntimeReceiptScopeTx(ctx, tx, request.GetScope())
		if err != nil {
			return err
		}
		if existing, ok, err := readRuntimeAPIOperationBySourceTx(ctx, tx, request.GetScope(), runtimeAPIOpCreateChildThread, childCreateSourceSubagent, request.GetSourceToolUseEventId()); err != nil {
			return err
		} else if ok {
			result, err := replayCreatedChild(existing, requestHash)
			if err != nil {
				return err
			}
			stored, err := storedSubAgentCallResultTx(ctx, tx, request.GetScope(), request.GetSourceToolUseEventId())
			if err != nil {
				return err
			}
			response = &agentcontrollerv1.CreateSubagentThreadResponse{Outcome: &agentcontrollerv1.CreateSubagentThreadResponse_Duplicate{Duplicate: &agentcontrollerv1.CreateSubagentThreadDuplicate{
				ChildThreadId: result.ChildThreadID, Result: stored.result, ScriptOutcome: stored.script}}}
			return nil
		}
		if err := proof.requireCurrent(tx); err != nil {
			return err
		}
		if err := lockExecutableToolRouteTx(ctx, tx, request.GetScope(), request.GetSourceToolUseEventId(), runtimecontrol.RouteChildCreate); err != nil {
			return err
		}
		parentThreadID := request.GetScope().GetSessionThreadId()
		if err := requireOpenChildParentTx(ctx, tx, request.GetScope(), parentThreadID); err != nil {
			return err
		}
		if limit, reached, err := s.openSubagentLimitReachedTx(ctx, tx, request.GetScope()); err != nil {
			return err
		} else if reached {
			response = &agentcontrollerv1.CreateSubagentThreadResponse{Outcome: &agentcontrollerv1.CreateSubagentThreadResponse_LimitReached{LimitReached: limit}}
			return nil
		}
		prefix, err := loadDeclaredSubagentPrefixTx(ctx, tx, request.GetScope(), request.GetSourceToolUseEventId(), request.GetParentMessageSequences())
		if err != nil {
			return err
		}
		childThreadID := id.New("thr_")
		if err := verifyChildTaskNameAvailableTx(ctx, tx, request.GetScope(), parentThreadID, childThreadID, "subagent", request.GetTaskName()); err != nil {
			return err
		}
		agent, err := resolveRequestedAgentTx(ctx, tx, request)
		if err != nil {
			return err
		}
		result, err := insertOwnedChildThreadTx(ctx, tx, request.GetScope(), childThreadID, parentThreadID, "subagent", "public", &agent, request.GetTaskName(), false, request.GetSourceToolUseEventId(), prefix, now)
		if err != nil {
			return err
		}
		envelope, err := appendDeclaredSubagentInitialEnvelopeTx(
			ctx, tx, request.GetScope(), childThreadID, request.GetSourceToolUseEventId(), request.GetTaskName(), request.GetInitialPrompt(), now,
		)
		if err != nil {
			return err
		}
		_, err = appendDeclaredSubagentReceivedEventTx(ctx, tx, runtimecontrol.ScopeForThread(request.GetScope(), childThreadID), envelope, now)
		if err != nil {
			return err
		}
		if err := persistCreatedChildOperationTx(ctx, tx, request.GetScope(), childCreateSourceSubagent, request.GetSourceToolUseEventId(), requestHash, result, now); err != nil {
			return err
		}
		stored, err := writeSubAgentDeliveredResultTx(ctx, tx, request.GetScope(), request.GetSourceToolUseEventId(), request.GetTaskName(), childThreadID, now)
		if err != nil {
			return err
		}
		response = &agentcontrollerv1.CreateSubagentThreadResponse{Outcome: &agentcontrollerv1.CreateSubagentThreadResponse_Committed{Committed: &agentcontrollerv1.CreateSubagentThreadCommitted{
			ChildThreadId: childThreadID, Result: stored.result, ScriptOutcome: stored.script}}}
		return nil
	})
	return response, err
}

func (s *PostgreSQLStore) EnsureApprovalReviewerTrunk(ctx context.Context, request *agentcontrollerv1.EnsureApprovalReviewerTrunkRequest) (response *agentcontrollerv1.EnsureApprovalReviewerTrunkResponse, resultErr error) {
	phase := "validate"
	defer func() {
		logActorBoundaryRejected(s.Logger, request.GetScope(), "ensure_approval_reviewer_trunk", request.GetEnsureOperationId(), phase, resultErr)
	}()
	if request.GetScope() == nil || request.GetEnsureOperationId() == "" {
		return nil, status.Error(codes.InvalidArgument, "reviewer trunk ensure operation is required")
	}
	requestHash := runtimecontrol.RequestHash(runtimeAPIOpCreateChildThread, childCreateSourceReviewerTrunk, request.GetEnsureOperationId())
	now := s.now()
	phase = "durable_transaction"
	err := s.withScopeTx(ctx, request.GetScope(), "runtimeapi.ensure_approval_reviewer_trunk", func(tx *dbconnect.Tx) error {
		if err := runtimecontrol.LockRuntimeMutationSessionTx(ctx, tx, request.GetScope().GetWorkspaceId(), request.GetScope().GetSessionId()); err != nil {
			return err
		}
		proof, err := lockRuntimeReceiptScopeTx(ctx, tx, request.GetScope())
		if err != nil {
			return err
		}
		if existing, ok, err := readRuntimeAPIOperationBySourceTx(ctx, tx, request.GetScope(), runtimeAPIOpCreateChildThread, childCreateSourceReviewerTrunk, request.GetEnsureOperationId()); err != nil {
			return err
		} else if ok {
			result, err := replayCreatedChild(existing, requestHash)
			if err != nil {
				return err
			}
			response = &agentcontrollerv1.EnsureApprovalReviewerTrunkResponse{Outcome: &agentcontrollerv1.EnsureApprovalReviewerTrunkResponse_Duplicate{Duplicate: &agentcontrollerv1.EnsureApprovalReviewerTrunkDuplicate{ReviewerThreadId: result.ChildThreadID}}}
			return nil
		}
		if err := proof.requireCurrent(tx); err != nil {
			return err
		}
		parentThreadID := request.GetScope().GetSessionThreadId()
		if err := verifyChildParentThreadTx(ctx, tx, request.GetScope(), parentThreadID); err != nil {
			return err
		}
		if err := demoteApprovalReviewerTrunkTx(ctx, tx, request.GetScope(), parentThreadID, now); err != nil {
			return err
		}
		childThreadID := id.New("thrd_aprv_")
		result, err := insertOwnedChildThreadTx(ctx, tx, request.GetScope(), childThreadID, parentThreadID, "approval_reviewer", "internal", nil, "", true, "", nil, now)
		if err != nil {
			return err
		}
		if err := persistCreatedChildOperationTx(ctx, tx, request.GetScope(), childCreateSourceReviewerTrunk, request.GetEnsureOperationId(), requestHash, result, now); err != nil {
			return err
		}
		response = &agentcontrollerv1.EnsureApprovalReviewerTrunkResponse{Outcome: &agentcontrollerv1.EnsureApprovalReviewerTrunkResponse_Committed{Committed: &agentcontrollerv1.EnsureApprovalReviewerTrunkCommitted{ReviewerThreadId: childThreadID}}}
		return nil
	})
	return response, err
}

func (s *PostgreSQLStore) EnsureApprovalReviewerSidecar(ctx context.Context, request *agentcontrollerv1.EnsureApprovalReviewerSidecarRequest) (response *agentcontrollerv1.EnsureApprovalReviewerSidecarResponse, resultErr error) {
	phase := "validate"
	defer func() {
		logActorBoundaryRejected(s.Logger, request.GetScope(), "ensure_approval_reviewer_sidecar", request.GetReviewId(), phase, resultErr)
	}()
	if request.GetScope() == nil || request.GetReviewId() == "" {
		return nil, status.Error(codes.InvalidArgument, "reviewer sidecar review id is required")
	}
	requestHash := runtimecontrol.RequestHash(runtimeAPIOpCreateChildThread, childCreateSourceReviewerSidecar, request.GetReviewId())
	now := s.now()
	phase = "durable_transaction"
	err := s.withScopeTx(ctx, request.GetScope(), "runtimeapi.ensure_approval_reviewer_sidecar", func(tx *dbconnect.Tx) error {
		if err := runtimecontrol.LockRuntimeMutationSessionTx(ctx, tx, request.GetScope().GetWorkspaceId(), request.GetScope().GetSessionId()); err != nil {
			return err
		}
		proof, err := lockRuntimeReceiptScopeTx(ctx, tx, request.GetScope())
		if err != nil {
			return err
		}
		if existing, ok, err := readRuntimeAPIOperationBySourceTx(ctx, tx, request.GetScope(), runtimeAPIOpCreateChildThread, childCreateSourceReviewerSidecar, request.GetReviewId()); err != nil {
			return err
		} else if ok {
			result, err := replayCreatedChild(existing, requestHash)
			if err != nil {
				return err
			}
			response = &agentcontrollerv1.EnsureApprovalReviewerSidecarResponse{Outcome: &agentcontrollerv1.EnsureApprovalReviewerSidecarResponse_Duplicate{Duplicate: &agentcontrollerv1.EnsureApprovalReviewerSidecarDuplicate{ReviewerThreadId: result.ChildThreadID}}}
			return nil
		}
		if err := proof.requireCurrent(tx); err != nil {
			return err
		}
		parentThreadID := request.GetScope().GetSessionThreadId()
		if err := verifyChildParentThreadTx(ctx, tx, request.GetScope(), parentThreadID); err != nil {
			return err
		}
		prefix, err := selectReviewerSidecarPrefixTx(ctx, tx, request.GetScope())
		if err != nil {
			return err
		}
		childThreadID := id.New("thrd_aprv_sidecar_")
		result, err := insertOwnedChildThreadTx(ctx, tx, request.GetScope(), childThreadID, parentThreadID, "approval_reviewer", "internal", nil, "", false, "", prefix, now)
		if err != nil {
			return err
		}
		if err := persistCreatedChildOperationTx(ctx, tx, request.GetScope(), childCreateSourceReviewerSidecar, request.GetReviewId(), requestHash, result, now); err != nil {
			return err
		}
		response = &agentcontrollerv1.EnsureApprovalReviewerSidecarResponse{Outcome: &agentcontrollerv1.EnsureApprovalReviewerSidecarResponse_Committed{Committed: &agentcontrollerv1.EnsureApprovalReviewerSidecarCommitted{ReviewerThreadId: childThreadID}}}
		return nil
	})
	return response, err
}

func (s *PostgreSQLStore) AdmitApprovalReviewInput(ctx context.Context, request *agentcontrollerv1.AdmitApprovalReviewInputRequest) (response *agentcontrollerv1.AdmitApprovalReviewInputResponse, resultErr error) {
	phase := "validate"
	defer func() {
		logActorBoundaryRejected(s.Logger, request.GetScope(), "admit_approval_review_input", request.GetReviewId(), phase, resultErr)
	}()
	if request.GetScope() == nil || !validActorIdentity(request.GetReviewerThreadId()) || !validActorIdentity(request.GetReviewId()) {
		return nil, status.Error(codes.InvalidArgument, "approval review admission identities are required")
	}
	runtimeInputID := approvalReviewRuntimeInputID(request.GetScope(), request.GetReviewId())
	committed := false
	now := s.now()
	phase = "durable_transaction"
	if err := s.withScopeTx(ctx, request.GetScope(), "runtimeapi.admit_approval_review_input", func(tx *dbconnect.Tx) error {
		if err := runtimecontrol.LockRuntimeMutationSessionTx(ctx, tx, request.GetScope().GetWorkspaceId(), request.GetScope().GetSessionId()); err != nil {
			return err
		}
		if err := verifyRuntimeDeclarationCaller(ctx, request.GetScope()); err != nil {
			return err
		}
		if err := verifyRuntimeScopeTx(ctx, tx, request.GetScope()); err != nil {
			return err
		}
		var existingSessionID, existingReviewerThreadID, existingInputKind, existingStatus, existingBindingID, existingRuntimeID string
		var existingBindingGeneration int64
		err := tx.QueryRow(ctx, `SELECT session_id,session_thread_id,input_kind,status,binding_id,binding_generation,target_runtime_id
			FROM session_runtime_inbox WHERE workspace_id=$1 AND runtime_input_id=$2 FOR UPDATE`,
			request.GetScope().GetWorkspaceId(), runtimeInputID,
		).Scan(&existingSessionID, &existingReviewerThreadID, &existingInputKind, &existingStatus, &existingBindingID, &existingBindingGeneration, &existingRuntimeID)
		if err == nil {
			if existingSessionID != request.GetScope().GetSessionId() || existingReviewerThreadID != request.GetReviewerThreadId() ||
				existingInputKind != "approval_review" || existingBindingID != request.GetScope().GetBinding().GetBindingId() ||
				existingBindingGeneration != request.GetScope().GetBinding().GetBindingGeneration() || existingRuntimeID != request.GetScope().GetBinding().GetTargetRuntimeId() {
				return status.Error(codes.AlreadyExists, "approval review admission idempotency conflict")
			}
			if _, err := validateApprovalReviewerAdmissionTargetTx(ctx, tx, request, true); err != nil {
				return err
			}
			if existingStatus == "accepted" || existingStatus == "committed" || existingStatus == "cancelled" {
				return nil
			}
		} else if !dbconnect.IsNoRows(err) {
			return err
		}
		isTrunk, err := validateApprovalReviewerAdmissionTargetTx(ctx, tx, request, false)
		if err != nil {
			return err
		}
		if !isTrunk {
			existing, ok, err := readRuntimeAPIOperationBySourceTx(ctx, tx, request.GetScope(), runtimeAPIOpCreateChildThread, childCreateSourceReviewerSidecar, request.GetReviewId())
			if err != nil {
				return err
			}
			if !ok {
				return status.Error(codes.FailedPrecondition, "approval reviewer sidecar admission authority is missing")
			}
			var created createChildThreadResult
			if err := json.Unmarshal([]byte(existing.ResultJSON), &created); err != nil || created.ChildThreadID != request.GetReviewerThreadId() {
				return status.Error(codes.FailedPrecondition, "approval reviewer sidecar admission authority is invalid")
			}
		}
		inserted, err := runtimecontrol.InsertApprovalReviewInputTx(ctx, tx, runtimecontrol.ApprovalReviewInput{
			WorkspaceID: request.GetScope().GetWorkspaceId(), SessionID: request.GetScope().GetSessionId(),
			ReviewerThreadID: request.GetReviewerThreadId(), RuntimeInputID: runtimeInputID,
			BindingID: request.GetScope().GetBinding().GetBindingId(), BindingGeneration: request.GetScope().GetBinding().GetBindingGeneration(),
			TargetRuntimeID: request.GetScope().GetBinding().GetTargetRuntimeId(), Now: now,
		})
		if err != nil {
			return err
		}
		if inserted {
			committed = true
			return nil
		}
		var sessionID, reviewerThreadID, inputKind, inboxStatus, bindingID, runtimeID string
		var bindingGeneration int64
		if err := tx.QueryRow(ctx, `SELECT session_id,session_thread_id,input_kind,status,binding_id,binding_generation,target_runtime_id
			FROM session_runtime_inbox WHERE workspace_id=$1 AND runtime_input_id=$2 FOR UPDATE`,
			request.GetScope().GetWorkspaceId(), runtimeInputID,
		).Scan(&sessionID, &reviewerThreadID, &inputKind, &inboxStatus, &bindingID, &bindingGeneration, &runtimeID); err != nil {
			return err
		}
		if sessionID != request.GetScope().GetSessionId() || reviewerThreadID != request.GetReviewerThreadId() || inputKind != "approval_review" ||
			(inboxStatus != "accepted" && inboxStatus != "committed" && inboxStatus != "cancelled") || bindingID != request.GetScope().GetBinding().GetBindingId() ||
			bindingGeneration != request.GetScope().GetBinding().GetBindingGeneration() || runtimeID != request.GetScope().GetBinding().GetTargetRuntimeId() {
			return status.Error(codes.AlreadyExists, "approval review admission idempotency conflict")
		}
		return nil
	}); err != nil {
		if runtimecontrol.IsScopeSupersededError(err) {
			return &agentcontrollerv1.AdmitApprovalReviewInputResponse{Outcome: &agentcontrollerv1.AdmitApprovalReviewInputResponse_Stale{
				Stale: &agentcontrollerv1.AdmitApprovalReviewInputStale{},
			}}, nil
		}
		return nil, err
	}
	if committed {
		return &agentcontrollerv1.AdmitApprovalReviewInputResponse{Outcome: &agentcontrollerv1.AdmitApprovalReviewInputResponse_Committed{Committed: &agentcontrollerv1.AdmitApprovalReviewInputCommitted{RuntimeInputId: runtimeInputID}}}, nil
	}
	return &agentcontrollerv1.AdmitApprovalReviewInputResponse{Outcome: &agentcontrollerv1.AdmitApprovalReviewInputResponse_Duplicate{Duplicate: &agentcontrollerv1.AdmitApprovalReviewInputDuplicate{RuntimeInputId: runtimeInputID}}}, nil
}

func approvalReviewRuntimeInputID(scope *agentcontrollerv1.RuntimeScope, reviewID string) string {
	return strings.Replace(runtimecontrol.StableRuntimeID("approval_review_input", scope.GetWorkspaceId(), scope.GetSessionId(), reviewID), "stid_", "rin_", 1)
}

func validateApprovalReviewerAdmissionTargetTx(
	ctx context.Context,
	tx *dbconnect.Tx,
	request *agentcontrollerv1.AdmitApprovalReviewInputRequest,
	allowTerminal bool,
) (bool, error) {
	var parentThreadID, role, visibility, statusValue string
	var isTrunk bool
	if err := tx.QueryRow(ctx, `SELECT parent_thread_id,role,visibility,status,is_trunk
		FROM session_threads
		WHERE workspace_id=$1 AND session_id=$2 AND id=$3
		FOR UPDATE`, request.GetScope().GetWorkspaceId(), request.GetScope().GetSessionId(), request.GetReviewerThreadId()).Scan(
		&parentThreadID, &role, &visibility, &statusValue, &isTrunk,
	); dbconnect.IsNoRows(err) {
		return false, status.Error(codes.FailedPrecondition, "approval reviewer admission target is missing")
	} else if err != nil {
		return false, err
	}
	if parentThreadID != request.GetScope().GetSessionThreadId() || role != "approval_reviewer" || visibility != "internal" ||
		(!allowTerminal && (statusValue == "closed_for_runtime" || statusValue == "failed" || statusValue == "terminated")) {
		return false, status.Error(codes.FailedPrecondition, "approval reviewer admission target is invalid")
	}
	return isTrunk, nil
}

func (s *PostgreSQLStore) ResolveChildThread(ctx context.Context, request *agentcontrollerv1.ResolveChildThreadRequest) (response *agentcontrollerv1.ResolveChildThreadResponse, resultErr error) {
	phase := "validate"
	defer func() {
		logActorBoundaryRejected(s.Logger, request.GetScope(), "resolve_child_thread", request.GetChildThreadId(), phase, resultErr)
	}()
	if request.GetChildThreadId() == "" {
		return nil, status.Error(codes.InvalidArgument, "child thread id is required")
	}
	phase = "durable_read"
	child, err := s.readChildThreadFact(ctx, request.GetScope(), request.GetChildThreadId(), runtimeAPIOpResolveChildThread)
	if err != nil {
		return nil, err
	}
	return &agentcontrollerv1.ResolveChildThreadResponse{Outcome: &agentcontrollerv1.ResolveChildThreadResponse_Resolved{Resolved: &agentcontrollerv1.ResolveChildThreadResolved{Child: child}}}, nil
}

func (s *PostgreSQLStore) ListChildThreads(ctx context.Context, request *agentcontrollerv1.ListChildThreadsRequest) (response *agentcontrollerv1.ListChildThreadsResponse, resultErr error) {
	parentThreadID := runtimecontrol.DefaultString(request.GetParentThreadId(), request.GetScope().GetSessionThreadId())
	phase := "validate"
	defer func() {
		logActorBoundaryRejected(s.Logger, request.GetScope(), "list_child_threads", parentThreadID, phase, resultErr)
	}()
	var children []*agentcontrollerv1.ChildThreadFact
	phase = "durable_read"
	if err := s.withScopeTx(ctx, request.GetScope(), "runtimeapi.list_child_threads", func(tx *dbconnect.Tx) error {
		if err := verifyRuntimeScopeTx(ctx, tx, request.GetScope()); err != nil {
			return err
		}
		rows, err := tx.Query(ctx,
			`SELECT id, parent_thread_id, role, visibility, status, agent_json, task_name, `+childOwesATurnSQL+`
			   FROM session_threads
			  WHERE workspace_id = $1
			    AND session_id = $2
			    AND parent_thread_id = $3
			    AND role = 'subagent'
			  ORDER BY created_at ASC, id ASC`,
			request.GetScope().GetWorkspaceId(),
			request.GetScope().GetSessionId(),
			parentThreadID,
		)
		if err != nil {
			return err
		}
		defer func() { _ = rows.Close() }()
		for rows.Next() {
			child, err := scanChildThreadFact(rows)
			if err != nil {
				return err
			}
			children = append(children, child)
		}
		return rows.Err()
	}); err != nil {
		return nil, err
	}
	return &agentcontrollerv1.ListChildThreadsResponse{Outcome: &agentcontrollerv1.ListChildThreadsResponse_Completed{Completed: &agentcontrollerv1.ListChildThreadsCompleted{Children: children}}}, nil
}

func (s *PostgreSQLStore) DeliverInterAgentMail(ctx context.Context, request *agentcontrollerv1.DeliverInterAgentMailRequest) (response *agentcontrollerv1.DeliverInterAgentMailResponse, resultErr error) {
	phase := "validate"
	defer func() {
		logActorBoundaryRejected(s.Logger, request.GetScope(), "deliver_inter_agent_mail", request.GetDeliveryId(), phase, resultErr)
	}()
	if request.GetScope() == nil || request.GetDeliveryId() == "" || request.GetTargetThreadId() == "" || request.GetSourceToolUseEventId() == "" || request.GetContent() == "" {
		return nil, status.Error(codes.InvalidArgument, "agent mail scope, identities, target, and content are required")
	}
	now := s.now()
	requestHash := runtimecontrol.RequestHash(
		runtimeAPIOpDeliverInterAgentMail,
		request.GetDeliveryId(),
		request.GetTargetThreadId(),
		request.GetSourceToolUseEventId(),
		request.GetContent(),
	)
	phase = "durable_transaction"
	if err := s.withScopeTx(ctx, request.GetScope(), "runtimeapi.deliver_inter_agent_mail", func(tx *dbconnect.Tx) error {
		if err := runtimecontrol.LockRuntimeMutationSessionTx(ctx, tx, request.GetScope().GetWorkspaceId(), request.GetScope().GetSessionId()); err != nil {
			return err
		}
		proof, err := lockRuntimeReceiptScopeTx(ctx, tx, request.GetScope())
		if err != nil {
			return err
		}
		if existing, ok, err := readRuntimeAPIOperationTx(ctx, tx, request.GetScope(), runtimeAPIOpDeliverInterAgentMail, request.GetDeliveryId()); err != nil {
			return err
		} else if ok {
			if existing.RequestHash != requestHash {
				return status.Error(codes.AlreadyExists, "agent mail delivery idempotency conflict")
			}
			stored, err := storedSubAgentCallResultTx(ctx, tx, request.GetScope(), request.GetSourceToolUseEventId())
			if err != nil {
				return err
			}
			response = &agentcontrollerv1.DeliverInterAgentMailResponse{Outcome: &agentcontrollerv1.DeliverInterAgentMailResponse_Duplicate{Duplicate: &agentcontrollerv1.DeliverInterAgentMailDuplicate{
				Result: stored.result, ScriptOutcome: stored.script}}}
			return nil
		}
		if err := proof.requireCurrent(tx); err != nil {
			return err
		}
		if err := lockExecutableToolRouteTx(ctx, tx, request.GetScope(), request.GetSourceToolUseEventId(), runtimecontrol.RouteChildMessage); err != nil {
			return err
		}
		target, err := lockOwnedSubagentTx(ctx, tx, request.GetScope(), request.GetTargetThreadId())
		if err != nil {
			return err
		}
		closing, err := childcontrol.ThreadOrAncestorCloseInProgressTx(
			ctx,
			tx,
			request.GetScope().GetWorkspaceId(),
			request.GetScope().GetSessionId(),
			request.GetTargetThreadId(),
		)
		if err != nil {
			return err
		}
		if closing {
			response = &agentcontrollerv1.DeliverInterAgentMailResponse{Outcome: &agentcontrollerv1.DeliverInterAgentMailResponse_Closing{Closing: &agentcontrollerv1.SubAgentClosing{}}}
			return nil
		}
		if !target.open() {
			response = &agentcontrollerv1.DeliverInterAgentMailResponse{Outcome: &agentcontrollerv1.DeliverInterAgentMailResponse_NotReceivable{NotReceivable: &agentcontrollerv1.SubAgentNotReceivable{Status: target.status}}}
			return nil
		}
		envelope, err := appendSubagentMailEnvelopeTx(
			ctx,
			tx,
			request.GetScope(),
			request.GetDeliveryId(),
			request.GetTargetThreadId(),
			request.GetSourceToolUseEventId(),
			request.GetContent(),
			now,
		)
		if err != nil {
			return err
		}
		binding, err := runtimecontrol.ReadRuntimeBindingForDeliveryTx(ctx, tx, request.GetScope().GetWorkspaceId(), request.GetScope().GetSessionId())
		if err != nil {
			return err
		}
		targetScope := runtimecontrol.ScopeForThread(request.GetScope(), envelope.TargetThreadID)
		if _, err := appendDeclaredSubagentReceivedEventTx(ctx, tx, targetScope, envelope, now); err != nil {
			return err
		}
		_, targetInterrupted, err := runtimecontrol.ActiveInterruptBarrierTx(
			ctx, tx, targetScope.GetWorkspaceId(), targetScope.GetSessionId(), targetScope.GetSessionThreadId(),
		)
		if err != nil {
			return err
		}
		if !targetInterrupted {
			if _, err := runtimecontrol.AdmitAgentMailDeliveryTx(ctx, tx, targetScope, envelope, binding, "", now); err != nil {
				return err
			}
		}
		if err := runtimecontrol.InsertOperationTx(ctx, tx, request.GetScope(), runtimecontrol.OperationInsert{
			Operation: runtimeAPIOpDeliverInterAgentMail, IdempotencyKey: request.GetDeliveryId(), RequestHash: requestHash,
			AckStatus: runtimecontrol.AckCommitted, Now: now,
		}); err != nil {
			return err
		}
		stored, err := writeSubAgentDeliveredResultTx(ctx, tx, request.GetScope(), request.GetSourceToolUseEventId(), target.taskName, request.GetTargetThreadId(), now)
		if err != nil {
			return err
		}
		response = &agentcontrollerv1.DeliverInterAgentMailResponse{Outcome: &agentcontrollerv1.DeliverInterAgentMailResponse_Committed{Committed: &agentcontrollerv1.DeliverInterAgentMailCommitted{
			Result: stored.result, ScriptOutcome: stored.script}}}
		return nil
	}); err != nil {
		return nil, err
	}
	return response, nil
}

func (s *PostgreSQLStore) ReadAgentMail(ctx context.Context, request *agentcontrollerv1.ReadAgentMailRequest) (response *agentcontrollerv1.ReadAgentMailResponse, resultErr error) {
	phase := "validate"
	defer func() {
		logActorBoundaryRejected(s.Logger, request.GetScope(), "read_agent_mail", request.GetSourceThreadId(), phase, resultErr)
	}()
	if request.GetScope() == nil || request.GetSourceThreadId() == "" {
		return nil, status.Error(codes.InvalidArgument, "agent mail target scope and source thread are required")
	}
	response = &agentcontrollerv1.ReadAgentMailResponse{}
	phase = "durable_read"
	if err := s.withScopeTx(ctx, request.GetScope(), "runtimeapi.read_agent_mail", func(tx *dbconnect.Tx) error {
		if err := verifyRuntimeScopeTx(ctx, tx, request.GetScope()); err != nil {
			return err
		}
		var deliveryID, contentJSON string
		err := tx.QueryRow(ctx,
			`SELECT inbox.mail_delivery_id, inbox.content_json
			   FROM session_runtime_inbox inbox
			   JOIN session_threads source
			     ON source.workspace_id=inbox.workspace_id
			    AND source.session_id=inbox.session_id
			    AND source.id=$4
			    AND source.role='subagent'
			    AND source.parent_thread_id=$3
			  WHERE inbox.workspace_id=$1
			    AND inbox.session_id=$2
			    AND inbox.session_thread_id=$3
			    AND inbox.input_kind='agent_mail'
			    AND inbox.mail_source_thread_id=$4
			  ORDER BY inbox.accept_order DESC
			  LIMIT 1`,
			request.GetScope().GetWorkspaceId(), request.GetScope().GetSessionId(),
			request.GetScope().GetSessionThreadId(), request.GetSourceThreadId(),
		).Scan(&deliveryID, &contentJSON)
		if dbconnect.IsNoRows(err) {
			response.Outcome = &agentcontrollerv1.ReadAgentMailResponse_Empty{Empty: &agentcontrollerv1.ReadAgentMailEmpty{}}
			return nil
		}
		if err != nil {
			return err
		}
		items, err := runtimecontrol.InputContentItems(contentJSON)
		if err != nil || len(items) != 1 {
			return status.Error(codes.FailedPrecondition, "agent mail envelope is malformed")
		}
		storedMessageJSON := items[0]
		messageJSON, err := runtimecontrol.ValidatedPublicInterAgentMessageJSON(storedMessageJSON)
		if err != nil {
			return err
		}
		content, err := runtimecontrol.AgentMailContentFromPublicMessage(messageJSON)
		if err != nil {
			return err
		}
		response.Outcome = &agentcontrollerv1.ReadAgentMailResponse_Found{Found: &agentcontrollerv1.ReadAgentMailFound{
			DeliveryId: deliveryID, Content: content,
		}}
		return nil
	}); err != nil {
		return nil, err
	}
	return response, nil
}

func (s *PostgreSQLStore) CloseApprovalReviewer(ctx context.Context, request *agentcontrollerv1.CloseApprovalReviewerRequest) (response *agentcontrollerv1.CloseApprovalReviewerResponse, resultErr error) {
	phase := "validate"
	defer func() {
		logActorBoundaryRejected(s.Logger, request.GetScope(), "close_approval_reviewer", request.GetReviewId(), phase, resultErr)
	}()
	if request.GetScope() == nil || !validActorIdentity(request.GetReviewerThreadId()) || !validActorIdentity(request.GetReviewId()) {
		return nil, status.Error(codes.InvalidArgument, "reviewer close identities are required")
	}
	authority, err := parseApprovalReviewerCloseAuthority(request)
	if err != nil {
		return nil, err
	}
	phase = "durable_transaction"
	result, err := s.closeChildLifecycle(ctx, request.GetScope(), request.GetReviewerThreadId(), "approval_review", request.GetReviewId(), runtimeAPIOpCloseApprovalReviewer, &authority)
	if err != nil {
		return nil, err
	}
	if result.stale {
		return &agentcontrollerv1.CloseApprovalReviewerResponse{Outcome: &agentcontrollerv1.CloseApprovalReviewerResponse_Stale{Stale: &agentcontrollerv1.CloseApprovalReviewerStale{}}}, nil
	}
	if result.duplicate {
		return &agentcontrollerv1.CloseApprovalReviewerResponse{Outcome: &agentcontrollerv1.CloseApprovalReviewerResponse_Duplicate{Duplicate: &agentcontrollerv1.CloseApprovalReviewerDuplicate{}}}, nil
	}
	return &agentcontrollerv1.CloseApprovalReviewerResponse{Outcome: &agentcontrollerv1.CloseApprovalReviewerResponse_Committed{Committed: &agentcontrollerv1.CloseApprovalReviewerCommitted{}}}, nil
}

type closeChildLifecycleResult struct {
	children  []*agentcontrollerv1.ChildLifecycleResult
	duplicate bool
	stale     bool
}

func (s *PostgreSQLStore) closeChildLifecycle(
	ctx context.Context,
	scope *agentcontrollerv1.RuntimeScope,
	childThreadID string,
	sourceKind string,
	sourceCommandID string,
	operationKind string,
	reviewerCloseAuthority *approvalReviewerCloseAuthority,
) (*closeChildLifecycleResult, error) {
	now := s.now()
	command, err := parseChildLifecycleCommand(
		scope,
		childThreadID,
		now,
		sourceKind,
		sourceCommandID,
		operationKind,
		"close",
		reviewerCloseAuthority,
	)
	if err != nil {
		return nil, err
	}
	var (
		duplicate          bool
		children           []*agentcontrollerv1.ChildLifecycleResult
		custodyTransitions childCloseCustodyTransitions
	)
	if err := s.withScopeTx(ctx, scope, "runtimeapi."+operationKind, func(tx *dbconnect.Tx) error {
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
		if err := validateChildLifecycleSourceTx(ctx, tx, scope, childThreadID, command); err != nil {
			return err
		}
		if existingChildren, ok, err := readChildLifecycleOperationResultSetTx(
			ctx,
			tx,
			scope,
			command,
			operationKind,
		); err != nil {
			return err
		} else if ok {
			children = existingChildren
			duplicate = true
			return nil
		}
		targetIDs, err := childLifecycleSubtreeIDsTx(ctx, tx, scope, childThreadID)
		if err != nil {
			return err
		}
		if err := runtimecontrol.LockActiveInputsTx(ctx, tx, scope.GetWorkspaceId(), scope.GetSessionId(), targetIDs); err != nil {
			return err
		}
		if err := proof.requireCurrent(tx); err != nil {
			return err
		}
		lockedThreads := make(map[string]runtimecontrol.ThreadMutationScope, len(targetIDs))
		for _, targetID := range targetIDs {
			mutation, err := runtimecontrol.LockThreadMutationRowTx(ctx, tx, runtimecontrol.ScopeForThread(scope, targetID))
			if err != nil {
				return err
			}
			if mutation.Role == "main" {
				return status.Error(codes.FailedPrecondition, "main thread cannot be marked as child")
			}
			lockedThreads[targetID] = mutation
		}
		if err := runtimecontrol.MoveDriveSyncToMainThreadTx(ctx, tx, scope.GetWorkspaceId(), scope.GetSessionId(), targetIDs, now); err != nil {
			return err
		}
		custodyTransitions, err = settleChildCloseRuntimeInputsTx(ctx, tx, scope, targetIDs, now)
		if err != nil {
			return err
		}
		for _, threadID := range targetIDs {
			childScope := runtimecontrol.ScopeForThread(scope, threadID)
			threadScope := lockedThreads[threadID]
			disposition := agentcontrollerv1.ChildLifecycleDisposition_CHILD_LIFECYCLE_DISPOSITION_ALREADY_CLOSED
			switch threadScope.Status {
			case "closed_for_runtime":
			case "failed":
				disposition = agentcontrollerv1.ChildLifecycleDisposition_CHILD_LIFECYCLE_DISPOSITION_PRESERVED_FAILED
			case "terminated":
				disposition = agentcontrollerv1.ChildLifecycleDisposition_CHILD_LIFECYCLE_DISPOSITION_PRESERVED_TERMINATED
			default:
				if err := runtimecontrol.CloseChildThreadTx(ctx, tx, scope.GetWorkspaceId(), scope.GetSessionId(), threadID, command.requestedTime, now); err != nil {
					return err
				}
				runtimeWriteID := runtimecontrol.StableRuntimeID("child_close_status", command.operationID, threadID)
				if err := insertChildThreadIdleStatusEventTx(ctx, tx, childScope, threadScope, runtimeWriteID, `{"type":"closed_for_runtime"}`, now); err != nil {
					return err
				}
				if err := runtimecontrol.RefreshSessionStatusTx(ctx, tx, scope.GetWorkspaceId(), scope.GetSessionId(), s.SessionIdleCleanup, now); err != nil {
					return err
				}
				disposition = agentcontrollerv1.ChildLifecycleDisposition_CHILD_LIFECYCLE_DISPOSITION_CLOSED
			}
			child := &agentcontrollerv1.ChildLifecycleResult{ChildThreadId: threadID, Disposition: disposition}
			resultJSON, err := runtimecontrol.MarshalJSON(childLifecycleStoredResult{ChildThreadID: threadID, Disposition: disposition.String()})
			if err != nil {
				return err
			}
			if err := insertRuntimeAPIDeclarationOperationTx(
				ctx,
				tx,
				childScope,
				operationKind,
				command.operationSourceKind,
				command.operationID,
				command.declarationDigest,
				resultJSON,
				now,
			); err != nil {
				return err
			}
			children = append(children, child)
		}
		return nil
	}); err != nil {
		if runtimecontrol.IsScopeSupersededError(err) {
			return &closeChildLifecycleResult{stale: true}, nil
		}
		return nil, err
	}
	runtimecontrol.LogRuntimeInputCustodyTransition(s.Logger, runtimecontrol.AgentControllerName, scope, "accepted_to_parked", custodyTransitions.parked)
	runtimecontrol.LogRuntimeInputCustodyTransition(s.Logger, runtimecontrol.AgentControllerName, scope, "accepted_to_cancelled", custodyTransitions.cancelled)
	return &closeChildLifecycleResult{
		children:  children,
		duplicate: duplicate,
	}, nil
}

type childCloseCustodyTransitions struct {
	parked    int
	cancelled int
}

func settleChildCloseRuntimeInputsTx(
	ctx context.Context,
	tx *dbconnect.Tx,
	scope *agentcontrollerv1.RuntimeScope,
	targetIDs []string,
	now time.Time,
) (childCloseCustodyTransitions, error) {
	var transitions childCloseCustodyTransitions
	for _, targetID := range targetIDs {
		rows, err := tx.Query(ctx, `SELECT runtime_input_id,input_kind,status
			FROM session_runtime_inbox
			WHERE workspace_id=$1 AND session_id=$2 AND session_thread_id=$3
			 AND status IN ('queued','delivering','accepted')
			 AND input_kind <> 'approval_review'
			ORDER BY accept_order FOR UPDATE`,
			scope.GetWorkspaceId(), scope.GetSessionId(), targetID)
		if err != nil {
			return childCloseCustodyTransitions{}, err
		}
		type closeInput struct{ runtimeInputID, inputKind, status string }
		var inputs []closeInput
		for rows.Next() {
			var input closeInput
			if err := rows.Scan(&input.runtimeInputID, &input.inputKind, &input.status); err != nil {
				_ = rows.Close()
				return childCloseCustodyTransitions{}, err
			}
			inputs = append(inputs, input)
		}
		if err := rows.Close(); err != nil {
			return childCloseCustodyTransitions{}, err
		}
		binding := runtimecontrol.Binding{
			BindingID: scope.GetBinding().GetBindingId(), BindingGeneration: scope.GetBinding().GetBindingGeneration(),
			RuntimeID: scope.GetBinding().GetTargetRuntimeId(),
		}
		for _, input := range inputs {
			if input.inputKind == "task_notification" {
				parked, err := runtimecontrol.ParkTaskNotificationInboxTx(
					ctx, tx, scope.GetWorkspaceId(), scope.GetSessionId(), targetID, input.runtimeInputID, binding, now,
				)
				if err != nil {
					return childCloseCustodyTransitions{}, err
				}
				if !parked {
					return childCloseCustodyTransitions{}, status.Error(codes.Aborted, "task notification Inbox authority changed during child close")
				}
				transitions.parked++
				continue
			}
			cancelled, err := runtimecontrol.CancelClosedChildInputTx(ctx, tx, scope.GetWorkspaceId(), scope.GetSessionId(), input.runtimeInputID, now)
			if err != nil {
				return childCloseCustodyTransitions{}, err
			}
			if !cancelled {
				return childCloseCustodyTransitions{}, status.Error(codes.Aborted, "runtime Inbox authority changed during child close")
			}
			transitions.cancelled++
		}
	}
	return transitions, nil
}

func (s *PostgreSQLStore) MarkChildThreadActive(ctx context.Context, request *agentcontrollerv1.MarkChildThreadActiveRequest) (response *agentcontrollerv1.MarkChildThreadActiveResponse, resultErr error) {
	phase := "validate"
	defer func() {
		logActorBoundaryRejected(s.Logger, request.GetScope(), "mark_child_thread_active", request.GetSourceToolUseEventId(), phase, resultErr)
	}()
	scope := request.GetScope()
	if scope == nil || request.GetSourceToolUseEventId() == "" || !validActorIdentity(request.GetTargetChildThreadId()) {
		return nil, status.Error(codes.InvalidArgument, "child resume scope, source Tool identity, and target are required")
	}
	now := s.now()
	childThreadID := request.GetTargetChildThreadId()
	phase = "durable_transaction"
	err := s.withScopeTx(ctx, scope, "runtimeapi."+runtimeAPIOpMarkChildThreadActive, func(tx *dbconnect.Tx) error {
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
		child, err := lockOwnedSubagentTx(ctx, tx, scope, childThreadID)
		if err != nil {
			return err
		}
		if stored, found, err := runtimecontrol.ResumeCommandOfCallTx(ctx, tx, scope.GetWorkspaceId(), scope.GetSessionId(), request.GetSourceToolUseEventId()); err != nil {
			return err
		} else if found {
			disposition := childResumeDisposition(stored.Disposition)
			if stored.ChildThreadID != childThreadID || disposition == agentcontrollerv1.ChildLifecycleDisposition_CHILD_LIFECYCLE_DISPOSITION_UNSPECIFIED {
				return status.Error(codes.AlreadyExists, "child resume idempotency conflict")
			}
			response = &agentcontrollerv1.MarkChildThreadActiveResponse{Outcome: &agentcontrollerv1.MarkChildThreadActiveResponse_Duplicate{Duplicate: &agentcontrollerv1.MarkChildThreadActiveDuplicate{Disposition: disposition}}}
			return nil
		}
		if err := proof.requireCurrent(tx); err != nil {
			return err
		}
		if err := lockExecutableToolRouteTx(ctx, tx, scope, request.GetSourceToolUseEventId(), runtimecontrol.RouteChildResume); err != nil {
			return err
		}
		if closing, err := childcontrol.ThreadOrAncestorCloseInProgressTx(ctx, tx, scope.GetWorkspaceId(), scope.GetSessionId(), childThreadID); err != nil {
			return err
		} else if closing {
			response = &agentcontrollerv1.MarkChildThreadActiveResponse{Outcome: &agentcontrollerv1.MarkChildThreadActiveResponse_Closing{Closing: &agentcontrollerv1.SubAgentClosing{}}}
			return nil
		}
		disposition := runtimecontrol.ResumeAlreadyActive
		switch child.status {
		case "failed":
			disposition = runtimecontrol.ResumePreservedFailed
		case "terminated":
			disposition = runtimecontrol.ResumePreservedTerminated
		case "closed_for_runtime":
			if limit, reached, err := s.openSubagentLimitReachedTx(ctx, tx, scope); err != nil {
				return err
			} else if reached {
				response = &agentcontrollerv1.MarkChildThreadActiveResponse{Outcome: &agentcontrollerv1.MarkChildThreadActiveResponse_LimitReached{LimitReached: limit}}
				return nil
			}
			reopened, err := runtimecontrol.ReopenClosedChildThreadTx(ctx, tx, scope.GetWorkspaceId(), scope.GetSessionId(), childThreadID, now, now)
			if err != nil {
				return err
			}
			if !reopened {
				return status.Error(codes.FailedPrecondition, "child resume status update failed")
			}
			if err := resumeTaskNotificationsTx(ctx, tx, runtimecontrol.ScopeForThread(scope, childThreadID), now); err != nil {
				return err
			}
			disposition = runtimecontrol.ResumeResumed
		}
		if err := runtimecontrol.InsertResumeCommandTx(ctx, tx, runtimecontrol.ResumeCommand{
			WorkspaceID: scope.GetWorkspaceId(), SessionID: scope.GetSessionId(), ChildThreadID: childThreadID,
			SourceToolUseEventID: request.GetSourceToolUseEventId(), Disposition: disposition, Now: now,
		}); err != nil {
			return err
		}
		response = &agentcontrollerv1.MarkChildThreadActiveResponse{Outcome: &agentcontrollerv1.MarkChildThreadActiveResponse_Committed{Committed: &agentcontrollerv1.MarkChildThreadActiveCommitted{Disposition: childResumeDisposition(disposition)}}}
		return nil
	})
	if err != nil {
		if runtimecontrol.IsScopeSupersededError(err) {
			return &agentcontrollerv1.MarkChildThreadActiveResponse{Outcome: &agentcontrollerv1.MarkChildThreadActiveResponse_Stale{Stale: &agentcontrollerv1.MarkChildThreadActiveStale{}}}, nil
		}
		return nil, err
	}
	return response, nil
}

func childResumeDisposition(stored string) agentcontrollerv1.ChildLifecycleDisposition {
	switch stored {
	case runtimecontrol.ResumeResumed:
		return agentcontrollerv1.ChildLifecycleDisposition_CHILD_LIFECYCLE_DISPOSITION_RESUMED
	case runtimecontrol.ResumeAlreadyActive:
		return agentcontrollerv1.ChildLifecycleDisposition_CHILD_LIFECYCLE_DISPOSITION_ALREADY_ACTIVE
	case runtimecontrol.ResumePreservedFailed:
		return agentcontrollerv1.ChildLifecycleDisposition_CHILD_LIFECYCLE_DISPOSITION_PRESERVED_FAILED
	case runtimecontrol.ResumePreservedTerminated:
		return agentcontrollerv1.ChildLifecycleDisposition_CHILD_LIFECYCLE_DISPOSITION_PRESERVED_TERMINATED
	}
	return agentcontrollerv1.ChildLifecycleDisposition_CHILD_LIFECYCLE_DISPOSITION_UNSPECIFIED
}

func resumeTaskNotificationsTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, now time.Time) error {
	rows, err := tx.Query(ctx, `SELECT inbox.runtime_input_id, task.task_id
		FROM session_runtime_inbox inbox
		JOIN session_background_tasks task
		  ON task.workspace_id=inbox.workspace_id AND task.session_id=inbox.session_id
		 AND task.session_thread_id=inbox.session_thread_id
		 AND inbox.runtime_input_id='task_notification:' || task.task_id
		WHERE inbox.workspace_id=$1 AND inbox.session_id=$2 AND inbox.session_thread_id=$3
		 AND inbox.input_kind='task_notification' AND inbox.status='parked'
		 AND task.model_session_id IS NOT NULL AND task.terminal_event_id IS NULL
		ORDER BY inbox.accept_order
		FOR UPDATE OF inbox`, scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId())
	if err != nil {
		return err
	}
	type notification struct{ runtimeInputID, taskID string }
	var notifications []notification
	for rows.Next() {
		var value notification
		if err := rows.Scan(&value.runtimeInputID, &value.taskID); err != nil {
			_ = rows.Close()
			return err
		}
		notifications = append(notifications, value)
	}
	if err := rows.Close(); err != nil {
		return err
	}
	for _, notification := range notifications {
		if err := runtimecontrol.RequeueParkedTaskNotificationTx(ctx, tx, scope.GetWorkspaceId(), notification.runtimeInputID, now); err != nil {
			return err
		}
	}
	return nil
}

type childLifecycleCommand struct {
	action              string
	sourceKind          string
	sourceCommandID     string
	operationSourceKind string
	operationID         string
	requestedAt         string
	requestedTime       time.Time
	declarationDigest   string
	reviewerClose       *approvalReviewerCloseAuthority
}

type approvalReviewerCloseAuthority struct {
	settlementKind    agentcontrollerv1.ApprovalReviewerCloseSettlementKind
	settlementEventID string
}

func parseApprovalReviewerCloseAuthority(request *agentcontrollerv1.CloseApprovalReviewerRequest) (approvalReviewerCloseAuthority, error) {
	switch request.GetSettlementKind() {
	case agentcontrollerv1.ApprovalReviewerCloseSettlementKind_APPROVAL_REVIEWER_CLOSE_SETTLEMENT_KIND_DECISION,
		agentcontrollerv1.ApprovalReviewerCloseSettlementKind_APPROVAL_REVIEWER_CLOSE_SETTLEMENT_KIND_FAILURE,
		agentcontrollerv1.ApprovalReviewerCloseSettlementKind_APPROVAL_REVIEWER_CLOSE_SETTLEMENT_KIND_INTERRUPTED_REQUEST:
	default:
		return approvalReviewerCloseAuthority{}, status.Error(codes.InvalidArgument, "reviewer close settlement kind is required")
	}
	if !validActorIdentity(request.GetSettlementEventId()) {
		return approvalReviewerCloseAuthority{}, status.Error(codes.InvalidArgument, "reviewer close settlement event is required")
	}
	return approvalReviewerCloseAuthority{
		settlementKind:    request.GetSettlementKind(),
		settlementEventID: request.GetSettlementEventId(),
	}, nil
}

func parseChildLifecycleCommand(
	scope *agentcontrollerv1.RuntimeScope,
	childThreadID string,
	requestedTime time.Time,
	sourceKind string,
	sourceCommandID string,
	operationKind string,
	action string,
	reviewerCloseAuthority *approvalReviewerCloseAuthority,
) (childLifecycleCommand, error) {
	requestedAt := requestedTime.UTC().Format(time.RFC3339Nano)
	if sourceKind != "approval_review" || action != "close" {
		return childLifecycleCommand{}, status.Error(codes.InvalidArgument, "child lifecycle source is required")
	}
	if sourceCommandID == "" {
		return childLifecycleCommand{}, status.Error(codes.InvalidArgument, "child lifecycle source identity is required")
	}
	operationSourceKind := "child_close_command"
	operationID := runtimecontrol.StableRuntimeID("child_tree_close", sourceCommandID, childThreadID)
	settlementKind := ""
	settlementEventID := ""
	if reviewerCloseAuthority != nil {
		settlementKind = reviewerCloseAuthority.settlementKind.String()
		settlementEventID = reviewerCloseAuthority.settlementEventID
	}
	declarationDigest, err := childLifecycleDeclarationDigest(
		operationKind,
		action,
		scope.GetSessionThreadId(),
		childThreadID,
		sourceKind,
		sourceCommandID,
		settlementKind,
		settlementEventID,
	)
	if err != nil {
		return childLifecycleCommand{}, err
	}
	return childLifecycleCommand{
		action:              action,
		sourceKind:          sourceKind,
		sourceCommandID:     sourceCommandID,
		operationSourceKind: operationSourceKind,
		operationID:         operationID,
		requestedAt:         requestedAt,
		requestedTime:       requestedTime.UTC(),
		declarationDigest:   declarationDigest,
		reviewerClose:       reviewerCloseAuthority,
	}, nil
}

func validateChildLifecycleSourceTx(
	ctx context.Context,
	tx *dbconnect.Tx,
	scope *agentcontrollerv1.RuntimeScope,
	childThreadID string,
	command childLifecycleCommand,
) error {
	if command.sourceKind == "approval_review" {
		existing, ok, err := readRuntimeAPIOperationBySourceTx(ctx, tx, scope, runtimeAPIOpCreateChildThread, childCreateSourceReviewerSidecar, command.sourceCommandID)
		if err != nil {
			return err
		}
		if !ok {
			return status.Error(codes.FailedPrecondition, "child lifecycle reviewer ensure operation is missing")
		}
		var created createChildThreadResult
		if err := json.Unmarshal([]byte(existing.ResultJSON), &created); err != nil || created.ChildThreadID == "" || childThreadID != created.ChildThreadID {
			return status.Error(codes.FailedPrecondition, "child lifecycle reviewer source does not own the child")
		}
		var role, visibility, parentThreadID string
		if err := tx.QueryRow(ctx,
			`SELECT role, visibility, parent_thread_id
			   FROM session_threads
			  WHERE workspace_id = $1
			    AND session_id = $2
			    AND id = $3
			  FOR SHARE`,
			scope.GetWorkspaceId(),
			scope.GetSessionId(),
			childThreadID,
		).Scan(&role, &visibility, &parentThreadID); dbconnect.IsNoRows(err) {
			return status.Error(codes.FailedPrecondition, "child lifecycle reviewer thread is missing")
		} else if err != nil {
			return err
		}
		if role != "approval_reviewer" || visibility != "internal" || parentThreadID != scope.GetSessionThreadId() {
			return status.Error(codes.FailedPrecondition, "child lifecycle reviewer source does not match the durable reviewer thread")
		}
		if command.action == "close" {
			if command.reviewerClose == nil {
				return status.Error(codes.InvalidArgument, "reviewer close settlement authority is required")
			}
			return validateSettledApprovalReviewerCloseTx(ctx, tx, scope, childThreadID, command.sourceCommandID, *command.reviewerClose)
		}
		return nil
	}
	return status.Error(codes.FailedPrecondition, "child lifecycle source is not a review")
}

func validateSettledApprovalReviewerCloseTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, childThreadID, reviewID string, authority approvalReviewerCloseAuthority) error {
	expectedType := ""
	switch authority.settlementKind {
	case agentcontrollerv1.ApprovalReviewerCloseSettlementKind_APPROVAL_REVIEWER_CLOSE_SETTLEMENT_KIND_DECISION:
		expectedType = "approval_review.decision"
	case agentcontrollerv1.ApprovalReviewerCloseSettlementKind_APPROVAL_REVIEWER_CLOSE_SETTLEMENT_KIND_FAILURE:
		expectedType = "approval_review.failure"
	case agentcontrollerv1.ApprovalReviewerCloseSettlementKind_APPROVAL_REVIEWER_CLOSE_SETTLEMENT_KIND_INTERRUPTED_REQUEST:
		expectedType = "span.model_request_end"
	default:
		return status.Error(codes.InvalidArgument, "reviewer close settlement kind is required")
	}
	var eventType, modelRequestID, runtimeWriteID string
	err := tx.QueryRow(ctx, `SELECT type, COALESCE(model_request_id, ''),
		COALESCE(runtime_write_id, '')
		FROM session_events
		WHERE workspace_id=$1 AND session_id=$2 AND session_thread_id=$3 AND event_id=$4
		FOR SHARE`, scope.GetWorkspaceId(), scope.GetSessionId(), childThreadID, authority.settlementEventID).
		Scan(&eventType, &modelRequestID, &runtimeWriteID)
	if dbconnect.IsNoRows(err) {
		return status.Error(codes.FailedPrecondition, "approval reviewer close settlement is missing")
	}
	if err != nil {
		return err
	}
	if eventType != expectedType {
		return status.Error(codes.FailedPrecondition, "approval reviewer close settlement type conflicts")
	}
	if authority.settlementKind == agentcontrollerv1.ApprovalReviewerCloseSettlementKind_APPROVAL_REVIEWER_CLOSE_SETTLEMENT_KIND_DECISION && runtimeWriteID != "rwrite_"+reviewID+"_decision" {
		return status.Error(codes.FailedPrecondition, "approval reviewer close settlement belongs to another review")
	}
	if authority.settlementKind == agentcontrollerv1.ApprovalReviewerCloseSettlementKind_APPROVAL_REVIEWER_CLOSE_SETTLEMENT_KIND_FAILURE && runtimeWriteID != "rwrite_"+reviewID+"_failure" {
		return status.Error(codes.FailedPrecondition, "approval reviewer close settlement belongs to another review")
	}
	if authority.settlementKind == agentcontrollerv1.ApprovalReviewerCloseSettlementKind_APPROVAL_REVIEWER_CLOSE_SETTLEMENT_KIND_INTERRUPTED_REQUEST {
		if modelRequestID == "" {
			return status.Error(codes.FailedPrecondition, "approval reviewer close request settlement is incomplete")
		}
		var reviewerRequest bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS (
			SELECT 1 FROM session_model_requests
			WHERE workspace_id=$1 AND session_id=$2 AND session_thread_id=$3
			AND model_request_id=$4 AND request_kind='approval_reviewer')`,
			scope.GetWorkspaceId(), scope.GetSessionId(), childThreadID, modelRequestID).Scan(&reviewerRequest); err != nil {
			return err
		}
		if !reviewerRequest {
			return status.Error(codes.FailedPrecondition, "approval reviewer close request settlement is unrelated")
		}
	}
	var unfinished bool
	err = tx.QueryRow(ctx, `SELECT
		EXISTS (
		 SELECT 1 FROM session_model_requests WHERE workspace_id=$1 AND session_id=$2 AND session_thread_id=$3
		  AND state='open')
		OR EXISTS (
		 SELECT 1 FROM session_tool_calls WHERE workspace_id=$1 AND session_id=$2 AND session_thread_id=$3
		  AND status IN ('pending','resolving'))
		OR EXISTS (
		 SELECT 1 FROM session_runtime_inbox WHERE workspace_id=$1 AND session_id=$2 AND session_thread_id=$3
		  AND status IN ('queued','delivering','accepted','parked'))`,
		scope.GetWorkspaceId(), scope.GetSessionId(), childThreadID).Scan(&unfinished)
	if err != nil {
		return err
	}
	if unfinished {
		return status.Error(codes.FailedPrecondition, "approval reviewer close requires quiescent durable state")
	}
	return nil
}

type childLifecycleStoredResult struct {
	ChildThreadID string `json:"childThreadId"`
	Disposition   string `json:"disposition"`
}

func readChildLifecycleOperationResultSetTx(
	ctx context.Context,
	tx *dbconnect.Tx,
	callerScope *agentcontrollerv1.RuntimeScope,
	command childLifecycleCommand,
	operationKind string,
) ([]*agentcontrollerv1.ChildLifecycleResult, bool, error) {
	rows, err := tx.Query(ctx,
		`SELECT session_thread_id, COALESCE(declaration_digest, ''), COALESCE(receipt_json, '')
		   FROM session_runtime_operations
		  WHERE workspace_id = $1
		    AND session_id = $2
		    AND operation = $3
		    AND source_kind = $4
		    AND idempotency_key = $5
		  ORDER BY session_thread_id
		  FOR UPDATE`,
		callerScope.GetWorkspaceId(),
		callerScope.GetSessionId(),
		operationKind,
		command.operationSourceKind,
		command.operationID,
	)
	if err != nil {
		return nil, false, err
	}
	defer func() { _ = rows.Close() }()
	var results []*agentcontrollerv1.ChildLifecycleResult
	for rows.Next() {
		var targetID, declarationDigest, receiptJSON string
		if err := rows.Scan(&targetID, &declarationDigest, &receiptJSON); err != nil {
			return nil, false, err
		}
		if declarationDigest != command.declarationDigest || receiptJSON == "" {
			return nil, false, status.Error(codes.AlreadyExists, "child lifecycle idempotency conflict")
		}
		result, err := unmarshalChildLifecycleStoredResult(receiptJSON, targetID)
		if err != nil {
			return nil, false, err
		}
		results = append(results, result)
	}
	if err := rows.Err(); err != nil {
		return nil, false, err
	}
	return results, len(results) > 0, nil
}

func unmarshalChildLifecycleStoredResult(raw, targetID string) (*agentcontrollerv1.ChildLifecycleResult, error) {
	var stored childLifecycleStoredResult
	if err := json.Unmarshal([]byte(raw), &stored); err != nil || stored.ChildThreadID != targetID {
		return nil, status.Error(codes.FailedPrecondition, "child lifecycle result is invalid")
	}
	disposition := agentcontrollerv1.ChildLifecycleDisposition(agentcontrollerv1.ChildLifecycleDisposition_value[stored.Disposition])
	valid := disposition == agentcontrollerv1.ChildLifecycleDisposition_CHILD_LIFECYCLE_DISPOSITION_PRESERVED_FAILED ||
		disposition == agentcontrollerv1.ChildLifecycleDisposition_CHILD_LIFECYCLE_DISPOSITION_PRESERVED_TERMINATED
	valid = valid || disposition == agentcontrollerv1.ChildLifecycleDisposition_CHILD_LIFECYCLE_DISPOSITION_CLOSED ||
		disposition == agentcontrollerv1.ChildLifecycleDisposition_CHILD_LIFECYCLE_DISPOSITION_ALREADY_CLOSED
	if !valid {
		return nil, status.Error(codes.FailedPrecondition, "child lifecycle result is invalid")
	}
	return &agentcontrollerv1.ChildLifecycleResult{ChildThreadId: targetID, Disposition: disposition}, nil
}

func childLifecycleSubtreeIDsTx(
	ctx context.Context,
	tx *dbconnect.Tx,
	scope *agentcontrollerv1.RuntimeScope,
	rootChildThreadID string,
) ([]string, error) {
	rows, err := tx.Query(ctx,
		`WITH RECURSIVE child_tree(id) AS (
			SELECT id
			  FROM session_threads
			 WHERE workspace_id = $1
			   AND session_id = $2
			   AND id = $3
			   AND role <> 'main'
			UNION ALL
			SELECT child.id
			  FROM session_threads child
			  JOIN child_tree parent ON child.parent_thread_id = parent.id
			 WHERE child.workspace_id = $1
			   AND child.session_id = $2
			   AND child.role <> 'main'
		)
		SELECT id FROM child_tree ORDER BY id`,
		scope.GetWorkspaceId(),
		scope.GetSessionId(),
		rootChildThreadID,
	)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var ids []string
	for rows.Next() {
		var threadID string
		if err := rows.Scan(&threadID); err != nil {
			return nil, err
		}
		ids = append(ids, threadID)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(ids) == 0 {
		return nil, status.Error(codes.NotFound, "child thread not found")
	}
	return ids, nil
}

type threadContextPrefixEnvelope struct {
	SourceParentThreadID  string                          `json:"sourceParentThreadId"`
	ParentBoundaryEventID string                          `json:"parentBoundaryEventId"`
	Entries               []runtimeAPIRuntimeContextEntry `json:"entries"`
}

func replayCreatedChild(existing runtimeAPIOperation, requestHash string) (createChildThreadResult, error) {
	if existing.RequestHash != requestHash {
		return createChildThreadResult{}, status.Error(codes.AlreadyExists, "child thread idempotency conflict")
	}
	var result createChildThreadResult
	if err := json.Unmarshal([]byte(existing.ResultJSON), &result); err != nil || result.ChildThreadID == "" {
		return createChildThreadResult{}, status.Error(codes.FailedPrecondition, "stored child thread result is invalid")
	}
	return result, nil
}

func requireOpenChildParentTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, parentThreadID string) error {
	if err := verifyChildParentThreadTx(ctx, tx, scope, parentThreadID); err != nil {
		return err
	}
	closing, err := childcontrol.ThreadOrAncestorClosingTx(ctx, tx, scope.GetWorkspaceId(), scope.GetSessionId(), parentThreadID)
	if err != nil {
		return err
	}
	if closing {
		return status.Error(codes.FailedPrecondition, "parent thread is closing")
	}
	return nil
}

func loadDeclaredSubagentPrefixTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, sourceToolUseEventID string, messageSequences []int64) (*threadContextPrefixEnvelope, error) {
	var modelRequestID string
	if err := tx.QueryRow(ctx, `SELECT COALESCE(source.model_request_id, launching.model_request_id)
		FROM session_tool_calls source
		LEFT JOIN session_scripts script
		  ON script.workspace_id=source.workspace_id AND script.session_id=source.session_id
		 AND script.session_thread_id=source.session_thread_id AND source.model_request_id IS NULL
		 AND source.tool_use_event_id = ANY(script.call_event_ids)
		LEFT JOIN session_tool_calls launching
		  ON launching.workspace_id=script.workspace_id AND launching.session_id=script.session_id
		 AND launching.session_thread_id=script.session_thread_id AND launching.tool_use_event_id=script.execute_tool_use_event_id
		WHERE source.workspace_id=$1 AND source.session_id=$2 AND source.session_thread_id=$3 AND source.tool_use_event_id=$4
		 AND COALESCE(source.model_request_id, launching.model_request_id) IS NOT NULL
		FOR SHARE OF source`, scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), sourceToolUseEventID).Scan(&modelRequestID); dbconnect.IsNoRows(err) {
		return nil, status.Error(codes.FailedPrecondition, "sub-agent source Tool boundary is missing")
	} else if err != nil {
		return nil, err
	}
	var boundarySequence int64
	if err := tx.QueryRow(ctx, `SELECT sequence FROM session_messages
		WHERE workspace_id=$1 AND session_id=$2 AND session_thread_id=$3 AND model_request_id=$4`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), modelRequestID,
	).Scan(&boundarySequence); dbconnect.IsNoRows(err) {
		return nil, status.Error(codes.FailedPrecondition, "sub-agent source request has no durable Assistant context")
	} else if err != nil {
		return nil, err
	}
	entries := make([]runtimeAPIRuntimeContextEntry, 0, len(messageSequences))
	if len(messageSequences) > 0 {
		rows, err := tx.Query(ctx, `WITH requested AS (
			SELECT sequence, ordinality
			FROM unnest($5::bigint[]) WITH ORDINALITY AS selected(sequence, ordinality)
		) SELECT m.kind,m.sequence,m.source,m.input_key,m.model_request_id,`+runtimecontrol.StoredMessageContentSQL+`,
			CASE WHEN m.kind <> 'assistant' THEN true
			     WHEN m.model_request_id IS NULL THEN false
			     ELSE EXISTS (
			       SELECT 1 FROM session_model_requests ended
			       WHERE ended.workspace_id=m.workspace_id AND ended.session_id=m.session_id
			        AND ended.model_request_id=m.model_request_id AND ended.state <> 'open'
			     )
			END AS sealed
		FROM requested
		JOIN session_messages m
		  ON m.workspace_id=$1 AND m.session_id=$2 AND m.session_thread_id=$3
		 AND m.sequence=requested.sequence
		`+runtimecontrol.StoredMessagePartsJoinSQL+`
		WHERE m.sequence < $4
		ORDER BY requested.ordinality`,
			scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), boundarySequence, messageSequences)
		if err != nil {
			return nil, err
		}
		defer func() { _ = rows.Close() }()
		for rows.Next() {
			var kind string
			var source, inputKey, modelRequestID, content sql.NullString
			var sequence int64
			var sealed bool
			if err := rows.Scan(&kind, &sequence, &source, &inputKey, &modelRequestID, &content, &sealed); err != nil {
				return nil, err
			}
			if !sealed {
				return nil, status.Error(codes.FailedPrecondition, "sub-agent parent Message reference is not sealed")
			}
			raw, err := runtimecontrol.StoredMessageContentJSON(content)
			if err != nil {
				return nil, err
			}
			parts, err := runtimecontrol.DecodeStoredRuntimeContextParts(raw)
			if err != nil {
				return nil, err
			}
			entries = append(entries, runtimeAPIRuntimeContextEntry{MessageSequence: sequence, ContextKind: kind,
				Source: source.String, InputKey: inputKey.String, ModelRequestID: modelRequestID.String, Parts: parts})
		}
		if err := rows.Err(); err != nil {
			return nil, err
		}
		beforeBoundary := 0
		for _, sequence := range messageSequences {
			if sequence < boundarySequence {
				beforeBoundary++
			}
		}
		if len(entries) != beforeBoundary {
			return nil, status.Error(codes.FailedPrecondition, "sub-agent parent Message reference is missing")
		}
	}
	return &threadContextPrefixEnvelope{
		SourceParentThreadID: scope.GetSessionThreadId(), ParentBoundaryEventID: sourceToolUseEventID, Entries: entries,
	}, nil
}

func selectReviewerSidecarPrefixTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope) (*threadContextPrefixEnvelope, error) {
	var trunkThreadID string
	if err := tx.QueryRow(ctx, `SELECT id FROM session_threads
		WHERE workspace_id=$1 AND session_id=$2 AND parent_thread_id=$3
		 AND role='approval_reviewer' AND is_trunk FOR SHARE`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(),
	).Scan(&trunkThreadID); dbconnect.IsNoRows(err) {
		return nil, status.Error(codes.FailedPrecondition, "approval reviewer trunk is missing")
	} else if err != nil {
		return nil, err
	}
	var boundaryEventID string
	var boundarySequence int64
	err := tx.QueryRow(ctx, `SELECT request.start_event_id, assistant.sequence
		FROM session_model_requests request
		JOIN session_messages assistant
		  ON assistant.workspace_id=request.workspace_id AND assistant.session_id=request.session_id
		 AND assistant.session_thread_id=request.session_thread_id AND assistant.model_request_id=request.model_request_id
		WHERE request.workspace_id=$1 AND request.session_id=$2 AND request.session_thread_id=$3
		 AND request.state='completed'
		ORDER BY assistant.sequence DESC LIMIT 1 FOR SHARE OF request, assistant`,
		scope.GetWorkspaceId(), scope.GetSessionId(), trunkThreadID,
	).Scan(&boundaryEventID, &boundarySequence)
	if dbconnect.IsNoRows(err) {
		boundarySequence = 0
		if err := tx.QueryRow(ctx, `SELECT event_id FROM session_events
			WHERE workspace_id=$1 AND session_id=$2 AND session_thread_id=$3 AND type='session.thread_created'
			ORDER BY sequence ASC LIMIT 1 FOR SHARE`, scope.GetWorkspaceId(), scope.GetSessionId(), trunkThreadID).Scan(&boundaryEventID); err != nil {
			return nil, err
		}
	} else if err != nil {
		return nil, err
	}
	entries, _, err := loadDurablePrefixEntriesThroughTx(ctx, tx, runtimecontrol.ScopeForThread(scope, trunkThreadID), boundarySequence)
	if err != nil {
		return nil, err
	}
	return &threadContextPrefixEnvelope{SourceParentThreadID: trunkThreadID, ParentBoundaryEventID: boundaryEventID, Entries: entries}, nil
}

func loadDurablePrefixEntriesThroughTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, boundarySequence int64) ([]runtimeAPIRuntimeContextEntry, []string, error) {
	if boundarySequence == 0 {
		return []runtimeAPIRuntimeContextEntry{}, []string{}, nil
	}
	rows, err := tx.Query(ctx, `WITH latest_compaction AS (
		SELECT MAX(sequence) AS boundary_sequence FROM session_messages
		 WHERE workspace_id=$1 AND session_id=$2 AND session_thread_id=$3 AND kind='compaction' AND sequence <= $4
	) SELECT m.kind,m.sequence,m.source,m.input_key,m.model_request_id,`+runtimecontrol.StoredMessageContentSQL+`
	FROM session_messages m CROSS JOIN latest_compaction c
	`+runtimecontrol.StoredMessagePartsJoinSQL+`
	WHERE m.workspace_id=$1 AND m.session_id=$2 AND m.session_thread_id=$3 AND m.sequence <= $4
	 AND (c.boundary_sequence IS NULL OR m.sequence >= c.boundary_sequence)
	 AND NOT EXISTS (SELECT 1 FROM session_model_requests open_request
	   WHERE open_request.workspace_id=m.workspace_id AND open_request.session_id=m.session_id
	     AND open_request.model_request_id=m.model_request_id AND open_request.state='open')
	ORDER BY m.sequence`, scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), boundarySequence)
	if err != nil {
		return nil, nil, err
	}
	defer func() { _ = rows.Close() }()
	var entries []runtimeAPIRuntimeContextEntry
	var kinds []string
	for rows.Next() {
		var kind string
		var source, inputKey, modelRequestID, content sql.NullString
		var sequence int64
		if err := rows.Scan(&kind, &sequence, &source, &inputKey, &modelRequestID, &content); err != nil {
			return nil, nil, err
		}
		raw, err := runtimecontrol.StoredMessageContentJSON(content)
		if err != nil {
			return nil, nil, err
		}
		parts, err := runtimecontrol.DecodeStoredRuntimeContextParts(raw)
		if err != nil {
			return nil, nil, err
		}
		entries = append(entries, runtimeAPIRuntimeContextEntry{MessageSequence: sequence, ContextKind: kind,
			Source: source.String, InputKey: inputKey.String, ModelRequestID: modelRequestID.String, Parts: parts})
		kinds = append(kinds, kind)
	}
	return entries, kinds, rows.Err()
}

func validParentMessageSequences(values []int64) bool {
	if len(values) > actorParentMessageRefsMax {
		return false
	}
	var prior int64
	for _, value := range values {
		if value <= prior {
			return false
		}
		prior = value
	}
	return true
}

func validActorTaskName(value string) bool {
	return value != "" && utf8.ValidString(value) && utf8.RuneCountInString(value) <= actorTaskNameMaxCharacters
}

func validAgentMailText(value string) bool {
	return strings.TrimSpace(value) != "" && utf8.ValidString(value) && len([]byte(value)) <= runtimecontrol.AgentMailContentMaxBytes
}

func validRequestedAgent(request *agentcontrollerv1.CreateSubagentThreadRequest) bool {
	switch agent := request.GetAgent().(type) {
	case *agentcontrollerv1.CreateSubagentThreadRequest_Predefined:
		return agent.Predefined.GetName() != "" && utf8.ValidString(agent.Predefined.GetName())
	case *agentcontrollerv1.CreateSubagentThreadRequest_SelfCopy:
		return true
	case *agentcontrollerv1.CreateSubagentThreadRequest_Inline:
		inline := agent.Inline
		return inline.GetName() == request.GetTaskName() && utf8.ValidString(inline.GetDescription()) && utf8.ValidString(inline.GetSystem())
	default:
		return false
	}
}

func requestedAgentIdentity(request *agentcontrollerv1.CreateSubagentThreadRequest) string {
	var identity []any
	switch agent := request.GetAgent().(type) {
	case *agentcontrollerv1.CreateSubagentThreadRequest_Predefined:
		identity = []any{"predefined", agent.Predefined.GetName()}
	case *agentcontrollerv1.CreateSubagentThreadRequest_SelfCopy:
		identity = []any{"self"}
	case *agentcontrollerv1.CreateSubagentThreadRequest_Inline:
		identity = []any{"inline", agent.Inline.GetName(), agent.Inline.Description, agent.Inline.System}
	}
	text, _ := json.Marshal(identity)
	return string(text)
}

func resolveRequestedAgentTx(ctx context.Context, tx *dbconnect.Tx, request *agentcontrollerv1.CreateSubagentThreadRequest) (threadagent.Stored, error) {
	if inline := request.GetInline(); inline != nil {
		return threadagent.Inline(inline.GetName(), inline.Description, inline.System), nil
	}
	agents, err := runtimeconfig.ReadSessionAgentsTx(ctx, tx, request.GetScope().GetWorkspaceId(), request.GetScope().GetSessionId())
	if err != nil {
		return threadagent.Stored{}, err
	}
	if request.GetSelfCopy() != nil {
		return threadagent.Agent(agents.Main.ID, agents.Main.Version, agents.Main.Name), nil
	}
	listed, ok := agents.Named(request.GetPredefined().GetName())
	if !ok {
		return threadagent.Stored{}, status.Error(codes.InvalidArgument, "the Session lists no agent of that name")
	}
	return threadagent.Agent(listed.ID, listed.Version, listed.Name), nil
}

func validActorIdentity(value string) bool {
	return value != "" && utf8.ValidString(value) && len([]byte(value)) <= 128
}

func verifyChildParentThreadTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, parentThreadID string) error {
	row := tx.QueryRow(ctx,
		`SELECT status
		   FROM session_threads
		  WHERE workspace_id = $1
		    AND session_id = $2
		    AND id = $3
		  FOR UPDATE`,
		scope.GetWorkspaceId(),
		scope.GetSessionId(),
		parentThreadID,
	)
	var parentStatus string
	if err := row.Scan(&parentStatus); dbconnect.IsNoRows(err) {
		return status.Error(codes.FailedPrecondition, "parent thread is missing")
	} else if err != nil {
		return err
	}
	if parentStatus == "closed_for_runtime" || parentStatus == "terminated" || parentStatus == "failed" {
		return status.Error(codes.FailedPrecondition, "parent thread is not open")
	}
	return nil
}

func demoteApprovalReviewerTrunkTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, parentThreadID string, now time.Time) error {
	row := tx.QueryRow(ctx,
		`SELECT id
		   FROM session_threads
		  WHERE workspace_id = $1
		    AND session_id = $2
		    AND parent_thread_id = $3
		    AND role = 'approval_reviewer'
		    AND is_trunk
		  LIMIT 1
		  FOR UPDATE`,
		scope.GetWorkspaceId(),
		scope.GetSessionId(),
		parentThreadID,
	)
	var existingChildID string
	if err := row.Scan(&existingChildID); dbconnect.IsNoRows(err) {
		return nil
	} else if err != nil {
		return err
	}
	return runtimecontrol.DemoteApprovalReviewerTrunkTx(ctx, tx, scope.GetWorkspaceId(), scope.GetSessionId(), parentThreadID, existingChildID, now)
}

func verifyChildTaskNameAvailableTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, parentThreadID string, childThreadID string, role string, taskName string) error {
	if role != "subagent" || taskName == "" {
		return nil
	}
	row := tx.QueryRow(ctx,
		`SELECT id
		   FROM session_threads
		  WHERE workspace_id = $1
		    AND session_id = $2
		    AND parent_thread_id = $3
		    AND role = 'subagent'
		    AND task_name = $4
		  LIMIT 1
		  FOR UPDATE`,
		scope.GetWorkspaceId(),
		scope.GetSessionId(),
		parentThreadID,
		taskName,
	)
	var existingChildID string
	if err := row.Scan(&existingChildID); dbconnect.IsNoRows(err) {
		return nil
	} else if err != nil {
		return err
	}
	if existingChildID == childThreadID {
		return nil
	}
	return status.Error(codes.AlreadyExists, "sub-agent task_name already exists")
}

func insertOwnedChildThreadTx(
	ctx context.Context,
	tx *dbconnect.Tx,
	parentScope *agentcontrollerv1.RuntimeScope,
	childThreadID string,
	parentThreadID string,
	role string,
	visibility string,
	agent *threadagent.Stored,
	taskName string,
	isTrunk bool,
	sourceToolUseEventID string,
	prefix *threadContextPrefixEnvelope,
	now time.Time,
) (createChildThreadResult, error) {
	agentJSON, agentName := "", ""
	if agent != nil {
		text, err := agent.JSON()
		if err != nil {
			return createChildThreadResult{}, err
		}
		agentJSON, agentName = text, agent.Name
	}
	if err := runtimecontrol.InsertChildThreadTx(ctx, tx, runtimecontrol.ChildThread{
		WorkspaceID: parentScope.GetWorkspaceId(), SessionID: parentScope.GetSessionId(), ThreadID: childThreadID, ParentThreadID: parentThreadID,
		Role: role, Visibility: visibility, AgentJSON: agentJSON, TaskName: taskName, SourceToolUseEventID: sourceToolUseEventID,
		IsTrunk: isTrunk, Now: now,
	}); err != nil {
		return createChildThreadResult{}, err
	}
	childScope := runtimecontrol.ScopeForThread(parentScope, childThreadID)
	_, _, err := insertChildThreadCreatedEventTx(ctx, tx, childScope, taskName, agentName, now)
	if err != nil {
		return createChildThreadResult{}, err
	}
	if prefix != nil {
		if err := insertThreadContextPrefixTx(ctx, tx, childScope, prefix, now); err != nil {
			return createChildThreadResult{}, err
		}
	}
	return createChildThreadResult{ChildThreadID: childThreadID}, nil
}

func persistCreatedChildOperationTx(
	ctx context.Context,
	tx *dbconnect.Tx,
	scope *agentcontrollerv1.RuntimeScope,
	sourceKind string,
	key string,
	requestHash string,
	result createChildThreadResult,
	now time.Time,
) error {
	resultJSON, err := runtimecontrol.MarshalJSON(result)
	if err != nil {
		return err
	}
	return runtimecontrol.InsertOperationTx(ctx, tx, scope, runtimecontrol.OperationInsert{
		Operation: runtimeAPIOpCreateChildThread, SourceKind: sourceKind, IdempotencyKey: key,
		RequestHash: requestHash, AckStatus: runtimecontrol.AckCommitted, ResultJSON: resultJSON, Now: now,
	})
}

func insertChildThreadCreatedEventTx(
	ctx context.Context,
	tx *dbconnect.Tx,
	scope *agentcontrollerv1.RuntimeScope,
	taskName string,
	agentName string,
	now time.Time,
) (string, int64, error) {
	threadScope, err := runtimecontrol.LockThreadMutationRowTx(ctx, tx, scope)
	if err != nil {
		return "", 0, err
	}
	eventVisibility, sessionVisible := threadScope.PublicProjection("session.thread_created")
	payloadJSON, err := runtimecontrol.MarshalJSON(map[string]any{
		"type":              "session.thread_created",
		"session_thread_id": scope.GetSessionThreadId(),
		"task_name":         runtimecontrol.NullableJSONString(nullableSQLString(taskName)),
		"agent_name":        runtimecontrol.NullableJSONString(nullableSQLString(agentName)),
	})
	if err != nil {
		return "", 0, err
	}
	eventID := id.New("evt_")
	sequence, err := runtimecontrol.NextSessionEventSequenceTx(ctx, tx, scope)
	if err != nil {
		return "", 0, err
	}
	if _, err := sessioneventwrite.InsertInitialTx(ctx, tx, sessioneventwrite.InitialEvent{
		WorkspaceID: scope.GetWorkspaceId(), SessionID: scope.GetSessionId(), SessionThreadID: scope.GetSessionThreadId(),
		EventID: eventID, Sequence: sequence, Type: "session.thread_created",
		PayloadJSON: payloadJSON, Visibility: eventVisibility, SessionVisible: sessionVisible,
		CreatedAt: now, ProcessedAt: &now,
	}); err != nil {
		return "", 0, err
	}
	return eventID, sequence, nil
}

func insertThreadContextPrefixTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, prefix *threadContextPrefixEnvelope, now time.Time) error {
	if prefix == nil || prefix.SourceParentThreadID == "" || prefix.ParentBoundaryEventID == "" || prefix.Entries == nil {
		return status.Error(codes.FailedPrecondition, "thread context prefix is invalid")
	}
	entriesJSON, err := runtimecontrol.StoredJSON(prefix.Entries)
	if err != nil {
		return err
	}
	return runtimecontrol.InsertThreadContextPrefixTx(ctx, tx, runtimecontrol.ThreadContextPrefix{
		WorkspaceID: scope.GetWorkspaceId(), SessionID: scope.GetSessionId(), ChildThreadID: scope.GetSessionThreadId(),
		ParentThreadID: prefix.SourceParentThreadID, ParentBoundaryEventID: prefix.ParentBoundaryEventID,
		EntriesJSON: entriesJSON, Now: now,
	})
}

func (s *PostgreSQLStore) readChildThreadFact(ctx context.Context, scope *agentcontrollerv1.RuntimeScope, childThreadID string, operation string) (*agentcontrollerv1.ChildThreadFact, error) {
	var child *agentcontrollerv1.ChildThreadFact
	if err := s.withScopeTx(ctx, scope, "runtimeapi."+operation, func(tx *dbconnect.Tx) error {
		if err := verifyRuntimeScopeTx(ctx, tx, scope); err != nil {
			return err
		}
		var err error
		child, err = scanChildThreadFact(tx.QueryRow(ctx,
			`SELECT id, parent_thread_id, role, visibility, status, agent_json, task_name, `+childOwesATurnSQL+`
			   FROM session_threads
			  WHERE workspace_id=$1 AND session_id=$2 AND id=$3`,
			scope.GetWorkspaceId(), scope.GetSessionId(), childThreadID,
		))
		return err
	}); err != nil {
		return nil, err
	}
	return child, nil
}

const childOwesATurnSQL = `(session_threads.status = 'idle' AND EXISTS (
	SELECT 1 FROM session_runtime_inbox inbox
	 WHERE inbox.workspace_id = session_threads.workspace_id AND inbox.session_id = session_threads.session_id
	   AND inbox.session_thread_id = session_threads.id AND inbox.status IN ('queued', 'delivering', 'accepted')
	   AND inbox.input_kind IN ('messages', 'rejection', 'agent_mail', 'task_notification', 'tool_confirmation', 'custom_tool_result')))`

func scanChildThreadFact(scanner interface{ Scan(dest ...any) error }) (*agentcontrollerv1.ChildThreadFact, error) {
	var child agentcontrollerv1.ChildThreadFact
	var parentID, taskName, agentJSON sql.NullString
	if err := scanner.Scan(&child.ChildThreadId, &parentID, &child.Role, &child.Visibility, &child.Status, &agentJSON, &taskName, &child.OwesATurn); dbconnect.IsNoRows(err) {
		return nil, status.Error(codes.NotFound, "child thread not found")
	} else if err != nil {
		return nil, err
	}
	child.ParentThreadId, child.TaskName = parentID.String, taskName.String
	if agentJSON.Valid {
		agent, err := threadagent.Parse(agentJSON.String)
		if err != nil {
			return nil, err
		}
		child.AgentName = agent.Name
	}
	return &child, nil
}

type ownedSubagent struct {
	status   string
	taskName string
}

func (c ownedSubagent) open() bool {
	return c.status == "running" || c.status == "rescheduling" || c.status == "idle"
}

func lockOwnedSubagentTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, childThreadID string) (ownedSubagent, error) {
	var child ownedSubagent
	var role, visibility string
	var parentThreadID, taskName sql.NullString
	if err := tx.QueryRow(ctx,
		`SELECT role, visibility, parent_thread_id, task_name, status FROM session_threads
		  WHERE workspace_id = $1 AND session_id = $2 AND id = $3 FOR UPDATE`,
		scope.GetWorkspaceId(), scope.GetSessionId(), childThreadID,
	).Scan(&role, &visibility, &parentThreadID, &taskName, &child.status); dbconnect.IsNoRows(err) {
		return ownedSubagent{}, status.Error(codes.NotFound, "child thread not found")
	} else if err != nil {
		return ownedSubagent{}, err
	}
	if role != "subagent" || visibility != "public" || parentThreadID.String != scope.GetSessionThreadId() || taskName.String == "" {
		return ownedSubagent{}, status.Error(codes.FailedPrecondition, "target is not a sub-agent of the calling thread")
	}
	child.taskName = taskName.String
	return child, nil
}

func (s *PostgreSQLStore) openSubagentLimitReachedTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope) (*agentcontrollerv1.SubAgentLimitReached, bool, error) {
	open, err := runtimecontrol.OpenSubagentCountTx(ctx, tx, scope.GetWorkspaceId(), scope.GetSessionId())
	if err != nil {
		return nil, false, err
	}
	if open < s.MaxOpenSubagents {
		return nil, false, nil
	}
	return &agentcontrollerv1.SubAgentLimitReached{Limit: int32(s.MaxOpenSubagents)}, true, nil
}

type subAgentCallResult struct {
	result *agentcontrollerv1.RuntimeContextToolResult
	script *agentcontrollerv1.ScriptCallOutcome
}

func writeSubAgentDeliveredResultTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, toolUseEventID, taskName, childThreadID string, now time.Time) (subAgentCallResult, error) {
	threadScope, err := runtimecontrol.LockThreadMutationRowTx(ctx, tx, scope)
	if err != nil {
		return subAgentCallResult{}, err
	}
	data, err := runtimecontrol.MarshalDataJSON(runtimecontrol.SubAgentDelivered{TaskName: taskName, SessionThreadID: childThreadID, Status: "delivered"})
	if err != nil {
		return subAgentCallResult{}, err
	}
	written, err := runtimecontrol.WriteToolResultTx(ctx, tx, runtimecontrol.ToolResultWrite{
		Scope: scope, Thread: threadScope, ToolUseEventID: toolUseEventID,
		Result:     runtimecontrol.TextToolResult(runtimecontrol.SubAgentDeliveredText(taskName, childThreadID)),
		Script:     &runtimecontrol.ScriptCallResult{Data: json.RawMessage(data)},
		CallStatus: runtimecontrol.ToolCallResolved, Now: now,
	})
	if err != nil {
		return subAgentCallResult{}, err
	}
	if written.Script != nil {
		return subAgentCallResult{script: written.Script.Outcome()}, nil
	}
	return subAgentCallResult{result: written.Result}, nil
}

func storedSubAgentCallResultTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, toolUseEventID string) (subAgentCallResult, error) {
	missing := status.Error(codes.FailedPrecondition, "the stored result of a sub-agent call is missing")
	script, err := runtimecontrol.ScriptCallTx(ctx, tx, scope, toolUseEventID)
	if err != nil {
		return subAgentCallResult{}, err
	}
	if script {
		stored, found, err := runtimecontrol.StoredScriptCallResultTx(ctx, tx, scope, toolUseEventID)
		if err != nil {
			return subAgentCallResult{}, err
		}
		if !found {
			return subAgentCallResult{}, missing
		}
		return subAgentCallResult{script: stored.Outcome()}, nil
	}
	stored, found, err := runtimecontrol.StoredToolResultTx(ctx, tx, scope, toolUseEventID)
	if err != nil {
		return subAgentCallResult{}, err
	}
	if !found {
		return subAgentCallResult{}, missing
	}
	return subAgentCallResult{result: stored}, nil
}
