package runtimeapistore

import (
	"context"
	"database/sql"
	"encoding/json"
	"strings"
	"time"

	"github.com/tetral-ai/tetral/internal/runtimecontrol"

	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/id"
	"github.com/tetral-ai/tetral/internal/sessioneventwrite"
)

func validateStableReasoningBudget(parts []any) error {
	count := 0
	var aggregateBytes int64
	for _, rawPart := range parts {
		part, ok := rawPart.(map[string]any)
		if !ok || part["type"] != "reasoning" {
			continue
		}
		count++
		charge, err := stableReasoningCharge(part)
		if err != nil {
			return err
		}
		aggregateBytes += charge
	}
	if count > MaxStableReasoningPartsPerRequest || aggregateBytes > MaxStableReasoningBytesPerRequest {
		return status.Error(codes.InvalidArgument, "stable reasoning exceeds per-request budget")
	}
	return nil
}

func stableReasoningCharge(part map[string]any) (int64, error) {
	text, _ := part["text"].(string)
	metadataValue := part["providerMetadata"]
	if metadataValue == nil {
		metadataValue = map[string]any{}
	}
	metadata, err := runtimecontrol.MarshalDataJSON(metadataValue)
	if err != nil {
		return 0, status.Error(codes.FailedPrecondition, "stable reasoning metadata is invalid")
	}
	return int64(len(text) + len(runtimecontrol.RestoreJSONStringifySeparatorEscapes([]byte(metadata)))), nil
}

func requestEndInterruptCommitRequest(
	request *agentcontrollerv1.WriteRequestEndRequest,
) (*agentcontrollerv1.CommitInputsRequest, string, error) {
	settlement := request.GetInterruptSettlement()
	if settlement == nil {
		return nil, "", nil
	}
	if !request.GetIsError() || request.GetErrorKind() != "runtime_interrupted" || request.GetReschedule() != nil {
		return nil, "", status.Error(codes.InvalidArgument, "request end interrupt settlement requires an interrupted terminal end")
	}
	interruptRequest := &agentcontrollerv1.CommitInputsRequest{
		Scope:          request.GetScope(),
		RuntimeInputId: settlement.GetRuntimeInputId(),
		InterruptRef:   settlement.GetInterruptRef(),
	}
	if interruptRequest.GetRuntimeInputId() == "" {
		return nil, "", status.Error(codes.InvalidArgument, "request end interrupt settlement is missing its runtime input")
	}
	digest, err := commitInputsDeclarationDigest(interruptRequest, "interrupt_control")
	if err != nil {
		return nil, "", err
	}
	return interruptRequest, digest, nil
}

func readRequestEndInterruptResultTx(
	ctx context.Context,
	tx *dbconnect.Tx,
	scope *agentcontrollerv1.RuntimeScope,
	runtimeInputID string,
	declarationDigest string,
) (*commitInputsTypedResult, error) {
	existing, ok, err := readRuntimeAPIDeclarationOperationTx(
		ctx,
		tx,
		scope,
		runtimecontrol.OperationCommitInputs,
		"interrupt_control",
		runtimeInputID,
	)
	if err != nil {
		return nil, err
	}
	if !ok || existing.DeclarationDigest == "" || existing.ReceiptJSON == "" {
		return nil, status.Error(codes.FailedPrecondition, "request end interrupt result is invalid")
	}
	if existing.DeclarationDigest != declarationDigest {
		return nil, status.Error(codes.AlreadyExists, "request end interrupt idempotency conflict")
	}
	return unmarshalCommitInputsReplay("interrupt_control", existing.ReceiptJSON)
}

func (s *PostgreSQLStore) loadWriteRequestEndStart(
	ctx context.Context,
	scope *agentcontrollerv1.RuntimeScope,
	modelRequestID string,
) (runtimecontrol.ModelRequestRow, error) {
	var start runtimecontrol.ModelRequestRow
	err := s.withScopeReadOnlyTx(ctx, scope, "runtimeapi.read_request_start", func(tx *dbconnect.Tx) error {
		row, ok, err := runtimecontrol.ReadModelRequestTx(ctx, tx, scope, modelRequestID, false)
		if err != nil {
			return err
		}
		if !ok {
			return status.Error(codes.FailedPrecondition, "model request start span is missing")
		}
		start = row
		return nil
	})
	return start, err
}

func (s *PostgreSQLStore) WriteRequestEnd(ctx context.Context, request *agentcontrollerv1.WriteRequestEndRequest) (response *agentcontrollerv1.WriteRequestEndResponse, resultErr error) {
	evidence := runtimeDeclarationRejectionEvidence{
		Kind:        "identity",
		Operation:   runtimeAPIOpWriteRequestEnd,
		OperationID: request.GetRuntimeWriteId(),
	}
	if delta := request.GetTrailingContextDelta(); delta != nil && len(delta.GetParts()) > 0 && delta.GetParts()[0] != nil {
		evidence.MessageOrPart = runtimeContextPartKind(delta.GetParts()[0])
	} else if request.GetSyncSummary() != nil {
		evidence.MessageOrPart = "summary"
	}
	defer func() { logRuntimeDeclarationRejected(s.Logger, request.GetScope(), evidence, resultErr) }()
	if request.GetRuntimeWriteId() == "" {
		return nil, status.Error(codes.InvalidArgument, "invalid request end write")
	}
	evidence.Kind = "schema"
	if request.GetModelRequestId() == "" {
		return nil, status.Error(codes.InvalidArgument, "invalid request end write")
	}
	if err := validateRequestEndErrorKind(request); err != nil {
		return nil, err
	}
	if request.GetReschedule() != nil && !request.GetIsError() {
		return nil, status.Error(codes.InvalidArgument, "successful request end cannot reschedule")
	}
	interruptRequest, interruptDigest, err := requestEndInterruptCommitRequest(request)
	if err != nil {
		return nil, err
	}
	consumedTransientAttachments, err := normalizeConsumedAttachmentRefs(request.GetConsumedAttachmentRefs())
	if err != nil {
		return nil, err
	}
	if len(consumedTransientAttachments.Refs) > MaxProviderRequestAttachments {
		return nil, status.Error(codes.InvalidArgument, "too many consumed attachments")
	}
	usage, providerUsageJSON, err := requestEndUsage(request.GetUsage())
	if err != nil {
		return nil, err
	}
	turnError, err := requestEndTurnError(request)
	if err != nil {
		return nil, err
	}
	evidence.Kind = "transaction"
	requestStart, err := s.loadWriteRequestEndStart(ctx, request.GetScope(), request.GetModelRequestId())
	if err != nil {
		return nil, err
	}
	evidence.Kind = "schema"
	requestKind := requestStart.RequestKind
	if requestKind == runtimecontrol.RequestKindCompactionSummary &&
		len(consumedTransientAttachments.Refs) > 0 {
		return nil, status.Error(codes.InvalidArgument, "compaction request end cannot consume attachments")
	}
	if err := validateRequestEndSummaryFields(request, requestKind); err != nil {
		return nil, err
	}
	reschedule, err := normalizeRequestEndReschedule(request, requestKind)
	if err != nil {
		return nil, err
	}
	finishReason := runtimecontrol.DefaultString(request.GetFinishReason(), "unknown")
	key := request.GetModelRequestId()
	evidence.Kind = "canonicality"
	declarationDigest, err := writeRequestEndDeclarationDigest(
		request,
		requestKind,
		finishReason,
		requestEndUsageDeclaration(usage, providerUsageJSON),
		consumedTransientAttachments.CanonicalJSON,
	)
	if err != nil {
		return nil, err
	}
	now := s.now()
	var (
		facts       requestEndDurableFacts
		duplicate   bool
		observation declarationApplicationObservation
	)
	if err := s.withScopeTx(ctx, request.GetScope(), "runtimeapi.write_request_end", func(tx *dbconnect.Tx) error {
		mutationCtx := ctx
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
			runtimeAPIOpWriteRequestEnd,
			"model_request",
			key,
		); err != nil {
			return err
		} else if ok {
			if existing.DeclarationDigest == "" || existing.ReceiptJSON == "" {
				return status.Error(codes.FailedPrecondition, "stored request end result is invalid")
			}
			if existing.DeclarationDigest != declarationDigest {
				return status.Error(codes.AlreadyExists, "request end idempotency conflict")
			}
			facts, err = unmarshalRequestEndReplay(existing.ReceiptJSON)
			if err != nil {
				return err
			}
			if interruptRequest != nil {
				interruptResult, interruptErr := readRequestEndInterruptResultTx(
					ctx,
					tx,
					request.GetScope(),
					interruptRequest.GetRuntimeInputId(),
					interruptDigest,
				)
				if interruptErr != nil {
					return interruptErr
				}
				if !equalRuntimeInterruptToolResults(facts.InterruptToolResults, interruptResult.interruptToolResults) {
					return status.Error(codes.FailedPrecondition, "stored request end interrupt result conflicts with input settlement")
				}
			}
			duplicate = true
			observation, err = declarationApplicationObservationTx(ctx, tx, request.GetScope())
			return err
		}
		if err := proof.requireCurrent(tx); err != nil {
			return err
		}
		if interruptRequest != nil {
			if err := runtimecontrol.ValidateInterruptRefTx(ctx, tx, request.GetScope(), interruptRequest.GetRuntimeInputId(), interruptRequest.GetInterruptRef()); err != nil {
				return err
			}
			mutationCtx = runtimecontrol.WithInterruptCloseout(ctx, request.GetScope().GetWorkspaceId(), request.GetScope().GetSessionId(), request.GetScope().GetSessionThreadId(), interruptRequest.GetRuntimeInputId())
		}
		if _, exists, err := runtimecontrol.ModelRequestEndExistsTx(ctx, tx, request.GetScope().GetWorkspaceId(), request.GetScope().GetSessionId(), request.GetScope().GetSessionThreadId(), request.GetModelRequestId()); err != nil {
			return err
		} else if exists {
			return status.Error(codes.AlreadyExists, "model request is already closed")
		}
		threadScope, err := runtimecontrol.LockThreadMutationRowTx(mutationCtx, tx, request.GetScope())
		if err != nil {
			return err
		}
		evidence.ThreadRole = threadScope.Role
		activeTransientAttachmentRefs, err := validateTransientAttachmentsForConsumptionTx(
			ctx,
			tx,
			request.GetScope(),
			consumedTransientAttachments.Refs,
		)
		if err != nil {
			return err
		}
		if !request.GetIsError() && len(activeTransientAttachmentRefs) > 0 {
			if err := markTransientAttachmentsConsumedTx(ctx, tx, request.GetScope(), activeTransientAttachmentRefs, now); err != nil {
				return err
			}
		}
		ended, err := runtimecontrol.EndModelRequestTx(ctx, tx, runtimecontrol.ModelRequestEnd{
			Scope:             request.GetScope(),
			Thread:            threadScope,
			ModelRequestID:    request.GetModelRequestId(),
			State:             requestEndState(request),
			ErrorKind:         request.GetErrorKind(),
			Usage:             usage,
			ProviderUsageJSON: providerUsageJSON,
			RuntimeWriteID:    request.GetRuntimeWriteId(),
			Now:               now,
		})
		if err != nil {
			return err
		}
		eventID := ended.EventID
		if err := incrementSessionUsageTx(ctx, tx, request.GetScope(), usage, now); err != nil {
			return err
		}
		if turnError != nil {
			if requestKind == runtimecontrol.RequestKindCompactionSummary {
				if err := claimCountedInputsTx(ctx, tx, request.GetScope(), ended.Request, request.GetCountedInputIds(), now); err != nil {
					return err
				}
			}
			if err := runtimecontrol.StoreTurnErrorTx(ctx, tx, request.GetScope(), *turnError, request.GetTurnError().GetStopReason(), now); err != nil {
				return err
			}
		}
		if summary := request.GetSyncSummary(); summary != nil {
			if err := storeSyncSummaryTx(ctx, tx, request.GetScope(), threadScope.Role == "approval_reviewer", ended.Request, summary, now); err != nil {
				return err
			}
		}
		var disposition *requestEndDispositionResult
		if reschedule != nil {
			disposition, err = s.applyRequestEndRescheduleTx(ctx, tx, request, requestKind, threadScope, reschedule, now)
			if err != nil {
				return err
			}
		}
		facts, err = commitWriteRequestEndContextTx(
			ctx,
			tx,
			request,
			requestKind,
			threadScope,
			eventID,
			now,
		)
		if err != nil {
			return err
		}
		if ended.ReplyCutSequence > 0 {
			cut, err := loadThreadEntriesTx(ctx, tx, request.GetScope(), []int64{ended.ReplyCutSequence})
			if err != nil {
				return err
			}
			if len(cut) != 1 {
				return status.Error(codes.Internal, "the entry that says a reply was cut is missing")
			}
			facts.CutReplyEntry = cut[0]
		}
		facts.Disposition = "ordinary"
		if disposition != nil && disposition.Status == "accepted" {
			facts.Disposition = "rescheduled"
			facts.EffectiveDeadline = disposition.EffectiveDeadline
		}
		if interruptRequest != nil {
			var interruptAlreadyCommitted bool
			if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM session_runtime_inbox
				WHERE workspace_id=$1 AND session_id=$2 AND session_thread_id=$3 AND runtime_input_id=$4
				  AND input_kind='interrupt_control' AND status='committed')`,
				request.GetScope().GetWorkspaceId(), request.GetScope().GetSessionId(), request.GetScope().GetSessionThreadId(), interruptRequest.GetRuntimeInputId(),
			).Scan(&interruptAlreadyCommitted); err != nil {
				return err
			}
			var interruptResult *commitInputsTypedResult
			if interruptAlreadyCommitted {
				interruptResult, err = readRequestEndInterruptResultTx(
					ctx,
					tx,
					request.GetScope(),
					interruptRequest.GetRuntimeInputId(),
					interruptDigest,
				)
				if err != nil {
					return err
				}
			} else {
				interruptResult, err = commitInputDeclarationTx(
					mutationCtx,
					tx,
					interruptRequest,
					"interrupt_control",
					interruptRequest.GetRuntimeInputId(),
					s.SessionIdleCleanup,
					now,
				)
				if err != nil {
					return err
				}
				interruptReplayJSON, err := marshalCommitInputsReplay("interrupt_control", interruptResult)
				if err != nil {
					return err
				}
				if err := insertRuntimeAPIDeclarationOperationTx(
					ctx,
					tx,
					request.GetScope(),
					runtimecontrol.OperationCommitInputs,
					"interrupt_control",
					interruptRequest.GetRuntimeInputId(),
					interruptDigest,
					interruptReplayJSON,
					now,
				); err != nil {
					return err
				}
			}
			facts.InterruptToolResults = append([]*agentcontrollerv1.RuntimeInterruptToolResult(nil), interruptResult.interruptToolResults...)
			facts.ScriptNotices = append([]*agentcontrollerv1.ScriptNotice(nil), interruptResult.scriptNotices...)
		}
		replayJSON, err := marshalRequestEndReplay(facts)
		if err != nil {
			return err
		}
		if err := insertRuntimeAPIDeclarationOperationTx(
			ctx,
			tx,
			request.GetScope(),
			runtimeAPIOpWriteRequestEnd,
			"model_request",
			key,
			declarationDigest,
			replayJSON,
			now,
		); err != nil {
			return err
		}
		observation, err = declarationApplicationObservationTx(ctx, tx, request.GetScope())
		return err
	}); err != nil {
		return nil, err
	}
	if err := validateRequestEndDurableFacts(facts); err != nil {
		return nil, err
	}
	logRuntimeDeclaration(
		s.Logger,
		request.GetScope(),
		runtimeAPIOpWriteRequestEnd,
		"model_request",
		key,
		declarationDigest,
		duplicate,
		observation,
	)
	if !observation.Current {
		return &agentcontrollerv1.WriteRequestEndResponse{Outcome: &agentcontrollerv1.WriteRequestEndResponse_Stale{Stale: &agentcontrollerv1.WriteRequestEndStale{}}}, nil
	}
	if duplicate {
		return &agentcontrollerv1.WriteRequestEndResponse{Outcome: &agentcontrollerv1.WriteRequestEndResponse_Duplicate{Duplicate: requestEndDuplicateResult(facts)}}, nil
	}
	return &agentcontrollerv1.WriteRequestEndResponse{Outcome: &agentcontrollerv1.WriteRequestEndResponse_Committed{Committed: requestEndCommittedResult(facts)}}, nil
}

func requestEndCommittedResult(facts requestEndDurableFacts) *agentcontrollerv1.WriteRequestEndCommitted {
	result := &agentcontrollerv1.WriteRequestEndCommitted{
		RequestEndEventId:    facts.RequestEndEventID,
		InterruptToolResults: facts.InterruptToolResults,
		CutReplyEntry:        facts.CutReplyEntry,
		ScriptNotices:        facts.ScriptNotices,
	}
	switch facts.Disposition {
	case "ordinary":
		result.Disposition = &agentcontrollerv1.WriteRequestEndCommitted_Ordinary{Ordinary: &agentcontrollerv1.RequestEndOrdinary{SealedMessageSequence: facts.SealedMessageSequence}}
	case "rescheduled":
		result.Disposition = &agentcontrollerv1.WriteRequestEndCommitted_Rescheduled{Rescheduled: &agentcontrollerv1.RequestEndRescheduled{EffectiveDeadline: facts.EffectiveDeadline}}
	}
	return result
}

func requestEndDuplicateResult(facts requestEndDurableFacts) *agentcontrollerv1.WriteRequestEndDuplicate {
	result := &agentcontrollerv1.WriteRequestEndDuplicate{
		RequestEndEventId:    facts.RequestEndEventID,
		InterruptToolResults: facts.InterruptToolResults,
		CutReplyEntry:        facts.CutReplyEntry,
		ScriptNotices:        facts.ScriptNotices,
	}
	switch facts.Disposition {
	case "ordinary":
		result.Disposition = &agentcontrollerv1.WriteRequestEndDuplicate_Ordinary{Ordinary: &agentcontrollerv1.RequestEndOrdinary{SealedMessageSequence: facts.SealedMessageSequence}}
	case "rescheduled":
		result.Disposition = &agentcontrollerv1.WriteRequestEndDuplicate_Rescheduled{Rescheduled: &agentcontrollerv1.RequestEndRescheduled{EffectiveDeadline: facts.EffectiveDeadline}}
	}
	return result
}

func marshalRequestEndReplay(facts requestEndDurableFacts) (string, error) {
	encoded, err := protojson.Marshal(requestEndCommittedResult(facts))
	if err != nil {
		return "", err
	}
	return string(encoded), nil
}

func unmarshalRequestEndReplay(raw string) (requestEndDurableFacts, error) {
	stored := &agentcontrollerv1.WriteRequestEndCommitted{}
	if raw == "" || protojson.Unmarshal([]byte(raw), stored) != nil {
		return requestEndDurableFacts{}, status.Error(codes.FailedPrecondition, "stored request end result is invalid")
	}
	facts := requestEndDurableFacts{
		RequestEndEventID:    stored.GetRequestEndEventId(),
		InterruptToolResults: append([]*agentcontrollerv1.RuntimeInterruptToolResult(nil), stored.GetInterruptToolResults()...),
		CutReplyEntry:        stored.GetCutReplyEntry(),
		ScriptNotices:        append([]*agentcontrollerv1.ScriptNotice(nil), stored.GetScriptNotices()...),
	}
	switch disposition := stored.GetDisposition().(type) {
	case *agentcontrollerv1.WriteRequestEndCommitted_Ordinary:
		facts.Disposition = "ordinary"
		if disposition.Ordinary != nil {
			facts.SealedMessageSequence = disposition.Ordinary.SealedMessageSequence
		}
	case *agentcontrollerv1.WriteRequestEndCommitted_Rescheduled:
		facts.Disposition = "rescheduled"
		if disposition.Rescheduled != nil {
			facts.EffectiveDeadline = disposition.Rescheduled.GetEffectiveDeadline()
		}
	}
	if err := validateRequestEndDurableFacts(facts); err != nil {
		return requestEndDurableFacts{}, err
	}
	return facts, nil
}

func validateRequestEndDurableFacts(facts requestEndDurableFacts) error {
	if facts.RequestEndEventID == "" {
		return status.Error(codes.FailedPrecondition, "stored request end result is invalid")
	}
	switch facts.Disposition {
	case "ordinary":
		if facts.SealedMessageSequence != nil && *facts.SealedMessageSequence <= 0 {
			return status.Error(codes.FailedPrecondition, "stored request end result is invalid")
		}
	case "rescheduled":
		if facts.EffectiveDeadline == "" {
			return status.Error(codes.FailedPrecondition, "stored request end result is invalid")
		}
	default:
		return status.Error(codes.FailedPrecondition, "stored request end result is invalid")
	}
	for _, toolResult := range facts.InterruptToolResults {
		if toolResult == nil || toolResult.GetToolUseEventId() == "" || toolResult.GetResult() == nil {
			return status.Error(codes.FailedPrecondition, "stored request end result is invalid")
		}
	}
	return nil
}

func equalRuntimeInterruptToolResults(left, right []*agentcontrollerv1.RuntimeInterruptToolResult) bool {
	if len(left) != len(right) {
		return false
	}
	for index := range left {
		if !proto.Equal(left[index], right[index]) {
			return false
		}
	}
	return true
}

func (s *PostgreSQLStore) applyRequestEndRescheduleTx(
	ctx context.Context,
	tx *dbconnect.Tx,
	request *agentcontrollerv1.WriteRequestEndRequest,
	requestKind string,
	threadScope runtimecontrol.ThreadMutationScope,
	reschedule *normalizedRequestEndReschedule,
	now time.Time,
) (*requestEndDispositionResult, error) {
	thread, err := runtimecontrol.ReadThreadRowTx(ctx, tx, request.GetScope())
	if err != nil {
		return nil, err
	}
	earlier := thread.ProviderAttempts
	budget := s.providerRescheduleBudget()
	if requestKind == runtimecontrol.RequestKindCompactionSummary {
		earlier = thread.CompactionAttempts
		budget = s.compactionRescheduleBudget()
	}
	if int64(reschedule.Attempt) != earlier+1 {
		return &requestEndDispositionResult{Status: "denied", DenialReason: "attempt_mismatch", Attempt: reschedule.Attempt}, nil
	}
	delay := effectiveRequestEndRescheduleDeadline(now, reschedule).Sub(now)
	attempt, err := runtimecontrol.CountRetryAttemptTx(ctx, tx, request.GetScope(), requestKind, budget, &delay, now)
	if err != nil {
		return nil, err
	}
	if !attempt.Admitted {
		return &requestEndDispositionResult{Status: "denied", DenialReason: "budget_exhausted", Attempt: reschedule.Attempt}, nil
	}
	accepted := &requestEndDispositionResult{
		Status:            "accepted",
		Attempt:           reschedule.Attempt,
		EffectiveDeadline: attempt.RetryAt.UTC().Format(time.RFC3339Nano),
	}
	if err := appendRequestRescheduledStatusTx(ctx, tx, request, threadScope, s.SessionIdleCleanup, now); err != nil {
		return nil, err
	}
	return accepted, nil
}

type finishIdleDurableFacts struct {
	IdleEventID string `json:"idleEventId"`
}

func appendRequestRescheduledStatusTx(
	ctx context.Context,
	tx *dbconnect.Tx,
	request *agentcontrollerv1.WriteRequestEndRequest,
	threadScope runtimecontrol.ThreadMutationScope,
	sessionIdle time.Duration,
	now time.Time,
) error {
	eventType := "session.status_rescheduled"
	payloadJSON := `{"type":"session.status_rescheduled"}`
	if threadScope.Role != "main" {
		eventType = "session.thread_status_rescheduled"
		var err error
		payloadJSON, err = runtimecontrol.ThreadStatusPayloadJSON(eventType, request.GetScope(), threadScope, "")
		if err != nil {
			return err
		}
	}
	if _, err := runtimecontrol.InsertThreadEventTx(ctx, tx, runtimecontrol.ThreadEvent{
		Scope: request.GetScope(), Thread: threadScope, Type: eventType, PayloadJSON: payloadJSON,
		RuntimeWriteID: request.GetRuntimeWriteId(), ModelRequestID: request.GetModelRequestId(), Now: now,
	}); err != nil {
		return err
	}
	if threadScope.Role == "main" {
		return markPublicSessionReschedulingTx(ctx, tx, request.GetScope(), sessionIdle, now)
	}
	return runtimecontrol.RefreshSessionStatusTx(ctx, tx, request.GetScope().GetWorkspaceId(), request.GetScope().GetSessionId(), sessionIdle, now)
}

func requestEndState(request *agentcontrollerv1.WriteRequestEndRequest) string {
	switch {
	case !request.GetIsError():
		return runtimecontrol.ModelRequestCompleted
	case request.GetErrorKind() == "runtime_interrupted":
		return runtimecontrol.ModelRequestInterrupted
	default:
		return runtimecontrol.ModelRequestFailed
	}
}

func requestEndTurnError(request *agentcontrollerv1.WriteRequestEndRequest) (*runtimecontrol.SessionError, error) {
	turnError := request.GetTurnError()
	if turnError == nil {
		return nil, nil
	}
	if request.GetReschedule() != nil {
		return nil, status.Error(codes.InvalidArgument, "a turn error belongs to a request end without a retry")
	}
	stored := runtimecontrol.SessionError{Type: turnError.GetErrorType(), Message: turnError.GetMessage(), RetryStatus: turnError.GetRetryStatus()}
	if err := stored.Validate(); err != nil {
		return nil, err
	}
	switch turnError.GetStopReason() {
	case runtimecontrol.StopReasonEndTurn, runtimecontrol.StopReasonRetriesExhausted:
	default:
		return nil, status.Error(codes.InvalidArgument, "turn error stop reason is invalid")
	}
	return &stored, nil
}

func validateRequestEndSummaryFields(request *agentcontrollerv1.WriteRequestEndRequest, requestKind string) error {
	ofASummary := requestKind == runtimecontrol.RequestKindCompactionSummary
	if summary := request.GetSyncSummary(); summary != nil {
		if !ofASummary || request.GetIsError() || request.GetTurnError() != nil || request.GetReschedule() != nil || len(request.GetCountedInputIds()) > 0 {
			return status.Error(codes.InvalidArgument, "a summary is stored by a completed summary request that ends no turn")
		}
		if summary.GetText() == "" || summary.GetCoversThroughSequence() < 0 || summary.GetCoveredParts() < 0 {
			return status.Error(codes.InvalidArgument, "the summary of a request end is invalid")
		}
	}
	if request.GetTurnError() != nil && !request.GetIsError() && !ofASummary {
		return status.Error(codes.InvalidArgument, "a turn error belongs to a request end that failed without a retry")
	}
	if len(request.GetCountedInputIds()) > 0 && (!ofASummary || request.GetTurnError() == nil) {
		return status.Error(codes.InvalidArgument, "counted inputs belong to a summary request end that ends its turn")
	}
	return runtimecontrol.ValidateCountedInputIDs(request.GetCountedInputIds())
}

func requestEndUsage(usage *agentcontrollerv1.RequestUsage) (runtimecontrol.Usage, string, error) {
	if usage == nil {
		usage = &agentcontrollerv1.RequestUsage{}
	}
	counts := []int64{usage.GetInputTokens(), usage.GetOutputTokens()}
	for _, value := range []*int64{usage.InputUncachedTokens, usage.CacheReadInputTokens, usage.CacheCreationInputTokens, usage.ReasoningOutputTokens, usage.TotalTokens} {
		if value != nil {
			counts = append(counts, *value)
		}
	}
	for _, count := range counts {
		if count < 0 {
			return runtimecontrol.Usage{}, "", status.Error(codes.InvalidArgument, "usage counters must be nonnegative integers")
		}
	}
	inputTotal := usage.GetInputTokens()
	cached := optionalInt64Value(usage.CacheReadInputTokens) + optionalInt64Value(usage.CacheCreationInputTokens)
	inputUncached := inputTotal - cached
	if usage.InputUncachedTokens != nil {
		if usage.GetInputUncachedTokens()+cached != inputTotal {
			return runtimecontrol.Usage{}, "", status.Error(codes.InvalidArgument, "usage input token arithmetic is invalid")
		}
		inputUncached = usage.GetInputUncachedTokens()
	}
	if inputUncached < 0 {
		return runtimecontrol.Usage{}, "", status.Error(codes.InvalidArgument, "usage input token arithmetic is invalid")
	}
	outputTotal := usage.GetOutputTokens()
	if optionalInt64Value(usage.ReasoningOutputTokens) > outputTotal {
		return runtimecontrol.Usage{}, "", status.Error(codes.InvalidArgument, "usage output token arithmetic is invalid")
	}
	total := inputTotal + outputTotal
	if usage.TotalTokens != nil && usage.GetTotalTokens() != total {
		return runtimecontrol.Usage{}, "", status.Error(codes.InvalidArgument, "usage total token arithmetic is invalid")
	}
	providerUsageJSON := usage.GetProviderUsageJson()
	if providerUsageJSON != "" && !json.Valid([]byte(providerUsageJSON)) {
		return runtimecontrol.Usage{}, "", status.Error(codes.InvalidArgument, "provider usage must be JSON")
	}
	return runtimecontrol.Usage{
		InputTotal:      inputTotal,
		InputUncached:   inputUncached,
		InputCacheRead:  usage.CacheReadInputTokens,
		InputCacheWrite: usage.CacheCreationInputTokens,
		OutputTotal:     outputTotal,
		OutputReasoning: usage.ReasoningOutputTokens,
		Total:           &total,
	}, providerUsageJSON, nil
}

func requestEndUsageDeclaration(usage runtimecontrol.Usage, providerUsageJSON string) map[string]any {
	return map[string]any{
		"input_tokens":                usage.InputTotal,
		"input_uncached_tokens":       usage.InputUncached,
		"cache_read_input_tokens":     usage.InputCacheRead,
		"cache_creation_input_tokens": usage.InputCacheWrite,
		"output_tokens":               usage.OutputTotal,
		"reasoning_output_tokens":     usage.OutputReasoning,
		"total_tokens":                usage.Total,
		"provider_usage_json":         nullableDeclarationString(providerUsageJSON),
	}
}

func (s *PostgreSQLStore) FinishIdle(ctx context.Context, request *agentcontrollerv1.FinishIdleRequest) (*agentcontrollerv1.FinishIdleResponse, error) {
	if request.GetRunId() == "" {
		return nil, status.Error(codes.InvalidArgument, "run id is required")
	}
	stopReason := runtimecontrol.DefaultString(request.GetStopReason().GetType(), runtimecontrol.StopReasonEndTurn)
	stopReasonEventIDs := request.GetStopReason().GetEventIds()
	switch stopReason {
	case runtimecontrol.StopReasonEndTurn, runtimecontrol.StopReasonRetriesExhausted:
		if len(stopReasonEventIDs) > 0 {
			return nil, status.Error(codes.InvalidArgument, "only requires_action names waiting calls")
		}
	case runtimecontrol.StopReasonRequiresAction:
		if len(stopReasonEventIDs) == 0 {
			return nil, status.Error(codes.InvalidArgument, "requires_action names no waiting call")
		}
	default:
		return nil, status.Error(codes.InvalidArgument, "idle stop reason is invalid")
	}
	stopReasonJSON, err := runtimecontrol.StopReasonJSON(stopReason, stopReasonEventIDs)
	if err != nil {
		return nil, err
	}
	const sourceKind = "run"
	key := request.GetRunId()
	declarationDigest, err := finishIdleDeclarationDigest(request, stopReasonJSON)
	if err != nil {
		return nil, err
	}
	now := s.now()
	var (
		facts     finishIdleDurableFacts
		duplicate bool
	)
	err = s.withScopeTx(ctx, request.GetScope(), "runtimeapi.finish_idle", func(tx *dbconnect.Tx) error {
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
		if existing, ok, err := readRuntimeAPIDeclarationOperationTx(
			ctx,
			tx,
			request.GetScope(),
			runtimeAPIOpFinishIdle,
			sourceKind,
			key,
		); err != nil {
			return err
		} else if ok {
			if existing.DeclarationDigest == "" || existing.ReceiptJSON == "" {
				return status.Error(codes.FailedPrecondition, "stored finish idle result is invalid")
			}
			if existing.DeclarationDigest != declarationDigest {
				return status.Error(codes.AlreadyExists, "finish idle idempotency conflict")
			}
			if err := json.Unmarshal([]byte(existing.ReceiptJSON), &facts); err != nil || facts.IdleEventID == "" {
				return status.Error(codes.FailedPrecondition, "stored finish idle result is invalid")
			}
			duplicate = true
			return nil
		}
		if err := proof.requireCurrent(tx); err != nil {
			return err
		}
		threadScope, err := runtimecontrol.LockThreadMutationRowTx(ctx, tx, request.GetScope())
		if err != nil {
			return err
		}
		thread, err := runtimecontrol.LockThreadRowTx(ctx, tx, request.GetScope())
		if err != nil {
			return err
		}
		if thread.RunID != key {
			return status.Error(codes.FailedPrecondition, "run is not open")
		}
		if threadScope.Role != "subagent" && request.CompletionMailText != nil {
			return status.Error(codes.InvalidArgument, "completion mail is only valid for a sub-agent thread")
		}
		var eventID string
		if thread.HasTurnError() && stopReason != runtimecontrol.StopReasonRequiresAction {
			closing, err := runtimecontrol.WriteTurnClosingTx(ctx, tx, request.GetScope(), key, s.SessionIdleCleanup, now)
			if err != nil {
				return err
			}
			eventID = closing.IdleEventID
		} else {
			eventID, err = runtimecontrol.WriteThreadIdleTx(ctx, tx, runtimecontrol.ThreadIdle{
				Scope: request.GetScope(), Thread: thread, StopReason: stopReason, EventIDs: stopReasonEventIDs,
				RuntimeWriteID: key, SessionIdle: s.SessionIdleCleanup, Now: now,
			})
			if err != nil {
				return err
			}
		}
		if threadScope.Role == "main" {
			if err := updateRuntimeStatusBindingTx(ctx, tx, request.GetScope(), now); err != nil {
				return err
			}
		}
		facts = finishIdleDurableFacts{IdleEventID: eventID}
		if request.CompletionMailText != nil {
			if _, err := appendDeclaredCompletionMailTx(
				ctx,
				tx,
				request.GetScope(),
				threadScope,
				key,
				request.GetCompletionMailText(),
				now,
			); err != nil {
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
			runtimeAPIOpFinishIdle,
			sourceKind,
			key,
			declarationDigest,
			resultJSON,
			now,
		)
	})
	if err != nil {
		return nil, err
	}
	logRuntimeDeclaration(
		s.Logger,
		request.GetScope(),
		runtimeAPIOpFinishIdle,
		sourceKind,
		key,
		declarationDigest,
		duplicate,
		heldBindingObservation(request.GetScope()),
	)
	if facts.IdleEventID == "" {
		return nil, status.Error(codes.FailedPrecondition, "finish idle result is invalid")
	}
	if duplicate {
		return &agentcontrollerv1.FinishIdleResponse{Outcome: &agentcontrollerv1.FinishIdleResponse_Duplicate{Duplicate: &agentcontrollerv1.FinishIdleDuplicate{IdleEventId: facts.IdleEventID}}}, nil
	}
	return &agentcontrollerv1.FinishIdleResponse{Outcome: &agentcontrollerv1.FinishIdleResponse_Committed{Committed: &agentcontrollerv1.FinishIdleCommitted{IdleEventId: facts.IdleEventID}}}, nil
}

func (s *PostgreSQLStore) CommitRuntimeTermination(ctx context.Context, request *agentcontrollerv1.CommitRuntimeTerminationRequest) (*agentcontrollerv1.CommitRuntimeTerminationResponse, error) {
	if request.GetRuntimeWriteId() == "" {
		return nil, status.Error(codes.InvalidArgument, "runtime write id is required")
	}
	failure, failureJSON, err := parseRuntimeTerminationFailure(request.GetFailure())
	if err != nil {
		return nil, err
	}
	requestHash, err := runtimeTerminationRequestHash(request, failureJSON)
	if err != nil {
		return nil, err
	}
	now := s.now()
	var (
		result             runtimecontrol.RuntimeTerminationResult
		duplicate          bool
		custodyTransitions runtimecontrol.RuntimeTerminationCustodyTransitions
	)
	if err := s.withScopeTx(ctx, request.GetScope(), "runtimeapi.commit_runtime_termination", func(tx *dbconnect.Tx) error {
		if err := runtimecontrol.LockRuntimeMutationSessionTx(ctx, tx, request.GetScope().GetWorkspaceId(), request.GetScope().GetSessionId()); err != nil {
			return err
		}
		if err := verifyRuntimeDeclarationCaller(ctx, request.GetScope()); err != nil {
			return err
		}
		if existing, ok, err := readRuntimeAPIOperationTx(ctx, tx, request.GetScope(), runtimeAPIOpCommitRuntimeTermination, request.GetRuntimeWriteId()); err != nil {
			return err
		} else if ok {
			if existing.RequestHash != requestHash {
				return status.Error(codes.AlreadyExists, "runtime termination idempotency conflict")
			}
			if err := json.Unmarshal([]byte(existing.ResultJSON), &result); err != nil || result.FailureEventID == "" || result.CloseoutEventID == "" {
				return status.Error(codes.FailedPrecondition, "runtime termination result is invalid")
			}
			duplicate = true
			return nil
		}
		if err := verifyRuntimeSessionNonTerminalTx(ctx, tx, request.GetScope()); err != nil {
			return err
		}
		if err := verifyRuntimeBindingTx(ctx, tx, request.GetScope()); err != nil {
			return err
		}
		var terminatingRole string
		if err := tx.QueryRow(ctx,
			`SELECT role FROM session_threads
			  WHERE workspace_id=$1 AND session_id=$2 AND id=$3`,
			request.GetScope().GetWorkspaceId(),
			request.GetScope().GetSessionId(),
			request.GetScope().GetSessionThreadId(),
		).Scan(&terminatingRole); err != nil {
			return err
		}
		queueThreadIDs := []string{request.GetScope().GetSessionThreadId()}
		if terminatingRole == "main" {
			queueThreadIDs = nil
		}
		if err := runtimecontrol.LockActiveInputsTx(
			ctx, tx, request.GetScope().GetWorkspaceId(), request.GetScope().GetSessionId(), queueThreadIDs,
		); err != nil {
			return err
		}
		threadScope, err := runtimecontrol.LockThreadMutationRowTx(ctx, tx, request.GetScope())
		if err != nil {
			return err
		}
		if threadScope.Role != terminatingRole {
			return status.Error(codes.FailedPrecondition, "runtime termination Thread role changed during arbitration")
		}
		result, custodyTransitions, err = runtimecontrol.SettleRuntimeTerminationTx(
			ctx, tx, request.GetScope(), threadScope, request.GetRuntimeWriteId(), failure, failureJSON, s.SessionIdleCleanup, now,
		)
		if err != nil {
			return err
		}
		duplicate = result.Repeated
		resultJSON, err := runtimecontrol.MarshalJSON(result)
		if err != nil {
			return err
		}
		return runtimecontrol.InsertOperationTx(ctx, tx, request.GetScope(), runtimecontrol.OperationInsert{
			Operation: runtimeAPIOpCommitRuntimeTermination, SourceKind: runtimeAPIOpCommitRuntimeTermination,
			IdempotencyKey: request.GetRuntimeWriteId(), RequestHash: requestHash, AckStatus: runtimecontrol.AckCommitted,
			RuntimeWriteID: sql.NullString{String: request.GetRuntimeWriteId(), Valid: true}, ResultJSON: resultJSON, Now: now,
		})
	}); err != nil {
		if runtimecontrol.IsScopeSupersededError(err) {
			return &agentcontrollerv1.CommitRuntimeTerminationResponse{Outcome: &agentcontrollerv1.CommitRuntimeTerminationResponse_Stale{Stale: &agentcontrollerv1.RuntimeTerminationStale{}}}, nil
		}
		return nil, err
	}
	runtimecontrol.LogRuntimeInputCustodyTransition(s.Logger, runtimecontrol.AgentControllerName, request.GetScope(), "accepted_to_cancelled", custodyTransitions.Accepted)
	runtimecontrol.LogRuntimeInputCustodyTransition(s.Logger, runtimecontrol.AgentControllerName, request.GetScope(), "parked_to_cancelled", custodyTransitions.Parked)
	if duplicate {
		return &agentcontrollerv1.CommitRuntimeTerminationResponse{Outcome: &agentcontrollerv1.CommitRuntimeTerminationResponse_Duplicate{Duplicate: &agentcontrollerv1.RuntimeTerminationDuplicate{
			FailureEventId: result.FailureEventID, CloseoutEventId: result.CloseoutEventID,
		}}}, nil
	}
	return &agentcontrollerv1.CommitRuntimeTerminationResponse{Outcome: &agentcontrollerv1.CommitRuntimeTerminationResponse_Committed{Committed: &agentcontrollerv1.RuntimeTerminationCommitted{
		FailureEventId: result.FailureEventID, CloseoutEventId: result.CloseoutEventID,
	}}}, nil
}

type requestEndDispositionResult struct {
	Status            string `json:"status"`
	DenialReason      string `json:"denial_reason,omitempty"`
	Attempt           int32  `json:"attempt,omitempty"`
	EffectiveDeadline string `json:"effective_deadline,omitempty"`
}

type createChildThreadResult struct {
	ChildThreadID string `json:"child_thread_id"`
}

func validateRequestEndErrorKind(request *agentcontrollerv1.WriteRequestEndRequest) error {
	errorKind := request.GetErrorKind()
	if !request.GetIsError() {
		if errorKind != "" {
			return status.Error(codes.InvalidArgument, "error_kind requires is_error")
		}
		return nil
	}
	switch errorKind {
	case "provider_error", "context_overflow", "gateway_stream_error", "gateway_protocol_error", "runtime_interrupted", "runtime_persistence_error", "runtime_semantic_error", "runtime_lost":
		return nil
	case "":
		return status.Error(codes.InvalidArgument, "error_kind is required for request errors")
	default:
		return status.Error(codes.InvalidArgument, "error_kind is invalid")
	}
}

type normalizedRequestEndReschedule struct {
	Attempt  int32
	Deadline time.Time
	Backoff  time.Duration
}

func normalizeRequestEndReschedule(request *agentcontrollerv1.WriteRequestEndRequest, requestKind string) (*normalizedRequestEndReschedule, error) {
	reschedule := request.GetReschedule()
	if reschedule == nil {
		return nil, nil
	}
	if !request.GetIsError() {
		return nil, status.Error(codes.InvalidArgument, "request end reschedule requires an error close")
	}
	if requestKind == runtimecontrol.RequestKindApprovalReviewer {
		return nil, status.Error(codes.InvalidArgument, "approval reviewer requests cannot be rescheduled")
	}
	if reschedule.GetAttempt() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "reschedule attempt must be positive")
	}
	if reschedule.GetBackoffMs() < 0 {
		return nil, status.Error(codes.InvalidArgument, "reschedule backoff must be non-negative")
	}
	deadline, err := time.Parse(time.RFC3339Nano, reschedule.GetDeadline())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, "reschedule deadline must be RFC3339")
	}
	backoff := time.Duration(reschedule.GetBackoffMs()) * time.Millisecond
	if reschedule.GetBackoffMs() > int64(maxRescheduleBackoff/time.Millisecond) {
		backoff = maxRescheduleBackoff
	}
	return &normalizedRequestEndReschedule{
		Attempt:  reschedule.GetAttempt(),
		Deadline: deadline.UTC(),
		Backoff:  backoff,
	}, nil
}

func effectiveRequestEndRescheduleDeadline(now time.Time, reschedule *normalizedRequestEndReschedule) time.Time {
	maximum := now.Add(maxRescheduleBackoff)
	backoffDeadline := now.Add(reschedule.Backoff)
	effective := reschedule.Deadline
	if maximum.Before(effective) {
		effective = maximum
	}
	if backoffDeadline.Before(effective) {
		effective = backoffDeadline
	}
	if effective.Before(now) {
		return now
	}
	return effective
}

func insertChildThreadIdleStatusEventTx(
	ctx context.Context,
	tx *dbconnect.Tx,
	scope *agentcontrollerv1.RuntimeScope,
	threadScope runtimecontrol.ThreadMutationScope,
	runtimeWriteID string,
	stopReasonJSON string,
	now time.Time,
) error {
	var existingEventID string
	err := tx.QueryRow(ctx,
		`SELECT event_id
		   FROM session_events
		  WHERE workspace_id = $1
		    AND session_id = $2
		    AND session_thread_id = $3
		    AND runtime_write_id = $4
		  LIMIT 1`,
		scope.GetWorkspaceId(),
		scope.GetSessionId(),
		scope.GetSessionThreadId(),
		runtimeWriteID,
	).Scan(&existingEventID)
	if err == nil {
		return nil
	}
	if !dbconnect.IsNoRows(err) {
		return err
	}
	payloadJSON, err := runtimecontrol.ThreadStatusPayloadJSON("session.thread_status_idle", scope, threadScope, stopReasonJSON)
	if err != nil {
		return err
	}
	visibility, sessionVisible := threadScope.PublicProjection("session.thread_status_idle")
	eventID := id.New("evt_")
	sequence, err := runtimecontrol.NextSessionEventSequenceTx(ctx, tx, scope)
	if err != nil {
		return err
	}
	_, err = sessioneventwrite.InsertInitialTx(ctx, tx, sessioneventwrite.InitialEvent{
		WorkspaceID: scope.GetWorkspaceId(), SessionID: scope.GetSessionId(), SessionThreadID: scope.GetSessionThreadId(),
		EventID: eventID, Sequence: sequence, Type: "session.thread_status_idle",
		PayloadJSON: payloadJSON, Visibility: visibility, SessionVisible: sessionVisible,
		RuntimeWriteID: runtimeWriteID, CreatedAt: now, ProcessedAt: &now,
	})
	return err
}

func optionalInt64Value(value *int64) int64 {
	if value == nil {
		return 0
	}
	return *value
}

func incrementSessionUsageJSON(current string, usage runtimecontrol.Usage) (string, error) {
	payload := make(map[string]any)
	if strings.TrimSpace(current) != "" {
		if err := json.Unmarshal([]byte(current), &payload); err != nil {
			return "", status.Error(codes.FailedPrecondition, "session usage projection is malformed")
		}
	}
	cacheCreation := make(map[string]any)
	if existing, ok := payload["cache_creation"].(map[string]any); ok {
		cacheCreation = existing
	}
	payload["request_count"] = jsonNumberAsInt64(payload["request_count"]) + 1
	payload["input_total_tokens"] = jsonNumberAsInt64(payload["input_total_tokens"]) + usage.InputTotal
	payload["input_uncached_tokens"] = jsonNumberAsInt64(payload["input_uncached_tokens"]) + usage.InputUncached
	payload["input_cache_read_tokens"] = jsonNumberAsInt64(payload["input_cache_read_tokens"]) + optionalInt64Value(usage.InputCacheRead)
	payload["input_cache_write_tokens"] = jsonNumberAsInt64(payload["input_cache_write_tokens"]) + optionalInt64Value(usage.InputCacheWrite)
	payload["output_total_tokens"] = jsonNumberAsInt64(payload["output_total_tokens"]) + usage.OutputTotal
	payload["output_reasoning_tokens"] = jsonNumberAsInt64(payload["output_reasoning_tokens"]) + optionalInt64Value(usage.OutputReasoning)
	payload["total_tokens"] = jsonNumberAsInt64(payload["total_tokens"]) + optionalInt64Value(usage.Total)
	payload["input_tokens"] = jsonNumberAsInt64(payload["input_tokens"]) + usage.InputTotal
	payload["output_tokens"] = jsonNumberAsInt64(payload["output_tokens"]) + usage.OutputTotal
	payload["cache_read_input_tokens"] = jsonNumberAsInt64(payload["cache_read_input_tokens"]) + optionalInt64Value(usage.InputCacheRead)
	cacheCreation["ephemeral_1h_input_tokens"] = jsonNumberAsInt64(cacheCreation["ephemeral_1h_input_tokens"]) + optionalInt64Value(usage.InputCacheWrite)
	if _, ok := cacheCreation["ephemeral_5m_input_tokens"]; !ok {
		cacheCreation["ephemeral_5m_input_tokens"] = int64(0)
	}
	payload["cache_creation"] = cacheCreation
	return runtimecontrol.MarshalJSON(payload)
}

func jsonNumberAsInt64(value any) int64 {
	switch typed := value.(type) {
	case int64:
		if typed < 0 {
			return 0
		}
		return typed
	case int:
		if typed < 0 {
			return 0
		}
		return int64(typed)
	case float64:
		if typed < 0 {
			return 0
		}
		return int64(typed)
	case json.Number:
		number, err := typed.Int64()
		if err != nil || number < 0 {
			return 0
		}
		return number
	default:
		return 0
	}
}
