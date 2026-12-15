package runtimeapistore

import (
	"context"
	"database/sql"
	"encoding/json"
	"time"
	"unicode/utf8"

	"github.com/tetral-ai/tetral/internal/runtimecontrol"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

const (
	maxApprovalReviewTextParts = 16
	maxApprovalReviewTextBytes = 2 * 1024 * 1024
)

func (s *PostgreSQLStore) CommitInputs(ctx context.Context, request *agentcontrollerv1.CommitInputsRequest) (response *agentcontrollerv1.CommitInputsResponse, resultErr error) {
	logStartedAt := time.Now()
	evidence := runtimeDeclarationRejectionEvidence{
		Kind:        "identity",
		Operation:   runtimecontrol.OperationCommitInputs,
		OperationID: request.GetRuntimeInputId(),
	}
	defer func() { logRuntimeDeclarationRejected(ctx, s.Logger, request.GetScope(), evidence, resultErr) }()
	if request.GetRuntimeInputId() == "" {
		return nil, status.Error(codes.InvalidArgument, "invalid commit inputs request")
	}
	evidence.Kind = "schema"
	if err := validateApprovalReviewText(request.GetApprovalReviewText()); err != nil {
		return nil, err
	}
	key := request.GetRuntimeInputId()
	now := s.now()
	var observation declarationApplicationObservation
	var inputKind string
	var declarationDigest string
	var duplicate bool
	var typedResult *commitInputsTypedResult
	var contextEntries []*agentcontrollerv1.LoadedEntry
	if err := s.withScopeTx(ctx, request.GetScope(), "runtimeapi.commit_inputs", func(tx *dbconnect.Tx) error {
		mutationCtx := ctx
		if err := runtimecontrol.LockRuntimeMutationSessionTx(ctx, tx, request.GetScope().GetWorkspaceId(), request.GetScope().GetSessionId()); err != nil {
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
		inputKind, err = commitInputKindTx(ctx, tx, request)
		if err != nil {
			evidence.Kind = "schema"
			return err
		}
		evidence.MessageOrPart = inputKind
		declarationDigest, err = commitInputsDeclarationDigest(request, inputKind)
		if err != nil {
			return err
		}
		evidence.Kind = "canonicality"
		evidence.Kind = "transaction"
		if existing, ok, err := readRuntimeAPIDeclarationOperationTx(
			ctx,
			tx,
			request.GetScope(),
			runtimecontrol.OperationCommitInputs,
			inputKind,
			key,
		); err != nil {
			return err
		} else if ok {
			if existing.DeclarationDigest == "" || existing.ReceiptJSON == "" {
				return status.Error(codes.FailedPrecondition, "commit inputs replay facts are invalid")
			}
			if existing.DeclarationDigest != declarationDigest {
				return status.Error(codes.AlreadyExists, "commit inputs idempotency conflict")
			}
			typedResult, err = unmarshalCommitInputsReplay(inputKind, existing.ReceiptJSON)
			if err != nil {
				return err
			}
			duplicate = true
			if contextEntries, err = committedContextEntriesTx(ctx, tx, request.GetScope(), typedResult.assignedContextSequences); err != nil {
				return err
			}
			observation, err = declarationApplicationObservationTx(ctx, tx, request.GetScope())
			return err
		}
		if err := proof.requireCurrent(tx); err != nil {
			return err
		}
		if inputKind == "interrupt_control" {
			if err := runtimecontrol.ValidateInterruptRefTx(ctx, tx, request.GetScope(), key, request.GetInterruptRef()); err != nil {
				return err
			}
			mutationCtx = runtimecontrol.WithInterruptCloseout(ctx, request.GetScope().GetWorkspaceId(), request.GetScope().GetSessionId(), request.GetScope().GetSessionThreadId(), key)
		} else if request.GetInterruptRef() != nil {
			return status.Error(codes.InvalidArgument, "interrupt delivery authority is not valid for ordinary input")
		}
		threadScope, err := runtimecontrol.LockThreadMutationTx(mutationCtx, tx, request.GetScope())
		if err != nil {
			return err
		}
		evidence.ThreadRole = threadScope.Role
		if inputKind == "approval_review" && (threadScope.Role != "approval_reviewer" || threadScope.Visibility != "internal") {
			evidence.Kind = "lineage"
		}
		typedResult, err = commitInputDeclarationTx(mutationCtx, tx, request, inputKind, key, s.SessionIdleCleanup, now)
		if err != nil {
			return err
		}
		resultJSON, err := marshalCommitInputsReplay(inputKind, typedResult)
		if err != nil {
			return err
		}
		if err := insertRuntimeAPIDeclarationOperationTx(
			ctx,
			tx,
			request.GetScope(),
			runtimecontrol.OperationCommitInputs,
			inputKind,
			key,
			declarationDigest,
			resultJSON,
			now,
		); err != nil {
			return err
		}
		if contextEntries, err = committedContextEntriesTx(ctx, tx, request.GetScope(), typedResult.assignedContextSequences); err != nil {
			return err
		}
		observation, err = declarationApplicationObservationTx(ctx, tx, request.GetScope())
		return err
	}); err != nil {
		if runtimecontrol.IsThreadInterruptBarrierStaleError(err) {
			return &agentcontrollerv1.CommitInputsResponse{Outcome: &agentcontrollerv1.CommitInputsResponse_BarrierStale{BarrierStale: &agentcontrollerv1.CommitInputsBarrierStale{}}}, nil
		}
		if runtimecontrol.IsScopeSupersededError(err) && status.Code(err) == codes.FailedPrecondition {
			return &agentcontrollerv1.CommitInputsResponse{Outcome: &agentcontrollerv1.CommitInputsResponse_Stale{Stale: &agentcontrollerv1.CommitInputsStale{}}}, nil
		}
		return nil, err
	}
	logRuntimeDeclaration(
		s.Logger,
		request.GetScope(),
		runtimecontrol.OperationCommitInputs,
		inputKind,
		key,
		declarationDigest,
		duplicate,
		observation,
	)
	if inputKind == "interrupt_control" && typedResult != nil {
		event := "thread_interrupt_completed"
		if !observation.Current {
			event = "thread_interrupt_stale"
		}
		s.logCommittedThreadInterrupt(ctx, request, event, len(typedResult.interruptToolResults), time.Since(logStartedAt).Milliseconds())
	}
	if !observation.Current {
		return &agentcontrollerv1.CommitInputsResponse{Outcome: &agentcontrollerv1.CommitInputsResponse_Stale{Stale: &agentcontrollerv1.CommitInputsStale{}}}, nil
	}
	if typedResult == nil {
		return nil, status.Error(codes.Internal, "commit inputs result is unavailable")
	}
	committed := commitInputsCommittedResult(inputKind, typedResult)
	if applied := committed.GetContext(); applied != nil {
		applied.CommittedEntries = contextEntries
	}
	whole := &agentcontrollerv1.CommitInputsResponse{Outcome: &agentcontrollerv1.CommitInputsResponse_Committed{
		Committed: committed,
	}}
	if proto.Size(whole) <= s.loadAnswerLimitBytes {
		return whole, nil
	}
	continuation, err := s.commitReceiptContinuation(request.GetScope(), key, inputKind, 0)
	if err != nil {
		return nil, err
	}
	return &agentcontrollerv1.CommitInputsResponse{Outcome: &agentcontrollerv1.CommitInputsResponse_Committed{Committed: &agentcontrollerv1.CommitInputsCommitted{
		Application: &agentcontrollerv1.CommitInputsCommitted_ReceiptContinuation{ReceiptContinuation: continuation},
	}}}, nil
}

func validateApprovalReviewText(text []string) error {
	if len(text) > maxApprovalReviewTextParts {
		return status.Error(codes.InvalidArgument, "approval review content exceeds part count limit")
	}
	aggregateBytes := 0
	for _, part := range text {
		if !utf8.ValidString(part) {
			return status.Error(codes.InvalidArgument, "approval review content must be valid UTF-8")
		}
		aggregateBytes += len(part)
		if aggregateBytes > maxApprovalReviewTextBytes {
			return status.Error(codes.InvalidArgument, "approval review content exceeds aggregate byte limit")
		}
	}
	return nil
}

func undeliverableBecause(mailbox runtimecontrol.MailboxRow, found bool) string {
	switch {
	case !found:
		return "it is not stored"
	case mailbox.Status != "queued":
		return "it is " + mailbox.Status + " under another binding"
	case mailbox.BindingID.Valid:
		return "it is queued under a binding"
	case !mailbox.RunID.Valid:
		return "it is queued and no run took it"
	default:
		return "it is queued for a run that is not the thread's open run"
	}
}

func commitInputDeclarationTx(
	ctx context.Context,
	tx *dbconnect.Tx,
	request *agentcontrollerv1.CommitInputsRequest,
	inputKind string,
	key string,
	sessionIdle time.Duration,
	now time.Time,
) (*commitInputsTypedResult, error) {
	scope := request.GetScope()
	mailbox, ok, err := runtimecontrol.LockMailboxRowTx(ctx, tx, scope.GetWorkspaceId(), scope.GetSessionId(), key)
	if err != nil {
		return nil, err
	}
	binding := scope.GetBinding()
	boundHere := ok && mailbox.BindingID.String == binding.GetBindingId() && mailbox.BindingGeneration.Int64 == binding.GetBindingGeneration() &&
		mailbox.TargetRuntimeID.String == binding.GetTargetRuntimeId() && (mailbox.Status == "delivering" || mailbox.Status == "accepted" || mailbox.Status == "committed")
	heldByRun := false
	if ok && !boundHere && mailbox.Status == "queued" && !mailbox.BindingID.Valid && mailbox.RunID.Valid {
		runID, err := runtimecontrol.ThreadRunIDTx(ctx, tx, scope)
		if err != nil {
			return nil, err
		}
		heldByRun = runID != "" && runID == mailbox.RunID.String
	}
	if ok && mailbox.Status == "cancelled" {
		return nil, runtimecontrol.ErrRuntimeInputVoided
	}
	if !boundHere && !heldByRun {
		return nil, status.Error(codes.FailedPrecondition, "runtime input is not deliverable: "+undeliverableBecause(mailbox, ok))
	}
	if mailbox.SessionThreadID != scope.GetSessionThreadId() || mailbox.InputKind != inputKind {
		return nil, status.Error(codes.AlreadyExists, "commit inputs target conflicts with runtime inbox")
	}
	if mailbox.Status == "committed" {
		return nil, status.Error(codes.FailedPrecondition, "committed runtime input is missing idempotency state")
	}
	switch inputKind {
	case "interrupt_control":
		return commitInterruptInputTx(ctx, tx, scope, mailbox, sessionIdle, now)
	case "approval_review":
		if err := requireApprovalReviewerInputTargetTx(ctx, tx, scope); err != nil {
			return nil, err
		}
		contentJSON, err := approvalReviewContentJSON(request.GetApprovalReviewText())
		if err != nil {
			return nil, err
		}
		if err := runtimecontrol.StoreApprovalReviewContentTx(ctx, tx, scope.GetWorkspaceId(), scope.GetSessionId(), key, contentJSON, now); err != nil {
			return nil, err
		}
		mailbox.ContentJSON = sql.NullString{String: contentJSON, Valid: true}
	case "agent_mail":
		if err := runtimecontrol.RequireAgentMailInputTargetTx(ctx, tx, scope); err != nil {
			return nil, err
		}
	}
	committed, err := runtimecontrol.CommitInputTx(ctx, tx, scope, mailbox, now)
	if err != nil {
		return nil, err
	}
	return &commitInputsTypedResult{assignedContextSequences: committed.Sequences}, nil
}

func commitInterruptInputTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, mailbox runtimecontrol.MailboxRow, sessionIdle time.Duration, now time.Time) (*commitInputsTypedResult, error) {
	if err := cancelAcceptedApprovalReviewInputsTx(ctx, tx, scope, now); err != nil {
		return nil, err
	}
	result := &commitInputsTypedResult{}
	commit, err := runtimecontrol.CommitInterruptTx(ctx, tx, scope, mailbox, func(waiting bool) error {
		var err error
		result.interruptToolResults, result.scriptNotices, err = settleInterruptedThreadToolsTx(ctx, tx, scope, mailbox.RuntimeInputID, waiting, now)
		return err
	}, sessionIdle, now)
	if err != nil {
		return nil, err
	}
	result.cancelledRuntimeInputIDs = commit.CancelledRuntimeInputIDs
	result.threadClosed = commit.ThreadClosed
	sequences := make([]int64, 0)
	for _, input := range commit.CommittedInputs {
		sequences = append(sequences, input.Sequences...)
	}
	if len(sequences) != 0 {
		if result.committedEntries, err = loadThreadEntriesTx(ctx, tx, scope, sequences); err != nil {
			return nil, err
		}
	}
	if err := runtimecontrol.EnsureIdleCleanupScheduledTx(ctx, tx, scope.GetWorkspaceId(), scope.GetSessionId(), sessionIdle, now); err != nil {
		return nil, err
	}
	return result, nil
}

func approvalReviewContentJSON(texts []string) (string, error) {
	items := make([]json.RawMessage, 0, len(texts))
	for _, text := range texts {
		encoded, err := json.Marshal(text)
		if err != nil {
			return "", err
		}
		items = append(items, encoded)
	}
	return runtimecontrol.InputContentJSON(items...)
}

func cancelAcceptedApprovalReviewInputsTx(
	ctx context.Context,
	tx *dbconnect.Tx,
	scope *agentcontrollerv1.RuntimeScope,
	now time.Time,
) error {
	return runtimecontrol.CancelAcceptedApprovalReviewInputsTx(ctx, tx, scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), now)
}

func commitInputsKindUsesRuntimeInbox(inputKind string) bool {
	switch inputKind {
	case "messages", "interrupt_control", "tool_confirmation", "custom_tool_result", "agent_mail", "approval_review", "rejection":
		return true
	default:
		return false
	}
}

func commitInputKindTx(ctx context.Context, tx *dbconnect.Tx, request *agentcontrollerv1.CommitInputsRequest) (string, error) {
	var inputKind string
	err := tx.QueryRow(ctx, `SELECT input_kind FROM session_runtime_inbox
		WHERE workspace_id=$1 AND session_id=$2 AND runtime_input_id=$3 FOR UPDATE`,
		request.GetScope().GetWorkspaceId(), request.GetScope().GetSessionId(), request.GetRuntimeInputId(),
	).Scan(&inputKind)
	if dbconnect.IsNoRows(err) {
		return "", status.Error(codes.FailedPrecondition, "runtime input is not deliverable")
	}
	if err != nil {
		return "", err
	}
	if inputKind == "approval_review" {
		if len(request.GetApprovalReviewText()) == 0 {
			return "", status.Error(codes.InvalidArgument, "approval review content is required")
		}
	} else if len(request.GetApprovalReviewText()) != 0 {
		return "", status.Error(codes.InvalidArgument, "approval review content is not valid for Inbox input")
	}
	if !commitInputsKindUsesRuntimeInbox(inputKind) {
		return "", status.Error(codes.FailedPrecondition, "runtime input kind is not committable")
	}
	return inputKind, nil
}

type commitInputsTypedResult struct {
	assignedContextSequences []int64
	interruptToolResults     []*agentcontrollerv1.RuntimeInterruptToolResult
	scriptNotices            []*agentcontrollerv1.ScriptNotice
	cancelledRuntimeInputIDs []string
	committedEntries         []*agentcontrollerv1.LoadedEntry
	threadClosed             bool
}

func committedContextEntriesTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, sequences []int64) ([]*agentcontrollerv1.LoadedEntry, error) {
	if len(sequences) == 0 {
		return nil, nil
	}
	entries, err := loadThreadEntriesTx(ctx, tx, scope, sequences)
	if err != nil {
		return nil, err
	}
	if len(entries) != len(sequences) {
		return nil, status.Error(codes.FailedPrecondition, "a committed input's entries are gone")
	}
	return entries, nil
}

func marshalCommitInputsReplay(inputKind string, result *commitInputsTypedResult) (string, error) {
	encoded, err := protojson.Marshal(commitInputsCommittedResult(inputKind, result))
	if err != nil {
		return "", err
	}
	return string(encoded), nil
}

func unmarshalCommitInputsReplay(inputKind string, raw string) (*commitInputsTypedResult, error) {
	committed := &agentcontrollerv1.CommitInputsCommitted{}
	if raw == "" || protojson.Unmarshal([]byte(raw), committed) != nil {
		return nil, status.Error(codes.FailedPrecondition, "commit inputs replay facts are invalid")
	}
	result := &commitInputsTypedResult{}
	switch application := committed.GetApplication().(type) {
	case *agentcontrollerv1.CommitInputsCommitted_Context:
		if inputKind == "interrupt_control" || application.Context == nil {
			return nil, status.Error(codes.FailedPrecondition, "commit inputs replay facts are invalid")
		}
		for _, sequence := range application.Context.GetAssignedContextSequences() {
			if sequence <= 0 {
				return nil, status.Error(codes.FailedPrecondition, "commit inputs replay facts are invalid")
			}
		}
		result.assignedContextSequences = append([]int64(nil), application.Context.GetAssignedContextSequences()...)
	case *agentcontrollerv1.CommitInputsCommitted_Interrupt:
		if inputKind != "interrupt_control" || application.Interrupt == nil {
			return nil, status.Error(codes.FailedPrecondition, "commit inputs replay facts are invalid")
		}
		for _, toolResult := range application.Interrupt.GetInterruptToolResults() {
			if toolResult == nil || toolResult.GetToolUseEventId() == "" {
				return nil, status.Error(codes.FailedPrecondition, "commit inputs replay facts are invalid")
			}
			if toolResult.GetResult().GetModelToolCallId() == "" || toolResult.GetResult().GetOutputJson() == "" {
				return nil, status.Error(codes.FailedPrecondition, "commit inputs replay facts are invalid")
			}
		}
		result.interruptToolResults = append([]*agentcontrollerv1.RuntimeInterruptToolResult(nil), application.Interrupt.GetInterruptToolResults()...)
		result.scriptNotices = append([]*agentcontrollerv1.ScriptNotice(nil), application.Interrupt.GetScriptNotices()...)
		result.cancelledRuntimeInputIDs = append([]string(nil), application.Interrupt.GetCancelledRuntimeInputIds()...)
		result.committedEntries = append([]*agentcontrollerv1.LoadedEntry(nil), application.Interrupt.GetCommittedEntries()...)
		result.threadClosed = application.Interrupt.GetThreadClosed()
	default:
		return nil, status.Error(codes.FailedPrecondition, "commit inputs replay facts are invalid")
	}
	return result, nil
}

func commitInputsCommittedResult(inputKind string, result *commitInputsTypedResult) *agentcontrollerv1.CommitInputsCommitted {
	if inputKind == "interrupt_control" {
		return &agentcontrollerv1.CommitInputsCommitted{Application: &agentcontrollerv1.CommitInputsCommitted_Interrupt{
			Interrupt: &agentcontrollerv1.CommitInputsInterruptApplication{
				InterruptToolResults:     result.interruptToolResults,
				ScriptNotices:            result.scriptNotices,
				CancelledRuntimeInputIds: result.cancelledRuntimeInputIDs,
				CommittedEntries:         result.committedEntries,
				ThreadClosed:             result.threadClosed,
			},
		}}
	}
	return &agentcontrollerv1.CommitInputsCommitted{Application: &agentcontrollerv1.CommitInputsCommitted_Context{
		Context: &agentcontrollerv1.CommitInputsContextApplication{
			AssignedContextSequences: result.assignedContextSequences,
		},
	}}
}

func requireApprovalReviewerInputTargetTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope) error {
	threadScope, err := runtimecontrol.LockThreadMutationTx(ctx, tx, scope)
	if err != nil {
		return err
	}
	if threadScope.Role != "approval_reviewer" || threadScope.Visibility != "internal" {
		return status.Error(codes.FailedPrecondition, "approval review input must target an internal reviewer thread")
	}
	return nil
}
