package agentruntimebridge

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

	"github.com/tetral-ai/tetral/internal/dbconnect"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
)

const (
	maxApprovalReviewTextParts = 16
	maxApprovalReviewTextBytes = 2 * 1024 * 1024
)

// This file owns the Bridge inputs protocol-family boundary.

func (s *PostgreSQLBridgeAPIStore) CommitInputs(ctx context.Context, request *bridgev1.CommitInputsRequest) (response *bridgev1.CommitInputsResponse, resultErr error) {
	logStartedAt := time.Now()
	evidence := runtimeDeclarationRejectionEvidence{
		Kind:        "identity",
		Operation:   runtimecontrol.OperationCommitInputs,
		OperationID: request.GetRuntimeInputId(),
	}
	defer func() { logRuntimeDeclarationRejected(s.Logger, request.GetScope(), evidence, resultErr) }()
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
	if err := s.withScopeTx(ctx, request.GetScope(), "agentruntimebridge.commit_inputs", func(tx *dbconnect.Tx) error {
		mutationCtx := ctx
		// Session authority precedes ordinary replay. Exact input receipts may replay
		// only while the declaring binding remains current and nonterminal.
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
		if existing, ok, err := readBridgeDeclarationOperationTx(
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
			observation, err = declarationApplicationObservationTx(ctx, tx, request.GetScope())
			return err
		}
		if err := proof.requireCurrent(tx); err != nil {
			return err
		}
		if inputKind == "interrupt_control" {
			if err := runtimecontrol.ValidateInterruptLeaseRefTx(ctx, tx, request.GetScope(), key, request.GetInterruptLeaseRef()); err != nil {
				return err
			}
			mutationCtx = runtimecontrol.WithInterruptCloseout(ctx, request.GetScope().GetWorkspaceId(), request.GetScope().GetSessionId(), request.GetScope().GetSessionThreadId(), key)
		} else if request.GetInterruptLeaseRef() != nil {
			return status.Error(codes.InvalidArgument, "interrupt lease authority is not valid for ordinary input")
		} else if err := runtimecontrol.RequireThreadInputDeliveryAllowedTx(ctx, tx, request.GetScope()); err != nil {
			return err
		}
		threadScope, err := runtimecontrol.LockThreadMutationTx(mutationCtx, tx, request.GetScope())
		if err != nil {
			return err
		}
		evidence.ThreadRole = threadScope.Role
		if inputKind == "approval_review" && (threadScope.Role != "approval_reviewer" || threadScope.Visibility != "internal") {
			evidence.Kind = "lineage"
		}
		typedResult, err = commitInputDeclarationTx(mutationCtx, tx, request, inputKind, key, now)
		if err != nil {
			return err
		}
		resultJSON, err := marshalCommitInputsReplay(inputKind, typedResult)
		if err != nil {
			return err
		}
		if err := insertBridgeDeclarationOperationTx(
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
		observation, err = declarationApplicationObservationTx(ctx, tx, request.GetScope())
		return err
	}); err != nil {
		if runtimecontrol.IsThreadInterruptBarrierStaleError(err) {
			return &bridgev1.CommitInputsResponse{Outcome: &bridgev1.CommitInputsResponse_BarrierStale{BarrierStale: &bridgev1.CommitInputsBarrierStale{}}}, nil
		}
		if runtimecontrol.IsScopeSupersededError(err) && status.Code(err) == codes.FailedPrecondition {
			return &bridgev1.CommitInputsResponse{Outcome: &bridgev1.CommitInputsResponse_Stale{Stale: &bridgev1.CommitInputsStale{}}}, nil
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
		return &bridgev1.CommitInputsResponse{Outcome: &bridgev1.CommitInputsResponse_Stale{Stale: &bridgev1.CommitInputsStale{}}}, nil
	}
	if typedResult == nil {
		return nil, status.Error(codes.Internal, "commit inputs result is unavailable")
	}
	return &bridgev1.CommitInputsResponse{Outcome: &bridgev1.CommitInputsResponse_Committed{
		Committed: commitInputsCommittedResult(inputKind, typedResult),
	}}, nil
}

// validateApprovalReviewText bounds the only caller-authored CommitInputs
// content before Bridge begins the declaration transaction. The count and one
// aggregate UTF-8 byte budget apply to the complete ordered vector.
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

func commitInputDeclarationTx(
	ctx context.Context,
	tx *dbconnect.Tx,
	request *bridgev1.CommitInputsRequest,
	inputKind string,
	key string,
	now time.Time,
) (*commitInputsTypedResult, error) {
	scope := request.GetScope()
	mailbox, ok, err := runtimecontrol.LockMailboxRowTx(ctx, tx, scope.GetWorkspaceId(), scope.GetSessionId(), key)
	if err != nil {
		return nil, err
	}
	binding := scope.GetBinding()
	if !ok || mailbox.BindingID.String != binding.GetBindingId() || mailbox.BindingGeneration.Int64 != binding.GetBindingGeneration() ||
		mailbox.TargetPodUID.String != binding.GetTargetPodUid() || (mailbox.Status != "delivering" && mailbox.Status != "accepted" && mailbox.Status != "committed") {
		return nil, status.Error(codes.FailedPrecondition, "runtime input is not deliverable")
	}
	if mailbox.SessionThreadID != scope.GetSessionThreadId() || mailbox.InputKind != inputKind {
		return nil, status.Error(codes.AlreadyExists, "commit inputs target conflicts with runtime inbox")
	}
	if mailbox.Status == "committed" {
		return nil, status.Error(codes.FailedPrecondition, "committed runtime input is missing idempotency state")
	}
	switch inputKind {
	case "interrupt_control":
		return commitInterruptInputTx(ctx, tx, scope, mailbox, now)
	case "approval_review":
		if err := requireApprovalReviewerInputTargetTx(ctx, tx, scope); err != nil {
			return nil, err
		}
		contentJSON, err := approvalReviewContentJSON(request.GetApprovalReviewText())
		if err != nil {
			return nil, err
		}
		if _, err := tx.Exec(ctx,
			`UPDATE session_runtime_inbox SET content_json = $4, updated_at = $5
			  WHERE workspace_id = $1 AND session_id = $2 AND runtime_input_id = $3`,
			scope.GetWorkspaceId(), scope.GetSessionId(), key, contentJSON, now,
		); err != nil {
			return nil, err
		}
		mailbox.ContentJSON = sql.NullString{String: contentJSON, Valid: true}
	case "agent_mail":
		if err := runtimecontrol.RequireAgentMailInputTargetTx(ctx, tx, scope); err != nil {
			return nil, err
		}
	case "tool_confirmation":
		items, err := runtimecontrol.InputContentItems(mailbox.ContentJSON.String)
		if err != nil {
			return nil, err
		}
		if len(items) != 1 {
			return nil, status.Error(codes.FailedPrecondition, "tool confirmation source is malformed")
		}
		if err := recordToolConfirmationDecisionTx(ctx, tx, scope, string(items[0]), now); err != nil {
			return nil, err
		}
	}
	committed, err := runtimecontrol.CommitInputTx(ctx, tx, scope, mailbox, now)
	if err != nil {
		return nil, err
	}
	return &commitInputsTypedResult{assignedContextSequences: committed.Sequences}, nil
}

func commitInterruptInputTx(ctx context.Context, tx *dbconnect.Tx, scope *bridgev1.RuntimeScope, mailbox runtimecontrol.MailboxRow, now time.Time) (*commitInputsTypedResult, error) {
	if err := cancelAcceptedApprovalReviewInputsTx(ctx, tx, scope, now); err != nil {
		return nil, err
	}
	result := &commitInputsTypedResult{}
	commit, err := runtimecontrol.CommitInterruptTx(ctx, tx, scope, mailbox, func(waiting bool) error {
		var err error
		result.interruptToolResults, err = settleInterruptedThreadToolsTx(ctx, tx, scope, mailbox.RuntimeInputID, waiting, now)
		return err
	}, now)
	if err != nil {
		return nil, err
	}
	result.cancelledRuntimeInputIDs = commit.CancelledRuntimeInputIDs
	sequences := make([]int64, 0)
	for _, input := range commit.CommittedInputs {
		sequences = append(sequences, input.Sequences...)
	}
	if len(sequences) != 0 {
		if result.committedEntries, err = loadThreadEntriesTx(ctx, tx, scope, sequences); err != nil {
			return nil, err
		}
	}
	if err := runtimecontrol.EnsureIdleCleanupScheduledTx(ctx, tx, scope.GetWorkspaceId(), scope.GetSessionId(), now); err != nil {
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

// An interrupt that wins after Reviewer admission takes over the accepted
// synchronous custody in the same transaction as its own durable closeout.
// A committed Reviewer input has already crossed the admission/result race and
// remains governed by the ordinary Reviewer outcome and interrupt cleanup.
func cancelAcceptedApprovalReviewInputsTx(
	ctx context.Context,
	tx *dbconnect.Tx,
	scope *bridgev1.RuntimeScope,
	now time.Time,
) error {
	_, err := tx.Exec(ctx, `UPDATE session_runtime_inbox inbox
		SET status = 'cancelled', updated_at = $4
		WHERE inbox.workspace_id = $1
		  AND inbox.session_id = $2
		  AND inbox.input_kind = 'approval_review'
		  AND inbox.status = 'accepted'
		  AND EXISTS (
		      SELECT 1 FROM session_threads reviewer
		       WHERE reviewer.workspace_id = inbox.workspace_id
		         AND reviewer.session_id = inbox.session_id
		         AND reviewer.id = inbox.session_thread_id
		         AND reviewer.role = 'approval_reviewer'
		         AND reviewer.parent_thread_id = $3
		  )`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), now)
	return err
}

func commitInputsKindUsesRuntimeInbox(inputKind string) bool {
	switch inputKind {
	case "messages", "interrupt_control", "tool_confirmation", "agent_mail", "approval_review", "rejection":
		return true
	default:
		return false
	}
}

func commitInputKindTx(ctx context.Context, tx *dbconnect.Tx, request *bridgev1.CommitInputsRequest) (string, error) {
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
	interruptToolResults     []*bridgev1.RuntimeInterruptToolResult
	cancelledRuntimeInputIDs []string
	committedEntries         []*bridgev1.LoadedEntry
}

func marshalCommitInputsReplay(inputKind string, result *commitInputsTypedResult) (string, error) {
	encoded, err := protojson.Marshal(commitInputsCommittedResult(inputKind, result))
	if err != nil {
		return "", err
	}
	return string(encoded), nil
}

func unmarshalCommitInputsReplay(inputKind string, raw string) (*commitInputsTypedResult, error) {
	committed := &bridgev1.CommitInputsCommitted{}
	if raw == "" || protojson.Unmarshal([]byte(raw), committed) != nil {
		return nil, status.Error(codes.FailedPrecondition, "commit inputs replay facts are invalid")
	}
	result := &commitInputsTypedResult{}
	switch application := committed.GetApplication().(type) {
	case *bridgev1.CommitInputsCommitted_Context:
		if inputKind == "interrupt_control" || application.Context == nil {
			return nil, status.Error(codes.FailedPrecondition, "commit inputs replay facts are invalid")
		}
		for _, sequence := range application.Context.GetAssignedContextSequences() {
			if sequence <= 0 {
				return nil, status.Error(codes.FailedPrecondition, "commit inputs replay facts are invalid")
			}
		}
		result.assignedContextSequences = append([]int64(nil), application.Context.GetAssignedContextSequences()...)
	case *bridgev1.CommitInputsCommitted_Interrupt:
		if inputKind != "interrupt_control" || application.Interrupt == nil {
			return nil, status.Error(codes.FailedPrecondition, "commit inputs replay facts are invalid")
		}
		for _, toolResult := range application.Interrupt.GetInterruptToolResults() {
			if toolResult == nil || toolResult.GetToolUseEventId() == "" {
				return nil, status.Error(codes.FailedPrecondition, "commit inputs replay facts are invalid")
			}
			switch outcome := toolResult.GetOutcome().(type) {
			case *bridgev1.RuntimeInterruptToolResult_Error:
				if outcome.Error == nil || outcome.Error.GetErrorJson() == "" {
					return nil, status.Error(codes.FailedPrecondition, "commit inputs replay facts are invalid")
				}
			case *bridgev1.RuntimeInterruptToolResult_Cancelled:
				if outcome.Cancelled == nil {
					return nil, status.Error(codes.FailedPrecondition, "commit inputs replay facts are invalid")
				}
			default:
				return nil, status.Error(codes.FailedPrecondition, "commit inputs replay facts are invalid")
			}
		}
		result.interruptToolResults = append([]*bridgev1.RuntimeInterruptToolResult(nil), application.Interrupt.GetInterruptToolResults()...)
		result.cancelledRuntimeInputIDs = append([]string(nil), application.Interrupt.GetCancelledRuntimeInputIds()...)
		result.committedEntries = append([]*bridgev1.LoadedEntry(nil), application.Interrupt.GetCommittedEntries()...)
	default:
		return nil, status.Error(codes.FailedPrecondition, "commit inputs replay facts are invalid")
	}
	return result, nil
}

func commitInputsCommittedResult(inputKind string, result *commitInputsTypedResult) *bridgev1.CommitInputsCommitted {
	if inputKind == "interrupt_control" {
		return &bridgev1.CommitInputsCommitted{Application: &bridgev1.CommitInputsCommitted_Interrupt{
			Interrupt: &bridgev1.CommitInputsInterruptApplication{
				InterruptToolResults:     result.interruptToolResults,
				CancelledRuntimeInputIds: result.cancelledRuntimeInputIDs,
				CommittedEntries:         result.committedEntries,
			},
		}}
	}
	return &bridgev1.CommitInputsCommitted{Application: &bridgev1.CommitInputsCommitted_Context{
		Context: &bridgev1.CommitInputsContextApplication{
			AssignedContextSequences: result.assignedContextSequences,
		},
	}}
}

func requireApprovalReviewerInputTargetTx(ctx context.Context, tx *dbconnect.Tx, scope *bridgev1.RuntimeScope) error {
	threadScope, err := runtimecontrol.LockThreadMutationTx(ctx, tx, scope)
	if err != nil {
		return err
	}
	if threadScope.Role != "approval_reviewer" || threadScope.Visibility != "internal" {
		return status.Error(codes.FailedPrecondition, "approval review input must target an internal reviewer thread")
	}
	return nil
}

func recordToolConfirmationDecisionTx(ctx context.Context, tx *dbconnect.Tx, scope *bridgev1.RuntimeScope, contentJSON string, now time.Time) error {
	var content struct {
		ToolUseID   string `json:"tool_use_id"`
		Result      string `json:"result"`
		DenyMessage string `json:"deny_message"`
	}
	if err := json.Unmarshal([]byte(contentJSON), &content); err != nil {
		return status.Error(codes.FailedPrecondition, "tool confirmation source is malformed")
	}
	if content.ToolUseID == "" || (content.Result != "allow" && content.Result != "deny") || (content.Result == "allow" && content.DenyMessage != "") {
		return status.Error(codes.FailedPrecondition, "tool confirmation source is malformed")
	}
	var denyMessage any
	if content.Result == "deny" && content.DenyMessage != "" {
		denyMessage = content.DenyMessage
	}
	var callStatus string
	var decision, storedDenyMessage sql.NullString
	err := tx.QueryRow(ctx,
		`SELECT status, decision, deny_message FROM session_tool_calls
		  WHERE workspace_id = $1 AND session_id = $2 AND session_thread_id = $3 AND tool_use_event_id = $4
		  FOR UPDATE`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), content.ToolUseID,
	).Scan(&callStatus, &decision, &storedDenyMessage)
	if dbconnect.IsNoRows(err) {
		return status.Error(codes.FailedPrecondition, "tool confirmation call is not committable")
	}
	if err != nil {
		return err
	}
	switch callStatus {
	case "resolved", "cancelled":
		return nil
	case "resolving":
		if decision.String == content.Result && storedDenyMessage.String == content.DenyMessage {
			return nil
		}
		return status.Error(codes.FailedPrecondition, "tool confirmation call is not committable")
	}
	_, err = tx.Exec(ctx,
		`UPDATE session_tool_calls SET decision = $5, deny_message = $6, status = 'resolving', updated_at = $7
		  WHERE workspace_id = $1 AND session_id = $2 AND session_thread_id = $3 AND tool_use_event_id = $4 AND status = 'pending'`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), content.ToolUseID, content.Result, denyMessage, now,
	)
	return err
}
