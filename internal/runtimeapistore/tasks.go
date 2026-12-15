package runtimeapistore

import (
	"context"
	"database/sql"
	"encoding/json"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/tetral-ai/tetral/internal/childcontrol"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/runtimeinput"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

func (s *PostgreSQLStore) CommitTaskNotificationResult(ctx context.Context, request *agentcontrollerv1.CommitTaskNotificationResultRequest) (*agentcontrollerv1.CommitTaskNotificationResultResponse, error) {
	if request.GetRuntimeInputId() == "" {
		return nil, status.Error(codes.InvalidArgument, "invalid task notification result request")
	}
	taskID := strings.TrimPrefix(request.GetRuntimeInputId(), "task_notification:")
	if taskID == request.GetRuntimeInputId() || taskID == "" || request.GetRuntimeInputId() != runtimeinput.TaskNotificationID(taskID) {
		return nil, status.Error(codes.InvalidArgument, "invalid task notification target")
	}
	key := taskID + ":" + request.GetRuntimeInputId()
	sourceID := runtimecontrol.StableRuntimeID("task_notification", request.GetRuntimeInputId(), taskID)
	declarationDigest, err := taskNotificationDeclarationDigest(request)
	if err != nil {
		return nil, err
	}
	now := s.now()
	var duplicate bool
	var outcome string
	var assignedContextSequences []int64
	var committedEntry *agentcontrollerv1.LoadedEntry
	settle := func(tx *dbconnect.Tx) error {
		if err := verifyRuntimeDeclarationCaller(ctx, request.GetScope()); err != nil {
			return err
		}
		if err := runtimecontrol.LockRuntimeMutationSessionTx(ctx, tx, request.GetScope().GetWorkspaceId(), request.GetScope().GetSessionId()); err != nil {
			return err
		}
		if err := verifyRuntimeReceiptScopeTx(ctx, tx, request.GetScope()); err != nil {
			return err
		}
		if existing, ok, err := readRuntimeAPIOperationTx(ctx, tx, request.GetScope(), runtimecontrol.OperationCommitTaskNotificationResult, key); err != nil {
			return err
		} else if ok {
			if existing.RequestHash != declarationDigest {
				return status.Error(codes.AlreadyExists, "task notification idempotency conflict")
			}
			if existing.AckStatus == runtimecontrol.AckRejected && runtimecontrol.TaskNotificationRejectionCode(existing.ErrorCode) {
				outcome = "rejected"
				return nil
			}
			return status.Error(codes.FailedPrecondition, "task notification operation is invalid")
		}
		if existing, ok, err := readRuntimeAPIDeclarationOperationTx(
			ctx,
			tx,
			request.GetScope(),
			runtimecontrol.OperationCommitTaskNotificationResult,
			"task_notification",
			sourceID,
		); err != nil {
			return err
		} else if ok {
			if existing.DeclarationDigest != declarationDigest || existing.ReceiptJSON == "" {
				return status.Error(codes.AlreadyExists, "task notification idempotency conflict")
			}
			assignedContextSequences, err = unmarshalTaskNotificationReplay(existing.ReceiptJSON)
			if err != nil {
				return err
			}
			duplicate = true
			return nil
		}
		if err := requireRuntimeProcessCurrentTx(ctx, tx, request.GetScope()); err != nil {
			return err
		}
		if err := runtimecontrol.RequireThreadMutationAllowedTx(ctx, tx, request.GetScope()); err != nil {
			return err
		}
		facts, err := lockTaskNotificationSettlementFactsTx(ctx, tx, request, taskID)
		if err != nil {
			return err
		}
		storeCommitted := func(sequences []int64) error {
			assignedContextSequences = sequences
			receiptJSON, err := marshalTaskNotificationReplay(sequences)
			if err != nil {
				return err
			}
			return insertTaskNotificationDeclarationOperationTx(ctx, tx, request.GetScope(), sourceID, request.GetRuntimeInputId(), declarationDigest, receiptJSON, now)
		}
		enteredSequence := func() error {
			sequence, err := runtimecontrol.TaskNotificationEntrySequenceTx(ctx, tx, request.GetScope(), request.GetRuntimeInputId())
			if err != nil {
				return err
			}
			return storeCommitted([]int64{sequence})
		}
		if facts.InboxStatus == "committed" {
			return enteredSequence()
		}
		claimed := facts.InboxRunID.Valid
		if claimed {
			if facts.InboxRunID.String != facts.ThreadRunID.String {
				return status.Error(codes.FailedPrecondition, "task notification input is held by a run that is not the thread's open run")
			}
			if facts.InboxStatus != "queued" && facts.InboxStatus != "delivering" && facts.InboxStatus != "accepted" {
				return status.Error(codes.FailedPrecondition, "task notification input is not deliverable")
			}
		} else {
			if facts.InboxStatus == "queued" || facts.InboxStatus == "parked" {
				closing, err := childcontrol.ThreadOrAncestorCloseInProgressTx(ctx, tx, request.GetScope().GetWorkspaceId(), request.GetScope().GetSessionId(), request.GetScope().GetSessionThreadId())
				if err != nil {
					return err
				}
				if closing || facts.ThreadStatus == "closed_for_runtime" {
					if err := deferTaskNotificationResultTx(ctx, tx, request.GetScope(), request.GetRuntimeInputId(), now); err != nil {
						return err
					}
					outcome = "parked"
					return nil
				}
			}
			if !facts.DeliveredUnderScope {
				return status.Error(codes.FailedPrecondition, "task notification input is not delivered under this binding")
			}
			if facts.InboxStatus != "delivering" && facts.InboxStatus != "accepted" {
				return status.Error(codes.FailedPrecondition, "task notification input is not deliverable")
			}
		}
		if facts.TerminalEventID.Valid {
			moved, err := runtimecontrol.CommitInputRowTx(ctx, tx, request.GetScope(), request.GetRuntimeInputId(), facts.ThreadRunID.String, now)
			if err != nil {
				return err
			}
			if !moved {
				return status.Error(codes.Aborted, "task notification Inbox authority changed during its settlement")
			}
			return enteredSequence()
		}
		validResult := runtimecontrol.ValidBackgroundTaskTerminalStatus(facts.TaskStatus) && facts.StoredResultJSON != ""
		if validResult {
			_, err := runtimecontrol.CanonicalTaskNotificationPayloadJSON(taskID, facts.SourceToolUseEventID, facts.TaskStatus, facts.StoredResultJSON)
			validResult = err == nil
		}
		if !validResult {
			if claimed {
				return status.Error(codes.FailedPrecondition, "task notification input is held by its run")
			}
			if err := rejectTaskNotificationDeclarationTx(ctx, tx, request, key, declarationDigest,
				"task_notification.durable_result", "task_notification_result_invalid", now); err != nil {
				return err
			}
			outcome = "rejected"
			return nil
		}
		mailbox, found, err := runtimecontrol.LockMailboxRowTx(ctx, tx, request.GetScope().GetWorkspaceId(), request.GetScope().GetSessionId(), request.GetRuntimeInputId())
		if err != nil {
			return err
		}
		if !found {
			return status.Error(codes.FailedPrecondition, "task notification Inbox custody is missing")
		}
		committed, err := runtimecontrol.CommitInputTx(ctx, tx, request.GetScope(), mailbox, now)
		if err != nil {
			return err
		}
		return storeCommitted(committed.Sequences)
	}
	if err := s.withScopeTx(ctx, request.GetScope(), "runtimeapi.commit_task_notification_result", func(tx *dbconnect.Tx) error {
		if err := settle(tx); err != nil || len(assignedContextSequences) == 0 {
			return err
		}
		entries, err := loadThreadEntriesTx(ctx, tx, request.GetScope(), assignedContextSequences)
		if err != nil {
			return err
		}
		if len(entries) != 1 {
			return status.Error(codes.FailedPrecondition, "task notification entry is missing")
		}
		committedEntry = entries[0]
		return nil
	}); err != nil {
		if runtimecontrol.IsThreadInterruptBarrierStaleError(err) {
			return &agentcontrollerv1.CommitTaskNotificationResultResponse{Outcome: &agentcontrollerv1.CommitTaskNotificationResultResponse_BarrierStale{BarrierStale: &agentcontrollerv1.CommitTaskNotificationResultBarrierStale{}}}, nil
		}
		return nil, err
	}
	if outcome == "parked" {
		return &agentcontrollerv1.CommitTaskNotificationResultResponse{Outcome: &agentcontrollerv1.CommitTaskNotificationResultResponse_Parked{Parked: &agentcontrollerv1.CommitTaskNotificationResultParked{}}}, nil
	}
	if outcome == "rejected" {
		return &agentcontrollerv1.CommitTaskNotificationResultResponse{Outcome: &agentcontrollerv1.CommitTaskNotificationResultResponse_Rejected{Rejected: &agentcontrollerv1.CommitTaskNotificationResultRejected{
			Reason: agentcontrollerv1.TaskNotificationRejectionReason_TASK_NOTIFICATION_REJECTION_REASON_DURABLE_RESULT_INVALID,
		}}}, nil
	}
	if committedEntry == nil {
		return nil, status.Error(codes.Internal, "task notification result is unavailable")
	}
	logRuntimeDeclaration(
		s.Logger,
		request.GetScope(),
		runtimecontrol.OperationCommitTaskNotificationResult,
		"task_notification",
		sourceID,
		declarationDigest,
		duplicate,
		heldBindingObservation(request.GetScope()),
	)
	return &agentcontrollerv1.CommitTaskNotificationResultResponse{Outcome: &agentcontrollerv1.CommitTaskNotificationResultResponse_Committed{Committed: &agentcontrollerv1.CommitTaskNotificationResultCommitted{CommittedEntry: committedEntry, TaskId: taskID}}}, nil
}

type taskNotificationSettlementFacts struct {
	InboxStatus          string
	InboxRunID           sql.NullString
	DeliveredUnderScope  bool
	ThreadStatus         string
	ThreadRunID          sql.NullString
	TaskStatus           string
	SourceToolUseEventID string
	StoredResultJSON     string
	TerminalEventID      sql.NullString
}

func lockTaskNotificationSettlementFactsTx(
	ctx context.Context,
	tx *dbconnect.Tx,
	request *agentcontrollerv1.CommitTaskNotificationResultRequest,
	taskID string,
) (taskNotificationSettlementFacts, error) {
	scope := request.GetScope()
	var facts taskNotificationSettlementFacts
	var inboxBindingID, inboxRuntimeID sql.NullString
	var inboxBindingGeneration sql.NullInt64
	err := tx.QueryRow(ctx, `SELECT inbox.status, inbox.run_id, thread.status, thread.run_id, inbox.binding_id, inbox.binding_generation, inbox.target_runtime_id
		FROM session_runtime_inbox inbox
		JOIN session_threads thread
		  ON thread.workspace_id=inbox.workspace_id AND thread.session_id=inbox.session_id AND thread.id=inbox.session_thread_id
		WHERE inbox.workspace_id=$1 AND inbox.session_id=$2 AND inbox.session_thread_id=$3
		  AND inbox.runtime_input_id=$4 AND inbox.input_kind='task_notification'
		FOR UPDATE OF inbox,thread`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), request.GetRuntimeInputId(),
	).Scan(&facts.InboxStatus, &facts.InboxRunID, &facts.ThreadStatus, &facts.ThreadRunID, &inboxBindingID, &inboxBindingGeneration, &inboxRuntimeID)
	if dbconnect.IsNoRows(err) {
		return taskNotificationSettlementFacts{}, status.Error(codes.FailedPrecondition, "task notification Inbox custody is missing")
	}
	if err != nil {
		return taskNotificationSettlementFacts{}, err
	}
	facts.DeliveredUnderScope = inboxBindingID.Valid && inboxBindingID.String == scope.GetBinding().GetBindingId() &&
		inboxBindingGeneration.Valid && inboxBindingGeneration.Int64 == scope.GetBinding().GetBindingGeneration() &&
		inboxRuntimeID.Valid && inboxRuntimeID.String == scope.GetBinding().GetTargetRuntimeId()
	var storedResultJSON sql.NullString
	err = tx.QueryRow(ctx, `SELECT status, source_tool_use_event_id, terminal_result_json, terminal_event_id
		FROM session_background_tasks
		WHERE workspace_id=$1 AND session_id=$2 AND session_thread_id=$3 AND task_id=$4
		FOR UPDATE`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), taskID,
	).Scan(&facts.TaskStatus, &facts.SourceToolUseEventID, &storedResultJSON, &facts.TerminalEventID)
	if dbconnect.IsNoRows(err) {
		return taskNotificationSettlementFacts{}, status.Error(codes.FailedPrecondition, "background task ownership is missing")
	}
	if err != nil {
		return taskNotificationSettlementFacts{}, err
	}
	if storedResultJSON.Valid {
		facts.StoredResultJSON = storedResultJSON.String
	}
	var mcpServerName string
	err = tx.QueryRow(ctx, `SELECT COALESCE(mcp_server_name, '') FROM session_tool_calls
		WHERE workspace_id=$1 AND session_id=$2 AND session_thread_id=$3 AND tool_use_event_id=$4
		FOR UPDATE`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), facts.SourceToolUseEventID,
	).Scan(&mcpServerName)
	if dbconnect.IsNoRows(err) {
		return taskNotificationSettlementFacts{}, status.Error(codes.FailedPrecondition, "background task source Tool Use is missing")
	}
	if err != nil {
		return taskNotificationSettlementFacts{}, err
	}
	return facts, nil
}

func deferTaskNotificationResultTx(
	ctx context.Context,
	tx *dbconnect.Tx,
	scope *agentcontrollerv1.RuntimeScope,
	runtimeInputID string,
	now time.Time,
) error {
	binding := runtimecontrol.Binding{
		BindingID:         scope.GetBinding().GetBindingId(),
		BindingGeneration: scope.GetBinding().GetBindingGeneration(),
		RuntimeID:         scope.GetBinding().GetTargetRuntimeId(),
	}
	parked, err := runtimecontrol.ParkTaskNotificationInboxTx(
		ctx, tx, scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), runtimeInputID, binding, now,
	)
	if err != nil {
		return err
	}
	if !parked {
		return status.Error(codes.Aborted, "task notification Inbox authority changed during deferral")
	}
	return nil
}

func rejectTaskNotificationDeclarationTx(
	ctx context.Context,
	tx *dbconnect.Tx,
	request *agentcontrollerv1.CommitTaskNotificationResultRequest,
	key string,
	requestDigest string,
	validatorID string,
	errorCode string,
	now time.Time,
) error {
	scope := request.GetScope()
	deadLettered, err := runtimecontrol.DeadLetterInputTx(ctx, tx, scope.GetWorkspaceId(), scope.GetSessionId(), request.GetRuntimeInputId(), errorCode, now)
	if err != nil {
		return err
	}
	if !deadLettered {
		return status.Error(codes.Aborted, "task notification Inbox authority changed during rejection")
	}
	resultJSON, err := runtimecontrol.MarshalJSON(map[string]any{"validator_id": validatorID})
	if err != nil {
		return err
	}
	return runtimecontrol.InsertOperationTx(ctx, tx, scope, runtimecontrol.OperationInsert{
		Operation: runtimecontrol.OperationCommitTaskNotificationResult, IdempotencyKey: key, RequestHash: requestDigest,
		AckStatus: runtimecontrol.AckRejected, RuntimeInputID: sql.NullString{String: request.GetRuntimeInputId(), Valid: true},
		ErrorCode: sql.NullString{String: errorCode, Valid: true}, ResultJSON: resultJSON, Now: now,
	})
}

func insertTaskNotificationDeclarationOperationTx(
	ctx context.Context,
	tx *dbconnect.Tx,
	scope *agentcontrollerv1.RuntimeScope,
	sourceID string,
	runtimeInputID string,
	declarationDigest string,
	receiptJSON string,
	now time.Time,
) error {
	return runtimecontrol.InsertOperationTx(ctx, tx, scope, runtimecontrol.OperationInsert{
		Operation: runtimecontrol.OperationCommitTaskNotificationResult, SourceKind: "task_notification",
		IdempotencyKey: sourceID, RequestHash: declarationDigest, AckStatus: runtimecontrol.AckCommitted,
		RuntimeInputID: sql.NullString{String: runtimeInputID, Valid: true},
		Declaration:    sql.NullString{String: declarationDigest, Valid: true},
		ReceiptJSON:    sql.NullString{String: receiptJSON, Valid: true}, Now: now,
	})
}

type taskNotificationReplay struct {
	Sequences []int64 `json:"sequences"`
}

func marshalTaskNotificationReplay(assignedContextSequences []int64) (string, error) {
	return runtimecontrol.MarshalJSON(taskNotificationReplay{Sequences: assignedContextSequences})
}

func unmarshalTaskNotificationReplay(raw string) ([]int64, error) {
	var replay taskNotificationReplay
	if raw == "" || json.Unmarshal([]byte(raw), &replay) != nil || len(replay.Sequences) != 1 || replay.Sequences[0] <= 0 {
		return nil, status.Error(codes.FailedPrecondition, "task notification replay facts are invalid")
	}
	return replay.Sequences, nil
}
