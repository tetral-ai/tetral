package agentruntimebridge

import (
	"context"
	"database/sql"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"

	"github.com/tetral-ai/tetral/internal/childcontrol"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/queue"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
)

func (s *PostgreSQLBridgeAPIStore) CommitTaskNotificationResult(ctx context.Context, request *bridgev1.CommitTaskNotificationResultRequest) (*bridgev1.CommitTaskNotificationResultResponse, error) {
	if request.GetRuntimeInputId() == "" {
		return nil, status.Error(codes.InvalidArgument, "invalid task notification result request")
	}
	taskID := strings.TrimPrefix(request.GetRuntimeInputId(), "task_notification:")
	if taskID == request.GetRuntimeInputId() || taskID == "" || request.GetRuntimeInputId() != queue.FormatTaskNotificationRuntimeInputID(taskID) {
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
	if err := s.withScopeTx(ctx, request.GetScope(), "agentruntimebridge.commit_task_notification_result", func(tx *dbconnect.Tx) error {
		if err := verifyRuntimeDeclarationCaller(ctx, request.GetScope()); err != nil {
			return err
		}
		if err := runtimecontrol.LockRuntimeMutationSessionTx(ctx, tx, request.GetScope().GetWorkspaceId(), request.GetScope().GetSessionId()); err != nil {
			return err
		}
		if err := verifyRuntimeReceiptScopeTx(ctx, tx, request.GetScope()); err != nil {
			return err
		}
		if existing, ok, err := readBridgeOperationTx(ctx, tx, request.GetScope(), runtimecontrol.OperationCommitTaskNotificationResult, key); err != nil {
			return err
		} else if ok {
			if existing.RequestHash != declarationDigest {
				return status.Error(codes.AlreadyExists, "task notification idempotency conflict")
			}
			if existing.AckStatus == runtimecontrol.AckRejected && existing.ErrorCode == "task_notification_stale" {
				outcome = "stale"
				return nil
			}
			if existing.AckStatus == runtimecontrol.AckRejected && runtimecontrol.TaskNotificationRejectionCode(existing.ErrorCode) {
				outcome = "rejected"
				return nil
			}
			return status.Error(codes.FailedPrecondition, "task notification operation is invalid")
		}
		if existing, ok, err := readBridgeDeclarationOperationTx(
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
		if facts.TerminalEventID.Valid {
			if facts.InboxStatus == "committed" {
				if err := insertTaskNotificationStaleOperationTx(ctx, tx, request, key, declarationDigest, now); err != nil {
					return err
				}
				outcome = "stale"
				return nil
			}
			if facts.InboxStatus != "delivering" && facts.InboxStatus != "accepted" {
				return status.Error(codes.FailedPrecondition, "task notification input is not deliverable")
			}
			settledStale, err := runtimecontrol.SettleStaleTaskNotificationInputTx(ctx, tx, request.GetScope(), request.GetRuntimeInputId(), now)
			if err != nil {
				return err
			}
			if !settledStale {
				return status.Error(codes.Aborted, "task notification Inbox authority changed during stale settlement")
			}
			if err := insertTaskNotificationStaleOperationTx(ctx, tx, request, key, declarationDigest, now); err != nil {
				return err
			}
			outcome = "stale"
			return nil
		}
		if facts.InboxStatus != "delivering" && facts.InboxStatus != "accepted" {
			return status.Error(codes.FailedPrecondition, "task notification input is not deliverable")
		}
		if !runtimecontrol.ValidBackgroundTaskTerminalStatus(facts.TaskStatus) || facts.StoredResultJSON == "" {
			if err := rejectTaskNotificationDeclarationTx(ctx, tx, request, key, declarationDigest,
				"task_notification.durable_result", "task_notification_result_invalid", now); err != nil {
				return err
			}
			outcome = "rejected"
			return nil
		}
		expectedResultJSON, err := runtimecontrol.CanonicalTaskNotificationPayloadJSON(
			taskID, facts.SourceToolUseEventID, facts.TaskStatus, facts.StoredResultJSON,
		)
		if err != nil {
			if rejectErr := rejectTaskNotificationDeclarationTx(ctx, tx, request, key, declarationDigest,
				"task_notification.durable_result", "task_notification_result_invalid", now); rejectErr != nil {
				return rejectErr
			}
			outcome = "rejected"
			return nil
		}
		assignedContextSequence, err := runtimecontrol.AppendTaskNotificationEntryTx(ctx, tx, request.GetScope(), runtimecontrol.TaskNotificationEntry{
			RuntimeInputID: request.GetRuntimeInputId(), TaskID: taskID, SourceToolUseEventID: facts.SourceToolUseEventID,
			TerminalStatus: facts.TaskStatus, ResultJSON: expectedResultJSON,
		}, now)
		if err != nil {
			return err
		}
		committed, err := runtimecontrol.CommitTaskNotificationInputTx(ctx, tx, request.GetScope(), request.GetRuntimeInputId(), now)
		if err != nil {
			return err
		}
		if !committed {
			return status.Error(codes.Aborted, "task notification Inbox authority changed during commit")
		}
		assignedContextSequences = []int64{assignedContextSequence}
		receiptJSON, err := marshalTaskNotificationReplay(assignedContextSequences)
		if err != nil {
			return err
		}
		return insertTaskNotificationDeclarationOperationTx(
			ctx,
			tx,
			request.GetScope(),
			sourceID,
			request.GetRuntimeInputId(),
			declarationDigest,
			receiptJSON,
			now,
		)
	}); err != nil {
		if runtimecontrol.IsThreadInterruptBarrierStaleError(err) {
			return &bridgev1.CommitTaskNotificationResultResponse{Outcome: &bridgev1.CommitTaskNotificationResultResponse_BarrierStale{BarrierStale: &bridgev1.CommitTaskNotificationResultBarrierStale{}}}, nil
		}
		return nil, err
	}
	if outcome == "stale" {
		return &bridgev1.CommitTaskNotificationResultResponse{Outcome: &bridgev1.CommitTaskNotificationResultResponse_Stale{Stale: &bridgev1.CommitTaskNotificationResultStale{}}}, nil
	}
	if outcome == "parked" {
		return &bridgev1.CommitTaskNotificationResultResponse{Outcome: &bridgev1.CommitTaskNotificationResultResponse_Parked{Parked: &bridgev1.CommitTaskNotificationResultParked{}}}, nil
	}
	if outcome == "rejected" {
		return &bridgev1.CommitTaskNotificationResultResponse{Outcome: &bridgev1.CommitTaskNotificationResultResponse_Rejected{Rejected: &bridgev1.CommitTaskNotificationResultRejected{
			Reason: bridgev1.TaskNotificationRejectionReason_TASK_NOTIFICATION_REJECTION_REASON_DURABLE_RESULT_INVALID,
		}}}, nil
	}
	if len(assignedContextSequences) == 0 {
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
	return &bridgev1.CommitTaskNotificationResultResponse{Outcome: &bridgev1.CommitTaskNotificationResultResponse_Committed{Committed: &bridgev1.CommitTaskNotificationResultCommitted{AssignedContextSequences: assignedContextSequences}}}, nil
}

type taskNotificationSettlementFacts struct {
	InboxStatus          string
	ThreadStatus         string
	TaskStatus           string
	SourceToolUseEventID string
	StoredResultJSON     string
	TerminalEventID      sql.NullString
}

func lockTaskNotificationSettlementFactsTx(
	ctx context.Context,
	tx *dbconnect.Tx,
	request *bridgev1.CommitTaskNotificationResultRequest,
	taskID string,
) (taskNotificationSettlementFacts, error) {
	scope := request.GetScope()
	var facts taskNotificationSettlementFacts
	var inboxBindingID, inboxPodUID sql.NullString
	var inboxBindingGeneration sql.NullInt64
	err := tx.QueryRow(ctx, `SELECT inbox.status, thread.status, inbox.binding_id, inbox.binding_generation, inbox.target_pod_uid
		FROM session_runtime_inbox inbox
		JOIN session_threads thread
		  ON thread.workspace_id=inbox.workspace_id AND thread.session_id=inbox.session_id AND thread.id=inbox.session_thread_id
		WHERE inbox.workspace_id=$1 AND inbox.session_id=$2 AND inbox.session_thread_id=$3
		  AND inbox.runtime_input_id=$4 AND inbox.input_kind='task_notification'
		FOR UPDATE OF inbox,thread`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), request.GetRuntimeInputId(),
	).Scan(&facts.InboxStatus, &facts.ThreadStatus, &inboxBindingID, &inboxBindingGeneration, &inboxPodUID)
	if dbconnect.IsNoRows(err) {
		return taskNotificationSettlementFacts{}, status.Error(codes.FailedPrecondition, "task notification Inbox custody is missing")
	}
	if err != nil {
		return taskNotificationSettlementFacts{}, err
	}
	if !inboxBindingID.Valid || inboxBindingID.String != scope.GetBinding().GetBindingId() ||
		!inboxBindingGeneration.Valid || inboxBindingGeneration.Int64 != scope.GetBinding().GetBindingGeneration() ||
		!inboxPodUID.Valid || inboxPodUID.String != scope.GetBinding().GetTargetPodUid() {
		return taskNotificationSettlementFacts{}, runtimecontrol.ScopeSupersededError(status.Error(codes.FailedPrecondition, "task notification Inbox binding is stale"))
	}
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
	scope *bridgev1.RuntimeScope,
	runtimeInputID string,
	now time.Time,
) error {
	binding := runtimecontrol.Binding{
		BindingID:         scope.GetBinding().GetBindingId(),
		BindingGeneration: scope.GetBinding().GetBindingGeneration(),
		PodUID:            scope.GetBinding().GetTargetPodUid(),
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
	request *bridgev1.CommitTaskNotificationResultRequest,
	key string,
	requestDigest string,
	validatorID string,
	errorCode string,
	now time.Time,
) error {
	scope := request.GetScope()
	deadLettered, err := runtimecontrol.DeadLetterTaskNotificationInputTx(ctx, tx, scope, request.GetRuntimeInputId(), errorCode, now)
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

func insertTaskNotificationStaleOperationTx(
	ctx context.Context,
	tx *dbconnect.Tx,
	request *bridgev1.CommitTaskNotificationResultRequest,
	key string,
	requestDigest string,
	now time.Time,
) error {
	resultJSON, err := runtimecontrol.MarshalJSON(map[string]any{"validator_id": "task_notification.stale_settlement"})
	if err != nil {
		return err
	}
	return runtimecontrol.InsertOperationTx(ctx, tx, request.GetScope(), runtimecontrol.OperationInsert{
		Operation: runtimecontrol.OperationCommitTaskNotificationResult, IdempotencyKey: key, RequestHash: requestDigest,
		AckStatus: runtimecontrol.AckRejected, RuntimeInputID: sql.NullString{String: request.GetRuntimeInputId(), Valid: true},
		ErrorCode: sql.NullString{String: "task_notification_stale", Valid: true}, ResultJSON: resultJSON, Now: now,
	})
}

func insertTaskNotificationDeclarationOperationTx(
	ctx context.Context,
	tx *dbconnect.Tx,
	scope *bridgev1.RuntimeScope,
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

func marshalTaskNotificationReplay(assignedContextSequences []int64) (string, error) {
	encoded, err := protojson.Marshal(&bridgev1.CommitTaskNotificationResultCommitted{
		AssignedContextSequences: assignedContextSequences,
	})
	if err != nil {
		return "", err
	}
	return string(encoded), nil
}

func unmarshalTaskNotificationReplay(raw string) ([]int64, error) {
	committed := &bridgev1.CommitTaskNotificationResultCommitted{}
	if raw == "" || protojson.Unmarshal([]byte(raw), committed) != nil || len(committed.GetAssignedContextSequences()) == 0 {
		return nil, status.Error(codes.FailedPrecondition, "task notification replay facts are invalid")
	}
	for _, sequence := range committed.GetAssignedContextSequences() {
		if sequence <= 0 {
			return nil, status.Error(codes.FailedPrecondition, "task notification replay facts are invalid")
		}
	}
	return append([]int64(nil), committed.GetAssignedContextSequences()...), nil
}
