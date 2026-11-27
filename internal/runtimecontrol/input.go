package runtimecontrol

import (
	"context"
	"database/sql"
	"encoding/json"
	"slices"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/queue"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
)

type InputFinalization struct {
	ThreadID        string
	InputKind       string
	RejectionReason sql.NullString
	EventIDs        []string
	SequenceFrom    sql.NullInt64
	SequenceTo      sql.NullInt64
	Status          string
}

func LockRuntimeInboxFinalizationTx(ctx context.Context, tx *dbconnect.Tx, job InputIdentity) (InputFinalization, error) {
	var row InputFinalization
	var eventIDsJSON string
	err := tx.QueryRow(ctx, `SELECT session_thread_id, input_kind, rejection_reason_code,
		event_ids_json, sequence_from, sequence_to, status
		FROM session_runtime_inbox
		WHERE workspace_id=$1 AND session_id=$2 AND runtime_input_id=$3
		FOR UPDATE`, job.WorkspaceID, job.SessionID, job.RuntimeInputID).Scan(
		&row.ThreadID, &row.InputKind, &row.RejectionReason, &eventIDsJSON,
		&row.SequenceFrom, &row.SequenceTo, &row.Status,
	)
	if dbconnect.IsNoRows(err) {
		return InputFinalization{}, InvalidRuntimeFinalizationIdentity("runtime Inbox custody is missing")
	}
	if err != nil {
		return InputFinalization{}, err
	}
	if err := json.Unmarshal([]byte(eventIDsJSON), &row.EventIDs); err != nil || row.EventIDs == nil {
		return InputFinalization{}, InvalidRuntimeFinalizationIdentity("runtime Inbox event identity is invalid")
	}
	if row.ThreadID != job.SessionThreadID {
		return InputFinalization{}, InvalidRuntimeFinalizationIdentity("runtime Inbox thread conflicts with Queue custody")
	}

	switch job.InputKind {
	case "agent_mail":
		if row.InputKind != "agent_mail" || len(job.EventIDs) != 0 || job.SequenceFrom != 0 || job.SequenceTo != 0 {
			return InputFinalization{}, InvalidRuntimeFinalizationIdentity("agent mail Queue identity conflicts with Inbox custody")
		}
		if row.Status == "dead_lettered" {
			return row, nil
		}
		if err := validateAgentMailFinalizationIdentityTx(ctx, tx, job, row); err != nil {
			return InputFinalization{}, err
		}
	case "task_notification":
		if row.InputKind != "task_notification" || len(job.EventIDs) != 0 || len(row.EventIDs) != 0 ||
			job.SequenceFrom != 0 || job.SequenceTo != 0 || row.SequenceFrom.Valid || row.SequenceTo.Valid {
			return InputFinalization{}, InvalidRuntimeFinalizationIdentity("task notification Queue identity conflicts with Inbox custody")
		}
		if row.Status == "dead_lettered" {
			return row, nil
		}
		if err := validateTaskNotificationFinalizationIdentityTx(ctx, tx, job); err != nil {
			return InputFinalization{}, err
		}
	case queue.RuntimeInputKindMachineMessage, queue.RuntimeInputKindDriveSync:
		if row.InputKind != job.InputKind || len(job.EventIDs) != 0 || len(row.EventIDs) != 0 ||
			job.SequenceFrom != 0 || job.SequenceTo != 0 || row.SequenceFrom.Valid || row.SequenceTo.Valid {
			return InputFinalization{}, InvalidRuntimeFinalizationIdentity(job.InputKind + " Queue identity conflicts with Inbox custody")
		}
	default:
		kindMatches := row.InputKind == job.InputKind
		if job.InputKind == "messages" && row.InputKind == "rejection" {
			kindMatches = row.RejectionReason.Valid && (row.RejectionReason.String == "runtime_command_payload_too_large" || row.RejectionReason.String == "runtime_command_rejected")
		}
		if !kindMatches || len(job.EventIDs) == 0 || !slices.Equal(row.EventIDs, job.EventIDs) ||
			!row.SequenceFrom.Valid || !row.SequenceTo.Valid || row.SequenceFrom.Int64 != job.SequenceFrom || row.SequenceTo.Int64 != job.SequenceTo ||
			job.SequenceTo-job.SequenceFrom+1 != int64(len(job.EventIDs)) {
			return InputFinalization{}, InvalidRuntimeFinalizationIdentity("runtime Queue identity conflicts with Inbox custody")
		}
	}
	return row, nil
}

func validateAgentMailFinalizationIdentityTx(ctx context.Context, tx *dbconnect.Tx, job InputIdentity, inbox InputFinalization) error {
	deliveryID := strings.TrimPrefix(job.RuntimeInputID, "agent_mail:")
	if deliveryID == "" || deliveryID == job.RuntimeInputID {
		return InvalidRuntimeFinalizationIdentity("agent mail runtime input id is invalid")
	}
	if inbox.Status == "committed" {
		_, err := committedAgentMailSourceEventTx(ctx, tx, job, inbox)
		return err
	}
	envelope, err := LoadStoredAgentMailEnvelopeByDeliveryTx(ctx, tx, job.WorkspaceID, job.SessionID, deliveryID)
	if err != nil {
		if status.Code(err) == codes.NotFound {
			return InvalidRuntimeFinalizationIdentity("agent mail envelope is missing")
		}
		return err
	}
	if envelope.TargetThreadID != job.SessionThreadID || envelope.SourceThreadID == "" {
		return InvalidRuntimeFinalizationIdentity("agent mail envelope conflicts with Queue custody")
	}
	if inbox.Status == "queued" {
		if len(inbox.EventIDs) == 0 && !inbox.SequenceFrom.Valid && !inbox.SequenceTo.Valid {
			return nil
		}
	}
	receivedEventID := StableRuntimeID("agent_mail_received_event", job.WorkspaceID, job.SessionID, job.SessionThreadID, deliveryID)
	if len(inbox.EventIDs) != 1 || inbox.EventIDs[0] != receivedEventID || !inbox.SequenceFrom.Valid || !inbox.SequenceTo.Valid || inbox.SequenceFrom.Int64 != inbox.SequenceTo.Int64 {
		return InvalidRuntimeFinalizationIdentity("agent mail received identity conflicts with Inbox custody")
	}
	return nil
}

func committedAgentMailSourceEventTx(
	ctx context.Context,
	tx *dbconnect.Tx,
	job InputIdentity,
	inbox InputFinalization,
) (string, error) {
	deliveryID := strings.TrimPrefix(job.RuntimeInputID, "agent_mail:")
	if deliveryID == "" || deliveryID == job.RuntimeInputID || len(inbox.EventIDs) != 1 ||
		!inbox.SequenceFrom.Valid || !inbox.SequenceTo.Valid || inbox.SequenceFrom.Int64 != inbox.SequenceTo.Int64 {
		return "", InvalidRuntimeFinalizationIdentity("committed agent mail identity is invalid")
	}
	var messageSequence int64
	err := tx.QueryRow(ctx, `SELECT sequence FROM session_messages
		WHERE workspace_id=$1 AND session_id=$2 AND session_thread_id=$3 AND input_key=$4
		FOR UPDATE`,
		job.WorkspaceID, job.SessionID, job.SessionThreadID, job.RuntimeInputID,
	).Scan(&messageSequence)
	if dbconnect.IsNoRows(err) {
		return "", InvalidRuntimeFinalizationIdentity("committed agent mail Message relation is missing")
	}
	if err != nil {
		return "", err
	}
	return inbox.EventIDs[0], nil
}

func validateTaskNotificationFinalizationIdentityTx(ctx context.Context, tx *dbconnect.Tx, job InputIdentity) error {
	taskID := TaskNotificationTaskID(job.RuntimeInputID)
	if taskID == "" {
		return InvalidRuntimeFinalizationIdentity("task notification runtime input id is invalid")
	}
	var threadID, sourceToolUseEventID, taskStatus string
	var terminalResultJSON sql.NullString
	var sourceExists bool
	err := tx.QueryRow(ctx, `SELECT task.session_thread_id, task.source_tool_use_event_id, task.status,
		task.terminal_result_json, EXISTS (
			SELECT 1 FROM session_tool_calls source WHERE source.workspace_id=task.workspace_id
			AND source.session_id=task.session_id AND source.session_thread_id=task.session_thread_id
			AND source.tool_use_event_id=task.source_tool_use_event_id
		)
		FROM session_background_tasks task
		WHERE task.workspace_id=$1 AND task.session_id=$2 AND task.task_id=$3 FOR UPDATE`,
		job.WorkspaceID, job.SessionID, taskID,
	).Scan(&threadID, &sourceToolUseEventID, &taskStatus, &terminalResultJSON, &sourceExists)
	if dbconnect.IsNoRows(err) {
		return InvalidRuntimeFinalizationIdentity("task notification source is missing")
	}
	if err != nil {
		return err
	}
	if threadID != job.SessionThreadID || sourceToolUseEventID == "" || !sourceExists || !ValidBackgroundTaskTerminalStatus(taskStatus) ||
		!terminalResultJSON.Valid || !json.Valid([]byte(terminalResultJSON.String)) {
		return InvalidRuntimeFinalizationIdentity("task notification source conflicts with Queue custody")
	}
	return nil
}

func InvalidRuntimeFinalizationIdentity(message string) error {
	return PreparationError{Kind: "invalid_runtime_job_payload", Message: message, Retryable: false}
}

func RuntimeTaskNotificationStatus(terminalStatus string) string {
	switch terminalStatus {
	case "completed":
		return "completed"
	case "failed", "unknown_outcome":
		return "failed"
	case "cancelled":
		return "cancelled"
	case "expired":
		return "expired"
	default:
		return ""
	}
}

func ParkTaskNotificationInboxTx(
	ctx context.Context,
	tx *dbconnect.Tx,
	workspaceID string,
	sessionID string,
	threadID string,
	runtimeInputID string,
	binding Binding,
	now time.Time,
) (bool, error) {
	result, err := tx.Exec(ctx, `UPDATE session_runtime_inbox
		SET status='parked',
		    binding_id=COALESCE(binding_id,$6),
		    binding_generation=COALESCE(binding_generation,$7),
		    target_pod_uid=COALESCE(target_pod_uid,$8),
		    updated_at=$5
		WHERE workspace_id=$1 AND session_id=$2 AND session_thread_id=$3 AND runtime_input_id=$4
		  AND input_kind='task_notification' AND status IN ('queued','delivering','accepted','parked')
		  AND run_id IS NULL`,
		workspaceID, sessionID, threadID, runtimeInputID, now,
		binding.BindingID, binding.BindingGeneration, binding.PodUID,
	)
	if err != nil {
		return false, err
	}
	return RowsAffected(result), nil
}

func TaskNotificationTaskID(runtimeInputID string) string {
	value := strings.TrimSpace(runtimeInputID)
	for _, prefix := range []string{"task_notification:"} {
		if strings.HasPrefix(value, prefix) {
			return strings.TrimSpace(strings.TrimPrefix(value, prefix))
		}
	}
	return value
}

func SettleEnteredTaskNotificationInputTx(ctx context.Context, tx *dbconnect.Tx, scope *bridgev1.RuntimeScope, runtimeInputID string, now time.Time) (bool, error) {
	result, err := tx.Exec(ctx, `UPDATE session_runtime_inbox SET status='committed',
		committed_at=COALESCE(committed_at,$5),updated_at=$5
		WHERE workspace_id=$1 AND session_id=$2 AND runtime_input_id=$3
		  AND input_kind='task_notification' AND status IN ('delivering','accepted')
		  AND session_thread_id=$4`,
		scope.GetWorkspaceId(), scope.GetSessionId(), runtimeInputID, scope.GetSessionThreadId(), now,
	)
	if err != nil {
		return false, err
	}
	return RowsAffected(result), nil
}

func CommitTaskNotificationInputTx(ctx context.Context, tx *dbconnect.Tx, scope *bridgev1.RuntimeScope, runtimeInputID string, now time.Time) (bool, error) {
	runID, err := ThreadRunIDTx(ctx, tx, scope)
	if err != nil {
		return false, err
	}
	result, err := tx.Exec(ctx,
		`UPDATE session_runtime_inbox
		    SET status = 'committed', committed_at = COALESCE(committed_at, $8), updated_at = $8,
		        run_id = COALESCE(run_id, NULLIF($9, ''))
		  WHERE workspace_id = $1 AND session_id = $2 AND session_thread_id = $3
		    AND runtime_input_id = $4 AND binding_id = $5 AND binding_generation = $6
		    AND target_pod_uid = $7 AND input_kind = 'task_notification'
		    AND status IN ('delivering', 'accepted')`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(),
		runtimeInputID, scope.GetBinding().GetBindingId(),
		scope.GetBinding().GetBindingGeneration(), scope.GetBinding().GetTargetPodUid(), now, runID,
	)
	if err != nil {
		return false, err
	}
	return RowsAffected(result), nil
}

func DeadLetterTaskNotificationInputTx(ctx context.Context, tx *dbconnect.Tx, scope *bridgev1.RuntimeScope, runtimeInputID, reasonCode string, now time.Time) (bool, error) {
	result, err := tx.Exec(ctx, `UPDATE session_runtime_inbox
		SET status='dead_lettered', rejection_reason_code=$9, updated_at=$8
		WHERE workspace_id=$1 AND session_id=$2 AND session_thread_id=$3 AND runtime_input_id=$4
		  AND binding_id=$5 AND binding_generation=$6 AND target_pod_uid=$7
		  AND input_kind='task_notification' AND status IN ('delivering','accepted') AND run_id IS NULL`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), runtimeInputID,
		scope.GetBinding().GetBindingId(), scope.GetBinding().GetBindingGeneration(), scope.GetBinding().GetTargetPodUid(), now, reasonCode,
	)
	if err != nil {
		return false, err
	}
	return RowsAffected(result), nil
}
