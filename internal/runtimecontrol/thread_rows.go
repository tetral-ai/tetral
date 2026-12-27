package runtimecontrol

import (
	"context"
	"database/sql"
	"encoding/json"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/jackc/pgx/v5/pgtype"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

const (
	StopReasonEndTurn          = "end_turn"
	StopReasonRequiresAction   = "requires_action"
	StopReasonRetriesExhausted = "retries_exhausted"

	retryDelayBase         = time.Second
	retryDelayMaxDoublings = 6
	RetryDelayCeiling      = 120 * time.Second
)

type ThreadRow struct {
	ThreadID            string
	Role                string
	Visibility          string
	AgentJSON           sql.NullString
	ParentThreadID      sql.NullString
	TaskName            sql.NullString
	Status              string
	RunID               string
	RunInterrupted      bool
	TurnError           string
	TurnErrorStopReason string
	ProviderAttempts    int64
	CompactionAttempts  int64
	RetryAt             sql.NullTime
	StopReason          string
	StopReasonEventIDs  []string

	BackgroundSummaryFailures int64
}

func (r ThreadRow) HasOpenRun() bool { return r.RunID != "" }

func (r ThreadRow) HasTurnError() bool { return r.TurnError != "" }

const threadRowSelectSQL = `SELECT id, role, visibility, agent_json, parent_thread_id, task_name, status,
	COALESCE(run_id, ''), run_interrupted, COALESCE(turn_error, ''), COALESCE(turn_error_stop_reason, ''),
	provider_attempts, compaction_attempts, retry_at, COALESCE(stop_reason, ''), stop_reason_event_ids,
	background_summary_failures
	FROM session_threads
	WHERE workspace_id = $1 AND session_id = $2 AND id = $3`

func scanThreadRow(row interface{ Scan(...any) error }) (ThreadRow, error) {
	var thread ThreadRow
	err := row.Scan(
		&thread.ThreadID, &thread.Role, &thread.Visibility, &thread.AgentJSON, &thread.ParentThreadID, &thread.TaskName, &thread.Status,
		&thread.RunID, &thread.RunInterrupted, &thread.TurnError, &thread.TurnErrorStopReason,
		&thread.ProviderAttempts, &thread.CompactionAttempts, &thread.RetryAt, &thread.StopReason, pgtype.NewMap().SQLScanner(&thread.StopReasonEventIDs),
		&thread.BackgroundSummaryFailures,
	)
	return thread, err
}

func ReadThreadRowTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope) (ThreadRow, error) {
	return readThreadRowTx(ctx, tx, scope, "")
}

func LockThreadRowTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope) (ThreadRow, error) {
	return readThreadRowTx(ctx, tx, scope, " FOR UPDATE")
}

func readThreadRowTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, lock string) (ThreadRow, error) {
	thread, err := scanThreadRow(tx.QueryRow(ctx, threadRowSelectSQL+lock,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId()))
	if dbconnect.IsNoRows(err) {
		return ThreadRow{}, CloseoutUnrepairableError(status.Error(codes.FailedPrecondition, "runtime thread is stale"))
	}
	return thread, err
}

func ThreadRunIDTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope) (string, error) {
	var runID sql.NullString
	err := tx.QueryRow(ctx,
		`SELECT run_id FROM session_threads WHERE workspace_id = $1 AND session_id = $2 AND id = $3`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(),
	).Scan(&runID)
	if dbconnect.IsNoRows(err) {
		return "", nil
	}
	return runID.String, err
}

var errRuntimeInputNotDeliverable = status.Error(codes.FailedPrecondition, "runtime input is not deliverable")

var ErrRuntimeInputVoided = ScopeSupersededError(status.Error(codes.FailedPrecondition, "runtime input was voided"))

var ErrThreadArchived = ScopeSupersededError(status.Error(codes.FailedPrecondition, "thread is archived"))

func OpenThreadRunTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, runID string, runtimeInputIDs []string, now time.Time) error {
	if runID == "" {
		return status.Error(codes.InvalidArgument, "run id is required")
	}
	if len(runtimeInputIDs) > 0 {
		var takeable, voided int
		if err := tx.QueryRow(ctx,
			`SELECT count(*) FILTER (WHERE status IN ('queued', 'delivering', 'accepted') AND run_id IS NULL),
			        count(*) FILTER (WHERE status IN ('cancelled', 'parked'))
			   FROM session_runtime_inbox
			  WHERE workspace_id = $1 AND session_id = $2 AND session_thread_id = $3
			    AND runtime_input_id = ANY($4::text[])`,
			scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), runtimeInputIDs,
		).Scan(&takeable, &voided); err != nil {
			return err
		}
		if voided > 0 {
			return ErrRuntimeInputVoided
		}
		if takeable != len(uniqueStrings(runtimeInputIDs)) {
			return errRuntimeInputNotDeliverable
		}
		if _, err := tx.Exec(ctx,
			`UPDATE session_runtime_inbox
			    SET run_id = $4, updated_at = $6
			  WHERE workspace_id = $1 AND session_id = $2 AND session_thread_id = $3
			    AND runtime_input_id = ANY($5::text[])`,
			scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), runID, runtimeInputIDs, now,
		); err != nil {
			return err
		}
	}
	result, err := tx.Exec(ctx,
		`UPDATE session_threads
		    SET status = 'running', run_id = $4, run_interrupted = FALSE, run_interrupted_by = NULL, retry_at = NULL,
		        last_active_at = $5, updated_at = $5
		  WHERE workspace_id = $1 AND session_id = $2 AND id = $3
		    AND status NOT IN ('closed_for_runtime', 'terminated', 'failed')
		    AND archived_at IS NULL
		    AND NOT EXISTS (SELECT 1 FROM sessions
		                     WHERE sessions.workspace_id = session_threads.workspace_id AND sessions.id = session_threads.session_id
		                       AND sessions.lifecycle_state = 'archived')`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), runID, now,
	)
	if err != nil {
		return err
	}
	if RowsAffected(result) {
		return nil
	}
	var archived bool
	if err := tx.QueryRow(ctx,
		`SELECT thread.archived_at IS NOT NULL OR session.lifecycle_state = 'archived'
		   FROM session_threads thread
		   JOIN sessions session ON session.workspace_id = thread.workspace_id AND session.id = thread.session_id
		  WHERE thread.workspace_id = $1 AND thread.session_id = $2 AND thread.id = $3`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(),
	).Scan(&archived); err != nil && !dbconnect.IsNoRows(err) {
		return err
	}
	if archived {
		return ErrThreadArchived
	}
	return status.Error(codes.FailedPrecondition, "thread does not accept new Runtime events")
}

func uniqueStrings(values []string) []string {
	seen := make(map[string]struct{}, len(values))
	unique := make([]string, 0, len(values))
	for _, value := range values {
		if _, ok := seen[value]; ok {
			continue
		}
		seen[value] = struct{}{}
		unique = append(unique, value)
	}
	return unique
}

func ResumeRescheduledThreadTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, now time.Time) (bool, error) {
	result, err := tx.Exec(ctx,
		`UPDATE session_threads
		    SET status = 'running', retry_at = NULL, last_active_at = $4, updated_at = $4
		  WHERE workspace_id = $1 AND session_id = $2 AND id = $3 AND status = 'rescheduling'`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), now,
	)
	if err != nil {
		return false, err
	}
	return RowsAffected(result), nil
}

type RetryAttempt struct {
	Admitted bool
	Attempt  int64
	RetryAt  time.Time
}

func RetryDelay(earlierAttempts int64) time.Duration {
	doublings := earlierAttempts
	if doublings < 0 {
		doublings = 0
	}
	if doublings > retryDelayMaxDoublings {
		doublings = retryDelayMaxDoublings
	}
	return min(retryDelayBase<<doublings, RetryDelayCeiling)
}

func CountBackgroundSummaryFailureTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, now time.Time) (int64, error) {
	var failures int64
	err := tx.QueryRow(ctx,
		`UPDATE session_threads
		    SET background_summary_failures = background_summary_failures + 1, updated_at = $4
		  WHERE workspace_id = $1 AND session_id = $2 AND id = $3
		  RETURNING background_summary_failures`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), now,
	).Scan(&failures)
	return failures, err
}

func ResetBackgroundSummaryFailuresTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, now time.Time) error {
	_, err := tx.Exec(ctx,
		`UPDATE session_threads SET background_summary_failures = 0, updated_at = $4
		  WHERE workspace_id = $1 AND session_id = $2 AND id = $3`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), now,
	)
	return err
}

func renewProviderAttemptsTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, now time.Time) error {
	_, err := tx.Exec(ctx,
		`UPDATE session_threads SET provider_attempts = 0, updated_at = $4
		  WHERE workspace_id = $1 AND session_id = $2 AND id = $3 AND provider_attempts > 0`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), now,
	)
	return err
}

func CountRetryAttemptTx(
	ctx context.Context,
	tx *dbconnect.Tx,
	scope *agentcontrollerv1.RuntimeScope,
	requestKind string,
	budget int64,
	providerDelay *time.Duration,
	now time.Time,
) (RetryAttempt, error) {
	thread, err := LockThreadRowTx(ctx, tx, scope)
	if err != nil {
		return RetryAttempt{}, err
	}
	column := "provider_attempts"
	earlier := thread.ProviderAttempts
	if requestKind == RequestKindCompactionSummary {
		column = "compaction_attempts"
		earlier = thread.CompactionAttempts
	}
	attempt := earlier + 1
	if attempt > budget {
		return RetryAttempt{Attempt: attempt}, nil
	}
	delay := RetryDelay(earlier)
	if providerDelay != nil {
		delay = min(max(*providerDelay, 0), RetryDelayCeiling)
	}
	retryAt := now.Add(delay)
	if _, err := tx.Exec(ctx,
		`UPDATE session_threads
		    SET `+column+` = `+column+` + 1, status = 'rescheduling', retry_at = $4, last_active_at = $5, updated_at = $5
		  WHERE workspace_id = $1 AND session_id = $2 AND id = $3`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), retryAt, now,
	); err != nil {
		return RetryAttempt{}, err
	}
	return RetryAttempt{Admitted: true, Attempt: attempt, RetryAt: retryAt}, nil
}

const (
	RetryStatusTerminal  = "terminal"
	RetryStatusExhausted = "exhausted"

	sessionErrorMessageMaxBytes = 4096
)

type SessionError struct {
	Type        string
	Message     string
	RetryStatus string
}

func (e SessionError) Validate() error {
	if e.Type == "" || e.Message == "" || len(e.Message) > sessionErrorMessageMaxBytes {
		return status.Error(codes.InvalidArgument, "session error is invalid")
	}
	if e.RetryStatus != RetryStatusTerminal && e.RetryStatus != RetryStatusExhausted {
		return status.Error(codes.InvalidArgument, "session error retry status is invalid")
	}
	return nil
}

func (e SessionError) PayloadJSON() (string, error) {
	return MarshalJSON(map[string]any{
		"type": "session.error",
		"error": map[string]any{
			"type":         e.Type,
			"message":      e.Message,
			"retry_status": map[string]any{"type": e.RetryStatus},
		},
	})
}

func ParseSessionErrorPayload(payloadJSON string) (SessionError, error) {
	var payload struct {
		Error struct {
			Type        string `json:"type"`
			Message     string `json:"message"`
			RetryStatus struct {
				Type string `json:"type"`
			} `json:"retry_status"`
		} `json:"error"`
	}
	if err := json.Unmarshal([]byte(payloadJSON), &payload); err != nil {
		return SessionError{}, status.Error(codes.FailedPrecondition, "stored session error is malformed")
	}
	sessionError := SessionError{Type: payload.Error.Type, Message: payload.Error.Message, RetryStatus: payload.Error.RetryStatus.Type}
	if err := sessionError.Validate(); err != nil {
		return SessionError{}, status.Error(codes.FailedPrecondition, "stored session error is malformed")
	}
	return sessionError, nil
}

func StoreTurnErrorTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, turnError SessionError, stopReason string, now time.Time) error {
	if err := turnError.Validate(); err != nil {
		return err
	}
	if stopReason != StopReasonRetriesExhausted && stopReason != StopReasonEndTurn {
		return status.Error(codes.InvalidArgument, "turn error stop reason is invalid")
	}
	payloadJSON, err := turnError.PayloadJSON()
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx,
		`UPDATE session_threads
		    SET turn_error = $4, turn_error_stop_reason = $5, updated_at = $6
		  WHERE workspace_id = $1 AND session_id = $2 AND id = $3`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), payloadJSON, stopReason, now,
	)
	return err
}

func InterruptThreadRunTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, interruptRuntimeInputID string, now time.Time) error {
	_, err := tx.Exec(ctx,
		`UPDATE session_threads
		    SET run_interrupted = TRUE, run_interrupted_by = COALESCE(run_interrupted_by, $5),
		        status = 'running', retry_at = NULL,
		        turn_error = NULL, turn_error_stop_reason = NULL, updated_at = $4
		  WHERE workspace_id = $1 AND session_id = $2 AND id = $3 AND run_id IS NOT NULL`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), now, interruptRuntimeInputID,
	)
	return err
}

func ClearTurnErrorTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, now time.Time) error {
	_, err := tx.Exec(ctx,
		`UPDATE session_threads
		    SET turn_error = NULL, turn_error_stop_reason = NULL, updated_at = $4
		  WHERE workspace_id = $1 AND session_id = $2 AND id = $3`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), now,
	)
	return err
}

func WriteThreadIdleRowTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, stopReason string, eventIDs []string, now time.Time) error {
	if stopReason == StopReasonRequiresAction {
		if len(eventIDs) == 0 {
			return status.Error(codes.InvalidArgument, "requires_action names no waiting call")
		}
		_, err := tx.Exec(ctx,
			`UPDATE session_threads
			    SET status = CASE WHEN status = 'closed_for_runtime' THEN status ELSE 'idle' END,
			        stop_reason = $4, stop_reason_event_ids = $5,
			        run_id = NULL, run_interrupted = FALSE, run_interrupted_by = NULL, retry_at = NULL, updated_at = $6
			  WHERE workspace_id = $1 AND session_id = $2 AND id = $3`,
			scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), stopReason, eventIDs, now,
		)
		return err
	}
	if stopReason != StopReasonEndTurn && stopReason != StopReasonRetriesExhausted {
		return status.Error(codes.InvalidArgument, "idle stop reason is invalid")
	}
	_, err := tx.Exec(ctx,
		`UPDATE session_threads
		    SET status = CASE WHEN status = 'closed_for_runtime' THEN status ELSE 'idle' END,
		        stop_reason = $4, stop_reason_event_ids = '{}',
		        run_id = NULL, run_interrupted = FALSE, run_interrupted_by = NULL, retry_at = NULL,
		        turn_error = NULL, turn_error_stop_reason = NULL,
		        provider_attempts = 0, compaction_attempts = 0, updated_at = $5
		  WHERE workspace_id = $1 AND session_id = $2 AND id = $3`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), stopReason, now,
	)
	return err
}

func StopReasonJSON(stopReason string, eventIDs []string) (string, error) {
	if stopReason == StopReasonRequiresAction {
		return MarshalJSON(map[string]any{"type": stopReason, "event_ids": append([]string{}, eventIDs...)})
	}
	return MarshalJSON(map[string]any{"type": stopReason})
}

type SessionThreadRow struct {
	WorkspaceID    string
	ID             string
	SessionID      string
	ParentThreadID *string
	Role           string
	Visibility     string
	Status         string
	AgentJSON      *string
	Title          *string
	TaskName       *string
	IsTrunk        bool
	CreatedAt      time.Time
	LastActiveAt   time.Time
	ClosedAt       *time.Time
	ArchivedAt     *time.Time
	UpdatedAt      time.Time
}

func InsertSessionThreadTx(ctx context.Context, tx *dbconnect.Tx, thread SessionThreadRow) error {
	_, err := tx.Exec(ctx,
		`INSERT INTO session_threads (
				workspace_id, id, session_id, parent_thread_id, role, visibility, status,
				agent_json, title, task_name, is_trunk, created_at, last_active_at, closed_at, archived_at, updated_at
			) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16)`,
		thread.WorkspaceID,
		thread.ID,
		thread.SessionID,
		optionalText(thread.ParentThreadID),
		thread.Role,
		thread.Visibility,
		thread.Status,
		optionalText(thread.AgentJSON),
		optionalText(thread.Title),
		optionalText(thread.TaskName),
		thread.IsTrunk,
		thread.CreatedAt,
		thread.LastActiveAt,
		thread.ClosedAt,
		thread.ArchivedAt,
		thread.UpdatedAt,
	)
	return err
}

func ArchiveThreadTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID, threadID string, archivedAt time.Time) (bool, error) {
	result, err := tx.Exec(ctx,
		`UPDATE session_threads
		    SET archived_at = $4,
		        updated_at = $4
		  WHERE workspace_id = $1
		    AND session_id = $2
		    AND id = $3
		    AND archived_at IS NULL`,
		workspaceID, sessionID, threadID, archivedAt,
	)
	if err != nil {
		return false, err
	}
	return RowsAffected(result), nil
}

func optionalText(value *string) any {
	if value == nil {
		return nil
	}
	return *value
}
