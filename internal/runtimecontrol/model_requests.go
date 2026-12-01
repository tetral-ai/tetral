package runtimecontrol

import (
	"context"
	"database/sql"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/id"
	"github.com/tetral-ai/tetral/internal/sessioneventwrite"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

const (
	ModelRequestOpen        = "open"
	ModelRequestCompleted   = "completed"
	ModelRequestFailed      = "failed"
	ModelRequestInterrupted = "interrupted"

	ReplyCutInterruptedText = "The previous response was interrupted by the user before it was complete."
	ReplyCutStoppedText     = "The previous response stopped before it was complete."
)

type ModelRequestRow struct {
	SessionThreadID               string
	ModelRequestID                string
	RequestKind                   string
	ContextThroughMessageSequence int64
	StartEventID                  string
	StartSequence                 int64
	State                         string
	ErrorKind                     sql.NullString
	RunID                         sql.NullString
	Usage                         Usage
	ProviderUsageJSON             sql.NullString
	StartedAt                     time.Time
	EndedAt                       sql.NullTime
}

const modelRequestColumnsSQL = `session_thread_id, model_request_id, request_kind, context_through_message_sequence,
	start_event_id, start_sequence, state, error_kind, run_id,
	input_total_tokens, input_uncached_tokens, input_cache_read_tokens, input_cache_write_tokens,
	output_total_tokens, output_reasoning_tokens, total_tokens, provider_usage_json, started_at, ended_at`

func scanModelRequestRow(row interface{ Scan(...any) error }) (ModelRequestRow, error) {
	var request ModelRequestRow
	var cacheRead, cacheWrite, reasoning, total sql.NullInt64
	err := row.Scan(
		&request.SessionThreadID, &request.ModelRequestID, &request.RequestKind, &request.ContextThroughMessageSequence,
		&request.StartEventID, &request.StartSequence, &request.State, &request.ErrorKind, &request.RunID,
		&request.Usage.InputTotal, &request.Usage.InputUncached, &cacheRead, &cacheWrite,
		&request.Usage.OutputTotal, &reasoning, &total, &request.ProviderUsageJSON, &request.StartedAt, &request.EndedAt,
	)
	request.Usage.InputCacheRead = nullableInt64(cacheRead)
	request.Usage.InputCacheWrite = nullableInt64(cacheWrite)
	request.Usage.OutputReasoning = nullableInt64(reasoning)
	request.Usage.Total = nullableInt64(total)
	return request, err
}

func nullableInt64(value sql.NullInt64) *int64 {
	if !value.Valid {
		return nil
	}
	return &value.Int64
}

func ReadModelRequestTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, modelRequestID string, lock bool) (ModelRequestRow, bool, error) {
	query := `SELECT ` + modelRequestColumnsSQL + ` FROM session_model_requests
		WHERE workspace_id = $1 AND session_id = $2 AND session_thread_id = $3 AND model_request_id = $4`
	if lock {
		query += ` FOR UPDATE`
	}
	request, err := scanModelRequestRow(tx.QueryRow(ctx, query,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), modelRequestID))
	if dbconnect.IsNoRows(err) {
		return ModelRequestRow{}, false, nil
	}
	return request, err == nil, err
}

func ThreadModelRequestsTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID string, threadIDs []string, state string, lock bool) ([]ModelRequestRow, error) {
	query := `SELECT ` + modelRequestColumnsSQL + ` FROM session_model_requests
		WHERE workspace_id = $1 AND session_id = $2 AND session_thread_id = ANY($3::text[]) AND ($4 = '' OR state = $4)
		ORDER BY start_sequence, model_request_id`
	if lock {
		query += ` FOR UPDATE`
	}
	rows, err := tx.Query(ctx, query, workspaceID, sessionID, threadIDs, state)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	requests := make([]ModelRequestRow, 0)
	for rows.Next() {
		request, err := scanModelRequestRow(rows)
		if err != nil {
			return nil, err
		}
		requests = append(requests, request)
	}
	return requests, rows.Err()
}

func LatestEndedModelRequestTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, completedOnly bool) (ModelRequestRow, bool, error) {
	request, err := scanModelRequestRow(tx.QueryRow(ctx,
		`SELECT `+modelRequestColumnsSQL+` FROM session_model_requests r
		  WHERE r.workspace_id = $1 AND r.session_id = $2 AND r.session_thread_id = $3
		    AND r.request_kind IN ('agent_provider_request', 'approval_reviewer')
		    AND r.state <> 'open' AND (NOT $4 OR r.state = 'completed')
		    AND r.context_through_message_sequence >= COALESCE((
		        SELECT MAX(m.sequence) FROM session_messages m
		         WHERE m.workspace_id = r.workspace_id AND m.session_id = r.session_id
		           AND m.session_thread_id = r.session_thread_id AND m.kind = 'compaction'), 0)
		  ORDER BY r.start_sequence DESC
		  LIMIT 1`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), completedOnly))
	if dbconnect.IsNoRows(err) {
		return ModelRequestRow{}, false, nil
	}
	return request, err == nil, err
}

type ModelRequestStart struct {
	Scope                         *agentcontrollerv1.RuntimeScope
	ModelRequestID                string
	RequestKind                   string
	ContextThroughMessageSequence int64
	StartEventID                  string
	StartSequence                 int64
	Now                           time.Time
}

func StartModelRequestTx(ctx context.Context, tx *dbconnect.Tx, start ModelRequestStart) error {
	scope := start.Scope
	var exists, anotherOpen bool
	if err := tx.QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM session_model_requests WHERE workspace_id = $1 AND session_id = $2 AND model_request_id = $4),
		        EXISTS (SELECT 1 FROM session_model_requests WHERE workspace_id = $1 AND session_id = $2 AND session_thread_id = $3 AND state = 'open')`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), start.ModelRequestID,
	).Scan(&exists, &anotherOpen); err != nil {
		return err
	}
	if exists {
		return status.Error(codes.AlreadyExists, "model request already has a durable start")
	}
	if anotherOpen {
		return status.Error(codes.FailedPrecondition, "another model request is already open")
	}
	runID, err := ThreadRunIDTx(ctx, tx, scope)
	if err != nil {
		return err
	}
	if _, err := tx.Exec(ctx,
		`INSERT INTO session_model_requests (
			workspace_id, session_id, session_thread_id, model_request_id, request_kind,
			context_through_message_sequence, start_event_id, start_sequence, state, run_id, started_at
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 'open', NULLIF($9, ''), $10)`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), start.ModelRequestID, start.RequestKind,
		start.ContextThroughMessageSequence, start.StartEventID, start.StartSequence, runID, start.Now,
	); err != nil {
		return err
	}
	_, err = ResumeRescheduledThreadTx(ctx, tx, scope, start.Now)
	return err
}

func RequireModelRequestOpenTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, modelRequestID string) error {
	if modelRequestID == "" {
		return status.Error(codes.InvalidArgument, "model request id is required")
	}
	request, ok, err := ReadModelRequestTx(ctx, tx, scope, modelRequestID, false)
	if err != nil {
		return err
	}
	if !ok {
		return status.Error(codes.FailedPrecondition, "model request start is not durable")
	}
	if request.State != ModelRequestOpen {
		return ModelRequestSealedError(status.Error(codes.FailedPrecondition, "model request is already sealed"))
	}
	return nil
}

type ModelRequestEnd struct {
	Scope             *agentcontrollerv1.RuntimeScope
	Thread            ThreadMutationScope
	ModelRequestID    string
	State             string
	ErrorKind         string
	Usage             Usage
	ProviderUsageJSON string
	RuntimeWriteID    string
	Now               time.Time
}

type ModelRequestEnded struct {
	EventID         string
	Request         ModelRequestRow
	ReplyCutEntered bool
}

func EndModelRequestTx(ctx context.Context, tx *dbconnect.Tx, end ModelRequestEnd) (ModelRequestEnded, error) {
	scope := end.Scope
	switch end.State {
	case ModelRequestCompleted:
		if end.ErrorKind != "" {
			return ModelRequestEnded{}, status.Error(codes.InvalidArgument, "a completed request has no error kind")
		}
	case ModelRequestFailed:
		if end.ErrorKind == "" {
			return ModelRequestEnded{}, status.Error(codes.InvalidArgument, "error_kind is required for request errors")
		}
	case ModelRequestInterrupted:
	default:
		return ModelRequestEnded{}, status.Error(codes.InvalidArgument, "model request end state is invalid")
	}
	request, ok, err := ReadModelRequestTx(ctx, tx, scope, end.ModelRequestID, true)
	if err != nil {
		return ModelRequestEnded{}, err
	}
	if !ok {
		return ModelRequestEnded{}, status.Error(codes.FailedPrecondition, "model request start span is missing")
	}
	if request.State != ModelRequestOpen {
		return ModelRequestEnded{}, ModelRequestSealedError(status.Error(codes.FailedPrecondition, "model request is already sealed"))
	}
	payloadJSON, err := modelRequestEndPayloadJSON(request.StartEventID, end.State != ModelRequestCompleted, end.Usage)
	if err != nil {
		return ModelRequestEnded{}, err
	}
	visibility, sessionVisible := end.Thread.PublicProjection("span.model_request_end")
	eventID := id.New("evt_")
	sequence, err := NextSessionEventSequenceTx(ctx, tx, scope)
	if err != nil {
		return ModelRequestEnded{}, err
	}
	if _, err := sessioneventwrite.InsertInitialTx(ctx, tx, sessioneventwrite.InitialEvent{
		WorkspaceID: scope.GetWorkspaceId(), SessionID: scope.GetSessionId(), SessionThreadID: scope.GetSessionThreadId(),
		EventID: eventID, Sequence: sequence, Type: "span.model_request_end", PayloadJSON: payloadJSON,
		Visibility: visibility, SessionVisible: sessionVisible, RuntimeWriteID: end.RuntimeWriteID,
		ModelRequestID: end.ModelRequestID, CreatedAt: end.Now, ProcessedAt: &end.Now,
	}); err != nil {
		return ModelRequestEnded{}, err
	}
	errorKind := any(nil)
	if end.ErrorKind != "" {
		errorKind = end.ErrorKind
	}
	providerUsage := any(nil)
	if end.ProviderUsageJSON != "" {
		providerUsage = end.ProviderUsageJSON
	}
	if _, err := tx.Exec(ctx,
		`UPDATE session_model_requests
		    SET state = $5, error_kind = $6,
		        input_total_tokens = $7, input_uncached_tokens = $8, input_cache_read_tokens = $9, input_cache_write_tokens = $10,
		        output_total_tokens = $11, output_reasoning_tokens = $12, total_tokens = $13, provider_usage_json = $14,
		        ended_at = $15
		  WHERE workspace_id = $1 AND session_id = $2 AND session_thread_id = $3 AND model_request_id = $4 AND state = 'open'`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), end.ModelRequestID, end.State, errorKind,
		end.Usage.InputTotal, end.Usage.InputUncached, end.Usage.InputCacheRead, end.Usage.InputCacheWrite,
		end.Usage.OutputTotal, end.Usage.OutputReasoning, end.Usage.Total, providerUsage, end.Now,
	); err != nil {
		return ModelRequestEnded{}, err
	}
	request.State = end.State
	request.ErrorKind = sql.NullString{String: end.ErrorKind, Valid: end.ErrorKind != ""}
	request.Usage = end.Usage
	request.EndedAt = sql.NullTime{Time: end.Now, Valid: true}
	ended := ModelRequestEnded{EventID: eventID, Request: request}
	if end.State != ModelRequestCompleted {
		text := ReplyCutStoppedText
		if end.State == ModelRequestInterrupted {
			text = ReplyCutInterruptedText
		}
		ended.ReplyCutEntered, err = AppendReplyCutTx(ctx, tx, scope, end.ModelRequestID, text, end.Now)
		if err != nil {
			return ModelRequestEnded{}, err
		}
	}
	return ended, nil
}

func modelRequestEndPayloadJSON(startEventID string, isError bool, usage Usage) (string, error) {
	cacheRead := int64(0)
	if usage.InputCacheRead != nil {
		cacheRead = *usage.InputCacheRead
	}
	cacheWrite := int64(0)
	if usage.InputCacheWrite != nil {
		cacheWrite = *usage.InputCacheWrite
	}
	return MarshalJSON(map[string]any{
		"type":                   "span.model_request_end",
		"model_request_start_id": startEventID,
		"is_error":               isError,
		"model_usage": map[string]any{
			"input_tokens":                usage.InputTotal,
			"output_tokens":               usage.OutputTotal,
			"cache_creation_input_tokens": cacheWrite,
			"cache_read_input_tokens":     cacheRead,
			"speed":                       nil,
		},
	})
}

func AppendReplyCutTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, modelRequestID string, text string, now time.Time) (bool, error) {
	var parts int64
	err := tx.QueryRow(ctx,
		`SELECT next_part_index FROM session_messages
		  WHERE workspace_id = $1 AND session_id = $2 AND session_thread_id = $3 AND model_request_id = $4 AND kind = 'assistant'`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), modelRequestID,
	).Scan(&parts)
	if dbconnect.IsNoRows(err) || (err == nil && parts == 0) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	_, inserted, err := InsertHistoryEntryTx(ctx, tx, HistoryEntry{
		Scope: scope, Kind: "runtime_notification", InputKey: "reply_cut:" + modelRequestID,
		Parts: []map[string]any{TextPart(text)}, Now: now,
	})
	return inserted, err
}
