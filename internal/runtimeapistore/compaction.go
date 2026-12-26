package runtimeapistore

import (
	"context"
	"database/sql"
	"encoding/json"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

const (
	summaryPathBackground = "background"
	summaryPathSync       = "sync"

	summaryStored  = "stored"
	summarySwapped = "swapped"
	summaryVoided  = "voided"

	voidReasonEntryChanged     = "entry_changed"
	voidReasonSwapFailed       = "swap_failed"
	voidReasonKeptPartTooLarge = "kept_part_too_large"
	voidReasonUnfinished       = "unfinished"

	threadContextCompactedEvent = "agent.thread_context_compacted"
)

type summaryRow struct {
	SessionThreadID                   string
	ModelRequestID                    string
	StartEventID                      string
	Path                              string
	State                             string
	CoversThroughSequence             int64
	CoversThroughParent               bool
	CoveredParts                      int64
	StartedAt                         time.Time
	EndedAt                           time.Time
	UsageJSON                         sql.NullString
	CheckpointMessageSequence         sql.NullInt64
	PreviousBackgroundSummaryFailures sql.NullInt64
}

type summaryUsage struct {
	InputTotal        int64  `json:"input_tokens"`
	InputUncached     int64  `json:"input_uncached_tokens"`
	InputCacheRead    *int64 `json:"cache_read_input_tokens"`
	InputCacheWrite   *int64 `json:"cache_creation_input_tokens"`
	OutputTotal       int64  `json:"output_tokens"`
	OutputReasoning   *int64 `json:"reasoning_output_tokens"`
	Total             *int64 `json:"total_tokens"`
	ProviderUsageJSON string `json:"provider_usage_json,omitempty"`
}

func encodeSummaryUsage(usage runtimecontrol.Usage, providerUsageJSON string) (string, error) {
	encoded, err := json.Marshal(summaryUsage{
		InputTotal: usage.InputTotal, InputUncached: usage.InputUncached,
		InputCacheRead: usage.InputCacheRead, InputCacheWrite: usage.InputCacheWrite,
		OutputTotal: usage.OutputTotal, OutputReasoning: usage.OutputReasoning, Total: usage.Total,
		ProviderUsageJSON: providerUsageJSON,
	})
	return string(encoded), err
}

func decodeSummaryUsage(raw sql.NullString) (runtimecontrol.Usage, string, error) {
	if !raw.Valid {
		return runtimecontrol.Usage{}, "", status.Error(codes.Internal, "a stored background summary has no usage")
	}
	var stored summaryUsage
	if err := json.Unmarshal([]byte(raw.String), &stored); err != nil {
		return runtimecontrol.Usage{}, "", status.Error(codes.Internal, "the usage of a stored summary is malformed")
	}
	return runtimecontrol.Usage{
		InputTotal: stored.InputTotal, InputUncached: stored.InputUncached,
		InputCacheRead: stored.InputCacheRead, InputCacheWrite: stored.InputCacheWrite,
		OutputTotal: stored.OutputTotal, OutputReasoning: stored.OutputReasoning, Total: stored.Total,
	}, stored.ProviderUsageJSON, nil
}

func lockSummaryWriteScopeTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope) error {
	proof, err := lockRuntimeReceiptScopeTx(ctx, tx, scope)
	if err != nil {
		return err
	}
	return proof.requireCurrent(tx)
}

func lockSummaryTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, modelRequestID string) (summaryRow, bool, error) {
	var row summaryRow
	err := tx.QueryRow(ctx,
		`SELECT session_thread_id, model_request_id, start_event_id, path, state,
		        covers_through_sequence, covers_through_parent, covered_parts, started_at, ended_at, usage_json,
		        checkpoint_message_sequence, previous_background_summary_failures
		   FROM session_thread_summaries
		  WHERE workspace_id = $1 AND session_id = $2 AND model_request_id = $3
		  FOR UPDATE`,
		scope.GetWorkspaceId(), scope.GetSessionId(), modelRequestID,
	).Scan(&row.SessionThreadID, &row.ModelRequestID, &row.StartEventID, &row.Path, &row.State,
		&row.CoversThroughSequence, &row.CoversThroughParent, &row.CoveredParts, &row.StartedAt, &row.EndedAt, &row.UsageJSON,
		&row.CheckpointMessageSequence, &row.PreviousBackgroundSummaryFailures)
	if dbconnect.IsNoRows(err) {
		return summaryRow{}, false, nil
	}
	return row, err == nil, err
}

func lockSummaryOfThreadTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, modelRequestID string) (summaryRow, error) {
	summary, found, err := lockSummaryTx(ctx, tx, scope, modelRequestID)
	if err != nil {
		return summaryRow{}, err
	}
	if !found || summary.SessionThreadID != scope.GetSessionThreadId() {
		return summaryRow{}, status.Error(codes.NotFound, "the thread has no summary of that model request")
	}
	return summary, nil
}

func threadHoldsStoredSummaryTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope) (bool, error) {
	var held bool
	err := tx.QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM session_thread_summaries
		  WHERE workspace_id = $1 AND session_id = $2 AND session_thread_id = $3 AND state = 'stored')`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(),
	).Scan(&held)
	return held, err
}

type summaryInsert struct {
	ModelRequestID        string
	StartEventID          string
	Path                  string
	Text                  string
	CoversThroughSequence int64
	CoversThroughParent   bool
	CoveredParts          int64
	StartedAt             time.Time
	EndedAt               time.Time
	UsageJSON             any
}

func insertStoredSummaryTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, summary summaryInsert, now time.Time) error {
	_, err := tx.Exec(ctx,
		`INSERT INTO session_thread_summaries (
			workspace_id, session_id, session_thread_id, model_request_id, start_event_id, request_kind, path, state,
			summary_text, covers_through_sequence, covers_through_parent, covered_parts,
			started_at, ended_at, usage_json, created_at, updated_at
		) VALUES ($1, $2, $3, $4, $5, $6, $7, 'stored', $8, $9, $10, $11, $12, $13, $14, $15, $15)`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), summary.ModelRequestID, summary.StartEventID,
		runtimecontrol.RequestKindCompactionSummary, summary.Path,
		summary.Text, summary.CoversThroughSequence, summary.CoversThroughParent, summary.CoveredParts,
		summary.StartedAt, summary.EndedAt, summary.UsageJSON, now,
	)
	return err
}

func storeSyncSummaryTx(
	ctx context.Context,
	tx *dbconnect.Tx,
	scope *agentcontrollerv1.RuntimeScope,
	reviewer bool,
	request runtimecontrol.ModelRequestRow,
	summary *agentcontrollerv1.StoredSyncSummary,
	now time.Time,
) error {
	held, err := threadHoldsStoredSummaryTx(ctx, tx, scope)
	if err != nil {
		return err
	}
	if held && !reviewer {
		return status.Error(codes.FailedPrecondition, "the thread already holds a stored summary")
	}
	if held {
		if _, err := tx.Exec(ctx,
			`UPDATE session_thread_summaries SET state = 'voided', void_reason = $4, updated_at = $5
			  WHERE workspace_id = $1 AND session_id = $2 AND session_thread_id = $3 AND state = 'stored'`,
			scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), voidReasonSwapFailed, now,
		); err != nil {
			return err
		}
	}
	return insertStoredSummaryTx(ctx, tx, scope, summaryInsert{
		ModelRequestID: request.ModelRequestID, StartEventID: request.StartEventID, Path: summaryPathSync,
		Text: summary.GetText(), CoversThroughSequence: summary.GetCoversThroughSequence(),
		CoversThroughParent: summary.GetCoversThroughParent(), CoveredParts: summary.GetCoveredParts(),
		StartedAt: request.StartedAt, EndedAt: now,
	}, now)
}

type backgroundRequestTimes struct {
	StartedAt time.Time
	EndedAt   time.Time
}

func parseBackgroundRequestTimes(startedAt, endedAt string) (backgroundRequestTimes, error) {
	started, startErr := time.Parse(time.RFC3339Nano, startedAt)
	ended, endErr := time.Parse(time.RFC3339Nano, endedAt)
	if startErr != nil || endErr != nil || ended.Before(started) {
		return backgroundRequestTimes{}, status.Error(codes.InvalidArgument, "the times of a background request are invalid")
	}
	return backgroundRequestTimes{StartedAt: started.UTC(), EndedAt: ended.UTC()}, nil
}

type backgroundRequest struct {
	ModelRequestID    string
	StartEventID      string
	State             string
	ErrorKind         string
	Usage             runtimecontrol.Usage
	ProviderUsageJSON string
	FailureCounted    bool
	Times             backgroundRequestTimes
}

func writeBackgroundRequestTx(
	ctx context.Context,
	tx *dbconnect.Tx,
	scope *agentcontrollerv1.RuntimeScope,
	thread runtimecontrol.ThreadMutationScope,
	request backgroundRequest,
	now time.Time,
) error {
	if err := runtimecontrol.RecordEndedModelRequestTx(ctx, tx, runtimecontrol.EndedModelRequest{
		Scope: scope, Thread: thread, ModelRequestID: request.ModelRequestID,
		RequestKind: runtimecontrol.RequestKindCompactionSummary, StartEventID: request.StartEventID,
		State: request.State, ErrorKind: request.ErrorKind, Usage: request.Usage, ProviderUsageJSON: request.ProviderUsageJSON,
		FailureCounted: request.FailureCounted, StartedAt: request.Times.StartedAt, EndedAt: request.Times.EndedAt, Now: now,
	}); err != nil {
		return err
	}
	return incrementSessionUsageTx(ctx, tx, scope, request.Usage, now)
}

func writeStoredBackgroundRequestTx(
	ctx context.Context,
	tx *dbconnect.Tx,
	scope *agentcontrollerv1.RuntimeScope,
	thread runtimecontrol.ThreadMutationScope,
	summary summaryRow,
	failureCounted bool,
	now time.Time,
) error {
	usage, providerUsageJSON, err := decodeSummaryUsage(summary.UsageJSON)
	if err != nil {
		return err
	}
	return writeBackgroundRequestTx(ctx, tx, scope, thread, backgroundRequest{
		ModelRequestID: summary.ModelRequestID, StartEventID: summary.StartEventID,
		State: runtimecontrol.ModelRequestCompleted, Usage: usage, ProviderUsageJSON: providerUsageJSON,
		FailureCounted: failureCounted, Times: backgroundRequestTimes{StartedAt: summary.StartedAt, EndedAt: summary.EndedAt},
	}, now)
}

func requireUnusedRequestIdentityTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, modelRequestID, startEventID string) error {
	var requestExists, eventExists bool
	if err := tx.QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM session_model_requests WHERE workspace_id = $1 AND session_id = $2 AND model_request_id = $3),
		        EXISTS (SELECT 1 FROM session_events WHERE event_id = $4)`,
		scope.GetWorkspaceId(), scope.GetSessionId(), modelRequestID, startEventID,
	).Scan(&requestExists, &eventExists); err != nil {
		return err
	}
	if requestExists || eventExists {
		return status.Error(codes.FailedPrecondition, "the identity of the background request is already used")
	}
	return nil
}

func (s *PostgreSQLStore) StoreSummary(ctx context.Context, request *agentcontrollerv1.StoreSummaryRequest) (*agentcontrollerv1.StoreSummaryResponse, error) {
	scope := request.GetScope()
	now := s.now()
	var response *agentcontrollerv1.StoreSummaryResponse
	err := s.withScopeTx(ctx, scope, "runtimeapi.store_summary", func(tx *dbconnect.Tx) error {
		if err := lockSummaryWriteScopeTx(ctx, tx, scope); err != nil {
			return err
		}
		if request.GetModelRequestId() == "" || !validEventIdentity(request.GetStartEventId()) ||
			request.GetRequestKind() != runtimecontrol.RequestKindCompactionSummary || request.GetText() == "" ||
			request.GetCoversThroughSequence() < 0 || request.GetCoveredParts() < 0 {
			return status.Error(codes.InvalidArgument, "the summary to store is incomplete")
		}
		times, err := parseBackgroundRequestTimes(request.GetStartedAt(), request.GetEndedAt())
		if err != nil {
			return err
		}
		usage, providerUsageJSON, err := requestEndUsage(request.GetUsage())
		if err != nil {
			return err
		}
		usageJSON, err := encodeSummaryUsage(usage, providerUsageJSON)
		if err != nil {
			return err
		}
		thread, err := runtimecontrol.LockThreadRowTx(ctx, tx, scope)
		if err != nil {
			return err
		}
		if thread.Role == "approval_reviewer" {
			return status.Error(codes.FailedPrecondition, "a reviewer thread stores no background summary")
		}
		existing, found, err := lockSummaryTx(ctx, tx, scope, request.GetModelRequestId())
		if err != nil {
			return err
		}
		if found {
			if existing.SessionThreadID != scope.GetSessionThreadId() {
				return status.Error(codes.FailedPrecondition, "the summary's model request belongs to another thread")
			}
			response = &agentcontrollerv1.StoreSummaryResponse{Outcome: &agentcontrollerv1.StoreSummaryResponse_Duplicate{Duplicate: &agentcontrollerv1.StoreSummaryDuplicate{}}}
			return nil
		}
		if err := runtimecontrol.BackgroundSummaryEndedTx(ctx, tx, scope); err != nil {
			return err
		}
		held, err := threadHoldsStoredSummaryTx(ctx, tx, scope)
		if err != nil {
			return err
		}
		if held {
			response = &agentcontrollerv1.StoreSummaryResponse{Outcome: &agentcontrollerv1.StoreSummaryResponse_SummaryExists{SummaryExists: &agentcontrollerv1.StoreSummaryExists{}}}
			return nil
		}
		if err := requireUnusedRequestIdentityTx(ctx, tx, scope, request.GetModelRequestId(), request.GetStartEventId()); err != nil {
			return err
		}
		if err := insertStoredSummaryTx(ctx, tx, scope, summaryInsert{
			ModelRequestID: request.GetModelRequestId(), StartEventID: request.GetStartEventId(), Path: summaryPathBackground,
			Text: request.GetText(), CoversThroughSequence: request.GetCoversThroughSequence(),
			CoversThroughParent: request.GetCoversThroughParent(), CoveredParts: request.GetCoveredParts(),
			StartedAt: times.StartedAt, EndedAt: times.EndedAt, UsageJSON: usageJSON,
		}, now); err != nil {
			return err
		}
		response = &agentcontrollerv1.StoreSummaryResponse{Outcome: &agentcontrollerv1.StoreSummaryResponse_Stored{Stored: &agentcontrollerv1.StoreSummaryStored{}}}
		return nil
	})
	if runtimecontrol.IsScopeSupersededError(err) {
		return &agentcontrollerv1.StoreSummaryResponse{Outcome: &agentcontrollerv1.StoreSummaryResponse_Stale{Stale: &agentcontrollerv1.StoreSummaryStale{}}}, nil
	}
	return response, err
}

func coveredPartsTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, summary summaryRow) (int64, error) {
	var covered int64
	var entriesJSON string
	err := tx.QueryRow(ctx,
		`SELECT entries_json FROM session_thread_context_prefixes
		  WHERE workspace_id = $1 AND session_id = $2 AND child_thread_id = $3
		    AND consumed_by_checkpoint_message_id IS NULL
		  FOR UPDATE`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(),
	).Scan(&entriesJSON)
	switch {
	case dbconnect.IsNoRows(err):
	case err != nil:
		return 0, err
	default:
		var copied []runtimeAPIRuntimeContextEntry
		if err := json.Unmarshal([]byte(entriesJSON), &copied); err != nil {
			return 0, status.Error(codes.FailedPrecondition, "thread context prefix is malformed")
		}
		for _, entry := range copied {
			if !summary.CoversThroughParent || entry.MessageSequence <= summary.CoversThroughSequence {
				covered += int64(len(entry.Parts))
			}
		}
	}
	if summary.CoversThroughParent {
		return covered, nil
	}
	var own int64
	if err := tx.QueryRow(ctx,
		`SELECT count(*)
		   FROM session_messages m
		   JOIN session_message_parts p ON p.workspace_id = m.workspace_id AND p.message_id = m.message_id
		  WHERE m.workspace_id = $1 AND m.session_id = $2 AND m.session_thread_id = $3
		    AND m.sequence <= $4
		    AND m.sequence >= COALESCE((
		        SELECT MAX(c.sequence) FROM session_messages c
		         WHERE c.workspace_id = m.workspace_id AND c.session_id = m.session_id
		           AND c.session_thread_id = m.session_thread_id AND c.kind = 'compaction'), 0)`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), summary.CoversThroughSequence,
	).Scan(&own); err != nil {
		return 0, err
	}
	return covered + own, nil
}

func (s *PostgreSQLStore) CommitCompaction(ctx context.Context, request *agentcontrollerv1.CommitCompactionRequest) (*agentcontrollerv1.CommitCompactionResponse, error) {
	scope := request.GetScope()
	now := s.now()
	var response *agentcontrollerv1.CommitCompactionResponse
	err := s.withScopeTx(ctx, scope, "runtimeapi.commit_compaction", func(tx *dbconnect.Tx) error {
		if err := lockSummaryWriteScopeTx(ctx, tx, scope); err != nil {
			return err
		}
		if request.GetModelRequestId() == "" || request.GetText() == "" {
			return status.Error(codes.InvalidArgument, "the compaction to commit is incomplete")
		}
		thread, err := runtimecontrol.LockThreadRowTx(ctx, tx, scope)
		if err != nil {
			return err
		}
		reviewer := thread.Role == "approval_reviewer"
		carriesPrompt := request.GetSystemSegmentsJson() != "" || request.GetToolDefinitionsJson() != "" ||
			request.GetAnnouncedStateJson() != "" || request.ExpectedPromptVersion != nil
		wholePrompt := request.GetSystemSegmentsJson() != "" && request.GetToolDefinitionsJson() != "" &&
			request.GetAnnouncedStateJson() != "" && request.ExpectedPromptVersion != nil
		if (reviewer && carriesPrompt) || (!reviewer && !wholePrompt) {
			return status.Error(codes.InvalidArgument, "the prompt of the compaction does not fit its thread")
		}
		summary, err := lockSummaryOfThreadTx(ctx, tx, scope, request.GetModelRequestId())
		if err != nil {
			return err
		}
		switch summary.State {
		case summarySwapped:
			response = &agentcontrollerv1.CommitCompactionResponse{Outcome: &agentcontrollerv1.CommitCompactionResponse_Duplicate{Duplicate: &agentcontrollerv1.CommitCompactionDuplicate{
				MessageSequence:                   summary.CheckpointMessageSequence.Int64,
				PreviousBackgroundSummaryFailures: int32(summary.PreviousBackgroundSummaryFailures.Int64),
			}}}
			return nil
		case summaryVoided:
			return status.Error(codes.FailedPrecondition, "a void summary is not swapped in")
		}
		if !reviewer {
			covered, err := coveredPartsTx(ctx, tx, scope, summary)
			if err != nil {
				return err
			}
			if covered != summary.CoveredParts {
				response = &agentcontrollerv1.CommitCompactionResponse{Outcome: &agentcontrollerv1.CommitCompactionResponse_EntryChanged{EntryChanged: &agentcontrollerv1.CommitCompactionEntryChanged{}}}
				return nil
			}
			version, found, err := lockThreadPromptVersionTx(ctx, tx, scope)
			if err != nil {
				return err
			}
			if !found || version != request.GetExpectedPromptVersion() {
				response = &agentcontrollerv1.CommitCompactionResponse{Outcome: &agentcontrollerv1.CommitCompactionResponse_Conflict{Conflict: &agentcontrollerv1.CommitCompactionConflict{}}}
				return nil
			}
		}
		if summary.Path == summaryPathBackground {
			if err := writeStoredBackgroundRequestTx(ctx, tx, scope, thread.MutationScope(), summary, false, now); err != nil {
				return err
			}
		}
		sequence, _, err := runtimecontrol.InsertHistoryEntryTx(ctx, tx, runtimecontrol.HistoryEntry{
			Scope: scope, Kind: "compaction", ModelRequestID: summary.ModelRequestID,
			Parts: []map[string]any{runtimecontrol.TextPart(request.GetText())}, Now: now,
		})
		if err != nil {
			return err
		}
		var checkpointMessageID string
		if err := tx.QueryRow(ctx,
			`SELECT message_id FROM session_messages
			  WHERE workspace_id = $1 AND session_id = $2 AND session_thread_id = $3 AND sequence = $4`,
			scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), sequence,
		).Scan(&checkpointMessageID); err != nil {
			return err
		}
		runID, err := runtimecontrol.ThreadRunIDTx(ctx, tx, scope)
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx,
			`UPDATE session_thread_summaries
			    SET state = 'swapped', checkpoint_message_sequence = $4, previous_background_summary_failures = $5,
			        swapped_run_id = NULLIF($6, ''), updated_at = $7
			  WHERE workspace_id = $1 AND session_id = $2 AND model_request_id = $3`,
			scope.GetWorkspaceId(), scope.GetSessionId(), summary.ModelRequestID, sequence, thread.BackgroundSummaryFailures, runID, now,
		); err != nil {
			return err
		}
		if err := runtimecontrol.ResetBackgroundSummaryFailuresTx(ctx, tx, scope, now); err != nil {
			return err
		}
		if _, err := runtimecontrol.InsertThreadEventTx(ctx, tx, runtimecontrol.ThreadEvent{
			Scope: scope, Thread: thread.MutationScope(), Type: threadContextCompactedEvent,
			PayloadJSON: `{"type":"` + threadContextCompactedEvent + `"}`, ModelRequestID: summary.ModelRequestID, Now: now,
		}); err != nil {
			return err
		}
		if !reviewer {
			if _, err := tx.Exec(ctx,
				`UPDATE session_thread_prompts
				    SET system_segments_json = $4, tool_definitions_json = $5, announced_state_json = $6,
				        prompt_version = prompt_version + 1, updated_at = $7
				  WHERE workspace_id = $1 AND session_id = $2 AND session_thread_id = $3`,
				scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(),
				request.GetSystemSegmentsJson(), request.GetToolDefinitionsJson(), request.GetAnnouncedStateJson(), now,
			); err != nil {
				return err
			}
		}
		if _, err := runtimecontrol.ConsumeThreadContextPrefixTx(ctx, tx, scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), checkpointMessageID); err != nil {
			return err
		}
		response = &agentcontrollerv1.CommitCompactionResponse{Outcome: &agentcontrollerv1.CommitCompactionResponse_Committed{Committed: &agentcontrollerv1.CommitCompactionCommitted{
			MessageSequence:                   sequence,
			PreviousBackgroundSummaryFailures: int32(thread.BackgroundSummaryFailures),
		}}}
		return nil
	})
	if runtimecontrol.IsScopeSupersededError(err) {
		return &agentcontrollerv1.CommitCompactionResponse{Outcome: &agentcontrollerv1.CommitCompactionResponse_Stale{Stale: &agentcontrollerv1.CommitCompactionStale{}}}, nil
	}
	return response, err
}

func voidReasonCountsAFailure(reason string) bool {
	return reason == voidReasonEntryChanged || reason == voidReasonSwapFailed
}

func (s *PostgreSQLStore) VoidSummary(ctx context.Context, request *agentcontrollerv1.VoidSummaryRequest) (*agentcontrollerv1.VoidSummaryResponse, error) {
	scope := request.GetScope()
	now := s.now()
	var response *agentcontrollerv1.VoidSummaryResponse
	err := s.withScopeTx(ctx, scope, "runtimeapi.void_summary", func(tx *dbconnect.Tx) error {
		if err := lockSummaryWriteScopeTx(ctx, tx, scope); err != nil {
			return err
		}
		switch request.GetReason() {
		case voidReasonEntryChanged, voidReasonSwapFailed, voidReasonKeptPartTooLarge, voidReasonUnfinished:
		default:
			return status.Error(codes.InvalidArgument, "the reason of the void is invalid")
		}
		if request.GetModelRequestId() == "" || (len(request.GetCountedInputIds()) > 0 && request.GetTurnError() == nil) {
			return status.Error(codes.InvalidArgument, "the void of a summary is incomplete")
		}
		if err := runtimecontrol.ValidateCountedInputIDs(request.GetCountedInputIds()); err != nil {
			return err
		}
		var turnError *runtimecontrol.SessionError
		if declared := request.GetTurnError(); declared != nil {
			stored := runtimecontrol.SessionError{Type: declared.GetErrorType(), Message: declared.GetMessage(), RetryStatus: declared.GetRetryStatus()}
			if err := stored.Validate(); err != nil {
				return err
			}
			turnError = &stored
		}
		thread, err := runtimecontrol.LockThreadRowTx(ctx, tx, scope)
		if err != nil {
			return err
		}
		if request.GetReason() == voidReasonUnfinished {
			if turnError != nil {
				return status.Error(codes.InvalidArgument, "the end of an unfinished background summary ends no turn")
			}
			response = &agentcontrollerv1.VoidSummaryResponse{Outcome: &agentcontrollerv1.VoidSummaryResponse_Voided{Voided: &agentcontrollerv1.VoidSummaryVoided{
				BackgroundSummaryFailures: int32(thread.BackgroundSummaryFailures),
			}}}
			return runtimecontrol.BackgroundSummaryEndedTx(ctx, tx, scope)
		}
		summary, err := lockSummaryOfThreadTx(ctx, tx, scope, request.GetModelRequestId())
		if err != nil {
			return err
		}
		switch summary.State {
		case summaryVoided:
			response = &agentcontrollerv1.VoidSummaryResponse{Outcome: &agentcontrollerv1.VoidSummaryResponse_Duplicate{Duplicate: &agentcontrollerv1.VoidSummaryDuplicate{
				BackgroundSummaryFailures: int32(thread.BackgroundSummaryFailures),
			}}}
			return nil
		case summarySwapped:
			return status.Error(codes.FailedPrecondition, "a swapped summary is not voided")
		}
		if turnError != nil && (summary.Path != summaryPathSync || request.GetReason() != voidReasonEntryChanged) {
			return status.Error(codes.InvalidArgument, "only the void of a changed synchronous summary ends its turn")
		}
		if _, err := tx.Exec(ctx,
			`UPDATE session_thread_summaries SET state = 'voided', void_reason = $4, updated_at = $5
			  WHERE workspace_id = $1 AND session_id = $2 AND model_request_id = $3`,
			scope.GetWorkspaceId(), scope.GetSessionId(), summary.ModelRequestID, request.GetReason(), now,
		); err != nil {
			return err
		}
		failures := thread.BackgroundSummaryFailures
		if summary.Path == summaryPathBackground {
			counted := voidReasonCountsAFailure(request.GetReason())
			if err := writeStoredBackgroundRequestTx(ctx, tx, scope, thread.MutationScope(), summary, counted, now); err != nil {
				return err
			}
			if counted {
				if failures, err = runtimecontrol.CountBackgroundSummaryFailureTx(ctx, tx, scope, now); err != nil {
					return err
				}
			}
		}
		if turnError != nil {
			if err := claimCountedInputsOfRequestTx(ctx, tx, scope, summary.ModelRequestID, request.GetCountedInputIds(), now); err != nil {
				return err
			}
			if err := runtimecontrol.StoreTurnErrorTx(ctx, tx, scope, *turnError, request.GetTurnError().GetStopReason(), now); err != nil {
				return err
			}
		}
		response = &agentcontrollerv1.VoidSummaryResponse{Outcome: &agentcontrollerv1.VoidSummaryResponse_Voided{Voided: &agentcontrollerv1.VoidSummaryVoided{
			BackgroundSummaryFailures: int32(failures),
		}}}
		return nil
	})
	if runtimecontrol.IsScopeSupersededError(err) {
		return &agentcontrollerv1.VoidSummaryResponse{Outcome: &agentcontrollerv1.VoidSummaryResponse_Stale{Stale: &agentcontrollerv1.VoidSummaryStale{}}}, nil
	}
	return response, err
}

func claimCountedInputsOfRequestTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, modelRequestID string, declared []string, now time.Time) error {
	request, found, err := runtimecontrol.ReadModelRequestTx(ctx, tx, scope, modelRequestID, true)
	if err != nil {
		return err
	}
	if !found {
		return status.Error(codes.FailedPrecondition, "the summary's model request is missing")
	}
	return claimCountedInputsTx(ctx, tx, scope, request, declared, now)
}

func claimCountedInputsTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, request runtimecontrol.ModelRequestRow, declared []string, now time.Time) error {
	counted, err := request.CountedInputIDs()
	if err != nil {
		return err
	}
	if len(declared) > 0 && !runtimecontrol.SameCountedInputIDs(declared, counted) {
		return status.Error(codes.FailedPrecondition, "counted inputs differ from the ones the summary request started with")
	}
	return runtimecontrol.ClaimCountedInputsTx(ctx, tx, scope, counted, now)
}

func (s *PostgreSQLStore) RecordModelRequestSpans(ctx context.Context, request *agentcontrollerv1.RecordModelRequestSpansRequest) (*agentcontrollerv1.RecordModelRequestSpansResponse, error) {
	scope := request.GetScope()
	now := s.now()
	var response *agentcontrollerv1.RecordModelRequestSpansResponse
	err := s.withScopeTx(ctx, scope, "runtimeapi.record_model_request_spans", func(tx *dbconnect.Tx) error {
		if err := lockSummaryWriteScopeTx(ctx, tx, scope); err != nil {
			return err
		}
		if request.GetModelRequestId() == "" || !validEventIdentity(request.GetStartEventId()) ||
			request.GetRequestKind() != runtimecontrol.RequestKindCompactionSummary ||
			request.GetFailed() != (request.GetErrorKind() != "") {
			return status.Error(codes.InvalidArgument, "the record of a background request is incomplete")
		}
		times, err := parseBackgroundRequestTimes(request.GetStartedAt(), request.GetEndedAt())
		if err != nil {
			return err
		}
		usage, providerUsageJSON, err := requestEndUsage(request.GetUsage())
		if err != nil {
			return err
		}
		thread, err := runtimecontrol.LockThreadRowTx(ctx, tx, scope)
		if err != nil {
			return err
		}
		if thread.Role == "approval_reviewer" {
			return status.Error(codes.FailedPrecondition, "a reviewer thread has no background summary request")
		}
		if request.GetAttemptFailed() {
			if err := runtimecontrol.BackgroundSummaryEndedTx(ctx, tx, scope); err != nil {
				return err
			}
		}
		var existingThreadID, existingKind, existingStartEventID string
		var failureCounted bool
		err = tx.QueryRow(ctx,
			`SELECT session_thread_id, request_kind, start_event_id, failure_counted
			   FROM session_model_requests
			  WHERE workspace_id = $1 AND session_id = $2 AND model_request_id = $3
			  FOR UPDATE`,
			scope.GetWorkspaceId(), scope.GetSessionId(), request.GetModelRequestId(),
		).Scan(&existingThreadID, &existingKind, &existingStartEventID, &failureCounted)
		recorded := func(failures int64) {
			response = &agentcontrollerv1.RecordModelRequestSpansResponse{Outcome: &agentcontrollerv1.RecordModelRequestSpansResponse_Recorded{Recorded: &agentcontrollerv1.RecordModelRequestSpansRecorded{
				BackgroundSummaryFailures: int32(failures),
			}}}
		}
		if dbconnect.IsNoRows(err) {
			if err := requireUnusedRequestIdentityTx(ctx, tx, scope, request.GetModelRequestId(), request.GetStartEventId()); err != nil {
				return err
			}
			state := runtimecontrol.ModelRequestCompleted
			if request.GetFailed() {
				state = runtimecontrol.ModelRequestFailed
			}
			if err := writeBackgroundRequestTx(ctx, tx, scope, thread.MutationScope(), backgroundRequest{
				ModelRequestID: request.GetModelRequestId(), StartEventID: request.GetStartEventId(),
				State: state, ErrorKind: request.GetErrorKind(), Usage: usage, ProviderUsageJSON: providerUsageJSON,
				FailureCounted: request.GetAttemptFailed(), Times: times,
			}, now); err != nil {
				return err
			}
			failures := thread.BackgroundSummaryFailures
			if request.GetAttemptFailed() {
				if failures, err = runtimecontrol.CountBackgroundSummaryFailureTx(ctx, tx, scope, now); err != nil {
					return err
				}
			}
			recorded(failures)
			return nil
		}
		if err != nil {
			return err
		}
		if existingThreadID != scope.GetSessionThreadId() || existingKind != runtimecontrol.RequestKindCompactionSummary ||
			existingStartEventID != request.GetStartEventId() {
			return status.Error(codes.FailedPrecondition, "the model request belongs to another record")
		}
		if failureCounted || !request.GetAttemptFailed() {
			response = &agentcontrollerv1.RecordModelRequestSpansResponse{Outcome: &agentcontrollerv1.RecordModelRequestSpansResponse_Duplicate{Duplicate: &agentcontrollerv1.RecordModelRequestSpansDuplicate{
				BackgroundSummaryFailures: int32(thread.BackgroundSummaryFailures),
			}}}
			return nil
		}
		if err := runtimecontrol.MarkModelRequestFailureCountedTx(ctx, tx, scope, request.GetModelRequestId()); err != nil {
			return err
		}
		failures, err := runtimecontrol.CountBackgroundSummaryFailureTx(ctx, tx, scope, now)
		if err != nil {
			return err
		}
		recorded(failures)
		return nil
	})
	if runtimecontrol.IsScopeSupersededError(err) {
		return &agentcontrollerv1.RecordModelRequestSpansResponse{Outcome: &agentcontrollerv1.RecordModelRequestSpansResponse_Stale{Stale: &agentcontrollerv1.RecordModelRequestSpansStale{}}}, nil
	}
	return response, err
}

func loadStoredSummaryTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope) (*agentcontrollerv1.LoadedSummary, error) {
	summary := &agentcontrollerv1.LoadedSummary{}
	var counted sql.NullString
	err := tx.QueryRow(ctx,
		`SELECT summary.model_request_id, summary.path, summary.summary_text, summary.covers_through_sequence,
		        summary.covers_through_parent, summary.covered_parts, request.counted_input_ids_json
		   FROM session_thread_summaries summary
		   LEFT JOIN session_model_requests request
		     ON request.workspace_id = summary.workspace_id AND request.session_id = summary.session_id
		    AND request.model_request_id = summary.model_request_id
		  WHERE summary.workspace_id = $1 AND summary.session_id = $2 AND summary.session_thread_id = $3 AND summary.state = 'stored'`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(),
	).Scan(&summary.ModelRequestId, &summary.Path, &summary.Text, &summary.CoversThroughSequence, &summary.CoversThroughParent, &summary.CoveredParts, &counted)
	if dbconnect.IsNoRows(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if summary.CountedInputIds, err = (runtimecontrol.ModelRequestRow{CountedInputIDsJSON: counted}).CountedInputIDs(); err != nil {
		return nil, err
	}
	return summary, nil
}

type latestCompaction struct {
	path    *string
	runID   *string
	counted []string
}

func latestCompactionTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope) (latestCompaction, error) {
	var path string
	var runID, counted sql.NullString
	err := tx.QueryRow(ctx,
		`SELECT summary.path, summary.swapped_run_id, request.counted_input_ids_json
		   FROM session_thread_summaries summary
		   LEFT JOIN session_model_requests request
		     ON request.workspace_id = summary.workspace_id AND request.session_id = summary.session_id
		    AND request.model_request_id = summary.model_request_id
		  WHERE summary.workspace_id = $1 AND summary.session_id = $2 AND summary.session_thread_id = $3 AND summary.state = 'swapped'
		  ORDER BY summary.checkpoint_message_sequence DESC
		  LIMIT 1`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(),
	).Scan(&path, &runID, &counted)
	if dbconnect.IsNoRows(err) {
		return latestCompaction{}, nil
	}
	if err != nil {
		return latestCompaction{}, err
	}
	latest := latestCompaction{path: &path}
	if runID.Valid {
		latest.runID = &runID.String
	}
	if latest.counted, err = (runtimecontrol.ModelRequestRow{CountedInputIDsJSON: counted}).CountedInputIDs(); err != nil {
		return latestCompaction{}, err
	}
	return latest, nil
}

func openRunCommittedInputIDsTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, runID string) ([]string, error) {
	if runID == "" {
		return nil, nil
	}
	rows, err := tx.Query(ctx,
		`SELECT runtime_input_id FROM session_runtime_inbox
		  WHERE workspace_id = $1 AND session_id = $2 AND session_thread_id = $3
		    AND run_id = $4 AND status = 'committed'
		  ORDER BY accept_order`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), runID,
	)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}
