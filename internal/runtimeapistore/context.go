package runtimeapistore

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5/pgtype"

	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/runtimeinput"
	"github.com/tetral-ai/tetral/internal/threadagent"

	"github.com/tetral-ai/tetral/internal/runtimeconfig"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"github.com/tetral-ai/tetral/internal/computer"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/internalgrpc"
	"github.com/tetral-ai/tetral/internal/workload"
	"github.com/tetral-ai/tetral/internal/workspace"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

const inputContentContinuationPrefix = "ricc_v1."

const MaxDeveloperMessageBudgetBytes = 16 * 1024 * 1024

func (s *PostgreSQLStore) LoadContext(ctx context.Context, request *agentcontrollerv1.LoadContextRequest) (response *agentcontrollerv1.LoadContextResponse, resultErr error) {
	phase := "request_validation"
	defer func() {
		logRuntimeContextLoadRejected(ctx, s.Logger, request.GetScope(), phase, resultErr)
	}()
	if request == nil {
		return nil, status.Error(codes.InvalidArgument, "load context request is required")
	}
	if request.GetRecoveryRef() == nil && (request.GetSourceEventId() != "" || request.GetHandoffId() != "") {
		return nil, status.Error(codes.InvalidArgument, "recovery source requires the exact delivery call")
	}
	if budget := request.GetDeveloperMessageBudgetBytes(); budget < 0 || budget > MaxDeveloperMessageBudgetBytes {
		return nil, status.Error(codes.InvalidArgument, "developer message budget is out of range")
	}
	phase = "scope_validation"
	var contents []loadedInputContent
	if err := s.withScopeTx(ctx, request.GetScope(), "runtimeapi.load_context", func(tx *dbconnect.Tx) error {
		if err := verifyRuntimeScopeTx(ctx, tx, request.GetScope()); err != nil {
			return err
		}
		if request.GetRecoveryRef() != nil {
			phase = "recovery_authority"
			if err := verifyRuntimeRecoveryLoadAuthorityTx(ctx, tx, request.GetScope(), request.GetRecoveryRef(), request.GetSourceEventId(), request.GetHandoffId()); err != nil {
				return err
			}
		}
		phase = "thread_validation"
		if err := verifyRuntimeThreadScopeTx(ctx, tx, request.GetScope()); err != nil {
			return err
		}
		phase = "script_closeout"
		if err := closeLoadedThreadScriptsTx(ctx, tx, request.GetScope(), s.now()); err != nil {
			return err
		}
		phase = "background_summary"
		if err := runtimecontrol.BackgroundSummaryEndedTx(ctx, tx, request.GetScope()); err != nil {
			return err
		}
		phase = "durable_rows"
		var err error
		response, contents, err = s.loadThreadRowsTx(ctx, tx, request.GetScope(), request.GetDeveloperMessageBudgetBytes())
		if err != nil {
			return err
		}
		if response.Thread.ScriptNotices, err = scriptNoticesTx(ctx, tx, request.GetScope()); err != nil {
			return err
		}
		if response.Thread.ScriptsLeftToInterrupt, err = scriptsLeftToInterruptTx(ctx, tx, request.GetScope()); err != nil {
			return err
		}
		phase = "binding_token"
		response.RuntimeBindingToken, err = s.runtimeBindingToken(request.GetScope())
		if err != nil {
			return err
		}
		phase = "complete"
		return nil
	}); err != nil {
		return nil, err
	}
	phase = "content_page"
	if err := s.pageLoadedContent(request.GetScope(), response, contents); err != nil {
		return nil, err
	}
	phase = "complete"
	return response, nil
}

type loadedInputContent struct {
	RuntimeInputID string
	ContentJSON    string
}

type loadedContent struct {
	entry    *agentcontrollerv1.LoadedEntry
	forkCopy bool
	parts    []string
	digest   string
	input    *agentcontrollerv1.LoadedInput
	content  string
}

func (c *loadedContent) cost() int {
	if c.entry == nil {
		return 1 + protowire.SizeBytes(len(c.content))
	}
	cost := 0
	for _, part := range c.parts {
		cost += 1 + protowire.SizeBytes(len(part))
	}
	return cost
}

func (c *loadedContent) fill() {
	if c.entry != nil {
		c.entry.PartsJson = c.parts
		return
	}
	content := c.content
	c.input.ContentJson = &content
}

func (c *loadedContent) leaveOut() {
	if c.entry != nil {
		c.entry.PartsJson = nil
		return
	}
	c.input.ContentJson = nil
}

func contentOfALoad(response *agentcontrollerv1.LoadContextResponse, inputContents []loadedInputContent) []*loadedContent {
	items := make([]*loadedContent, 0, len(response.GetForkCopy().GetEntries())+len(response.GetEntries())+len(inputContents))
	for _, entry := range response.GetForkCopy().GetEntries() {
		if len(entry.PartsJson) == 0 {
			continue
		}
		items = append(items, &loadedContent{entry: entry, forkCopy: true, parts: entry.PartsJson})
		entry.PartsJson = nil
	}
	for _, entry := range response.GetEntries() {
		if len(entry.PartsJson) == 0 {
			continue
		}
		items = append(items, &loadedContent{entry: entry, parts: entry.PartsJson})
		entry.PartsJson = nil
	}
	byID := make(map[string]string, len(inputContents))
	for _, content := range inputContents {
		byID[content.RuntimeInputID] = content.ContentJSON
	}
	for _, input := range response.GetInputs() {
		if content, ok := byID[input.GetRuntimeInputId()]; ok {
			items = append(items, &loadedContent{input: input, content: content})
		}
	}
	return items
}

func fillWhatItsCostSaysFits(items []*loadedContent, size, limit int) int {
	filled := 0
	for _, item := range items {
		if size+item.cost() > limit {
			break
		}
		item.fill()
		size += item.cost()
		filled++
	}
	return filled
}

func (s *PostgreSQLStore) pageLoadedContent(scope *agentcontrollerv1.RuntimeScope, response *agentcontrollerv1.LoadContextResponse, inputContents []loadedInputContent) error {
	items := contentOfALoad(response, inputContents)
	for _, item := range items {
		item.fill()
	}
	response.Continuation = ""
	if proto.Size(response) <= s.loadAnswerLimitBytes {
		return nil
	}
	for _, item := range items {
		item.leaveOut()
	}
	filled := fillWhatItsCostSaysFits(items, proto.Size(response), s.loadAnswerLimitBytes)
	for {
		response.Continuation = ""
		if filled < len(items) {
			var entries []inputContentContinuationEntry
			var runtimeInputIDs []string
			for _, item := range items[filled:] {
				if item.entry == nil {
					runtimeInputIDs = append(runtimeInputIDs, item.input.GetRuntimeInputId())
					continue
				}
				if item.digest == "" {
					item.digest = entryPartsDigest(item.parts)
				}
				entries = append(entries, inputContentContinuationEntry{Sequence: item.entry.GetSequence(), ForkCopy: item.forkCopy, Digest: item.digest})
			}
			var err error
			if response.Continuation, err = s.inputContentContinuation(scope, entries, runtimeInputIDs); err != nil {
				return err
			}
		}
		if proto.Size(response) <= s.loadAnswerLimitBytes {
			return nil
		}
		if filled == 0 {
			return status.Error(codes.ResourceExhausted, "thread load does not fit its transport")
		}
		filled--
		items[filled].leaveOut()
	}
}

func entryPartsDigest(parts []string) string {
	digest := sha256.New()
	for _, part := range parts {
		_, _ = digest.Write(strconv.AppendInt(nil, int64(len(part)), 10))
		_, _ = digest.Write([]byte{':'})
		_, _ = digest.Write([]byte(part))
	}
	return base64.RawURLEncoding.EncodeToString(digest.Sum(nil))
}

func entryContentBytes(parts []string) int64 {
	var total int64
	for _, part := range parts {
		total += int64(len(part))
	}
	return total
}

func (s *PostgreSQLStore) loadThreadRowsTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, developerMessageBudgetBytes int64) (*agentcontrollerv1.LoadContextResponse, []loadedInputContent, error) {
	thread, err := loadThreadForContextTx(ctx, tx, scope)
	if err != nil {
		return nil, nil, err
	}
	runtimeConfigJSON, machineTableJSON, err := loadSessionRuntimeConfigTx(ctx, tx, scope)
	if err != nil {
		return nil, nil, err
	}
	response := &agentcontrollerv1.LoadContextResponse{
		Thread:            thread,
		RuntimeConfigJson: runtimeConfigJSON,
		MachineTableJson:  machineTableJSON,
		RetryBudgets: &agentcontrollerv1.RetryBudgets{
			ProviderReschedule:   s.providerRescheduleBudget(),
			CompactionReschedule: s.compactionRescheduleBudget(),
		},
	}
	openRequests, err := runtimecontrol.ThreadModelRequestsTx(ctx, tx, scope.GetWorkspaceId(), scope.GetSessionId(), []string{scope.GetSessionThreadId()}, runtimecontrol.ModelRequestOpen, false)
	if err != nil {
		return nil, nil, err
	}
	for _, request := range openRequests {
		response.OpenRequests = append(response.OpenRequests, loadedModelRequest(request))
	}
	if request, ok, err := runtimecontrol.LatestEndedModelRequestTx(ctx, tx, scope, false); err != nil {
		return nil, nil, err
	} else if ok {
		response.LatestEndedRequest = loadedModelRequest(request)
	}
	if request, ok, err := runtimecontrol.LatestEndedModelRequestTx(ctx, tx, scope, true); err != nil {
		return nil, nil, err
	} else if ok {
		response.LatestCompletedRequest = loadedModelRequest(request)
	}
	if response.WaitingCalls, err = loadThreadWaitingCallsTx(ctx, tx, scope); err != nil {
		return nil, nil, err
	}
	if response.MachineCalls, err = loadThreadMachineCallsTx(ctx, tx, scope); err != nil {
		return nil, nil, err
	}
	if response.BackgroundTasks, err = loadThreadBackgroundTasksTx(ctx, tx, scope); err != nil {
		return nil, nil, err
	}
	if response.Entries, err = loadThreadEntriesTx(ctx, tx, scope, nil); err != nil {
		return nil, nil, err
	}
	if response.ForkCopy, err = loadThreadForkCopyTx(ctx, tx, scope); err != nil {
		return nil, nil, err
	}
	if response.StoredSummary, err = loadStoredSummaryTx(ctx, tx, scope); err != nil {
		return nil, nil, err
	}
	latest, err := latestCompactionTx(ctx, tx, scope)
	if err != nil {
		return nil, nil, err
	}
	response.LatestCompactionPath, response.LatestCompactionRunId, response.LatestCompactionCountedInputIds = latest.path, latest.runID, latest.counted
	if response.OpenRunCommittedInputIds, err = openRunCommittedInputIDsTx(ctx, tx, scope, thread.GetRunId()); err != nil {
		return nil, nil, err
	}
	inputs, contents, err := loadThreadInputsTx(ctx, tx, scope)
	if err != nil {
		return nil, nil, err
	}
	response.Inputs = inputs
	if response.ThreadPrompt, err = loadThreadPromptTx(ctx, tx, scope); err != nil {
		return nil, nil, err
	}
	if response.CurrentRunAutoDenials, err = currentRunAutoDenialsTx(ctx, tx, scope, thread.GetRunId()); err != nil {
		return nil, nil, err
	}
	if developerMessageBudgetBytes > 0 {
		if response.RecentDeveloperMessages, response.HasEarlierDeveloperMessages, err = recentDeveloperMessagesTx(ctx, tx, scope, developerMessageBudgetBytes); err != nil {
			return nil, nil, err
		}
	}
	return response, contents, nil
}

func currentRunAutoDenialsTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, runID string) (int32, error) {
	if runID == "" {
		return 0, nil
	}
	var denials int32
	err := tx.QueryRow(ctx,
		`SELECT count(*)
		   FROM session_tool_calls call
		   JOIN session_model_requests req
		     ON req.workspace_id = call.workspace_id AND req.session_id = call.session_id
		    AND req.session_thread_id = call.session_thread_id AND req.model_request_id = call.model_request_id
		  WHERE call.workspace_id = $1 AND call.session_id = $2 AND call.session_thread_id = $3
		    AND req.run_id = $4 AND call.evaluated_permission = 'deny'
		    AND (call.evaluation_json::json ->> 'type') = 'auto'`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), runID,
	).Scan(&denials)
	return denials, err
}

func recentDeveloperMessagesTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, budgetBytes int64) ([]*agentcontrollerv1.LoadedDeveloperMessage, bool, error) {
	rows, err := tx.Query(ctx,
		`SELECT i.runtime_input_id, i.accept_order, octet_length(i.content_json)
		   FROM session_runtime_inbox i
		   JOIN session_threads t
		     ON t.workspace_id = i.workspace_id AND t.session_id = i.session_id AND t.id = i.session_thread_id
		  WHERE i.workspace_id = $1 AND i.session_id = $2 AND t.role = 'main'
		    AND i.input_kind = 'messages' AND i.status <> 'cancelled'
		  ORDER BY i.accept_order DESC`,
		scope.GetWorkspaceId(), scope.GetSessionId(),
	)
	if err != nil {
		return nil, false, err
	}
	defer func() { _ = rows.Close() }()
	var kept []*agentcontrollerv1.LoadedDeveloperMessage
	var total int64
	hasEarlier := false
	for rows.Next() {
		message := &agentcontrollerv1.LoadedDeveloperMessage{}
		if err := rows.Scan(&message.RuntimeInputId, &message.AcceptOrder, &message.StoredBytes); err != nil {
			return nil, false, err
		}
		if len(kept) > 0 && total+message.StoredBytes > budgetBytes {
			hasEarlier = true
			break
		}
		total += message.StoredBytes
		kept = append(kept, message)
	}
	if err := rows.Err(); err != nil {
		return nil, false, err
	}
	_ = rows.Close()
	if len(kept) == 0 {
		return nil, false, nil
	}
	slices.Reverse(kept)
	byID := make(map[string]*agentcontrollerv1.LoadedDeveloperMessage, len(kept))
	ids := make([]string, 0, len(kept))
	for _, message := range kept {
		byID[message.GetRuntimeInputId()] = message
		ids = append(ids, message.GetRuntimeInputId())
	}
	contents, err := tx.Query(ctx,
		`SELECT runtime_input_id, content_json FROM session_runtime_inbox
		  WHERE workspace_id = $1 AND session_id = $2 AND runtime_input_id = ANY($3::text[])`,
		scope.GetWorkspaceId(), scope.GetSessionId(), ids,
	)
	if err != nil {
		return nil, false, err
	}
	defer func() { _ = contents.Close() }()
	for contents.Next() {
		var id, content string
		if err := contents.Scan(&id, &content); err != nil {
			return nil, false, err
		}
		byID[id].ContentJson = content
	}
	return kept, hasEarlier, contents.Err()
}

func loadThreadPromptTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope) (*agentcontrollerv1.LoadedThreadPrompt, error) {
	prompt := &agentcontrollerv1.LoadedThreadPrompt{}
	err := tx.QueryRow(ctx,
		`SELECT prompt_version, system_segments_json, tool_definitions_json, announced_state_json
		   FROM session_thread_prompts
		  WHERE workspace_id = $1 AND session_id = $2 AND session_thread_id = $3`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(),
	).Scan(&prompt.PromptVersion, &prompt.SystemSegmentsJson, &prompt.ToolDefinitionsJson, &prompt.AnnouncedStateJson)
	if dbconnect.IsNoRows(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return prompt, nil
}

func setLoadedThreadAgentTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, thread *agentcontrollerv1.LoadedThread, agentJSON string) error {
	stored, err := threadagent.Parse(agentJSON)
	if err != nil {
		return err
	}
	if stored.Type == threadagent.TypeInline {
		thread.Agent = &agentcontrollerv1.LoadedThread_Inline{Inline: &agentcontrollerv1.InlineAgent{
			Name: stored.Name, Description: stored.Description, System: stored.System,
		}}
		return nil
	}
	var mainAgentID string
	var mainAgentVersion int
	if err := tx.QueryRow(ctx,
		`SELECT agent_id, agent_version FROM sessions WHERE workspace_id = $1 AND id = $2`,
		scope.GetWorkspaceId(), scope.GetSessionId(),
	).Scan(&mainAgentID, &mainAgentVersion); err != nil {
		return err
	}
	if stored.IsVersion(mainAgentID, mainAgentVersion) {
		thread.Agent = &agentcontrollerv1.LoadedThread_SelfCopy{SelfCopy: &agentcontrollerv1.SelfCopyAgent{}}
		return nil
	}
	thread.Agent = &agentcontrollerv1.LoadedThread_Predefined{Predefined: &agentcontrollerv1.PredefinedAgent{Name: stored.Name}}
	return nil
}

func loadThreadForContextTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope) (*agentcontrollerv1.LoadedThread, error) {
	row, err := runtimecontrol.ReadThreadRowTx(ctx, tx, scope)
	if err != nil {
		return nil, err
	}
	thread := &agentcontrollerv1.LoadedThread{
		SessionThreadId:    row.ThreadID,
		Role:               row.Role,
		Visibility:         row.Visibility,
		Status:             row.Status,
		RunInterrupted:     row.RunInterrupted,
		ProviderAttempts:   int32(row.ProviderAttempts),
		CompactionAttempts: int32(row.CompactionAttempts),

		BackgroundSummaryFailures: int32(row.BackgroundSummaryFailures),
	}
	if row.ParentThreadID.Valid {
		thread.ParentThreadId = &row.ParentThreadID.String
		var parentTaskName sql.NullString
		if err := tx.QueryRow(ctx,
			`SELECT task_name FROM session_threads WHERE workspace_id = $1 AND session_id = $2 AND id = $3`,
			scope.GetWorkspaceId(), scope.GetSessionId(), row.ParentThreadID.String,
		).Scan(&parentTaskName); err != nil {
			return nil, err
		}
		if parentTaskName.Valid {
			thread.ParentTaskName = &parentTaskName.String
		}
	}
	if row.TaskName.Valid {
		thread.TaskName = &row.TaskName.String
	}
	if row.AgentJSON.Valid {
		if err := setLoadedThreadAgentTx(ctx, tx, scope, thread, row.AgentJSON.String); err != nil {
			return nil, err
		}
	}
	if row.HasOpenRun() {
		thread.RunId = &row.RunID
	}
	if row.HasTurnError() {
		stored, err := runtimecontrol.ParseSessionErrorPayload(row.TurnError)
		if err != nil {
			return nil, err
		}
		thread.TurnError = &agentcontrollerv1.TurnError{
			ErrorType: stored.Type, Message: stored.Message, RetryStatus: stored.RetryStatus, StopReason: row.TurnErrorStopReason,
		}
	}
	if row.RetryAt.Valid {
		retryAt := row.RetryAt.Time.UTC().Format(time.RFC3339Nano)
		thread.RetryAt = &retryAt
	}
	if row.StopReason != "" {
		thread.StopReason = &agentcontrollerv1.IdleStopReason{Type: row.StopReason, EventIds: append([]string(nil), row.StopReasonEventIDs...)}
	}
	if err := tx.QueryRow(ctx,
		`SELECT COALESCE(MAX(accept_order), 0) FROM session_runtime_inbox
		  WHERE workspace_id = $1 AND session_id = $2 AND session_thread_id = $3
		    AND input_kind = 'interrupt_control' AND status = 'committed'`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(),
	).Scan(&thread.SettledInterruptOrder); err != nil {
		return nil, err
	}
	return thread, nil
}

func loadedModelRequest(row runtimecontrol.ModelRequestRow) *agentcontrollerv1.LoadedModelRequest {
	request := &agentcontrollerv1.LoadedModelRequest{
		ModelRequestId:                row.ModelRequestID,
		RequestKind:                   row.RequestKind,
		ContextThroughMessageSequence: row.ContextThroughMessageSequence,
		StartEventId:                  row.StartEventID,
		StartSequence:                 row.StartSequence,
		State:                         row.State,
		StartedAt:                     row.StartedAt.UTC().Format(time.RFC3339Nano),
	}
	if row.ErrorKind.Valid {
		request.ErrorKind = &row.ErrorKind.String
	}
	if row.RunID.Valid {
		request.RunId = &row.RunID.String
	}
	if row.EndedAt.Valid {
		endedAt := row.EndedAt.Time.UTC().Format(time.RFC3339Nano)
		request.EndedAt = &endedAt
		uncached := row.Usage.InputUncached
		request.Usage = &agentcontrollerv1.RequestUsage{
			InputTokens:              row.Usage.InputTotal,
			InputUncachedTokens:      &uncached,
			CacheReadInputTokens:     row.Usage.InputCacheRead,
			CacheCreationInputTokens: row.Usage.InputCacheWrite,
			OutputTokens:             row.Usage.OutputTotal,
			ReasoningOutputTokens:    row.Usage.OutputReasoning,
			TotalTokens:              row.Usage.Total,
		}
		if row.ProviderUsageJSON.Valid {
			request.Usage.ProviderUsageJson = &row.ProviderUsageJSON.String
		}
	}
	return request
}

func loadThreadWaitingCallsTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope) ([]*agentcontrollerv1.LoadedToolCall, error) {
	rows, err := tx.Query(ctx,
		`SELECT call.tool_use_event_id, call.model_request_id, call.model_tool_call_id, call.tool_name, call.route_capability,
		        call.evaluated_permission, call.decision, call.status, call.mcp_server_name
		   FROM session_tool_calls call
		   JOIN session_events declared
		     ON declared.workspace_id = call.workspace_id AND declared.session_id = call.session_id AND declared.event_id = call.tool_use_event_id
		  WHERE call.workspace_id = $1 AND call.session_id = $2 AND call.session_thread_id = $3
		    AND call.status IN ('pending', 'resolving') AND call.model_request_id IS NOT NULL
		  ORDER BY declared.sequence`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(),
	)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	calls := make([]*agentcontrollerv1.LoadedToolCall, 0)
	for rows.Next() {
		call := &agentcontrollerv1.LoadedToolCall{}
		var decision, mcpServerName sql.NullString
		if err := rows.Scan(&call.ToolUseEventId, &call.ModelRequestId, &call.ModelToolCallId, &call.ToolName, &call.RouteCapability,
			&call.EvaluatedPermission, &decision, &call.Status, &mcpServerName); err != nil {
			return nil, err
		}
		call.Decision = nullStringPointer(decision)
		call.McpServerName = nullStringPointer(mcpServerName)
		calls = append(calls, call)
	}
	return calls, rows.Err()
}

func loadThreadBackgroundTasksTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope) ([]*agentcontrollerv1.LoadedBackgroundTask, error) {
	rows, err := tx.Query(ctx,
		`SELECT model_session_id, task_id FROM session_background_tasks
		  WHERE workspace_id = $1 AND session_id = $2 AND session_thread_id = $3
		    AND model_session_id IS NOT NULL AND terminal_event_id IS NULL
		  ORDER BY model_session_id`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(),
	)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	tasks := make([]*agentcontrollerv1.LoadedBackgroundTask, 0)
	for rows.Next() {
		task := &agentcontrollerv1.LoadedBackgroundTask{}
		if err := rows.Scan(&task.ModelSessionId, &task.TaskId); err != nil {
			return nil, err
		}
		tasks = append(tasks, task)
	}
	return tasks, rows.Err()
}

func loadThreadMachineCallsTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope) ([]*agentcontrollerv1.LoadedMachineCall, error) {
	rows, err := tx.Query(ctx,
		`SELECT tool_use_event_id, tool_kind, tool_name, model_tool_call_id, task_id, execution_state
		   FROM session_runtime_tool_results
		  WHERE workspace_id = $1 AND session_id = $2 AND session_thread_id = $3
		    AND tool_kind IN ('machine_tool', 'machine_control') AND execution_state <> 'consumed'
		  ORDER BY created_at, tool_use_event_id`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(),
	)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	calls := make([]*agentcontrollerv1.LoadedMachineCall, 0)
	for rows.Next() {
		call := &agentcontrollerv1.LoadedMachineCall{}
		var modelToolCallID, taskID sql.NullString
		if err := rows.Scan(&call.ToolUseEventId, &call.ToolKind, &call.ToolName, &modelToolCallID, &taskID, &call.ExecutionState); err != nil {
			return nil, err
		}
		call.ModelToolCallId = nullStringPointer(modelToolCallID)
		call.TaskId = nullStringPointer(taskID)
		calls = append(calls, call)
	}
	return calls, rows.Err()
}

func loadThreadEntriesTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, sequences []int64) ([]*agentcontrollerv1.LoadedEntry, error) {
	rows, err := tx.Query(ctx,
		`SELECT m.sequence, m.kind, m.source, m.input_key, m.model_request_id, m.next_part_index,
		        COALESCE(parts.indexes, '{}'), COALESCE(parts.data, '{}'), m.notice_key
		   FROM session_messages m
		   LEFT JOIN LATERAL (
		        SELECT array_agg(p.part_index ORDER BY p.part_index) AS indexes,
		               array_agg(p.data_json ORDER BY p.part_index) AS data
		          FROM session_message_parts p
		         WHERE p.workspace_id = m.workspace_id AND p.message_id = m.message_id
		   ) parts ON TRUE
		  WHERE m.workspace_id = $1 AND m.session_id = $2 AND m.session_thread_id = $3
		    AND (($4::bigint[] IS NULL AND m.sequence >= COALESCE((
		        SELECT MAX(c.sequence) FROM session_messages c
		         WHERE c.workspace_id = m.workspace_id AND c.session_id = m.session_id
		           AND c.session_thread_id = m.session_thread_id AND c.kind = 'compaction'), 0))
		      OR m.sequence = ANY($4::bigint[]))
		  ORDER BY m.sequence`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), sequences,
	)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	entries := make([]*agentcontrollerv1.LoadedEntry, 0)
	types := pgtype.NewMap()
	for rows.Next() {
		entry := &agentcontrollerv1.LoadedEntry{}
		var source, inputKey, modelRequestID, noticeKey sql.NullString
		var nextPartIndex int64
		var indexes []int64
		if err := rows.Scan(&entry.Sequence, &entry.Kind, &source, &inputKey, &modelRequestID, &nextPartIndex, types.SQLScanner(&indexes), types.SQLScanner(&entry.PartsJson), &noticeKey); err != nil {
			return nil, err
		}
		if int64(len(indexes)) != nextPartIndex {
			return nil, status.Error(codes.FailedPrecondition, "stored entry parts are not contiguous")
		}
		for position, index := range indexes {
			if index != int64(position) {
				return nil, status.Error(codes.FailedPrecondition, "stored entry parts are not contiguous")
			}
		}
		entry.Source = nullStringPointer(source)
		entry.InputKey = nullStringPointer(inputKey)
		entry.ModelRequestId = nullStringPointer(modelRequestID)
		entry.NoticeKey = nullStringPointer(noticeKey)
		entry.ContentBytes = entryContentBytes(entry.PartsJson)
		entries = append(entries, entry)
	}
	return entries, rows.Err()
}

func loadThreadForkCopyTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope) (*agentcontrollerv1.LoadedForkCopy, error) {
	var copy agentcontrollerv1.LoadedForkCopy
	var entriesJSON string
	err := tx.QueryRow(ctx,
		`SELECT parent_thread_id, parent_boundary_event_id, entries_json
		   FROM session_thread_context_prefixes
		  WHERE workspace_id = $1 AND session_id = $2 AND child_thread_id = $3
		    AND consumed_by_checkpoint_message_id IS NULL`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(),
	).Scan(&copy.ParentThreadId, &copy.ParentBoundaryEventId, &entriesJSON)
	if dbconnect.IsNoRows(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var stored []runtimeAPIRuntimeContextEntry
	if err := json.Unmarshal([]byte(entriesJSON), &stored); err != nil || stored == nil {
		return nil, status.Error(codes.FailedPrecondition, "thread context prefix is malformed")
	}
	for _, entry := range stored {
		loaded := &agentcontrollerv1.LoadedEntry{Sequence: entry.MessageSequence, Kind: entry.ContextKind}
		if entry.Source != "" {
			loaded.Source = &entry.Source
		}
		if entry.InputKey != "" {
			loaded.InputKey = &entry.InputKey
		}
		if entry.ModelRequestID != "" {
			loaded.ModelRequestId = &entry.ModelRequestID
		}
		for _, part := range entry.Parts {
			loaded.PartsJson = append(loaded.PartsJson, string(part))
		}
		loaded.ContentBytes = entryContentBytes(loaded.PartsJson)
		copy.Entries = append(copy.Entries, loaded)
	}
	return &copy, nil
}

func loadThreadInputsTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope) ([]*agentcontrollerv1.LoadedInput, []loadedInputContent, error) {
	rows, err := tx.Query(ctx,
		`SELECT i.runtime_input_id, i.input_kind, i.status, i.run_id, octet_length(COALESCE(i.content_json, '')),
		        i.content_json, i.rejection_reason_code, i.accept_order
		   FROM session_runtime_inbox i
		  WHERE i.workspace_id = $1 AND i.session_id = $2
		    AND ((i.session_thread_id = $3 AND i.status IN ('queued', 'delivering', 'accepted'))
		     OR (i.input_kind = 'machine_message'
		         AND EXISTS (SELECT 1 FROM session_threads t
		              WHERE t.workspace_id = i.workspace_id AND t.session_id = i.session_id AND t.id = $3
		                AND t.role = 'subagent' AND i.created_at > t.created_at)
		         AND EXISTS (SELECT 1 FROM session_machine_messages mm
		              WHERE mm.workspace_id = i.workspace_id AND mm.session_id = i.session_id
		                AND mm.runtime_input_id = i.runtime_input_id AND mm.change = 'replaced')
		         AND NOT EXISTS (SELECT 1 FROM session_messages m
		              WHERE m.workspace_id = i.workspace_id AND m.session_id = i.session_id
		                AND m.session_thread_id = $3 AND m.notice_key = 'input:' || i.runtime_input_id)))
		  ORDER BY i.accept_order`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(),
	)
	if err != nil {
		return nil, nil, err
	}
	defer func() { _ = rows.Close() }()
	inputs := make([]*agentcontrollerv1.LoadedInput, 0)
	contents := make([]loadedInputContent, 0)
	var notices []*agentcontrollerv1.LoadedInput
	for rows.Next() {
		input := &agentcontrollerv1.LoadedInput{}
		var runID, content, rejection sql.NullString
		if err := rows.Scan(&input.RuntimeInputId, &input.InputKind, &input.Status, &runID, &input.ContentBytes, &content, &rejection, &input.AcceptOrder); err != nil {
			return nil, nil, err
		}
		input.RunId = nullStringPointer(runID)
		input.RejectionReasonCode = nullStringPointer(rejection)
		if content.Valid {
			contents = append(contents, loadedInputContent{RuntimeInputID: input.RuntimeInputId, ContentJSON: content.String})
		} else if runtimeinput.IsNonStarting(input.InputKind) {
			notices = append(notices, input)
		}
		inputs = append(inputs, input)
	}
	if err := rows.Err(); err != nil {
		return nil, nil, err
	}
	_ = rows.Close()
	for _, input := range notices {
		payload, found, err := storedNoticePayloadTx(ctx, tx, scope, input)
		if err != nil {
			return nil, nil, err
		}
		if found {
			input.ContentBytes = int64(len(payload))
			contents = append(contents, loadedInputContent{RuntimeInputID: input.RuntimeInputId, ContentJSON: payload})
		}
	}
	return inputs, contents, nil
}

func storedNoticePayloadTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, input *agentcontrollerv1.LoadedInput) (string, bool, error) {
	if input.GetInputKind() == runtimeinput.KindDriveSync {
		return runtimecontrol.DriveSyncPayloadTx(ctx, tx, scope.GetWorkspaceId(), scope.GetSessionId(), input.GetRuntimeInputId())
	}
	var payload string
	err := tx.QueryRow(ctx,
		`SELECT payload_json FROM session_machine_messages WHERE workspace_id = $1 AND session_id = $2 AND runtime_input_id = $3`,
		scope.GetWorkspaceId(), scope.GetSessionId(), input.GetRuntimeInputId(),
	).Scan(&payload)
	if dbconnect.IsNoRows(err) {
		return "", false, nil
	}
	return payload, err == nil, err
}

func (s *PostgreSQLStore) ReadInputContent(ctx context.Context, request *agentcontrollerv1.ReadInputContentRequest) (*agentcontrollerv1.ReadInputContentResponse, error) {
	if request == nil {
		return nil, status.Error(codes.InvalidArgument, "input content request is required")
	}
	listed, err := s.verifyInputContentContinuation(request.GetScope(), request.GetContinuation())
	if err != nil {
		return nil, err
	}
	var page *agentcontrollerv1.InputContentPage
	stale := false
	if err := s.withScopeTx(ctx, request.GetScope(), "runtimeapi.read_input_content", func(tx *dbconnect.Tx) error {
		var deleted bool
		if err := tx.QueryRow(ctx,
			`SELECT lifecycle_state = 'deleted' FROM sessions WHERE workspace_id = $1 AND id = $2`,
			request.GetScope().GetWorkspaceId(), request.GetScope().GetSessionId(),
		).Scan(&deleted); dbconnect.IsNoRows(err) || (err == nil && deleted) {
			return status.Error(codes.FailedPrecondition, "input content continuation names rows that are gone")
		} else if err != nil {
			return err
		}
		if err := verifyRuntimeScopeTx(ctx, tx, request.GetScope()); err != nil {
			if runtimecontrol.IsScopeSupersededError(err) {
				stale = true
				return nil
			}
			return err
		}
		var err error
		if listed.Receipt != nil {
			page, err = s.receiptPageTx(ctx, tx, request.GetScope(), listed)
			return err
		}
		page, err = s.readContentPageTx(ctx, tx, request.GetScope(), listed)
		return err
	}); err != nil {
		return nil, err
	}
	if stale {
		return &agentcontrollerv1.ReadInputContentResponse{Outcome: &agentcontrollerv1.ReadInputContentResponse_Stale{Stale: &agentcontrollerv1.InputContentStale{}}}, nil
	}
	return &agentcontrollerv1.ReadInputContentResponse{Outcome: &agentcontrollerv1.ReadInputContentResponse_Page{Page: page}}, nil
}

type contentUnit struct {
	entry int
	part  int
	input int
	cost  int
}

func contentUnitsOf(listed inputContentContinuationPayload, partBytes [][]int, inputBytes []int) ([]contentUnit, error) {
	if listed.FirstInputFromByte < 0 || (listed.FirstInputFromByte > 0 && (len(listed.Entries) > 0 || listed.FirstInputFromByte >= int64(inputBytes[0]))) {
		return nil, status.Error(codes.FailedPrecondition, "input content continuation names rows that changed")
	}
	units := make([]contentUnit, 0, len(listed.RuntimeInputIDs))
	for index, entry := range listed.Entries {
		sizes := partBytes[index]
		if entry.FromPart < 0 || entry.FromPart >= int64(len(sizes)) {
			return nil, status.Error(codes.FailedPrecondition, "input content continuation names entries that changed")
		}
		for part := int(entry.FromPart); part < len(sizes); part++ {
			cost := 1 + protowire.SizeBytes(sizes[part])
			if part == int(entry.FromPart) {
				cost += 2
			}
			units = append(units, contentUnit{entry: index, part: part, input: -1, cost: cost})
		}
	}
	for index, bytes := range inputBytes {
		cost := bytes + 16
		if index == 0 && listed.FirstInputFromByte > 0 {
			cost = bytes - int(listed.FirstInputFromByte) + 32
		}
		units = append(units, contentUnit{entry: -1, input: index, cost: cost})
	}
	return units, nil
}

func unitsItsCostSaysFit(units []contentUnit, limit int) int {
	size := 0
	taken := 0
	for _, unit := range units {
		if taken > 0 && size+unit.cost > limit {
			break
		}
		size += unit.cost
		taken++
	}
	return taken
}

func (s *PostgreSQLStore) readContentPageTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, listed inputContentContinuationPayload) (*agentcontrollerv1.InputContentPage, error) {
	partBytes, forkParts, err := listedEntryPartBytesTx(ctx, tx, scope, listed.Entries)
	if err != nil {
		return nil, err
	}
	inputBytes, err := listedInputBytesTx(ctx, tx, scope, listed.RuntimeInputIDs)
	if err != nil {
		return nil, err
	}
	units, err := contentUnitsOf(listed, partBytes, inputBytes)
	if err != nil {
		return nil, err
	}
	taken := unitsItsCostSaysFit(units, s.loadAnswerLimitBytes)

	entryParts := make(map[int][]string)
	sequences := make([]int64, 0)
	takenInputs := 0
	for _, unit := range units[:taken] {
		if unit.entry < 0 {
			takenInputs++
			continue
		}
		if _, seen := entryParts[unit.entry]; seen {
			continue
		}
		entryParts[unit.entry] = nil
		if entry := listed.Entries[unit.entry]; !entry.ForkCopy {
			sequences = append(sequences, entry.Sequence)
		}
	}
	ownParts := make(map[int64][]string, len(sequences))
	if len(sequences) > 0 {
		loaded, err := loadThreadEntriesTx(ctx, tx, scope, sequences)
		if err != nil {
			return nil, err
		}
		for _, entry := range loaded {
			ownParts[entry.GetSequence()] = entry.GetPartsJson()
		}
	}
	for index := range entryParts {
		entry := listed.Entries[index]
		stored, ok := ownParts[entry.Sequence]
		if entry.ForkCopy {
			stored, ok = forkParts[entry.Sequence]
		}
		if !ok || entryPartsDigest(stored) != entry.Digest {
			return nil, status.Error(codes.FailedPrecondition, "input content continuation names entries that changed")
		}
		entryParts[index] = stored
	}
	var contents map[string]string
	if takenInputs > 0 {
		if contents, err = listedInputContentsTx(ctx, tx, scope, listed.RuntimeInputIDs[:takenInputs]); err != nil {
			return nil, err
		}
	}

	for {
		page, err := s.contentPage(scope, listed, units, taken, entryParts, contents)
		if err != nil {
			return nil, err
		}
		if proto.Size(&agentcontrollerv1.ReadInputContentResponse{Outcome: &agentcontrollerv1.ReadInputContentResponse_Page{Page: page}}) <= s.loadAnswerLimitBytes {
			return page, nil
		}
		if taken <= 1 {
			if units[0].entry < 0 {
				content, ok := contents[listed.RuntimeInputIDs[0]]
				if !ok {
					return nil, status.Error(codes.FailedPrecondition, "input content continuation names rows that are gone")
				}
				return s.inputRangePage(scope, listed, content)
			}
			return nil, status.Error(codes.ResourceExhausted, "input content does not fit its transport")
		}
		taken--
	}
}

func (s *PostgreSQLStore) inputRangePage(scope *agentcontrollerv1.RuntimeScope, listed inputContentContinuationPayload, content string) (*agentcontrollerv1.InputContentPage, error) {
	from := int(listed.FirstInputFromByte)
	end := len(content)
	for {
		for end > from && end < len(content) && !utf8.RuneStart(content[end]) {
			end--
		}
		if end <= from {
			return nil, status.Error(codes.ResourceExhausted, "input content does not fit its transport")
		}
		offset := int64(from)
		page := &agentcontrollerv1.InputContentPage{Contents: []*agentcontrollerv1.InputContent{{RuntimeInputId: listed.RuntimeInputIDs[0], ContentJson: content[from:end], ContentOffset: &offset}}}
		owed, next := listed.RuntimeInputIDs[1:], int64(0)
		if end < len(content) {
			owed, next = listed.RuntimeInputIDs, int64(end)
		}
		if len(owed) > 0 {
			var err error
			if page.Continuation, err = s.inputContentContinuationFrom(scope, nil, owed, next); err != nil {
				return nil, err
			}
		}
		size := proto.Size(&agentcontrollerv1.ReadInputContentResponse{Outcome: &agentcontrollerv1.ReadInputContentResponse_Page{Page: page}})
		if size <= s.loadAnswerLimitBytes {
			return page, nil
		}
		end -= size - s.loadAnswerLimitBytes
	}
}

func (s *PostgreSQLStore) contentPage(scope *agentcontrollerv1.RuntimeScope, listed inputContentContinuationPayload, units []contentUnit, taken int, entryParts map[int][]string, contents map[string]string) (*agentcontrollerv1.InputContentPage, error) {
	page := &agentcontrollerv1.InputContentPage{}
	for _, unit := range units[:taken] {
		if unit.entry < 0 {
			runtimeInputID := listed.RuntimeInputIDs[unit.input]
			content, ok := contents[runtimeInputID]
			if !ok {
				return nil, status.Error(codes.FailedPrecondition, "input content continuation names rows that are gone")
			}
			if unit.input == 0 && listed.FirstInputFromByte > 0 {
				offset := listed.FirstInputFromByte
				page.Contents = append(page.Contents, &agentcontrollerv1.InputContent{RuntimeInputId: runtimeInputID, ContentJson: content[offset:], ContentOffset: &offset})
				continue
			}
			page.Contents = append(page.Contents, &agentcontrollerv1.InputContent{RuntimeInputId: runtimeInputID, ContentJson: content})
			continue
		}
		entry := listed.Entries[unit.entry]
		if last := len(page.Entries) - 1; last >= 0 && page.Entries[last].Sequence == entry.Sequence && page.Entries[last].ForkCopy == entry.ForkCopy {
			page.Entries[last].PartsJson = append(page.Entries[last].PartsJson, entryParts[unit.entry][unit.part])
			continue
		}
		page.Entries = append(page.Entries, &agentcontrollerv1.EntryContent{Sequence: entry.Sequence, PartsJson: []string{entryParts[unit.entry][unit.part]},
			ForkCopy: entry.ForkCopy, FirstPartIndex: int64(unit.part)})
	}
	if taken == len(units) {
		return page, nil
	}
	var entries []inputContentContinuationEntry
	var runtimeInputIDs []string
	for _, unit := range units[taken:] {
		if unit.entry < 0 {
			runtimeInputIDs = append(runtimeInputIDs, listed.RuntimeInputIDs[unit.input])
			continue
		}
		if last := len(entries) - 1; last >= 0 && entries[last].Sequence == listed.Entries[unit.entry].Sequence && entries[last].ForkCopy == listed.Entries[unit.entry].ForkCopy {
			continue
		}
		owed := listed.Entries[unit.entry]
		owed.FromPart = int64(unit.part)
		entries = append(entries, owed)
	}
	var err error
	page.Continuation, err = s.inputContentContinuation(scope, entries, runtimeInputIDs)
	return page, err
}

func listedEntryPartBytesTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, listed []inputContentContinuationEntry) ([][]int, map[int64][]string, error) {
	if len(listed) == 0 {
		return nil, nil, nil
	}
	sequences := make([]int64, 0, len(listed))
	forkListed := false
	for _, entry := range listed {
		if entry.ForkCopy {
			forkListed = true
			continue
		}
		sequences = append(sequences, entry.Sequence)
	}
	var forkParts map[int64][]string
	if forkListed {
		forkCopy, err := loadThreadForkCopyTx(ctx, tx, scope)
		if err != nil {
			return nil, nil, err
		}
		forkParts = make(map[int64][]string, len(forkCopy.GetEntries()))
		for _, entry := range forkCopy.GetEntries() {
			forkParts[entry.GetSequence()] = entry.GetPartsJson()
		}
	}
	ownSizes := make(map[int64][]int, len(sequences))
	if len(sequences) > 0 {
		types := pgtype.NewMap()
		rows, err := tx.Query(ctx,
			`SELECT m.sequence, COALESCE(array_agg(octet_length(p.data_json) ORDER BY p.part_index) FILTER (WHERE p.part_index IS NOT NULL), '{}')
			   FROM session_messages m
			   LEFT JOIN session_message_parts p ON p.workspace_id = m.workspace_id AND p.message_id = m.message_id
			  WHERE m.workspace_id = $1 AND m.session_id = $2 AND m.session_thread_id = $3 AND m.sequence = ANY($4::bigint[])
			  GROUP BY m.sequence`,
			scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), sequences,
		)
		if err != nil {
			return nil, nil, err
		}
		for rows.Next() {
			var sequence int64
			var sizes []int64
			if err := rows.Scan(&sequence, types.SQLScanner(&sizes)); err != nil {
				_ = rows.Close()
				return nil, nil, err
			}
			converted := make([]int, 0, len(sizes))
			for _, size := range sizes {
				converted = append(converted, int(size))
			}
			ownSizes[sequence] = converted
		}
		err = rows.Err()
		_ = rows.Close()
		if err != nil {
			return nil, nil, err
		}
	}
	out := make([][]int, 0, len(listed))
	for _, entry := range listed {
		sizes, ok := ownSizes[entry.Sequence]
		if entry.ForkCopy {
			var parts []string
			parts, ok = forkParts[entry.Sequence]
			sizes = make([]int, 0, len(parts))
			for _, part := range parts {
				sizes = append(sizes, len(part))
			}
		}
		if !ok {
			return nil, nil, status.Error(codes.FailedPrecondition, "input content continuation names entries that changed")
		}
		out = append(out, sizes)
	}
	return out, forkParts, nil
}

func listedInputBytesTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, runtimeInputIDs []string) ([]int, error) {
	if len(runtimeInputIDs) == 0 {
		return nil, nil
	}
	rows, err := tx.Query(ctx,
		`SELECT runtime_input_id, octet_length(content_json) FROM session_runtime_inbox
		  WHERE workspace_id = $1 AND session_id = $2 AND session_thread_id = $3
		    AND runtime_input_id = ANY($4::text[]) AND content_json IS NOT NULL
		    AND status IN ('queued', 'delivering', 'accepted')`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), runtimeInputIDs,
	)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	costs := make(map[string]int, len(runtimeInputIDs))
	for rows.Next() {
		var runtimeInputID string
		var bytes int64
		if err := rows.Scan(&runtimeInputID, &bytes); err != nil {
			return nil, err
		}
		costs[runtimeInputID] = int(bytes)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	_ = rows.Close()
	notices, err := missingNoticePayloadsTx(ctx, tx, scope, runtimeInputIDs, costs)
	if err != nil {
		return nil, err
	}
	for runtimeInputID, payload := range notices {
		costs[runtimeInputID] = len(payload)
	}
	out := make([]int, 0, len(runtimeInputIDs))
	for _, runtimeInputID := range runtimeInputIDs {
		cost, ok := costs[runtimeInputID]
		if !ok {
			return nil, status.Error(codes.FailedPrecondition, "input content continuation names rows that are gone")
		}
		out = append(out, cost)
	}
	return out, nil
}

func listedInputContentsTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, runtimeInputIDs []string) (map[string]string, error) {
	rows, err := tx.Query(ctx,
		`SELECT runtime_input_id, content_json FROM session_runtime_inbox
		  WHERE workspace_id = $1 AND session_id = $2 AND session_thread_id = $3
		    AND runtime_input_id = ANY($4::text[]) AND content_json IS NOT NULL
		    AND status IN ('queued', 'delivering', 'accepted')`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), runtimeInputIDs,
	)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	contents := make(map[string]string, len(runtimeInputIDs))
	for rows.Next() {
		var runtimeInputID, content string
		if err := rows.Scan(&runtimeInputID, &content); err != nil {
			return nil, err
		}
		contents[runtimeInputID] = content
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	_ = rows.Close()
	notices, err := missingNoticePayloadsTx(ctx, tx, scope, runtimeInputIDs, contents)
	if err != nil {
		return nil, err
	}
	for runtimeInputID, payload := range notices {
		contents[runtimeInputID] = payload
	}
	return contents, nil
}

func missingNoticePayloadsTx[V any](ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, runtimeInputIDs []string, found map[string]V) (map[string]string, error) {
	var missing []string
	for _, runtimeInputID := range runtimeInputIDs {
		if _, ok := found[runtimeInputID]; !ok {
			missing = append(missing, runtimeInputID)
		}
	}
	payloads := make(map[string]string, len(missing))
	if len(missing) == 0 {
		return payloads, nil
	}
	rows, err := tx.Query(ctx,
		`SELECT runtime_input_id, input_kind FROM session_runtime_inbox
		  WHERE workspace_id = $1 AND session_id = $2 AND runtime_input_id = ANY($3::text[])
		    AND input_kind = ANY($4::text[]) AND content_json IS NULL`,
		scope.GetWorkspaceId(), scope.GetSessionId(), missing, runtimeinput.NonStartingKinds(),
	)
	if err != nil {
		return nil, err
	}
	var notices []*agentcontrollerv1.LoadedInput
	for rows.Next() {
		notice := &agentcontrollerv1.LoadedInput{}
		if err := rows.Scan(&notice.RuntimeInputId, &notice.InputKind); err != nil {
			_ = rows.Close()
			return nil, err
		}
		notices = append(notices, notice)
	}
	_ = rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	for _, notice := range notices {
		payload, ok, err := storedNoticePayloadTx(ctx, tx, scope, notice)
		if err != nil {
			return nil, err
		}
		if ok {
			payloads[notice.GetRuntimeInputId()] = payload
		}
	}
	return payloads, nil
}

type inputContentContinuationEntry struct {
	Sequence int64  `json:"sequence"`
	ForkCopy bool   `json:"fork_copy,omitempty"`
	FromPart int64  `json:"from_part,omitempty"`
	Digest   string `json:"digest"`
}

type inputContentContinuationPayload struct {
	Version            int                             `json:"v"`
	WorkspaceID        string                          `json:"workspace_id"`
	SessionID          string                          `json:"session_id"`
	SessionThreadID    string                          `json:"session_thread_id"`
	BindingID          string                          `json:"binding_id"`
	BindingGeneration  int64                           `json:"binding_generation"`
	RuntimeID          string                          `json:"runtime_id"`
	RuntimeProcessID   string                          `json:"runtime_process_id"`
	Entries            []inputContentContinuationEntry `json:"entries,omitempty"`
	RuntimeInputIDs    []string                        `json:"runtime_input_ids,omitempty"`
	FirstInputFromByte int64                           `json:"first_input_from_byte,omitempty"`
	Receipt            *receiptContinuation            `json:"receipt,omitempty"`
}

type receiptContinuation struct {
	Operation string `json:"operation"`
	InputKind string `json:"input_kind"`
	Offset    int64  `json:"offset"`
}

func continuationPayloadForScope(scope *agentcontrollerv1.RuntimeScope, entries []inputContentContinuationEntry, runtimeInputIDs []string) inputContentContinuationPayload {
	return inputContentContinuationPayload{
		Version:           1,
		WorkspaceID:       scope.GetWorkspaceId(),
		SessionID:         scope.GetSessionId(),
		SessionThreadID:   scope.GetSessionThreadId(),
		BindingID:         scope.GetBinding().GetBindingId(),
		BindingGeneration: scope.GetBinding().GetBindingGeneration(),
		RuntimeID:         scope.GetBinding().GetTargetRuntimeId(),
		RuntimeProcessID:  scope.GetBinding().GetRuntimeProcessId(),
		Entries:           entries,
		RuntimeInputIDs:   runtimeInputIDs,
	}
}

func (s *PostgreSQLStore) inputContentContinuation(scope *agentcontrollerv1.RuntimeScope, entries []inputContentContinuationEntry, runtimeInputIDs []string) (string, error) {
	return s.inputContentContinuationFrom(scope, entries, runtimeInputIDs, 0)
}

func (s *PostgreSQLStore) inputContentContinuationFrom(scope *agentcontrollerv1.RuntimeScope, entries []inputContentContinuationEntry, runtimeInputIDs []string, firstInputFromByte int64) (string, error) {
	if len(s.RuntimeBindingTokenHMACKey) == 0 {
		return "", status.Error(codes.FailedPrecondition, "runtime binding token signer is unavailable")
	}
	listed := continuationPayloadForScope(scope, entries, runtimeInputIDs)
	listed.FirstInputFromByte = firstInputFromByte
	return s.signedContinuation(listed)
}

func (s *PostgreSQLStore) commitReceiptContinuation(scope *agentcontrollerv1.RuntimeScope, operation, inputKind string, offset int64) (string, error) {
	if len(s.RuntimeBindingTokenHMACKey) == 0 {
		return "", status.Error(codes.FailedPrecondition, "runtime binding token signer is unavailable")
	}
	listed := continuationPayloadForScope(scope, nil, nil)
	listed.Receipt = &receiptContinuation{Operation: operation, InputKind: inputKind, Offset: offset}
	return s.signedContinuation(listed)
}

func (s *PostgreSQLStore) signedContinuation(listed inputContentContinuationPayload) (string, error) {
	payload, err := runtimecontrol.MarshalJSON(listed)
	if err != nil {
		return "", err
	}
	payloadPart := base64.RawURLEncoding.EncodeToString([]byte(payload))
	return inputContentContinuationPrefix + payloadPart + "." + s.inputContentSignature(payloadPart), nil
}

func (s *PostgreSQLStore) inputContentSignature(payloadPart string) string {
	mac := hmac.New(sha256.New, s.RuntimeBindingTokenHMACKey)
	_, _ = mac.Write([]byte(inputContentContinuationPrefix + payloadPart))
	return base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
}

func (s *PostgreSQLStore) verifyInputContentContinuation(scope *agentcontrollerv1.RuntimeScope, continuation string) (inputContentContinuationPayload, error) {
	invalid := status.Error(codes.InvalidArgument, "input content continuation is invalid")
	if len(s.RuntimeBindingTokenHMACKey) == 0 || validateRuntimeScope(scope) != nil {
		return inputContentContinuationPayload{}, invalid
	}
	body, found := strings.CutPrefix(continuation, inputContentContinuationPrefix)
	payloadPart, signaturePart, split := strings.Cut(body, ".")
	if !found || !split || !hmac.Equal([]byte(signaturePart), []byte(s.inputContentSignature(payloadPart))) {
		return inputContentContinuationPayload{}, invalid
	}
	raw, err := base64.RawURLEncoding.DecodeString(payloadPart)
	if err != nil {
		return inputContentContinuationPayload{}, invalid
	}
	var payload inputContentContinuationPayload
	if err := json.Unmarshal(raw, &payload); err != nil {
		return inputContentContinuationPayload{}, invalid
	}
	listsContent := len(payload.Entries)+len(payload.RuntimeInputIDs) > 0
	if listsContent == (payload.Receipt != nil) || (payload.Receipt != nil && (payload.Receipt.Operation == "" || payload.Receipt.Offset < 0)) {
		return inputContentContinuationPayload{}, invalid
	}
	if payload.Version != 1 || payload.WorkspaceID != scope.GetWorkspaceId() || payload.SessionID != scope.GetSessionId() || payload.SessionThreadID != scope.GetSessionThreadId() {
		return inputContentContinuationPayload{}, invalid
	}
	binding := scope.GetBinding()
	if payload.BindingID != binding.GetBindingId() || payload.BindingGeneration != binding.GetBindingGeneration() ||
		payload.RuntimeID != binding.GetTargetRuntimeId() || payload.RuntimeProcessID != binding.GetRuntimeProcessId() {
		return inputContentContinuationPayload{}, runtimecontrol.ScopeSupersededError(status.Error(codes.FailedPrecondition, "input content continuation belongs to another binding"))
	}
	return payload, nil
}

func nullStringPointer(value sql.NullString) *string {
	if !value.Valid {
		return nil
	}
	return &value.String
}

func verifyRuntimeRecoveryLoadAuthorityTx(
	ctx context.Context,
	tx *dbconnect.Tx,
	scope *agentcontrollerv1.RuntimeScope,
	ref *agentcontrollerv1.RecoveryRef,
	sourceEventID, handoffID string,
) error {
	if ref.GetRecoveryId() == "" || ref.GetCallId() == "" || (sourceEventID == "") == (handoffID == "") {
		return status.Error(codes.InvalidArgument, "runtime recovery authority is invalid")
	}
	var callID sql.NullString
	if err := tx.QueryRow(ctx,
		`SELECT recovery_call_id FROM session_threads
		  WHERE workspace_id=$1 AND session_id=$2 AND id=$3 AND recovery_id=$4
		  FOR UPDATE`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), ref.GetRecoveryId(),
	).Scan(&callID); err != nil {
		if dbconnect.IsNoRows(err) {
			return runtimecontrol.ScopeSupersededError(status.Error(codes.FailedPrecondition, "runtime recovery authority is stale"))
		}
		return err
	}
	if !callID.Valid || callID.String != ref.GetCallId() {
		return runtimecontrol.ScopeSupersededError(status.Error(codes.FailedPrecondition, "runtime recovery authority is stale"))
	}
	found, err := runtimecontrol.VerifyOwedRecoveryTx(ctx, tx, scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(),
		runtimecontrol.OwedRecovery{RecoveryID: ref.GetRecoveryId(), SourceEventID: sourceEventID, HandoffID: handoffID})
	if err != nil {
		return err
	}
	if !found {
		return runtimecontrol.ScopeSupersededError(status.Error(codes.FailedPrecondition, "runtime recovery source is stale"))
	}
	if !found {
		return runtimecontrol.ScopeSupersededError(status.Error(codes.FailedPrecondition, "runtime recovery source is stale"))
	}

	return nil
}

func logRuntimeContextLoadRejected(ctx context.Context, logger *slog.Logger, scope *agentcontrollerv1.RuntimeScope, phase string, rejection error) {
	if logger == nil || rejection == nil || errors.Is(ctx.Err(), context.Canceled) {
		return
	}
	defer func() { _ = recover() }()
	attributes := []any{
		slog.String("operation", "load_context"),
		slog.String("event.kind", "runtime_context_load_rejected"),
		slog.String("component", runtimecontrol.AgentControllerName),
		slog.String("phase", phase),
		slog.String("reason", status.Code(rejection).String()),
	}
	if scope != nil {
		attributes = append(attributes,
			slog.String("workspace.id", safeActorDiagnosticIdentity(scope.GetWorkspaceId())),
			slog.String("session.id", safeActorDiagnosticIdentity(scope.GetSessionId())),
			slog.String("thread.id", safeActorDiagnosticIdentity(scope.GetSessionThreadId())),
		)
	}
	workload.WriteFailure(context.Background(), logger, "runtime_context_load_rejected", "operation_failed", workload.CauseOf(rejection), attributes...)
}

func (s *PostgreSQLStore) RefreshRuntimeBindingToken(ctx context.Context, request *agentcontrollerv1.RefreshRuntimeBindingTokenRequest) (*agentcontrollerv1.RefreshRuntimeBindingTokenResponse, error) {
	if request == nil {
		return nil, status.Error(codes.InvalidArgument, "runtime binding token refresh request is required")
	}
	var token string
	if err := s.withScopeTx(ctx, request.GetScope(), "runtimeapi.refresh_runtime_binding_token", func(tx *dbconnect.Tx) error {
		if err := verifyRuntimeScopeTx(ctx, tx, request.GetScope()); err != nil {
			return err
		}
		if err := verifyRuntimeThreadScopeTx(ctx, tx, request.GetScope()); err != nil {
			return err
		}
		var err error
		token, err = s.runtimeBindingToken(request.GetScope())
		return err
	}); err != nil {
		return nil, err
	}
	return &agentcontrollerv1.RefreshRuntimeBindingTokenResponse{RuntimeBindingToken: token}, nil
}

func loadSessionRuntimeConfigTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope) (string, string, error) {
	config, err := runtimeconfig.BuildSessionConfigTx(ctx, tx, scope.GetWorkspaceId(), scope.GetSessionId())
	if err != nil {
		return "", "", internalgrpc.StatusWithCause(codes.Internal, "api_error", err)
	}
	table, err := computer.ReadRuntimeTable(ctx, tx, workspace.ID(scope.GetWorkspaceId()), scope.GetSessionId())
	if err != nil {
		return "", "", err
	}
	tableJSON, err := json.Marshal(table)
	if err != nil {
		return "", "", err
	}
	return config.Text, string(tableJSON), nil
}

type runtimeAPIRuntimeContextEntry struct {
	MessageSequence int64             `json:"messageSequence"`
	ContextKind     string            `json:"contextKind"`
	Source          string            `json:"source,omitempty"`
	InputKey        string            `json:"inputKey,omitempty"`
	ModelRequestID  string            `json:"modelRequestId,omitempty"`
	Parts           []json.RawMessage `json:"parts"`
}

type runtimeBindingTokenPayload struct {
	Version           int    `json:"v"`
	WorkspaceID       string `json:"workspace_id"`
	SessionID         string `json:"session_id"`
	SessionThreadID   string `json:"session_thread_id"`
	BindingID         string `json:"binding_id"`
	BindingGeneration int64  `json:"binding_generation"`
	RuntimeID         string `json:"runtime_id"`
	RuntimeProcessID  string `json:"runtime_process_id"`
	ExpiresAtUnix     int64  `json:"exp"`
}

func (s *PostgreSQLStore) runtimeBindingToken(scope *agentcontrollerv1.RuntimeScope) (string, error) {
	if scope == nil || scope.GetBinding() == nil ||
		scope.GetWorkspaceId() == "" ||
		scope.GetSessionId() == "" ||
		scope.GetSessionThreadId() == "" ||
		scope.GetBinding().GetBindingId() == "" ||
		scope.GetBinding().GetBindingGeneration() <= 0 ||
		scope.GetBinding().GetTargetRuntimeId() == "" || scope.GetBinding().GetRuntimeProcessId() == "" {
		return "", status.Error(codes.FailedPrecondition, "runtime binding scope is incomplete")
	}
	if len(s.RuntimeBindingTokenHMACKey) == 0 {
		return "", status.Error(codes.FailedPrecondition, "runtime binding token signer is unavailable")
	}
	ttl := s.RuntimeBindingTokenTTL
	if ttl <= 0 {
		ttl = defaultRuntimeBindingTokenTTL
	}
	payload, err := runtimecontrol.MarshalJSON(runtimeBindingTokenPayload{
		Version:           1,
		WorkspaceID:       scope.GetWorkspaceId(),
		SessionID:         scope.GetSessionId(),
		SessionThreadID:   scope.GetSessionThreadId(),
		BindingID:         scope.GetBinding().GetBindingId(),
		BindingGeneration: scope.GetBinding().GetBindingGeneration(),
		RuntimeID:         scope.GetBinding().GetTargetRuntimeId(),
		RuntimeProcessID:  scope.GetBinding().GetRuntimeProcessId(),
		ExpiresAtUnix:     s.now().Add(ttl).Unix(),
	})
	if err != nil {
		return "", err
	}
	payloadPart := base64.RawURLEncoding.EncodeToString([]byte(payload))
	mac := hmac.New(sha256.New, s.RuntimeBindingTokenHMACKey)
	_, _ = mac.Write([]byte(payloadPart))
	signaturePart := base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
	return "rtbt_v1." + payloadPart + "." + signaturePart, nil
}

func (s *PostgreSQLStore) receiptPageTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, listed inputContentContinuationPayload) (*agentcontrollerv1.InputContentPage, error) {
	receipt := listed.Receipt
	stored, found, err := readRuntimeAPIDeclarationOperationTx(ctx, tx, scope, runtimecontrol.OperationCommitInputs, receipt.InputKind, receipt.Operation)
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, status.Error(codes.FailedPrecondition, "input content continuation names rows that are gone")
	}
	committed := &agentcontrollerv1.CommitInputsCommitted{}
	if stored.ReceiptJSON == "" || protojson.Unmarshal([]byte(stored.ReceiptJSON), committed) != nil {
		return nil, status.Error(codes.FailedPrecondition, "commit inputs replay facts are invalid")
	}
	if applied := committed.GetContext(); applied != nil {
		if applied.CommittedEntries, err = committedContextEntriesTx(ctx, tx, scope, applied.GetAssignedContextSequences()); err != nil {
			return nil, err
		}
	}
	encoded, err := proto.MarshalOptions{Deterministic: true}.Marshal(committed)
	if err != nil {
		return nil, err
	}
	if receipt.Offset >= int64(len(encoded)) {
		return nil, status.Error(codes.FailedPrecondition, "input content continuation names rows that changed")
	}
	digest := sha256.Sum256(encoded)
	from := int(receipt.Offset)
	end := min(len(encoded), from+s.loadAnswerLimitBytes)
	for {
		if end <= from {
			return nil, status.Error(codes.ResourceExhausted, "input content does not fit its transport")
		}
		page := &agentcontrollerv1.InputContentPage{Receipt: &agentcontrollerv1.ReceiptRange{
			Data: encoded[from:end], Offset: int64(from), TotalBytes: int64(len(encoded)), Digest: digest[:],
		}}
		if end < len(encoded) {
			if page.Continuation, err = s.commitReceiptContinuation(scope, receipt.Operation, receipt.InputKind, int64(end)); err != nil {
				return nil, err
			}
		}
		size := proto.Size(&agentcontrollerv1.ReadInputContentResponse{Outcome: &agentcontrollerv1.ReadInputContentResponse_Page{Page: page}})
		if size <= s.loadAnswerLimitBytes {
			return page, nil
		}
		end -= size - s.loadAnswerLimitBytes
	}
}
