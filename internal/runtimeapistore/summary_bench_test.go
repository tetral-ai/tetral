package runtimeapistore

import (
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/runtimefixture"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

var (
	summaryStarted = time.Date(2026, 3, 4, 5, 6, 7, 123456000, time.UTC)
	summaryEnded   = summaryStarted.Add(1500 * time.Millisecond)
)

const (
	summaryStartedText = "2026-03-04T05:06:07.123456"
	summaryEndedText   = "2026-03-04T05:06:08.623456"
	compactedEvent     = "agent.thread_context_compacted"
)

func (h *heldThread) eventIdentity(name string) string {
	sum := sha256.Sum256([]byte(h.session + "/" + h.thread + "/" + name))
	return "evt_" + hex.EncodeToString(sum[:16])
}

func (h *heldThread) summaryIdentity(name string) string {
	return "mreq_" + h.thread + "_" + name
}

func usageOfASummary() *agentcontrollerv1.RequestUsage {
	return &agentcontrollerv1.RequestUsage{InputTokens: 700, InputUncachedTokens: new(int64(600)), CacheReadInputTokens: new(int64(100)), OutputTokens: 30,
		TotalTokens: new(int64(730)), ProviderUsageJson: new(`{"inputTokens":700,"outputTokens":30}`)}
}

func (h *heldThread) backgroundSummary(name string, through, parts int64) *agentcontrollerv1.StoreSummaryRequest {
	return &agentcontrollerv1.StoreSummaryRequest{Scope: h.scope, ModelRequestId: h.summaryIdentity(name), StartEventId: h.eventIdentity(name),
		RequestKind: "compaction_summary", StartedAt: summaryStarted.Format(time.RFC3339Nano), EndedAt: summaryEnded.Format(time.RFC3339Nano),
		Usage: usageOfASummary(), Text: "the summary " + name, CoversThroughSequence: through, CoveredParts: parts}
}

func (h *heldThread) stores(name string, through, parts int64) string {
	h.t.Helper()
	request := h.backgroundSummary(name, through, parts)
	stored, err := h.store.StoreSummary(h.caller, request)
	if err != nil || stored.GetStored() == nil {
		h.t.Fatalf("the store of the summary %s: %v, %v", name, stored, err)
	}
	return request.GetModelRequestId()
}

func (h *heldThread) backgroundRecord(name string) *agentcontrollerv1.RecordModelRequestSpansRequest {
	return &agentcontrollerv1.RecordModelRequestSpansRequest{Scope: h.scope, ModelRequestId: h.summaryIdentity(name), StartEventId: h.eventIdentity(name),
		RequestKind: "compaction_summary", StartedAt: summaryStarted.Format(time.RFC3339Nano), EndedAt: summaryEnded.Format(time.RFC3339Nano), Usage: usageOfASummary()}
}

func (h *heldThread) failsInTheBackground(name string) int32 {
	h.t.Helper()
	request := h.backgroundRecord(name)
	request.Failed, request.ErrorKind, request.AttemptFailed = true, new("provider_error"), true
	recorded, err := h.store.RecordModelRequestSpans(h.caller, request)
	if err != nil || recorded.GetRecorded() == nil {
		h.t.Fatalf("the record of the failed background request %s: %v, %v", name, recorded, err)
	}
	return recorded.GetRecorded().GetBackgroundSummaryFailures()
}

func (h *heldThread) holdsAPrompt() int64 {
	h.t.Helper()
	stored, err := h.store.StoreThreadPrompt(h.caller, &agentcontrollerv1.StoreThreadPromptRequest{Scope: h.scope,
		SystemSegmentsJson: `["the first system prompt"]`, ToolDefinitionsJson: `[]`, AnnouncedStateJson: `{}`})
	if err != nil || stored.GetStored() == nil {
		h.t.Fatalf("the store of the prompt of %s: %v, %v", h.thread, stored, err)
	}
	return stored.GetStored().GetPromptVersion()
}

func (h *heldThread) swap(request string, version int64) *agentcontrollerv1.CommitCompactionRequest {
	return &agentcontrollerv1.CommitCompactionRequest{Scope: h.scope, ModelRequestId: request, Text: "the checkpoint of " + request,
		SystemSegmentsJson: `["the system prompt after ` + request + `"]`, ToolDefinitionsJson: `[{"name":"after"}]`, AnnouncedStateJson: `{"after":true}`,
		ExpectedPromptVersion: &version}
}

func (h *heldThread) swapsIn(request string, version int64) *agentcontrollerv1.CommitCompactionCommitted {
	h.t.Helper()
	committed, err := h.store.CommitCompaction(h.caller, h.swap(request, version))
	if err != nil || committed.GetCommitted() == nil {
		h.t.Fatalf("the swap of the summary %s: %v, %v", request, committed, err)
	}
	return committed.GetCommitted()
}

func (h *heldThread) asksForASummary(name string, counted ...string) string {
	h.t.Helper()
	request := h.summaryIdentity(name)
	through := h.through
	started, err := h.store.WriteEvent(h.caller, &agentcontrollerv1.WriteEventRequest{Scope: h.scope, RuntimeWriteId: request + ":start", ModelRequestId: request,
		EventType: "span.model_request_start", PayloadJson: `{"type":"span.model_request_start"}`, ContextThroughMessageSequence: &through,
		RequestKind: "compaction_summary", CountedInputIds: counted})
	if err != nil || started.GetCommitted() == nil {
		h.t.Fatalf("the start of the summary request %s: %v, %v", name, started, err)
	}
	return request
}

func (h *heldThread) summaryEnd(request string) *agentcontrollerv1.WriteRequestEndRequest {
	return &agentcontrollerv1.WriteRequestEndRequest{Scope: h.scope, RuntimeWriteId: request + ":end", ModelRequestId: request, FinishReason: "stop",
		Usage: &agentcontrollerv1.RequestUsage{InputTokens: 400, OutputTokens: 20, TotalTokens: new(int64(420))}}
}

func (h *heldThread) summarizes(name string, through, parts int64, counted ...string) string {
	h.t.Helper()
	request := h.asksForASummary(name, counted...)
	end := h.summaryEnd(request)
	end.SyncSummary = &agentcontrollerv1.StoredSyncSummary{Text: "the summary " + name, CoversThroughSequence: through, CoveredParts: parts}
	ended, err := h.store.WriteRequestEnd(h.caller, end)
	if err != nil || ended.GetCommitted() == nil {
		h.t.Fatalf("the end of the summary request %s: %v, %v", name, ended, err)
	}
	return request
}

func endsTheTurn(message string) *agentcontrollerv1.TurnError {
	return &agentcontrollerv1.TurnError{ErrorType: "unknown_error", Message: message, RetryStatus: "terminal", StopReason: "end_turn"}
}

func (h *heldThread) isHeldAgain() *agentcontrollerv1.RuntimeScope {
	h.t.Helper()
	lost := h.scope
	runtimefixture.Unbind(h.ctx, h.t, h.client, "default", h.session, h.binding)
	h.binding = runtimefixture.Bind(h.ctx, h.t, h.client, "default", h.session)
	if h.binding.BindingGeneration == lost.GetBinding().GetBindingGeneration() {
		h.t.Fatalf("the Session is bound again at the generation %d it was held at", h.binding.BindingGeneration)
	}
	h.scope = &agentcontrollerv1.RuntimeScope{WorkspaceId: "default", SessionId: h.session, SessionThreadId: h.thread,
		Binding: &agentcontrollerv1.RuntimeBindingRef{BindingId: h.binding.BindingID, BindingGeneration: h.binding.BindingGeneration, TargetRuntimeId: benchRuntime, RuntimeProcessId: benchProcess}}
	return lost
}

func (h *heldThread) isTakenOverBy(process string) {
	h.t.Helper()
	if err := h.client.WithWorkspaceTx(h.ctx, "default", "test.recovery_taken", func(tx *dbconnect.Tx) error {
		var recovery string
		var now time.Time
		if err := tx.QueryRow(h.ctx, `SELECT recovery_id, clock_timestamp() FROM session_threads WHERE workspace_id = 'default' AND session_id = $1 AND id = $2 FOR UPDATE`,
			h.session, h.thread).Scan(&recovery, &now); err != nil {
			return err
		}
		_, err := runtimecontrol.SettleOwedRecoveryTx(h.ctx, tx, "default", h.session, h.thread, recovery, now)
		return err
	}); err != nil {
		h.t.Fatalf("the recovery owed to the thread %s: %v", h.thread, err)
	}
	runtimefixture.AcceptingProcess(h.ctx, h.t, h.client, runtimecontrol.ProcessIdentity{RuntimeID: benchRuntime, ID: process}, 256)
	h.binding = runtimefixture.Bind(h.ctx, h.t, h.client, "default", h.session)
	if h.binding.RuntimeProcessID != process {
		h.t.Fatalf("the Session is bound again as %+v; want it on the process %s", h.binding, process)
	}
	h.scope = &agentcontrollerv1.RuntimeScope{WorkspaceId: "default", SessionId: h.session, SessionThreadId: h.thread,
		Binding: &agentcontrollerv1.RuntimeBindingRef{BindingId: h.binding.BindingID, BindingGeneration: h.binding.BindingGeneration, TargetRuntimeId: benchRuntime, RuntimeProcessId: process}}
}

type summaryFacts struct {
	Summaries []string
	Requests  []string
	Spans     []string
	Entries   []string
	Compacted []string
	Inputs    []string
	Thread    string
	Usage     string
	Prompt    string
	Events    int
}

func (h *heldThread) lines(query string) []string {
	h.t.Helper()
	rows, err := h.admin.QueryContext(h.ctx, query, h.session, h.thread)
	if err != nil {
		h.t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	lines := []string{}
	for rows.Next() {
		var line string
		if err := rows.Scan(&line); err != nil {
			h.t.Fatal(err)
		}
		lines = append(lines, line)
	}
	if err := rows.Err(); err != nil {
		h.t.Fatal(err)
	}
	return lines
}

func (h *heldThread) summaryFacts() summaryFacts {
	h.t.Helper()
	facts := summaryFacts{
		Summaries: h.lines(`SELECT concat_ws(' ', model_request_id, path, state, COALESCE(void_reason, '-'), COALESCE(checkpoint_message_sequence::text, '-'),
			COALESCE(previous_background_summary_failures::text, '-'), 'covers', covers_through_sequence, covers_through_parent, covered_parts, summary_text)
			FROM session_thread_summaries WHERE session_id = $1 AND session_thread_id = $2 ORDER BY created_at, model_request_id`),
		Requests: h.lines(`SELECT concat_ws(' ', model_request_id, state, COALESCE(error_kind, '-'), 'counted', failure_counted, 'inputs', COALESCE(counted_input_ids_json, '-'),
			'tokens', input_total_tokens, output_total_tokens)
			FROM session_model_requests WHERE session_id = $1 AND session_thread_id = $2 AND request_kind = 'compaction_summary' ORDER BY start_sequence`),
		Spans: h.lines(`SELECT concat_ws(' ', e.type, e.model_request_id, to_char(e.processed_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US'), e.visibility, e.session_visible,
			CASE WHEN e.type = 'span.model_request_start' THEN e.event_id
			     ELSE concat_ws(' ', 'of', e.payload_json::jsonb ->> 'model_request_start_id', 'error', e.payload_json::jsonb ->> 'is_error',
			          'tokens', e.payload_json::jsonb -> 'model_usage' ->> 'input_tokens', e.payload_json::jsonb -> 'model_usage' ->> 'output_tokens') END)
			FROM session_events e JOIN session_model_requests r ON r.workspace_id = e.workspace_id AND r.session_id = e.session_id AND r.model_request_id = e.model_request_id
			WHERE e.session_id = $1 AND e.session_thread_id = $2 AND r.started_at = TIMESTAMPTZ '` + summaryStartedText + `+00' AND e.type LIKE 'span.model_request_%' ORDER BY e.sequence`),
		Entries: h.lines(`SELECT concat_ws(' ', m.sequence, m.kind, COALESCE(m.model_request_id, '-'),
			(SELECT count(*) FROM session_message_parts p WHERE p.workspace_id = m.workspace_id AND p.message_id = m.message_id),
			CASE WHEN m.kind = 'compaction' THEN (SELECT string_agg(concat_ws(':', p.data_json::jsonb ->> 'type', p.data_json::jsonb ->> 'text'), ',' ORDER BY p.part_index)
			     FROM session_message_parts p WHERE p.workspace_id = m.workspace_id AND p.message_id = m.message_id) END)
			FROM session_messages m WHERE m.session_id = $1 AND m.session_thread_id = $2 ORDER BY m.sequence`),
		Compacted: h.lines(`SELECT concat_ws(' ', e.payload_json, e.visibility, e.session_visible, COALESCE(e.model_request_id, '-'))
			FROM session_events e WHERE e.session_id = $1 AND e.session_thread_id = $2 AND e.type = '` + compactedEvent + `' ORDER BY e.sequence`),
		Inputs: h.lines(`SELECT concat_ws(' ', input_kind, status, CASE WHEN run_id IS NULL THEN 'of no run' ELSE 'of a run' END)
			FROM session_runtime_inbox WHERE session_id = $1 AND session_thread_id = $2 ORDER BY accept_order`),
		Events: len(h.lines(`SELECT event_id FROM session_events WHERE session_id = $1 AND session_thread_id = $2`)),
	}
	var usage string
	var prompt sql.NullString
	if err := h.admin.QueryRowContext(h.ctx, `SELECT
		(SELECT concat_ws(' ', status, 'failures', background_summary_failures, 'attempts', provider_attempts, compaction_attempts,
			CASE WHEN run_id IS NULL THEN 'no run' ELSE 'in a run' END, COALESCE(turn_error, 'no error'), COALESCE(turn_error_stop_reason, '-'))
			FROM session_threads WHERE session_id = $1 AND id = $2),
		(SELECT usage_json FROM sessions WHERE id = $1),
		(SELECT concat_ws(' ', prompt_version, system_segments_json, tool_definitions_json, announced_state_json)
			FROM session_thread_prompts WHERE session_id = $1 AND session_thread_id = $2)`, h.session, h.thread).Scan(&facts.Thread, &usage, &prompt); err != nil {
		h.t.Fatalf("the facts of the thread %s: %v", h.thread, err)
	}
	facts.Prompt = prompt.String
	var counted struct {
		Requests int64 `json:"request_count"`
		Input    int64 `json:"input_tokens"`
		Cached   int64 `json:"cache_read_input_tokens"`
		Output   int64 `json:"output_tokens"`
	}
	if usage != "" {
		if err := json.Unmarshal([]byte(usage), &counted); err != nil {
			h.t.Fatalf("the usage %q of the Session: %v", usage, err)
		}
	}
	facts.Usage = fmt.Sprintf("%d requests, %d in, %d read, %d out", counted.Requests, counted.Input, counted.Cached, counted.Output)
	return facts
}

func sameFacts(t *testing.T, when string, got, want summaryFacts) {
	t.Helper()
	gotJSON, _ := json.MarshalIndent(got, "", " ")
	wantJSON, _ := json.MarshalIndent(want, "", " ")
	if string(gotJSON) != string(wantJSON) {
		t.Fatalf("%s the thread holds\n%s\nwant\n%s", when, gotJSON, wantJSON)
	}
}

func (h *heldThread) partsOfItsEntries(from, through int64) int64 {
	h.t.Helper()
	var parts int64
	if err := h.admin.QueryRowContext(h.ctx, `SELECT count(*) FROM session_messages m JOIN session_message_parts p ON p.workspace_id = m.workspace_id AND p.message_id = m.message_id
		WHERE m.session_id = $1 AND m.session_thread_id = $2 AND m.sequence BETWEEN $3 AND $4`, h.session, h.thread, from, through).Scan(&parts); err != nil {
		h.t.Fatal(err)
	}
	if parts == 0 {
		h.t.Fatalf("the thread %s holds no part in its entries %d to %d; the test needs some", h.thread, from, through)
	}
	return parts
}

func (h *heldThread) forksAChild(task string) (*heldThread, []*agentcontrollerv1.LoadedEntry) {
	h.t.Helper()
	h.startRun(h.say("split the work"))
	h.askedWith(declared{Model: "toolu_reads", Tool: "read_file", Input: `{"path":"a.go"}`, Permission: "deny", Refusal: "not now", Route: "machine_tool"})
	use := h.calls("spawn_agent", "child_create", "toolu_spawn_"+task)
	var boundary int64
	if err := h.admin.QueryRowContext(h.ctx, `SELECT m.sequence FROM session_tool_calls call
		JOIN session_messages m ON m.session_id = call.session_id AND m.model_request_id = call.model_request_id
		WHERE call.session_id = $1 AND call.tool_use_event_id = $2`, h.session, use).Scan(&boundary); err != nil {
		h.t.Fatalf("the entry of the reply that made the call: %v", err)
	}
	request := inlineAgent(task)
	for _, entry := range h.historyBelow(boundary) {
		request.ParentMessageSequences = append(request.ParentMessageSequences, entry.Sequence)
	}
	created, err := h.creates(use, request)
	if err != nil || created.GetCommitted() == nil {
		h.t.Fatalf("the creation of the fork %s: %v, %v", task, created, err)
	}
	child := h.childOf(created.GetCommitted().GetChildThreadId())
	copied := child.loaded().GetForkCopy().GetEntries()
	if len(copied) < 2 {
		h.t.Fatalf("the fork %s copies %d entries; the test needs two or more", task, len(copied))
	}
	return child, copied
}

func (h *heldThread) loaded() *agentcontrollerv1.LoadContextResponse {
	h.t.Helper()
	loaded, err := h.store.LoadContext(h.caller, &agentcontrollerv1.LoadContextRequest{Scope: h.scope})
	if err != nil {
		h.t.Fatalf("the load of %s: %v", h.thread, err)
	}
	return loaded
}
