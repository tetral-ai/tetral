package runtimeapistore

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/sessionevent"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

const (
	scriptLostStop       = "The script stopped before it finished. Values saved with store() were cleared. Tool calls it already made may have completed; inspect their results before retrying. You may continue with a fresh execute call."
	scriptFailedStatus   = "Script failed\nWall time N seconds\nOutput:\n"
	scriptCallsHeading   = "Tool calls made by this script:"
	scriptCallNoEffect   = "Tool execution was cancelled; the call took no effect."
	scriptCallUnreturned = "The script ended before this call returned: the call may have run; check effects before retrying."
	scriptCellGone       = "Script error:\nNo script with cell ID 1 is running."
)

var scriptCallUnknownBy = map[string]string{
	runtimecontrol.ScriptCauseEnded:     "Tool execution outcome is unknown because its script ended: the call may have run; check effects before retrying.",
	runtimecontrol.ScriptCauseLost:      "Tool execution outcome is unknown because its script ended: the call may have run; check effects before retrying.",
	runtimecontrol.ScriptCauseInterrupt: "Tool execution outcome is unknown because the Thread was interrupted: the call may have run; check effects before retrying.",
	runtimecontrol.ScriptCauseTurnEnd:   "Tool execution outcome is unknown because the turn ended: the call may have run; check effects before retrying.",
}

var scriptWallTime = regexp.MustCompile(`Wall time [0-9]+\.[0-9] seconds`)

type closingScript struct {
	*localMCPBench
	execute string
}

func closingScriptOf(bench *engineBench, name string) *closingScript {
	bench.t.Helper()
	b := localMCPBenchOf(bench, name).declaresLocalMCP()
	b.reportsTools("cua", "click")
	b.runsAScript()
	s := &closingScript{localMCPBench: b}
	if err := s.admin.QueryRowContext(s.ctx, `SELECT execute_tool_use_event_id FROM session_scripts WHERE session_id = $1 AND execution_id = $2`,
		s.session, s.execution).Scan(&s.execute); err != nil {
		s.t.Fatalf("the script row of %s: %v", s.execution, err)
	}
	return s
}

func (s *closingScript) declares(kind agentcontrollerv1.RuntimeToolEventKind, tool, input, permission, route, server string) string {
	s.t.Helper()
	s.calls++
	s.reportsItsProcess()
	declaration := &agentcontrollerv1.RuntimeToolDeclaration{EventKind: kind, ToolName: tool, PublicExecutionInputJson: input,
		EvaluatedPermission: permission, RouteCapability: route, ScriptExecutionId: &s.execution}
	switch {
	case route == runtimecontrol.RouteCustomTool:
	case permission == "allow":
		declaration.EvaluationJson = new(`{"type":"always_allow"}`)
	case permission == "ask":
		declaration.EvaluationJson = new(`{"type":"always_ask"}`)
	}
	if server != "" {
		declaration.McpServerName = &server
	}
	written, err := s.store.WriteEvent(s.caller, &agentcontrollerv1.WriteEventRequest{Scope: s.scope, RuntimeWriteId: s.execution + ":" + strconv.Itoa(s.calls), ToolDeclaration: declaration})
	if err != nil || written.GetCommitted() == nil {
		s.t.Fatalf("the script's call of %s: %v, %v", tool, written, err)
	}
	return written.GetCommitted().GetEventId()
}

func (s *closingScript) command(permission string) string {
	s.t.Helper()
	return s.declares(agentcontrollerv1.RuntimeToolEventKind_RUNTIME_TOOL_EVENT_KIND_TOOL, "exec_command", s.commandInput(), permission, "machine_tool", "")
}

func (s *closingScript) commandInput() string {
	return `{"cmd":"make","computer_id":"` + s.laptop.ComputerID + `"}`
}

func (s *closingScript) commandAtItsMachine() string {
	s.t.Helper()
	use := s.command("allow")
	s.admit(use, s.laptop.ComputerID, "make")
	return use
}

func (s *closingScript) custom(input string) string {
	s.t.Helper()
	return s.declares(agentcontrollerv1.RuntimeToolEventKind_RUNTIME_TOOL_EVENT_KIND_CUSTOM, "lookup", input, "ask", runtimecontrol.RouteCustomTool, "")
}

func (s *closingScript) remote() *remoteMCPCall {
	s.t.Helper()
	use := s.declares(agentcontrollerv1.RuntimeToolEventKind_RUNTIME_TOOL_EVENT_KIND_MCP, "search", `{"query":"cats"}`, "allow", runtimecontrol.RouteMCPExecute, "docs")
	return &remoteMCPCall{heldThread: s.heldThread, use: use}
}

func (s *closingScript) yields() {
	s.t.Helper()
	output := `[{"type":"text","text":"Script running with cell ID 1\nWall time 0.3 seconds\nOutput:\n"},{"type":"text","text":"first"}]`
	s.reportsItsProcess()
	yielded, err := s.store.SettleToolResult(s.caller, &agentcontrollerv1.SettleToolResultRequest{Scope: s.scope,
		Settlement:  &agentcontrollerv1.RuntimeToolSettlement{ToolUseEventId: s.execute, OutputJson: &output},
		ScriptState: &agentcontrollerv1.ScriptResultState{ScriptExecutionId: s.execution, State: &agentcontrollerv1.ScriptResultState_Running{Running: &agentcontrollerv1.ScriptRunning{CellId: "1"}}}})
	if err != nil || yielded.GetCommitted() == nil {
		s.t.Fatalf("the yield of the script: %v, %v", yielded, err)
	}
}

func (s *closingScript) waits(count int) []string {
	s.t.Helper()
	calls := make([]declared, count)
	for i := range calls {
		calls[i] = declared{Model: "toolu_wait_" + strconv.Itoa(i), Tool: runtimecontrol.ToolWait, Input: `{"cell_id":"1","yield_time_ms":600000}`, Permission: "allow", Route: runtimecontrol.RouteScript}
	}
	return s.askedWith(calls...)
}

func (s *closingScript) closesIn(ctx context.Context, tx *dbconnect.Tx, cause string) (bool, error) {
	thread, now, err := s.lockedThread(ctx, tx)
	if err != nil {
		return false, err
	}
	return runtimecontrol.CloseScriptTx(ctx, tx, s.scope, thread, s.execution, cause, now)
}

func (s *closingScript) lockedThread(ctx context.Context, tx *dbconnect.Tx) (runtimecontrol.ThreadMutationScope, time.Time, error) {
	var now time.Time
	if err := runtimecontrol.LockRuntimeMutationSessionTx(ctx, tx, s.scope.GetWorkspaceId(), s.session); err != nil {
		return runtimecontrol.ThreadMutationScope{}, now, err
	}
	thread, err := runtimecontrol.LockThreadMutationRowTx(ctx, tx, s.scope)
	if err != nil {
		return runtimecontrol.ThreadMutationScope{}, now, err
	}
	err = tx.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&now)
	return thread, now, err
}

func (s *closingScript) closes(cause string) bool {
	s.t.Helper()
	closed := false
	if err := s.client.WithWorkspaceTx(s.ctx, "default", "test.script_closeout", func(tx *dbconnect.Tx) error {
		var err error
		closed, err = s.closesIn(s.ctx, tx, cause)
		return err
	}); err != nil {
		s.t.Fatalf("the closeout of %s by %s: %v", s.execution, cause, err)
	}
	return closed
}

func (s *closingScript) closesLost() []string {
	s.t.Helper()
	var closed []string
	if err := s.client.WithWorkspaceTx(s.ctx, "default", "test.lost_thread_scripts", func(tx *dbconnect.Tx) error {
		thread, now, err := s.lockedThread(s.ctx, tx)
		if err != nil {
			return err
		}
		closed, err = runtimecontrol.CloseLostThreadScriptsTx(s.ctx, tx, s.scope, thread, now)
		return err
	}); err != nil {
		s.t.Fatalf("the closeout of the lost scripts of %s: %v", s.thread, err)
	}
	return closed
}

func (s *closingScript) settlesLost(ctx context.Context) (*agentcontrollerv1.SettleLostScriptResponse, error) {
	s.reportsItsProcess()
	return s.store.SettleLostScript(ctx, &agentcontrollerv1.SettleLostScriptRequest{Scope: s.scope, ExecutionId: s.execution,
		Cause: agentcontrollerv1.ScriptLossCause_SCRIPT_LOSS_CAUSE_LOST})
}

func (s *closingScript) script() string {
	s.t.Helper()
	var status, notice string
	if err := s.admin.QueryRowContext(s.ctx, `SELECT status, COALESCE(notice, 'none') FROM session_scripts WHERE session_id = $1 AND execution_id = $2`,
		s.session, s.execution).Scan(&status, &notice); err != nil {
		s.t.Fatalf("the script row of %s: %v", s.execution, err)
	}
	return status + " notice " + notice
}

func (s *closingScript) notices() []string {
	s.t.Helper()
	var notices []string
	if err := s.client.WithWorkspaceTx(s.ctx, "default", "test.script_notices", func(tx *dbconnect.Tx) error {
		listed, err := runtimecontrol.ScriptNoticesTx(s.ctx, tx, s.scope)
		for _, notice := range listed {
			notices = append(notices, notice.ExecutionID+": "+notice.Notice)
		}
		return err
	}); err != nil {
		s.t.Fatalf("the notices of %s: %v", s.thread, err)
	}
	return notices
}

func (s *closingScript) callList() string {
	s.t.Helper()
	var list string
	if err := s.client.WithWorkspaceTx(s.ctx, "default", "test.script_call_list", func(tx *dbconnect.Tx) error {
		var err error
		list, err = runtimecontrol.ScriptCallListOfTx(s.ctx, tx, s.scope, s.execution)
		return err
	}); err != nil {
		s.t.Fatalf("the call list of %s: %v", s.execution, err)
	}
	return list
}

type scriptCallAfter struct {
	Call    string
	Result  string
	Events  []string
	Inbox   []string
	Cancels int
}

func (s *closingScript) after(use string) scriptCallAfter {
	s.t.Helper()
	var after scriptCallAfter
	var decision, result *string
	if err := s.admin.QueryRowContext(s.ctx, `SELECT status, decision, result_json FROM session_tool_calls WHERE session_id = $1 AND tool_use_event_id = $2`,
		s.session, use).Scan(&after.Call, &decision, &result); err != nil {
		s.t.Fatalf("the call row of %s: %v", use, err)
	}
	if decision != nil {
		after.Call += " " + *decision
	}
	if result != nil {
		after.Result = canonicalJSONOf(s.t, *result)
	}
	after.Events = s.lines(`SELECT type, payload_json FROM session_events
		WHERE session_id = $1 AND event_id <> $2
		  AND (tool_use_event_id = $2 OR payload_json::jsonb ->> 'custom_tool_use_id' = $2 OR payload_json::jsonb ->> 'tool_use_id' = $2)
		ORDER BY sequence`, use)
	after.Inbox = s.lines(`SELECT input_kind, status FROM session_runtime_inbox
		WHERE session_id = $1 AND (content_json::jsonb -> 0 ->> 'custom_tool_use_id' = $2 OR content_json::jsonb -> 0 ->> 'tool_use_id' = $2)
		ORDER BY accept_order`, use)
	if err := s.admin.QueryRowContext(s.ctx, `SELECT count(*) FROM session_tool_dispatches WHERE session_id = $1 AND type = 'tool.cancel'
		AND task_id IN (SELECT task_id FROM session_tool_dispatches WHERE session_id = $1 AND tool_use_event_id = $2)`, s.session, use).Scan(&after.Cancels); err != nil {
		s.t.Fatal(err)
	}
	return after
}

func (s *closingScript) lines(query, use string) []string {
	s.t.Helper()
	rows, err := s.admin.QueryContext(s.ctx, query, s.session, use)
	if err != nil {
		s.t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	var lines []string
	for rows.Next() {
		var kind, value string
		if err := rows.Scan(&kind, &value); err != nil {
			s.t.Fatal(err)
		}
		if strings.HasPrefix(value, "{") {
			value = eventText(s.t, value)
		}
		lines = append(lines, scriptWallTime.ReplaceAllString(kind+" "+value, "Wall time N seconds"))
	}
	if err := rows.Err(); err != nil {
		s.t.Fatal(err)
	}
	return lines
}

func eventText(t *testing.T, payload string) string {
	t.Helper()
	var event struct {
		Content []struct {
			Text string `json:"text"`
		} `json:"content"`
		IsError bool   `json:"is_error"`
		Result  string `json:"result"`
	}
	if err := json.Unmarshal([]byte(payload), &event); err != nil {
		t.Fatalf("the event %s: %v", payload, err)
	}
	if event.Result != "" {
		return event.Result
	}
	texts := make([]string, 0, len(event.Content))
	for _, part := range event.Content {
		texts = append(texts, part.Text)
	}
	outcome := "ok "
	if event.IsError {
		outcome = "error "
	}
	return outcome + strings.Join(texts, "|")
}

func failedScriptCall(text string) scriptCallAfter {
	return scriptCallAfter{Call: "cancelled allow", Result: `{"is_error":true,"output":"` + text + `"}`, Events: []string{"agent.tool_result error " + text}}
}

func TestEachUnsettledCallOfAScriptGetsTheEndItsStateDemandsWhenTheScriptIsClosedForEachCauseAndASettledOneKeepsItsResult(t *testing.T) {
	t.Parallel()
	bench, _ := newRemoteMCPBench(t)
	for _, cause := range []string{runtimecontrol.ScriptCauseEnded, runtimecontrol.ScriptCauseInterrupt, runtimecontrol.ScriptCauseTurnEnd, runtimecontrol.ScriptCauseLost} {
		s := closingScriptOf(bench, "closeout_"+cause)
		uses := map[string]string{}
		uses["runs at its machine"] = s.commandAtItsMachine()
		uses["waits for its developer's answer"] = s.command("ask")
		uses["was allowed by its developer before the answer was sent"] = s.command("ask")
		uses["is a custom tool call nobody answered"] = s.custom(`{"query":"unanswered"}`)
		uses["is a custom tool call whose answer was accepted and not committed"] = s.custom(`{"query":"accepted"}`)
		uses["opens a sub-agent"] = s.callsAboutAChild("spawn_agent", runtimecontrol.RouteChildCreate)
		inFlight := s.remote()
		inFlight.acquires("claim-in-flight")
		uses["is a remote MCP call whose result is not stored"] = inFlight.use
		stored := s.remote()
		stored.acquires("claim-stored")
		if committed, err := stored.commit("claim-stored", resultWith(t, "cats found")); err != nil || committed.GetCommitted() == nil {
			t.Fatalf("the commit of the remote MCP result: %v, %v", committed, err)
		}
		uses["is a remote MCP call whose result is stored"] = stored.use
		local := s.callsLocal("cua", "click")
		s.admittedLocal(local, localMCPInput("cua", "click", `{}`))
		uses["is a local MCP call sent to its computer"] = local
		settled := s.command("allow")
		task := s.admit(settled, s.laptop.ComputerID, "make")
		s.reports(commandReport("terminal", task, 1, 0, "built\n"), s.instructions(settled)[0], settled)
		s.settledLocal(settled)
		uses["was settled"] = settled
		s.rest("requires_action", uses["waits for its developer's answer"], uses["was allowed by its developer before the answer was sent"],
			uses["is a custom tool call nobody answered"], uses["is a custom tool call whose answer was accepted and not committed"])
		s.answersCustom(uses["is a custom tool call whose answer was accepted and not committed"], "found it", false)
		s.delivered("custom_tool_result")
		s.answer(uses["was allowed by its developer before the answer was sent"], "allow", "")
		before := s.after(settled)

		if !s.closes(cause) {
			t.Fatalf("%s: the closeout of a running script reports that it closed nothing", cause)
		}
		unknown := scriptCallUnknownBy[cause]
		want := map[string]scriptCallAfter{
			"runs at its machine":              {Call: "cancelled allow", Result: `{"is_error":true,"output":"` + unknown + `"}`, Events: []string{"agent.tool_result error " + unknown}, Cancels: 1},
			"waits for its developer's answer": {Call: "cancelled", Result: `{"is_error":true,"output":"` + scriptCallNoEffect + `"}`, Events: []string{"agent.tool_result error " + scriptCallNoEffect}},
			"was allowed by its developer before the answer was sent": {Call: "cancelled allow", Result: `{"is_error":true,"output":"` + scriptCallNoEffect + `"}`,
				Events: []string{"user.tool_confirmation allow", "agent.tool_result error " + scriptCallNoEffect}, Inbox: []string{"tool_confirmation cancelled"}},
			"is a custom tool call nobody answered": {Call: "cancelled"},
			"is a custom tool call whose answer was accepted and not committed": {Call: "resolved", Result: `{"is_error":false,"output":{"content":[{"text":"found it","type":"text"}],"is_error":false}}`,
				Events: []string{"user.custom_tool_result ok found it"}, Inbox: []string{"custom_tool_result cancelled"}},
			"opens a sub-agent": failedScriptCall(scriptCallNoEffect),
			"is a remote MCP call whose result is not stored": {Call: "cancelled allow", Result: `{"is_error":true,"output":"` + scriptCallUnreturned + `"}`,
				Events: []string{"agent.mcp_tool_result error " + scriptCallUnreturned}},
			"is a remote MCP call whose result is stored": {Call: "resolved allow", Result: `{"is_error":false,"output":{"content":[{"text":"cats found","type":"text"}],"isError":false,"structuredContent":{"count":0}}}`,
				Events: []string{"agent.mcp_tool_result ok cats found"}},
			"is a local MCP call sent to its computer": {Call: "cancelled allow", Result: `{"is_error":true,"output":"` + unknown + `"}`, Events: []string{"agent.mcp_tool_result error " + unknown}, Cancels: 1},
			"was settled": before,
		}
		got := map[string]scriptCallAfter{}
		for state, use := range uses {
			got[state] = s.after(use)
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("%s: the calls ended as\n%+v\nwant\n%+v", cause, got, want)
		}
		script, executeResults := "ended notice none", 1
		switch cause {
		case runtimecontrol.ScriptCauseEnded:
			executeResults = 0
		case runtimecontrol.ScriptCauseLost:
			script = "lost notice none"
		}
		if got := s.script(); got != script || len(s.after(s.execute).Events) != executeResults {
			t.Fatalf("%s: the script is stored as %q with the execute results %q; want %q with %d", cause, got, s.after(s.execute).Events, script, executeResults)
		}
		if late, err := inFlight.commit("claim-in-flight", resultWith(t, "cats found late")); err != nil || late.GetStale() == nil || inFlight.state().Status != "consumed" {
			t.Fatalf("%s: the late commit of the unstored remote MCP result answered %v, %v with the claim %+v; want it stale and the claim consumed", cause, late, err, inFlight.state())
		}
		if s.closes(cause) {
			t.Fatalf("%s: a second closeout of the closed script reports that it closed it", cause)
		}
		again := map[string]scriptCallAfter{}
		for state, use := range uses {
			again[state] = s.after(use)
		}
		if !reflect.DeepEqual(again, want) {
			t.Fatalf("%s: the second closeout changed the calls to\n%+v\nwant\n%+v", cause, again, want)
		}
	}
}

type lostScriptState struct {
	name   string
	place  func(s *closingScript) []string
	result func(s *closingScript) []string
	wait   string
	notice func(s *closingScript) string
}

func pendingCommandListed(s *closingScript) string {
	return scriptCallsHeading + "\n1. exec_command " + s.commandInput() + ": failed\n" + scriptCallNoEffect
}

func TestAScriptLostWhileItsFirstPartRunsWhileAWaitIsOpenOrAfterItYieldedEndsItsCallsAndTellsItsNoticeOnce(t *testing.T) {
	t.Parallel()
	bench := newEngineBench(t)
	yielded := []string{"agent.tool_result ok Script running with cell ID 1\nWall time N seconds\nOutput:\n|first"}
	gone := "agent.tool_result error " + scriptFailedStatus + "|" + scriptCellGone
	noLongerRunning := "Script with cell ID 1 is no longer running.\n" + scriptLostStop
	states := []lostScriptState{
		{name: "first_call_open", place: func(s *closingScript) []string { s.commandAtItsMachine(); return nil },
			result: func(s *closingScript) []string {
				return []string{"agent.tool_result error " + scriptFailedStatus + "|Script error:\n" + scriptLostStop + "|" + scriptCallsHeading +
					"\n1. exec_command " + s.commandInput() + ": failed\n" + scriptCallUnknownBy[runtimecontrol.ScriptCauseLost]}
			}},
		{name: "first_part_no_call", place: func(*closingScript) []string { return nil },
			result: func(*closingScript) []string {
				return []string{"agent.tool_result error " + scriptFailedStatus + "|Script error:\n" + scriptLostStop}
			}},
		{name: "two_waits_open", place: func(s *closingScript) []string { s.command("ask"); s.yields(); return s.waits(2) },
			result: func(*closingScript) []string { return yielded }, wait: gone,
			notice: func(s *closingScript) string { return noLongerRunning + "\n" + pendingCommandListed(s) }},
		{name: "yielded", place: func(s *closingScript) []string { s.command("ask"); s.yields(); return nil },
			result: func(*closingScript) []string { return yielded },
			notice: func(s *closingScript) string { return noLongerRunning + "\n" + pendingCommandListed(s) }},
		{name: "yielded_no_call", place: func(s *closingScript) []string { s.yields(); return nil },
			result: func(*closingScript) []string { return yielded },
			notice: func(*closingScript) string { return noLongerRunning }},
	}
	for _, state := range states {
		s := closingScriptOf(bench, "lost_"+state.name)
		waits := state.place(s)
		answered, err := s.settlesLost(s.caller)
		if err != nil || answered.GetSettled() == nil {
			t.Fatalf("%s: the settlement of the lost script answered %v, %v", state.name, answered, err)
		}
		wantNotice, wantNotices, wantScript := "", []string(nil), "lost notice none"
		if state.notice != nil {
			wantNotice = state.notice(s)
			wantNotices, wantScript = []string{s.execution + ": " + wantNotice}, "lost notice "+wantNotice
		}
		gotWaits, wantWaits := []string{}, []string{}
		for _, wait := range waits {
			gotWaits = append(gotWaits, s.after(wait).Events...)
			wantWaits = append(wantWaits, state.wait)
		}
		if got, want := s.after(s.execute).Events, state.result(s); !reflect.DeepEqual(got, want) || !reflect.DeepEqual(gotWaits, wantWaits) {
			t.Fatalf("%s: the execute call has the results %q and its waits %q; want %q and %q", state.name, got, gotWaits, want, wantWaits)
		}
		if got, notices := answered.GetSettled().GetNotice(), s.notices(); got != wantNotice || !reflect.DeepEqual(notices, wantNotices) {
			t.Fatalf("%s: the settlement told the notice %q and the thread holds %q; want %q and %q", state.name, got, notices, wantNotice, wantNotices)
		}
		if got := s.script(); got != wantScript {
			t.Fatalf("%s: the script is stored as %q; want %q", state.name, got, wantScript)
		}
	}
}

func TestAScriptLostUnderACellIDAnEarlierScriptOfItsThreadHadIsGivenItsOwnResultsAndNoneOfTheEarlierScriptsWaits(t *testing.T) {
	t.Parallel()
	s := closingScriptOf(newEngineBench(t), "lost_cell_again")
	s.yields()
	earlier := s.waits(2)
	if answered, err := s.settlesLost(s.caller); err != nil || answered.GetSettled() == nil {
		t.Fatalf("the settlement of the first lost script answered %v, %v", answered, err)
	}
	s.execution = "exec_again_" + s.thread
	again := declared{Model: "toolu_execute_again", Tool: runtimecontrol.ToolExecute, Input: `{"code":"await tools.cua.click({})"}`, Permission: "allow", Route: runtimecontrol.RouteScript}
	s.openRequest()
	write := again.message(s.request)
	write.ToolDeclaration.ScriptExecutionId = &s.execution
	write.Scope = s.scope
	s.reportsItsProcess()
	written, err := s.store.WriteEvent(s.caller, write)
	if err != nil || written.GetCommitted() == nil {
		t.Fatalf("the declaration of the second script: %v, %v", written, err)
	}
	s.execute = written.GetCommitted().GetEventId()
	s.endRequest("tool_calls")
	s.yields()
	answered, err := s.settlesLost(s.caller)
	if err != nil || answered.GetSettled() == nil {
		t.Fatalf("the settlement of the second lost script answered %v, %v", answered, err)
	}
	var got []string
	for _, result := range answered.GetSettled().GetResults() {
		got = append(got, result.GetToolUseEventId())
	}
	if want := []string{s.execute}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the second script under cell 1 was given the results of %q, with the first script's waits %q settled; want %q", got, earlier, want)
	}
}

func TestTheCallListOfAScriptNamesItsLatestFortyCallsInOrderAndCutsALongInputOrResultAtItsBound(t *testing.T) {
	t.Parallel()
	s := closingScriptOf(newEngineBench(t), "call_list")
	queryOf := func(size int, middle string) string {
		pad := size - len(`{"query":""}`) - len(middle)
		return `{"query":"` + strings.Repeat("a", pad/2) + middle + strings.Repeat("z", pad-pad/2) + `"}`
	}
	straddling := `{"query":"` + strings.Repeat("a", 389) + "é" + `"}`
	inputs := []string{queryOf(399, ""), queryOf(400, ""), queryOf(401, ""), straddling}
	shown := []string{inputs[0], inputs[1], inputs[2][:400] + "…", straddling[:399] + "…"}
	texts := []string{
		strings.Repeat("h", 499) + strings.Repeat("t", 500),
		strings.Repeat("h", 500) + strings.Repeat("t", 500),
		strings.Repeat("h", 500) + "x" + strings.Repeat("t", 500),
		strings.Repeat("h", 499) + "é" + strings.Repeat("t", 500),
		strings.Repeat("h", 500) + "é" + strings.Repeat("t", 499),
	}
	cut := []string{
		texts[0],
		texts[1],
		strings.Repeat("h", 500) + "…1 tokens truncated…" + strings.Repeat("t", 500),
		strings.Repeat("h", 499) + "…1 tokens truncated…" + strings.Repeat("t", 500),
		strings.Repeat("h", 500) + "…1 tokens truncated…" + strings.Repeat("t", 499),
	}
	type entry struct{ head, text string }
	var entries []entry
	s.custom(`{"query":"first"}`)
	entries = append(entries, entry{`custom.lookup {"query":"first"}: failed`, scriptCallUnreturned})
	for i, input := range inputs {
		s.custom(input)
		entries = append(entries, entry{"custom.lookup " + shown[i] + ": failed", scriptCallUnreturned})
	}
	for i, text := range texts {
		call := s.remote()
		if settled, err := call.settle(text, true, ""); err != nil || settled.GetCommitted() == nil {
			t.Fatalf("the settlement of the result of %d bytes: %v, %v", len(text), settled, err)
		}
		entries = append(entries, entry{`docs.search {"query":"cats"}: failed`, cut[i]})
	}
	for len(entries) < 40 {
		input := `{"query":"call ` + strconv.Itoa(len(entries)+1) + `"}`
		s.custom(input)
		entries = append(entries, entry{"custom.lookup " + input + ": failed", scriptCallUnreturned})
	}
	listOf := func(from int, earlier string) string {
		list := scriptCallsHeading + earlier
		for i := from; i < len(entries); i++ {
			list += "\n" + strconv.Itoa(i+1) + ". " + entries[i].head + "\n" + entries[i].text
		}
		return list
	}
	if got, want := s.callList(), listOf(0, ""); got != want {
		t.Fatalf("the call list of forty calls is\n%s\nwant\n%s", got, want)
	}
	s.custom(`{"query":"last"}`)
	entries = append(entries, entry{`custom.lookup {"query":"last"}: failed`, scriptCallUnreturned})
	if got, want := s.callList(), listOf(1, "\n... and 1 earlier calls"); got != want {
		t.Fatalf("the call list of forty-one calls is\n%s\nwant\n%s", got, want)
	}
}

type cancelAtTheScriptsClose struct {
	mu       sync.Mutex
	cancel   context.CancelFunc
	happened bool
}

func (c *cancelAtTheScriptsClose) arm(cancel context.CancelFunc) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.cancel = cancel
}

func (c *cancelAtTheScriptsClose) fired() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.happened
}

func (c *cancelAtTheScriptsClose) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	if !strings.Contains(data.SQL, "UPDATE session_scripts SET status = $4, notice = NULLIF($5, '')") {
		return ctx
	}
	c.mu.Lock()
	cancel := c.cancel
	c.cancel = nil
	c.happened = c.happened || cancel != nil
	c.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	return ctx
}

func (c *cancelAtTheScriptsClose) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

type closeoutRows struct {
	Events     []string
	Processed  int
	Inbox      []string
	Calls      []string
	Dispatches []string
	Script     string
}

func (s *closingScript) rows() closeoutRows {
	s.t.Helper()
	rows := closeoutRows{Script: s.script()}
	rows.Events = s.column(`SELECT type FROM session_events WHERE session_id = $1 ORDER BY sequence`)
	rows.Inbox = s.column(`SELECT input_kind || ' ' || status FROM session_runtime_inbox WHERE session_id = $1 ORDER BY accept_order`)
	rows.Calls = s.column(`SELECT call.tool_name || ' ' || call.status FROM session_tool_calls call
		JOIN session_events declared ON declared.session_id = call.session_id AND declared.event_id = call.tool_use_event_id
		WHERE call.session_id = $1 ORDER BY declared.sequence`)
	rows.Dispatches = s.column(`SELECT type || ' ' || state FROM session_tool_dispatches WHERE session_id = $1 ORDER BY created_at, message_id`)
	if err := s.admin.QueryRowContext(s.ctx, `SELECT count(*) FROM session_events WHERE session_id = $1 AND processed_at IS NOT NULL`, s.session).Scan(&rows.Processed); err != nil {
		s.t.Fatal(err)
	}
	return rows
}

func (s *closingScript) column(query string) []string {
	s.t.Helper()
	rows, err := s.admin.QueryContext(s.ctx, query, s.session)
	if err != nil {
		s.t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	var values []string
	for rows.Next() {
		var value string
		if err := rows.Scan(&value); err != nil {
			s.t.Fatal(err)
		}
		values = append(values, value)
	}
	if err := rows.Err(); err != nil {
		s.t.Fatal(err)
	}
	return values
}

func (s *closingScript) withAnswersAndAMachineCall() {
	s.t.Helper()
	s.commandAtItsMachine()
	asked := s.command("ask")
	custom := s.custom(`{"query":"accepted"}`)
	s.rest("requires_action", asked, custom)
	s.answersCustom(custom, "found it", false)
	s.delivered("custom_tool_result")
	s.answer(asked, "allow", "")
}

func TestAScriptCloseoutWhoseTransactionFailsAfterItsWritesStoresNoEventNoInboxChangeAndLeavesTheScriptRunning(t *testing.T) {
	t.Parallel()
	cancels := &cancelAtTheScriptsClose{}
	bench := newEngineBench(t, cancels)

	rolledBack := closingScriptOf(bench, "closeout_rolled_back")
	rolledBack.withAnswersAndAMachineCall()
	before := rolledBack.rows()
	abandoned := errors.New("the closeout is abandoned after its writes")
	type writtenRows struct {
		Events int
		Script string
		Inbox  []string
	}
	var inside writtenRows
	err := rolledBack.client.WithWorkspaceTx(rolledBack.ctx, "default", "test.script_closeout_rolled_back", func(tx *dbconnect.Tx) error {
		closed, err := rolledBack.closesIn(rolledBack.ctx, tx, runtimecontrol.ScriptCauseLost)
		if err != nil || !closed {
			return errors.Join(err, errors.New("the closeout closed nothing"))
		}
		if err := tx.QueryRow(rolledBack.ctx, `SELECT count(*) FROM session_events WHERE session_id = $1`, rolledBack.session).Scan(&inside.Events); err != nil {
			return err
		}
		if err := tx.QueryRow(rolledBack.ctx, `SELECT status || ' notice ' || COALESCE(notice, 'none') FROM session_scripts WHERE session_id = $1`, rolledBack.session).Scan(&inside.Script); err != nil {
			return err
		}
		inboxRows, err := tx.Query(rolledBack.ctx, `SELECT input_kind || ' ' || status FROM session_runtime_inbox WHERE session_id = $1 ORDER BY accept_order`, rolledBack.session)
		if err != nil {
			return err
		}
		defer func() { _ = inboxRows.Close() }()
		for inboxRows.Next() {
			var row string
			if err := inboxRows.Scan(&row); err != nil {
				return err
			}
			inside.Inbox = append(inside.Inbox, row)
		}
		if err := inboxRows.Err(); err != nil {
			return err
		}
		return abandoned
	})
	written := writtenRows{Events: len(before.Events) + 3, Script: "lost notice none",
		Inbox: []string{"messages committed", "custom_tool_result cancelled", "tool_confirmation cancelled"}}
	if !errors.Is(err, abandoned) || !reflect.DeepEqual(inside, written) {
		t.Fatalf("the closeout inside its transaction ended %v and wrote %+v; want it abandoned after it wrote %+v", err, inside, written)
	}
	if got := rolledBack.rows(); !reflect.DeepEqual(got, before) {
		t.Fatalf("the rolled back closeout left\n%+v\nwant\n%+v", got, before)
	}

	cancelled := closingScriptOf(bench, "closeout_cancelled")
	cancelled.withAnswersAndAMachineCall()
	before = cancelled.rows()
	ctx, cancel := context.WithCancel(cancelled.caller)
	defer cancel()
	cancels.arm(cancel)
	answered, err := cancelled.settlesLost(ctx)
	if err == nil || answered != nil || !cancels.fired() {
		t.Fatalf("the settlement cancelled at the script's own update answered %v, %v; want the failure of its cancelled update", answered, err)
	}
	if got := cancelled.rows(); !reflect.DeepEqual(got, before) {
		t.Fatalf("the cancelled closeout left\n%+v\nwant\n%+v", got, before)
	}
	if answered, err := cancelled.settlesLost(cancelled.caller); err != nil || answered.GetSettled() == nil || cancelled.script() != "lost notice none" {
		t.Fatalf("the settlement sent again answered %v, %v and left the script %q; want it settled and the script lost", answered, err, cancelled.script())
	}
}

func (s *closingScript) interruptRow() (string, string) {
	s.t.Helper()
	var input, status string
	if err := s.admin.QueryRowContext(s.ctx, `SELECT runtime_input_id, status FROM session_runtime_inbox WHERE session_id = $1 AND input_kind = 'interrupt_control'`,
		s.session).Scan(&input, &status); err != nil {
		s.t.Fatalf("the interrupt of %s: %v", s.session, err)
	}
	return input, status
}

func (s *closingScript) postsAnInterrupt() {
	s.t.Helper()
	if err := s.post(sessionevent.IncomingEvent{Type: "user.interrupt"}); err != nil {
		s.t.Fatalf("the interrupt: %v", err)
	}
}

func (s *closingScript) acceptsTheDeliveredInterrupt() {
	s.t.Helper()
	input, _ := s.interruptRow()
	if err := s.client.WithWorkspaceTx(s.ctx, "default", "test.interrupt_accepted", func(tx *dbconnect.Tx) error {
		accepted, err := runtimecontrol.AcceptDeliveredInputTx(s.ctx, tx, "default", s.session, input, s.binding, time.Now())
		if err == nil && !accepted {
			err = errors.New("the acceptance took no row")
		}
		return err
	}); err != nil {
		s.t.Fatalf("the acceptance of the interrupt: %v", err)
	}
}

func (s *closingScript) deadLettersTheInterrupt() {
	s.t.Helper()
	input, _ := s.interruptRow()
	if err := s.client.WithWorkspaceTx(s.ctx, "default", "test.interrupt_dead_letter", func(tx *dbconnect.Tx) error {
		ended, err := runtimecontrol.DeadLetterInputTx(s.ctx, tx, "default", s.session, input, "", time.Now())
		if err == nil && !ended {
			err = errors.New("the dead letter took no row")
		}
		return err
	}); err != nil {
		s.t.Fatalf("the dead letter of the interrupt: %v", err)
	}
}

func TestTheLostScriptsOfAThreadWhoseInterruptIsAcceptedButNotCommittedAreLeftToItAndClosedOnceNoSuchInterruptExists(t *testing.T) {
	t.Parallel()
	bench := newEngineBench(t)
	holds := []struct {
		status string
		place  func(s *closingScript)
	}{
		{"queued", func(s *closingScript) { s.postsAnInterrupt() }},
		{"delivering", func(s *closingScript) { s.keeps = true; s.interrupt() }},
		{"accepted", func(s *closingScript) { s.keeps = true; s.interrupt(); s.acceptsTheDeliveredInterrupt() }},
	}
	for _, hold := range holds {
		s := closingScriptOf(bench, "interrupt_"+hold.status)
		open := s.commandAtItsMachine()
		hold.place(s)
		if _, status := s.interruptRow(); status != hold.status {
			t.Fatalf("the interrupt is %s; want %s", status, hold.status)
		}
		before := s.rows()
		if closed := s.closesLost(); closed != nil {
			t.Fatalf("%s: the lost scripts closed under an accepted interrupt are %q; want none", hold.status, closed)
		}
		answered, err := s.settlesLost(s.caller)
		if err != nil || answered.GetLeftToInterrupt() == nil {
			t.Fatalf("%s: the settlement of the lost script under an accepted interrupt answered %v, %v; want it left to the interrupt", hold.status, answered, err)
		}
		if got := s.rows(); !reflect.DeepEqual(got, before) {
			t.Fatalf("%s: the scripts left to the interrupt changed the rows to\n%+v\nwant\n%+v", hold.status, got, before)
		}
		s.deadLettersTheInterrupt()
		if closed := s.closesLost(); !reflect.DeepEqual(closed, []string{s.execution}) {
			t.Fatalf("%s: the lost scripts closed once no interrupt is accepted are %q; want %q", hold.status, closed, s.execution)
		}
		unknown := scriptCallUnknownBy[runtimecontrol.ScriptCauseLost]
		if got, want := s.after(open), (scriptCallAfter{Call: "cancelled allow", Result: `{"is_error":true,"output":"` + unknown + `"}`,
			Events: []string{"agent.tool_result error " + unknown}, Cancels: 1}); !reflect.DeepEqual(got, want) || s.script() != "lost notice none" {
			t.Fatalf("%s: the closed script is %q and its call %+v; want it lost and the call %+v", hold.status, s.script(), got, want)
		}
	}
}

type takenNotice struct {
	Notice string
	Found  bool
}

func (s *closingScript) takesTheNoticeIn(tx *dbconnect.Tx) (takenNotice, error) {
	var taken takenNotice
	var now time.Time
	if err := tx.QueryRow(s.ctx, `SELECT clock_timestamp()`).Scan(&now); err != nil {
		return taken, err
	}
	var err error
	taken.Notice, taken.Found, err = runtimecontrol.TakeScriptNoticeTx(s.ctx, tx, s.scope, s.execution, now)
	return taken, err
}

func (s *closingScript) takesTheNotice() takenNotice {
	s.t.Helper()
	var taken takenNotice
	if err := s.client.WithWorkspaceTx(s.ctx, "default", "test.take_script_notice", func(tx *dbconnect.Tx) error {
		var err error
		taken, err = s.takesTheNoticeIn(tx)
		return err
	}); err != nil {
		s.t.Fatalf("the take of the notice of %s: %v", s.execution, err)
	}
	return taken
}

func TestAScriptsNoticeIsTakenOnceAndOfTwoTakersAtTheSameTimeOnlyOneGetsIt(t *testing.T) {
	t.Parallel()
	bench := newEngineBench(t)
	notice := "Script with cell ID 1 is no longer running.\n" + scriptLostStop

	once := closingScriptOf(bench, "notice_once")
	once.yields()
	if answered, err := once.settlesLost(once.caller); err != nil || answered.GetSettled().GetNotice() != notice {
		t.Fatalf("the settlement of the yielded script answered %v, %v; want the notice %q", answered, err, notice)
	}
	if got, want := []takenNotice{once.takesTheNotice(), once.takesTheNotice()}, []takenNotice{{notice, true}, {}}; !reflect.DeepEqual(got, want) || once.notices() != nil {
		t.Fatalf("two takes of the notice got %+v and left %q; want %+v and no notice", got, once.notices(), want)
	}

	pair := closingScriptOf(bench, "notice_pair")
	pair.yields()
	if answered, err := pair.settlesLost(pair.caller); err != nil || answered.GetSettled().GetNotice() != notice {
		t.Fatalf("the settlement of the yielded script answered %v, %v; want the notice %q", answered, err, notice)
	}
	type second struct {
		taken takenNotice
		err   error
	}
	var first takenNotice
	secondDone := make(chan second, 1)
	if err := pair.client.WithWorkspaceTx(pair.ctx, "default", "test.take_script_notice_first", func(tx *dbconnect.Tx) error {
		var err error
		if first, err = pair.takesTheNoticeIn(tx); err != nil {
			return err
		}
		var holder int
		if err := tx.QueryRow(pair.ctx, `SELECT pg_backend_pid()`).Scan(&holder); err != nil {
			return err
		}
		waiter := make(chan int, 1)
		go func() {
			var taken takenNotice
			err := pair.client.WithWorkspaceTx(pair.ctx, "default", "test.take_script_notice_second", func(tx *dbconnect.Tx) error {
				var pid int
				if err := tx.QueryRow(pair.ctx, `SELECT pg_backend_pid()`).Scan(&pid); err != nil {
					return err
				}
				waiter <- pid
				var err error
				taken, err = pair.takesTheNoticeIn(tx)
				return err
			})
			secondDone <- second{taken, err}
		}()
		pid := <-waiter
		deadline := time.Now().Add(30 * time.Second)
		for {
			var blocked bool
			if err := pair.admin.QueryRowContext(pair.ctx, `SELECT $2::int = ANY(pg_blocking_pids($1))`, pid, holder).Scan(&blocked); err != nil {
				return err
			}
			if blocked {
				return nil
			}
			if time.Now().After(deadline) {
				return errors.New("the second taker never waited for the first one's lock")
			}
		}
	}); err != nil {
		t.Fatalf("the first take of the notice: %v", err)
	}
	other := <-secondDone
	if got, want := []takenNotice{first, other.taken}, []takenNotice{{notice, true}, {}}; other.err != nil || !reflect.DeepEqual(got, want) || pair.notices() != nil {
		t.Fatalf("two takers at the same time got %+v, %v and left %q; want %+v and no notice", got, other.err, pair.notices(), want)
	}
}
