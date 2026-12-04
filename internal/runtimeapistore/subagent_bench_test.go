package runtimeapistore

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"

	"github.com/tetral-ai/tetral/internal/deliverystore"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/runtimecontrol/resultnotify"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

func (h *heldThread) lists(names ...string) {
	h.t.Helper()
	listed := []string{`{"type":"self"}`}
	for _, name := range names {
		agentID := "agent_" + h.session + "_" + name
		for _, statement := range []struct {
			query string
			args  []any
		}{
			{`INSERT INTO agents (workspace_id, id, name, version, created_at, updated_at) VALUES ('default', $1, $1, 1, now(), now())`, []any{agentID}},
			{`INSERT INTO agent_versions (workspace_id, id, agent_id, version, config_json, config_hash, created_at)
			  VALUES ('default', $1, $2, 1, $3, $4, now())`,
				[]any{"agv_" + h.session + "_" + name, agentID, `{"name":"` + name + `","model":"openai/gpt-6.2-astra"}`, "hash_" + h.session + "_" + name}},
		} {
			if _, err := h.admin.ExecContext(h.ctx, statement.query, statement.args...); err != nil {
				h.t.Fatalf("the listed agent %s: %v", name, err)
			}
		}
		listed = append(listed, `{"type":"agent","id":"`+agentID+`","version":1}`)
	}
	config := `{"name":"agent","model":"openai/gpt-6.2-astra","tools":[{"type":"tetral_agent_toolset"}],"multiagent":{"type":"multiagent_20261001","subagents":{"type":"enabled","inline_agents":{"type":"enabled"},"predefined_agents":[` + strings.Join(listed, ",") + `]}}}`
	if _, err := h.admin.ExecContext(h.ctx, `UPDATE agent_versions SET config_json = $2 WHERE workspace_id = 'default' AND id = $1`, "agv_"+h.session, config); err != nil {
		h.t.Fatalf("the list of agents: %v", err)
	}
}

func (h *heldThread) calls(tool, route, model string) string {
	h.t.Helper()
	return h.askedWith(declared{Model: model, Tool: tool, Input: `{"task_name":"worker"}`, Permission: "allow", Route: route})[0]
}

func inlineAgent(task string) *agentcontrollerv1.CreateSubagentThreadRequest {
	return &agentcontrollerv1.CreateSubagentThreadRequest{TaskName: task, InitialPrompt: "do " + task,
		Agent: &agentcontrollerv1.CreateSubagentThreadRequest_Inline{Inline: &agentcontrollerv1.InlineAgent{Name: task}}}
}

func (h *heldThread) creates(use string, request *agentcontrollerv1.CreateSubagentThreadRequest) (*agentcontrollerv1.CreateSubagentThreadResponse, error) {
	request.Scope, request.SourceToolUseEventId = h.scope, use
	return h.store.CreateSubagentThread(h.caller, request)
}

func (h *heldThread) spawns(task string) *heldThread {
	h.t.Helper()
	use := h.calls("spawn_agent", "child_create", "toolu_spawn_"+task)
	created, err := h.creates(use, inlineAgent(task))
	if err != nil || created.GetCommitted() == nil {
		h.t.Fatalf("the creation of %s: %v, %v", task, created, err)
	}
	return h.childOf(created.GetCommitted().GetChildThreadId())
}

func (h *heldThread) childOf(thread string) *heldThread {
	child := &heldThread{engineBench: h.engineBench, session: h.session, thread: thread, laptop: h.laptop, binding: h.binding}
	child.scope = &agentcontrollerv1.RuntimeScope{WorkspaceId: "default", SessionId: h.session, SessionThreadId: thread, Binding: h.scope.GetBinding()}
	return child
}

func (h *heldThread) owedHere() []deliverystore.OwedWork {
	h.t.Helper()
	var here []deliverystore.OwedWork
	for _, owed := range h.owed() {
		if owed.SessionThreadID == h.thread {
			here = append(here, owed)
		}
	}
	return here
}

func (h *heldThread) takesItsMail() string {
	h.t.Helper()
	for _, owed := range h.owedHere() {
		if owed.InputKind == "agent_mail" {
			if result := h.carry(owed); result.Status != deliverystore.RuntimeDeliveryAccepted {
				h.t.Fatalf("the delivery of the mail %s ended %+v", owed.RuntimeInputID, result)
			}
			var order int64
			var content string
			if err := h.admin.QueryRowContext(h.ctx, `SELECT accept_order, content_json FROM session_runtime_inbox
				WHERE session_id = $1 AND session_thread_id = $2 AND runtime_input_id = $3`, h.session, h.thread, owed.RuntimeInputID).Scan(&order, &content); err != nil {
				h.t.Fatal(err)
			}
			if sent := h.mail; sent.GetRuntimeInputId() != owed.RuntimeInputID || sent.GetInputOrder() != order || sent.GetContent() != content {
				h.t.Fatalf("the mail %s was sent as the input %s at the place %d with %q; its row holds the place %d and %q",
					owed.RuntimeInputID, sent.GetRuntimeInputId(), sent.GetInputOrder(), sent.GetContent(), order, content)
			}
			return owed.RuntimeInputID
		}
	}
	h.t.Fatalf("the thread %s is owed %+v; want mail", h.thread, h.owedHere())
	return ""
}

func (h *heldThread) takesItsInterrupt() deliverystore.RuntimeDeliveryResult {
	h.t.Helper()
	for _, owed := range h.owedHere() {
		if owed.InputKind == "interrupt_control" {
			return h.carry(owed)
		}
	}
	h.t.Fatalf("the thread %s is owed %+v; want an interrupt", h.thread, h.owedHere())
	return deliverystore.RuntimeDeliveryResult{}
}

type threadRow struct {
	Status      string
	Run         bool
	Interrupted string
	Stop        string
	Closed      bool
}

func (h *heldThread) row() threadRow {
	h.t.Helper()
	var row threadRow
	var interrupted, by bool
	var stop sql.NullString
	if err := h.admin.QueryRowContext(h.ctx, `SELECT status, run_id IS NOT NULL, run_interrupted, run_interrupted_by IS NOT NULL, stop_reason, closed_at IS NOT NULL
		FROM session_threads WHERE session_id = $1 AND id = $2`, h.session, h.thread).Scan(&row.Status, &row.Run, &interrupted, &by, &stop, &row.Closed); err != nil {
		h.t.Fatalf("the thread row of %s: %v", h.thread, err)
	}
	row.Interrupted, row.Stop = fmt.Sprintf("%v by a row: %v", interrupted, by), stop.String
	return row
}

func (h *heldThread) mailbox() []string {
	h.t.Helper()
	rows, err := h.admin.QueryContext(h.ctx, `SELECT input_kind, status, COALESCE(control_action, ''), COALESCE(control_disposition, '')
		FROM session_runtime_inbox WHERE session_id = $1 AND session_thread_id = $2 ORDER BY accept_order`, h.session, h.thread)
	if err != nil {
		h.t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	var all []string
	for rows.Next() {
		var kind, status, action, disposition string
		if err := rows.Scan(&kind, &status, &action, &disposition); err != nil {
			h.t.Fatal(err)
		}
		all = append(all, strings.TrimSpace(kind+" "+status+" "+action+" "+disposition))
	}
	if err := rows.Err(); err != nil {
		h.t.Fatal(err)
	}
	return all
}

func (h *heldThread) eventsOf(kind string) int {
	h.t.Helper()
	var count int
	if err := h.admin.QueryRowContext(h.ctx, `SELECT count(*) FROM session_events WHERE session_id = $1 AND session_thread_id = $2 AND type = $3`, h.session, h.thread, kind).Scan(&count); err != nil {
		h.t.Fatal(err)
	}
	return count
}

func textOf(result *agentcontrollerv1.RuntimeContextToolResult) string {
	if result == nil {
		return "no result"
	}
	state := "ok "
	if result.GetIsError() {
		state = "error "
	}
	return state + result.GetOutputJson()
}

const interruptOf, closeOf = agentcontrollerv1.ChildControlAction_CHILD_CONTROL_ACTION_INTERRUPT, agentcontrollerv1.ChildControlAction_CHILD_CONTROL_ACTION_CLOSE

func (h *heldThread) commands(use string, child *heldThread, action agentcontrollerv1.ChildControlAction) (*agentcontrollerv1.AdmitChildInterruptResponse, error) {
	return h.store.AdmitChildInterrupt(h.caller, &agentcontrollerv1.AdmitChildInterruptRequest{Scope: h.scope, SourceToolUseEventId: use, TargetChildThreadId: child.thread, Action: action})
}

func (h *heldThread) resumes(use string, child *heldThread) (*agentcontrollerv1.MarkChildThreadActiveResponse, error) {
	return h.store.MarkChildThreadActive(h.caller, &agentcontrollerv1.MarkChildThreadActiveRequest{Scope: h.scope, SourceToolUseEventId: use, TargetChildThreadId: child.thread})
}

func (h *heldThread) sendsTo(use string, child *heldThread, text string) (*agentcontrollerv1.DeliverInterAgentMailResponse, error) {
	return h.store.DeliverInterAgentMail(h.caller, &agentcontrollerv1.DeliverInterAgentMailRequest{Scope: h.scope, DeliveryId: runtimecontrol.AgentMailDeliveryID(use, child.thread), TargetThreadId: child.thread, SourceToolUseEventId: use, Content: text})
}

func (h *heldThread) parentOf(tasks ...string) []*heldThread {
	h.t.Helper()
	h.startRun(h.say("split the work"))
	children := make([]*heldThread, len(tasks))
	for i, task := range tasks {
		children[i] = h.spawns(task)
		children[i].startRun(children[i].takesItsMail())
	}
	return children
}

func (h *heldThread) accepted(tool, route string, child *heldThread, action agentcontrollerv1.ChildControlAction) (string, string) {
	h.t.Helper()
	use := h.calls(tool, route, "toolu_"+tool+"_"+child.thread+fmt.Sprint(h.requests))
	admitted, err := h.commands(use, child, action)
	if err != nil || admitted.GetCommitted() == nil {
		h.t.Fatalf("the admission of %s: %v, %v", tool, admitted, err)
	}
	return use, admitted.GetCommitted().GetControlOperationId()
}

func (h *heldThread) closes(child *heldThread) (string, string) {
	h.t.Helper()
	return h.accepted("close_agent", "child_close", child, closeOf)
}

func (h *heldThread) holdsItsInterrupt() {
	h.t.Helper()
	h.keeps, h.kept = true, nil
	h.takesItsInterrupt()
	if h.kept == nil {
		h.t.Fatalf("the thread %s got no interrupt to hold", h.thread)
	}
}

func (h *heldThread) commitsTheHeldInterrupt() (*agentcontrollerv1.CommitInputsCommitted, error) {
	committed, err := h.store.CommitInputs(h.caller, &agentcontrollerv1.CommitInputsRequest{Scope: h.scope, RuntimeInputId: h.kept.GetRuntimeInputId(),
		InterruptRef: &agentcontrollerv1.InterruptRef{CallId: h.kept.GetInterruptRef().GetCallId()}})
	return committed.GetCommitted(), err
}

func (h *heldThread) endsItsRequestForTheHeldInterrupt() {
	h.t.Helper()
	ended, err := h.store.WriteRequestEnd(h.caller, &agentcontrollerv1.WriteRequestEndRequest{Scope: h.scope, RuntimeWriteId: h.request + ":end", ModelRequestId: h.request,
		IsError: true, ErrorKind: "runtime_interrupted", InterruptSettlement: &agentcontrollerv1.RequestEndInterruptSettlement{
			RuntimeInputId: h.kept.GetRuntimeInputId(), InterruptRef: &agentcontrollerv1.InterruptRef{CallId: h.kept.GetInterruptRef().GetCallId()}}})
	if err != nil || ended.GetCommitted() == nil {
		h.t.Fatalf("the interrupted end of the model request: %v, %v", ended, err)
	}
	h.request = ""
}

func (h *heldThread) closed(child *heldThread) {
	h.t.Helper()
	h.closes(child)
	child.holdsItsInterrupt()
	if committed, err := child.commitsTheHeldInterrupt(); err != nil || !committed.GetInterrupt().GetThreadClosed() {
		h.t.Fatalf("the commit of the close's interrupt: %v, %v", committed, err)
	}
	child.run = ""
}

func (h *heldThread) settledAsItsEffectSays(use string) string {
	h.t.Helper()
	settled, err := h.store.SettleSubAgentCall(h.caller, &agentcontrollerv1.SettleSubAgentCallRequest{Scope: h.scope, ToolUseEventId: use})
	if err != nil || settled.GetSettled() == nil {
		h.t.Fatalf("the settlement of %s: %v, %v", use, settled, err)
	}
	return textOf(settled.GetSettled().GetResult())
}

func (b *engineBench) listens() {
	b.t.Helper()
	hub := b.store.executionResultWake()
	ready := resultnotify.ExecutionResultHint{WorkspaceID: "default", SessionID: "sesn_of_no_thread", SessionThreadID: "sthr_of_no_thread", ToolUseEventID: "evt_of_no_call"}
	mine := hub.register(ready)
	defer hub.unregister(ready)
	before := mine.Snapshot()
	listening, stop := context.WithCancel(b.ctx)
	listened := make(chan error, 1)
	go func() { listened <- b.store.RunExecutionResultListener(listening) }()
	b.t.Cleanup(func() {
		stop()
		<-listened
	})
	bounded, cancel := context.WithTimeout(b.ctx, 30*time.Second)
	defer cancel()
	if err := mine.WaitForWake(bounded, before); err != nil {
		b.t.Fatalf("the listener did not become ready: %v", err)
	}
}

type commandWaited struct {
	answer *agentcontrollerv1.AwaitChildInterruptResponse
	err    error
}

func (h *heldThread) waitingFor(ctx context.Context, operation string) <-chan commandWaited {
	answered := make(chan commandWaited, 1)
	go func() {
		answer, err := h.store.AwaitChildInterrupt(ctx, &agentcontrollerv1.AwaitChildInterruptRequest{Scope: h.scope, ControlOperationId: operation})
		answered <- commandWaited{answer, err}
	}()
	return answered
}

func outcomesOf(waited commandWaited) string {
	if waited.err != nil || waited.answer.GetCompleted() == nil {
		return fmt.Sprintf("%v, %v", waited.answer, waited.err)
	}
	var outcomes []string
	for _, target := range waited.answer.GetCompleted().GetTargets() {
		outcomes = append(outcomes, strings.TrimPrefix(target.GetOutcome().String(), "CHILD_INTERRUPT_OUTCOME_"))
	}
	return strings.Join(outcomes, " ")
}

func (h *heldThread) reviewer() *heldThread {
	h.t.Helper()
	reviewer := h.childOf("sthr_reviewer_of_" + h.thread)
	if _, err := h.admin.ExecContext(h.ctx, `INSERT INTO session_threads (workspace_id, id, session_id, parent_thread_id, role, visibility, status, created_at, last_active_at, updated_at)
		VALUES ('default', $1, $2, $3, 'approval_reviewer', 'internal', 'idle', now(), now(), now())`, reviewer.thread, h.session, h.thread); err != nil {
		h.t.Fatalf("the reviewer thread below %s: %v", h.thread, err)
	}
	return reviewer
}

func (h *heldThread) stored(status string) {
	h.t.Helper()
	if _, err := h.admin.ExecContext(h.ctx, `UPDATE session_threads SET status = $3, run_id = NULL, run_interrupted = FALSE, run_interrupted_by = NULL WHERE session_id = $1 AND id = $2`,
		h.session, h.thread, status); err != nil {
		h.t.Fatalf("the thread %s as %s: %v", h.thread, status, err)
	}
	h.run = ""
}

func (h *heldThread) runsInTheBackground(model string) backgroundCommand {
	h.t.Helper()
	use := h.askedWith(commandOn(h.laptop.ComputerID, model, "make", "allow"))[0]
	task := h.admit(use, h.laptop.ComputerID, "make")
	sent := h.instructions(use)
	if len(sent) != 1 {
		h.t.Fatalf("the admitted command has the instructions %+v; want one", sent)
	}
	command := backgroundCommand{use, task, sent[0]}
	h.reports(commandReport("running", task, 1, nil, "started\n"), sent[0], use)
	if session := h.settled(use).GetModelSessionId(); session == 0 {
		h.t.Fatalf("the command that keeps running was given no session of the model")
	}
	return command
}

func (h *heldThread) everything() string {
	h.t.Helper()
	var picture string
	if err := h.admin.QueryRowContext(h.ctx, `SELECT concat_ws(E'\n',
		(SELECT 'threads ' || string_agg(id || ':' || status, ' ' ORDER BY id) FROM session_threads WHERE session_id = $1),
		(SELECT 'events ' || count(*) || ' last ' || max(sequence) FROM session_events WHERE session_id = $1),
		(SELECT 'calls ' || string_agg(tool_use_event_id || ':' || status || ':' || COALESCE(decision, '') || ':' || COALESCE(result_event_id, ''), ' ' ORDER BY tool_use_event_id) FROM session_tool_calls WHERE session_id = $1),
		(SELECT 'inputs ' || string_agg(runtime_input_id || ':' || status, ' ' ORDER BY runtime_input_id) FROM session_runtime_inbox WHERE session_id = $1),
		(SELECT 'operations ' || count(*) FROM session_runtime_operations WHERE session_id = $1 AND operation IN ('create_child_thread', 'deliver_inter_agent_mail')),
		(SELECT 'copies ' || count(*) FROM session_thread_context_prefixes WHERE session_id = $1),
		(SELECT 'parts ' || count(*) FROM session_message_parts part JOIN session_messages message ON message.message_id = part.message_id WHERE message.session_id = $1))`,
		h.session).Scan(&picture); err != nil {
		h.t.Fatal(err)
	}
	return picture
}

func (h *heldThread) open() int {
	h.t.Helper()
	var open int
	if err := h.admin.QueryRowContext(h.ctx, `SELECT count(*) FROM session_threads WHERE session_id = $1 AND role = 'subagent' AND status IN ('running', 'rescheduling', 'idle')`, h.session).Scan(&open); err != nil {
		h.t.Fatal(err)
	}
	return open
}

func (h *heldThread) refusesTheResultOf(use string) (allow func()) {
	h.t.Helper()
	for _, statement := range []string{
		`CREATE OR REPLACE FUNCTION refuse_the_result() RETURNS trigger LANGUAGE plpgsql AS $$
		 BEGIN
		   IF NEW.result_event_id IS NOT NULL AND NEW.tool_use_event_id = '` + use + `' THEN RAISE EXCEPTION 'the write of this result is refused'; END IF;
		   RETURN NEW;
		 END $$`,
		`CREATE TRIGGER refuse_the_result BEFORE UPDATE ON session_tool_calls FOR EACH ROW EXECUTE FUNCTION refuse_the_result()`,
	} {
		if _, err := h.admin.ExecContext(h.ctx, statement); err != nil {
			h.t.Fatalf("the fault before the commit: %v", err)
		}
	}
	return func() {
		h.t.Helper()
		if _, err := h.admin.ExecContext(h.ctx, `DROP TRIGGER refuse_the_result ON session_tool_calls`); err != nil {
			h.t.Fatalf("the removal of the fault: %v", err)
		}
	}
}
