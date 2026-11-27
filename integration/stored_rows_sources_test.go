package integration

import (
	"strings"
	"testing"

	"github.com/tetral-ai/tetral/internal/id"
	"github.com/tetral-ai/tetral/internal/sessionevent"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/sessionfixture"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
)

func userSources(entries []*bridgev1.LoadedEntry) string {
	var sources []string
	for _, entry := range entries {
		if entry.GetKind() == "user" {
			sources = append(sources, entry.GetSource())
		}
	}
	return strings.Join(sources, ",")
}

func TestEachEntryStatesItsSourceInItsRow(t *testing.T) {
	s := newRowsSession(t)
	firstRun, _ := s.openRun(s.mainID, "from the developer")
	s.start(s.mainID, "mreq_first", s.through(s.mainID))
	child, _ := s.spawn("mreq_first", "worker", "do the task")
	allowed := s.call(s.mainID, "mreq_first", id.New("call_"), "Read", `{"file_path":"a.txt"}`, "ask")
	denied := s.call(s.mainID, "mreq_first", id.New("call_"), "Read", `{"file_path":"b.txt"}`, "ask")
	s.end(s.mainID, &bridgev1.WriteRequestEndRequest{ModelRequestId: "mreq_first", FinishReason: "tool_calls"})
	if response := s.idle(s.mainID, firstRun, "requires_action", allowed, denied); response.GetCommitted() == nil {
		t.Fatalf("the idle that waits = %v", response)
	}
	s.childRun(child, "the child's answer", s.mailRows(child)[0].InputID)
	mail := s.mailRows(s.mainID)
	if len(mail) != 1 || mail[0].Cause != "child_completion" {
		t.Fatalf("the main thread's mail = %+v; want the child's completion", mail)
	}
	confirm := func(toolUseEventID, result string) string {
		return s.accept(sessionevent.IncomingEvent{Type: sessionevent.EventTypeUserToolConfirmation, ToolUseID: toolUseEventID, Result: result})[0]
	}
	allow, deny := confirm(allowed, "allow"), confirm(denied, "deny")

	for _, inputID := range []string{mail[0].InputID, allow, deny} {
		s.acceptByTheRuntime(inputID)
	}
	s.running(s.mainID, mail[0].InputID, allow, deny)
	for _, inputID := range []string{mail[0].InputID, allow} {
		if committed := s.commit(s.mainID, inputID); committed.GetCommitted() == nil {
			t.Fatalf("the commit of %s = %v", inputID, committed)
		}
	}
	if row := s.callRow(denied); row.Status != "resolving" || row.Decision.String != "deny" {
		t.Fatalf("the denied call before its result = %+v", row)
	}
	settled, err := s.bridge.SettleToolResult(s.ctx, sessionfixture.BridgeToolSettlementRequestForTest(s.scope(s.mainID),
		sessionfixture.BridgeErrorToolSettlementForTest(denied, "The user denied the call.")))
	if err != nil || settled.GetCommitted() == nil {
		t.Fatalf("the denial's result = %v, %v", settled, err)
	}
	if row := s.callRow(denied); row.Status != "resolved" {
		t.Fatalf("the denied call after its result = %+v", row)
	}
	if committed := s.commit(s.mainID, deny); committed.GetCommitted() == nil {
		t.Fatalf("the late confirmation's commit = %v", committed)
	}
	if status := s.mailbox(deny); status != "committed" {
		t.Fatalf("the late confirmation's row = %s; want committed", status)
	}
	loaded := s.load(s.mainID)
	if got := userSources(loaded.GetEntries()); got != "user,agent_message,tool_confirmation,tool_confirmation" {
		t.Fatalf("the main thread's sources = %s", got)
	}

	s.start(s.mainID, "mreq_fork", s.through(s.mainID))
	sequences := make([]int64, 0, len(loaded.GetEntries()))
	for _, entry := range loaded.GetEntries() {
		sequences = append(sequences, entry.GetSequence())
	}
	source := s.call(s.mainID, "mreq_fork", id.New("call_"), "spawn_agent", `{"task_name":"forked","prompt":"go on"}`, "allow")
	created, err := s.bridge.CreateSubagentThread(s.ctx, &bridgev1.CreateSubagentThreadRequest{
		Scope: s.scope(s.mainID), SourceToolUseEventId: source, TaskName: "forked", AgentType: "worker", InitialPrompt: "go on",
		ParentMessageSequences: sequences,
	})
	if err != nil || created.GetCommitted().GetChildThreadId() == "" {
		t.Fatalf("the forked spawn = %v, %v", created, err)
	}
	forked := created.GetCommitted().GetChildThreadId()
	if got := userSources(s.load(forked).GetForkCopy().GetEntries()); got != "user,agent_message,tool_confirmation,tool_confirmation" {
		t.Fatalf("the fork copy's sources = %s", got)
	}

	s.send("mreq_fork", forked, "a message for the fork")
	var pending string
	for _, row := range s.mailRows(forked) {
		s.acceptByTheRuntime(row.InputID)
		if row.Cause == "send_message" {
			pending = row.InputID
		}
	}
	var content string
	for _, input := range s.load(forked).GetInputs() {
		if input.GetRuntimeInputId() == pending && input.GetStatus() == "accepted" {
			content = input.GetContentJson()
		}
	}
	if !strings.Contains(content, "a message for the fork") {
		t.Fatalf("the fork's cold load returns the accepted mail with %q; want its content", content)
	}
}
