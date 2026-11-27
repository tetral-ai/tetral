package integration

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/tetral-ai/tetral/internal/id"
	"github.com/tetral-ai/tetral/internal/queue"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/sessionfixture"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
)

type mailRow struct {
	InputID    string
	Cause      string
	Status     string
	DeliveryID string
}

func (s *rowsSession) mailRows(threadID string) []mailRow {
	s.t.Helper()
	rows, err := s.admin.QueryContext(s.ctx, `SELECT runtime_input_id, mail_cause, status, mail_delivery_id FROM session_runtime_inbox
		WHERE workspace_id='default' AND session_id=$1 AND session_thread_id=$2 AND input_kind='agent_mail' ORDER BY accept_order`, s.sessionID, threadID)
	if err != nil {
		s.t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	var mail []mailRow
	for rows.Next() {
		var row mailRow
		if err := rows.Scan(&row.InputID, &row.Cause, &row.Status, &row.DeliveryID); err != nil {
			s.t.Fatal(err)
		}
		mail = append(mail, row)
	}
	if err := rows.Err(); err != nil {
		s.t.Fatal(err)
	}
	return mail
}

func mailSummary(rows []mailRow) string {
	parts := make([]string, 0, len(rows))
	for _, row := range rows {
		parts = append(parts, row.Cause+"="+row.Status)
	}
	return strings.Join(parts, ",")
}

func mailCauses(rows []mailRow) string {
	causes := make([]string, 0, len(rows))
	for _, row := range rows {
		causes = append(causes, row.Cause)
	}
	return strings.Join(causes, ",")
}

func (s *rowsSession) spawn(requestID, taskName, prompt string) (childID, toolUseEventID string) {
	s.t.Helper()
	toolUseEventID = s.call(s.mainID, requestID, id.New("call_"), "spawn_agent", fmt.Sprintf(`{"task_name":%q,"prompt":%q}`, taskName, prompt), "allow")
	created, err := s.bridge.CreateSubagentThread(s.ctx, &bridgev1.CreateSubagentThreadRequest{
		Scope: s.scope(s.mainID), SourceToolUseEventId: toolUseEventID, TaskName: taskName, AgentType: "worker", InitialPrompt: prompt,
	})
	if err != nil || created.GetCommitted().GetChildThreadId() == "" {
		s.t.Fatalf("spawn %s = %v, %v", taskName, created, err)
	}
	return created.GetCommitted().GetChildThreadId(), toolUseEventID
}

func (s *rowsSession) send(requestID, childID, text string) string {
	s.t.Helper()
	toolUseEventID := s.call(s.mainID, requestID, id.New("call_"), "send_message", fmt.Sprintf(`{"task_name":"task_%s","message":%q}`, childID, text), "allow")
	request := &bridgev1.DeliverInterAgentMailRequest{
		Scope: s.scope(s.mainID), DeliveryId: runtimecontrol.AgentMailDeliveryID(toolUseEventID, childID),
		TargetThreadId: childID, SourceToolUseEventId: toolUseEventID, Content: text,
	}
	first, err := s.bridge.DeliverInterAgentMail(s.ctx, request)
	if err != nil || first.GetCommitted() == nil {
		s.t.Fatalf("send to %s = %v, %v", childID, first, err)
	}
	repeat, err := s.bridge.DeliverInterAgentMail(s.ctx, request)
	if err != nil || repeat.GetDuplicate() == nil {
		s.t.Fatalf("the repeated send to %s = %v, %v; want a duplicate", childID, repeat, err)
	}
	return toolUseEventID
}

func (s *rowsSession) childRun(childID, completion string, inputIDs ...string) string {
	s.t.Helper()
	for _, inputID := range inputIDs {
		s.acceptByTheRuntime(inputID)
	}
	runID := s.running(childID, inputIDs...)
	for _, inputID := range inputIDs {
		if committed := s.commit(childID, inputID); committed.GetCommitted() == nil {
			s.t.Fatalf("the child's commit of %s = %v", inputID, committed)
		}
	}
	response, err := s.bridge.FinishIdle(s.ctx, &bridgev1.FinishIdleRequest{
		Scope: s.scope(childID), RunId: runID, StopReason: &bridgev1.IdleStopReason{Type: "end_turn"}, CompletionMailText: &completion,
	})
	if err != nil || response.GetCommitted() == nil {
		s.t.Fatalf("the child's idle = %v, %v", response, err)
	}
	return runID
}

func (s *rowsSession) readMail(childID string) (deliveryID, content string) {
	s.t.Helper()
	read, err := s.bridge.ReadAgentMail(s.ctx, &bridgev1.ReadAgentMailRequest{Scope: s.scope(s.mainID), SourceThreadId: childID})
	if err != nil || read.GetFound() == nil {
		s.t.Fatalf("read the mail of %s = %v, %v", childID, read, err)
	}
	return read.GetFound().GetDeliveryId(), read.GetFound().GetContent()
}

func (s *rowsSession) compact(requestID string) {
	s.t.Helper()
	s.compactSaying(requestID, "")
}

func (s *rowsSession) compactSaying(requestID, text string) {
	s.t.Helper()
	boundary := func() int64 {
		var through int64
		if err := s.admin.QueryRowContext(s.ctx, `SELECT COALESCE(MAX(sequence), 0) FROM session_messages WHERE workspace_id='default' AND session_id=$1 AND session_thread_id=$2`,
			s.sessionID, s.mainID).Scan(&through); err != nil {
			s.t.Fatal(err)
		}
		return through
	}
	s.startKind(s.mainID, requestID, runtimecontrol.RequestKindCompactionSummary, boundary())
	if text != "" {
		s.answer(s.mainID, requestID, text)
	}
	through := boundary()
	if response := s.end(s.mainID, &bridgev1.WriteRequestEndRequest{
		ModelRequestId: requestID, FinishReason: "end_turn",
		CompactionContext: sessionfixture.BridgeTextContextDeltaForTest("summary"), CompactedThroughMessageSequence: &through,
		CompactionEventPayloadJson: `{"type":"agent.thread_context_compacted"}`,
	}); response.GetCommitted() == nil {
		s.t.Fatalf("the compaction's end = %v", response)
	}
	if entries := s.count(`SELECT count(*) FROM session_messages WHERE workspace_id='default' AND session_id=$1 AND session_thread_id=$2 AND kind='compaction'`, s.mainID); entries != 1 {
		s.t.Fatalf("%d compaction entries; want one", entries)
	}
}

func (s *rowsSession) ack(job *queue.Job) {
	s.t.Helper()
	if acked, err := s.queue.Ack(s.ctx, queue.AckRequest{WorkspaceID: job.WorkspaceID, JobID: job.ID, LeaseToken: job.LeaseToken, Now: time.Now().UTC()}); err != nil || !acked {
		s.t.Fatalf("ACK of %s = %t, %v", job.ID, acked, err)
	}
}

func TestTheLatestMailOfAChildIsItsLaterCompletion(t *testing.T) {
	s := newRowsSession(t)
	s.openRun(s.mainID, "delegate")
	s.start(s.mainID, "mreq_parent", 1)
	childID, _ := s.spawn("mreq_parent", "worker", "do the task")
	s.send("mreq_parent", childID, "one more thing")
	if response := s.end(s.mainID, &bridgev1.WriteRequestEndRequest{ModelRequestId: "mreq_parent", FinishReason: "tool_calls"}); response.GetCommitted() == nil {
		t.Fatalf("the parent's request end = %v", response)
	}
	childMail := s.mailRows(childID)
	if got := mailCauses(childMail); got != "spawn_agent,send_message" {
		t.Fatalf("the child's mailbox = %s; want one opening row and one row for the send", got)
	}
	s.childRun(childID, "the same answer", childMail[0].InputID)
	s.childRun(childID, "the same answer", childMail[1].InputID)

	parentMail := s.mailRows(s.mainID)
	if got := mailCauses(parentMail); got != "child_completion,child_completion" {
		t.Fatalf("the parent's mailbox = %s; want two completion rows", got)
	}
	later := parentMail[1].DeliveryID
	requireLatest := func(when string) {
		t.Helper()
		if deliveryID, content := s.readMail(childID); deliveryID != later || !strings.Contains(content, "the same answer") {
			t.Fatalf("the child's latest mail %s = %s %q; want the later completion %s", when, deliveryID, content, later)
		}
	}
	requireLatest("before the parent's commit")
	for _, row := range parentMail {
		s.acceptByTheRuntime(row.InputID)
		if committed := s.commit(s.mainID, row.InputID); committed.GetCommitted() == nil {
			t.Fatalf("the parent's commit of %s = %v", row.InputID, committed)
		}
	}
	requireLatest("after the parent's commit")
	s.compact("mreq_summary")
	requireLatest("after the parent's compaction")
	if got := mailSummary(s.mailRows(s.mainID)); got != "child_completion=committed,child_completion=committed" {
		t.Fatalf("the parent's mailbox at the end = %s", got)
	}
}

func (s *rowsSession) closeChild(requestID, childID string) {
	s.t.Helper()
	source, control := s.interruptForClose(requestID, childID)
	s.endClose(control)
	s.settle(s.mainID, source, "closed")
}

func (s *rowsSession) interruptForClose(requestID, childID string) (source, control string) {
	s.t.Helper()
	source = s.call(s.mainID, requestID, id.New("call_"), "close_agent", fmt.Sprintf(`{"task_name":"task_%s"}`, childID), "allow")
	admitted, err := s.bridge.AdmitChildInterrupt(s.ctx, &bridgev1.AdmitChildInterruptRequest{
		Scope: s.scope(s.mainID), SourceToolUseEventId: source, TargetChildThreadId: childID, Action: bridgev1.ChildControlAction_CHILD_CONTROL_ACTION_CLOSE,
	})
	if err != nil || admitted.GetCommitted().GetControlOperationId() == "" {
		s.t.Fatalf("admit the close of %s = %v, %v", childID, admitted, err)
	}
	control = admitted.GetCommitted().GetControlOperationId()
	var interruptID string
	if err := s.admin.QueryRowContext(s.ctx, `SELECT runtime_input_id FROM session_runtime_inbox WHERE workspace_id='default' AND session_id=$1
		AND session_thread_id=$2 AND input_kind='interrupt_control' AND status IN ('queued','delivering')`, s.sessionID, childID).Scan(&interruptID); err != nil {
		s.t.Fatalf("the close's interrupt of %s: %v", childID, err)
	}
	leased := s.leaseInput(interruptID)
	plan, err := s.runner.PrepareRuntimeCommand(s.ctx, s.runtimeJob(leased))
	if err != nil {
		s.t.Fatalf("prepare the close's interrupt = %+v, %v", plan, err)
	}
	if plan.Interrupt != nil {
		committed, err := s.bridge.CommitInputs(s.ctx, &bridgev1.CommitInputsRequest{Scope: s.scope(childID), RuntimeInputId: interruptID, InterruptLeaseRef: interruptLease(leased)})
		if err != nil || committed.GetCommitted().GetInterrupt() == nil {
			s.t.Fatalf("commit the close's interrupt = %v, %v", committed, err)
		}
		s.ack(leased)
	}
	return source, control
}

func (s *rowsSession) endClose(control string) {
	s.t.Helper()
	if awaited, err := s.bridge.AwaitChildInterrupt(s.ctx, &bridgev1.AwaitChildInterruptRequest{Scope: s.scope(s.mainID), ControlOperationId: control}); err != nil || awaited.GetCompleted() == nil {
		s.t.Fatalf("await the close = %v, %v", awaited, err)
	}
	if closed, err := s.bridge.CloseChildControl(s.ctx, &bridgev1.CloseChildControlRequest{Scope: s.scope(s.mainID), ControlOperationId: control}); err != nil || closed.GetCommitted() == nil {
		s.t.Fatalf("commit the close = %v, %v", closed, err)
	}
}

func (s *rowsSession) resume(requestID, childID string) {
	s.t.Helper()
	source := s.call(s.mainID, requestID, id.New("call_"), "resume_agent", fmt.Sprintf(`{"task_name":"task_%s"}`, childID), "allow")
	if response, err := s.bridge.MarkChildThreadActive(s.ctx, &bridgev1.MarkChildThreadActiveRequest{
		Scope: s.scope(s.mainID), SourceToolUseEventId: source, TargetChildThreadId: childID,
	}); err != nil || response.GetCommitted() == nil {
		s.t.Fatalf("resume %s = %v, %v", childID, response, err)
	}
	s.settle(s.mainID, source, "resumed")
}

func (s *rowsSession) settle(threadID, toolUseEventID, text string) {
	s.t.Helper()
	settled, err := s.bridge.SettleToolResult(s.ctx, sessionfixture.BridgeToolSettlementRequestForTest(s.scope(threadID), sessionfixture.BridgeCompletedToolSettlementForTest(toolUseEventID, text)))
	if err != nil || settled.GetCommitted() == nil {
		s.t.Fatalf("the result of %s = %v, %v", toolUseEventID, settled, err)
	}
}

func (s *rowsSession) entriesOf(threadID string) string {
	s.t.Helper()
	rows, err := s.admin.QueryContext(s.ctx, `SELECT kind || '/' || COALESCE(source, '') || '/' || COALESCE(input_key, '') FROM session_messages
		WHERE workspace_id='default' AND session_id=$1 AND session_thread_id=$2 ORDER BY sequence`, s.sessionID, threadID)
	if err != nil {
		s.t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	var entries []string
	for rows.Next() {
		var entry string
		if err := rows.Scan(&entry); err != nil {
			s.t.Fatal(err)
		}
		entries = append(entries, entry)
	}
	return strings.Join(entries, ",")
}

func loadedInputKeys(loaded *bridgev1.LoadContextResponse) string {
	keys := make([]string, 0, len(loaded.GetEntries()))
	for _, entry := range loaded.GetEntries() {
		keys = append(keys, entry.GetKind()+"/"+entry.GetSource()+"/"+entry.GetInputKey())
	}
	return strings.Join(keys, ",")
}

func TestMailOfAClosedChildIsCommittedOrCancelledForGood(t *testing.T) {
	type outcome struct{ rows, entries, loaded string }
	run := func(t *testing.T, commitFirst bool) (outcome, string) {
		s := newRowsSession(t)
		s.openRun(s.mainID, "delegate")
		s.start(s.mainID, "mreq_parent", 1)
		childID, _ := s.spawn("mreq_parent", "worker", "do the task")
		opening := s.mailRows(childID)[0].InputID
		s.childRun(childID, "started", opening)
		s.send("mreq_parent", childID, "one more thing")
		mail := s.mailRows(childID)[1].InputID
		if commitFirst {
			s.childRun(childID, "done", mail)
		} else {
			s.acceptByTheRuntime(mail)
		}
		s.closeChild("mreq_parent", childID)
		before := s.mailbox(mail)
		s.resume("mreq_parent", childID)
		if after := s.mailbox(mail); after != before {
			t.Fatalf("the resume moved the mail from %s to %s", before, after)
		}
		return outcome{rows: mailSummary(s.mailRows(childID)), entries: s.entriesOf(childID), loaded: loadedInputKeys(s.load(childID))}, mail
	}

	t.Run("accepted before the close", func(t *testing.T) {
		got, mail := run(t, false)
		if got.rows != "spawn_agent=committed,send_message=cancelled" || strings.Contains(got.entries, mail) || strings.Contains(got.loaded, mail) {
			t.Fatalf("after the close and the resume: rows %s, entries %s, load %s; want the mail cancelled and never an entry", got.rows, got.entries, got.loaded)
		}
	})
	t.Run("committed before the close", func(t *testing.T) {
		got, mail := run(t, true)
		if got.rows != "spawn_agent=committed,send_message=committed" || !strings.Contains(got.entries, "user/agent_message/"+mail) || !strings.Contains(got.loaded, "user/agent_message/"+mail) {
			t.Fatalf("after the close and the resume: rows %s, entries %s, load %s; want the mail an entry of the load", got.rows, got.entries, got.loaded)
		}
	})
}

func TestTheFenceOfAChildReadsItsCloseFromItsRows(t *testing.T) {
	s := newRowsSession(t)
	s.openRun(s.mainID, "delegate")
	s.start(s.mainID, "mreq_parent", 1)
	closing, _ := s.spawn("mreq_parent", "closing", "do the task")
	s.childRun(closing, "started", s.mailRows(closing)[0].InputID)
	closed, _ := s.spawn("mreq_parent", "closed", "do the task")
	s.childRun(closed, "started", s.mailRows(closed)[0].InputID)

	closingSource, _ := s.interruptForClose("mreq_parent", closing)
	_, closedControl := s.interruptForClose("mreq_parent", closed)
	s.endClose(closedControl)
	if status := s.threadRow(closed).Status; status != "closed_for_runtime" {
		t.Fatalf("the closed child = %s; want closed_for_runtime", status)
	}
	if status := s.threadRow(closing).Status; status == "closed_for_runtime" {
		t.Fatalf("the closing child is already %s", status)
	}

	s.exec(`DELETE FROM session_bridge_operations WHERE workspace_id='default' AND session_id=$1 AND session_thread_id=$2 AND operation='close_child_control'`, s.sessionID, closed)
	s.exec(`INSERT INTO session_bridge_operations (workspace_id, session_id, session_thread_id, operation, idempotency_key, source_kind, request_hash, ack_status, created_at, updated_at)
		VALUES ('default', $1, $2, 'close_child_control', $3, 'child_close_command', 'by-hand', 'committed', now(), now())`,
		s.sessionID, closing, runtimecontrol.StableRuntimeID("child_tree_close", closingSource, closing))

	mail := func(childID string) error {
		toolUseEventID := s.call(s.mainID, "mreq_parent", id.New("call_"), "send_message", fmt.Sprintf(`{"task_name":"task_%s","message":"more"}`, childID), "allow")
		_, err := s.bridge.DeliverInterAgentMail(s.ctx, &bridgev1.DeliverInterAgentMailRequest{
			Scope: s.scope(s.mainID), DeliveryId: runtimecontrol.AgentMailDeliveryID(toolUseEventID, childID),
			TargetThreadId: childID, SourceToolUseEventId: toolUseEventID, Content: "more",
		})
		return err
	}
	if err := mail(closing); status.Code(err) != codes.FailedPrecondition || !strings.Contains(status.Convert(err).Message(), "closing") {
		t.Fatalf("mail for the closing child = %v; want refused as closing", err)
	}
	if err := mail(closed); status.Code(err) != codes.FailedPrecondition || strings.Contains(status.Convert(err).Message(), "closing") {
		t.Fatalf("mail for the closed child = %v; want refused as for a closed child", err)
	}
	for _, childID := range []string{closing, closed} {
		if got := mailCauses(s.mailRows(childID)); got != "spawn_agent" {
			t.Fatalf("the mailbox of %s = %s; want the opening row alone", childID, got)
		}
	}
}
