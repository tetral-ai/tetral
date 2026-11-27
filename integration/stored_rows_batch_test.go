package integration

import (
	"fmt"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/tetral-ai/tetral/internal/sessionevent"
	agentruntimev1 "github.com/tetral-ai/tetral/services/agent-runtime/gen/tetral/agent_runtime/v1"
)

func (s *rowsSession) overwriteEvents(inputID, payload string) {
	s.t.Helper()
	s.exec(`UPDATE session_events SET payload_json=$3 WHERE workspace_id='default' AND session_id=$1 AND event_id IN (
		SELECT jsonb_array_elements_text(event_ids_json::jsonb) FROM session_runtime_inbox WHERE workspace_id='default' AND session_id=$1 AND runtime_input_id=$2)`,
		s.sessionID, inputID, payload)
}

func (s *rowsSession) mailboxContents() []string {
	s.t.Helper()
	rows, err := s.admin.QueryContext(s.ctx, `SELECT runtime_input_id, input_kind, COALESCE(content_json,'') FROM session_runtime_inbox
		WHERE workspace_id='default' AND session_id=$1 ORDER BY accept_order`, s.sessionID)
	if err != nil {
		s.t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	var out []string
	for rows.Next() {
		var inputID, kind, content string
		if err := rows.Scan(&inputID, &kind, &content); err != nil {
			s.t.Fatal(err)
		}
		out = append(out, fmt.Sprintf("%s %s %s", inputID, kind, content))
	}
	return out
}

func (s *rowsSession) userEntries(threadID string) []string {
	s.t.Helper()
	var out []string
	for _, entry := range s.load(threadID).GetEntries() {
		if entry.GetKind() == "user" {
			out = append(out, fmt.Sprintf("%s %s %s", entry.GetInputKey(), entry.GetSource(), strings.Join(entry.GetPartsJson(), "")))
		}
	}
	return out
}

func TestABatchTravelsFromItsMailboxRowsInTheOrderOfTheMailbox(t *testing.T) {
	const overwrittenMessage = `{"type":"user.message","content":[{"type":"text","text":"overwritten"}]}`
	for _, position := range []string{"before the batch", "after the last message"} {
		t.Run("the interrupt's event "+position, func(t *testing.T) {
			s := newRowsSession(t)
			mainRun, _ := s.openRun(s.mainID, "hello")
			child := s.child()
			childRun, _ := s.openRun(child, "")
			childCall := s.waitInRun(child, childRun)

			text := func(value string) sessionevent.IncomingEvent {
				return sessionevent.IncomingEvent{Type: sessionevent.EventTypeUserMessage, Content: []sessionevent.ContentBlock{{Type: "text", Text: value}}}
			}
			batch := s.accept(text("first of the batch"), text("second of the batch"))
			if len(batch) != 1 {
				t.Fatalf("the batch's mailbox rows = %v; want one row", batch)
			}
			s.overwriteEvents(batch[0], overwrittenMessage)
			single := s.message("the single message")
			s.overwriteEvents(single, overwrittenMessage)
			denial := s.accept(sessionevent.IncomingEvent{Type: sessionevent.EventTypeUserToolConfirmation, ToolUseID: childCall,
				Result: "deny", DenyMessage: "not this file"})[0]
			s.overwriteEvents(denial, fmt.Sprintf(`{"type":"user.tool_confirmation","tool_use_id":%q,"result":"allow"}`, childCall))

			batchPlan := s.acceptByTheRuntime(batch[0])
			singlePlan := s.acceptByTheRuntime(single)
			denialPlan := s.acceptByTheRuntime(denial)
			if got := batchPlan.AcceptInput.GetMessagesJson(); !strings.Contains(got, "first of the batch") ||
				strings.Index(got, "first of the batch") > strings.Index(got, "second of the batch") || strings.Contains(got, "overwritten") {
				t.Fatalf("the delivered batch = %s; want both original messages in order", got)
			}
			if got := singlePlan.AcceptInput.GetMessagesJson(); !strings.Contains(got, "the single message") || strings.Contains(got, "overwritten") {
				t.Fatalf("the delivered single message = %s", got)
			}
			if got := denialPlan.ToolConfirmation; got.GetDecision() != agentruntimev1.ToolConfirmationDecision_TOOL_CONFIRMATION_DECISION_DENY ||
				got.GetDenyMessage() != "not this file" || got.GetToolUseEventId() != childCall {
				t.Fatalf("the delivered denial = %v; want deny with its message", got)
			}

			if committed := s.commit(s.mainID, batch[0]); committed.GetCommitted() == nil {
				t.Fatalf("the batch's commit = %v", committed)
			}
			afterFirst := s.userEntries(s.mainID)
			if committed := s.commit(s.mainID, batch[0]); committed.GetCommitted() == nil {
				t.Fatalf("the batch's repeated commit = %v", committed)
			}
			if again := s.userEntries(s.mainID); fmt.Sprint(again) != fmt.Sprint(afterFirst) {
				t.Fatalf("the repeated commit changed the entries:\n%v\nto\n%v", afterFirst, again)
			}
			wantBatch := []string{
				batch[0] + ":0 user " + `{"text":"first of the batch","type":"text"}`,
				batch[0] + ":1 user " + `{"text":"second of the batch","type":"text"}`,
			}
			if len(afterFirst) != 3 || afterFirst[1] != wantBatch[0] || afterFirst[2] != wantBatch[1] {
				t.Fatalf("the main thread's user entries = %v; want the opening message, then %v", afterFirst, wantBatch)
			}
			s.running(child, denial)
			if committed := s.commit(child, denial); committed.GetCommitted() == nil {
				t.Fatalf("the denial's commit = %v", committed)
			}
			if got := s.userEntries(child); len(got) != 2 || !strings.HasSuffix(got[0], ` agent_message {"text":"do the task","type":"text"}`) ||
				got[1] != denial+` tool_confirmation {"text":"Approval denied: not this file","type":"text"}` {
				t.Fatalf("the child's user entries = %v; want its opening mail, then the denial with its message", got)
			}

			interrupt := s.interrupt(s.mainID)
			s.overwriteEvents(interrupt, fmt.Sprintf(`{"type":"user.interrupt","session_thread_id":%q}`, child))
			last := s.message("the last message")
			s.overwriteEvents(last, overwrittenMessage)
			moved := `(SELECT MIN(sequence) - 1 FROM session_events WHERE workspace_id='default' AND session_id=$1)`
			movedPosition := `(SELECT MIN(insert_stream_position) - 1 FROM session_events WHERE workspace_id='default' AND session_id=$1)`
			if position == "after the last message" {
				moved = `(SELECT MAX(sequence) + 1 FROM session_events WHERE workspace_id='default' AND session_id=$1)`
				movedPosition = `(SELECT MAX(insert_stream_position) + 1 FROM session_events WHERE workspace_id='default' AND session_id=$1)`
			}
			result, err := s.admin.ExecContext(s.ctx, `UPDATE session_events SET sequence=`+moved+`, insert_stream_position=`+movedPosition+`
				WHERE workspace_id='default' AND session_id=$1 AND type='user.interrupt'`, s.sessionID)
			if affected, _ := result.RowsAffected(); err != nil || affected != 1 {
				t.Fatalf("the move of the interrupt's event = %d rows, %v", affected, err)
			}
			if got := s.count(`SELECT count(*) FROM session_events WHERE workspace_id='default' AND session_id=$1 AND payload_json LIKE '%overwritten%'`); got != 4 {
				t.Fatalf("overwritten message events = %d; want the batch's two, the single and the last", got)
			}

			wantRows := [][]string{{"hello"}, {"do the task"}, {"first of the batch", "second of the batch"}, {"the single message"}, {"deny", "not this file"}, {}, {"the last message"}}
			contents := s.mailboxContents()
			if len(contents) != len(wantRows) {
				t.Fatalf("the mailbox rows = %v", contents)
			}
			for index, texts := range wantRows {
				at := 0
				for _, text := range texts {
					found := strings.Index(contents[index][at:], text)
					if found < 0 {
						t.Fatalf("mailbox row %d = %s; want %q after position %d", index, contents[index], text, at)
					}
					at += found + len(text)
				}
				if strings.Contains(contents[index], "overwritten") || strings.Contains(contents[index], child) {
					t.Fatalf("mailbox row %d holds an overwritten content: %s", index, contents[index])
				}
			}

			lease := s.deliverInterrupt(interrupt)
			s.commitDeliveredInterrupt(s.mainID, interrupt, lease)
			for inputID, want := range map[string]string{batch[0]: "committed", single: "cancelled", last: "queued", interrupt: "committed", denial: "committed"} {
				if got := s.mailbox(inputID); got != want {
					t.Fatalf("the row of %s = %s; want %s", inputID, got, want)
				}
			}
			if got := s.userEntries(s.mainID); fmt.Sprint(got) != fmt.Sprint(afterFirst) {
				t.Fatalf("the main thread's user entries after the interrupt = %v; want %v", got, afterFirst)
			}

			s.ack(lease)
			lastPlan := s.acceptByTheRuntime(last)
			if got := lastPlan.AcceptInput.GetMessagesJson(); !strings.Contains(got, "the last message") || strings.Contains(got, "overwritten") {
				t.Fatalf("the delivered last message = %s", got)
			}
			if response := s.idle(s.mainID, mainRun, "end_turn"); response.GetCommitted() == nil {
				t.Fatalf("the interrupted run's idle = %v", response)
			}
			s.running(s.mainID, last)
			first := s.commit(s.mainID, last)
			if first.GetCommitted() == nil {
				t.Fatalf("the last message's commit = %v", first)
			}
			if repeated := s.commit(s.mainID, last); !proto.Equal(repeated, first) {
				t.Fatalf("the last message's repeated commit = %v; want the stored answer %v", repeated, first)
			}
			entries := s.userEntries(s.mainID)
			if len(entries) != len(afterFirst)+1 || entries[len(entries)-1] != last+`:0 user {"text":"the last message","type":"text"}` {
				t.Fatalf("the main thread's user entries after the last message = %v; want %v and the last message once", entries, afterFirst)
			}
		})
	}
}
