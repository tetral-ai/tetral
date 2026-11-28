package integration

import (
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
)

const escapedAngle = "\\u003c"

func (s *rowsSession) storedPartHolding(threadID, run string) (int64, string) {
	s.t.Helper()
	sequences, parts := s.storedOwnEntries(threadID)
	for index, entryParts := range parts {
		for _, part := range entryParts {
			if strings.Contains(part, run) {
				return sequences[index], part
			}
		}
	}
	for index, entryParts := range parts {
		for _, part := range entryParts {
			if strings.Contains(part, escapedAngle) {
				s.t.Fatalf("the thread %s stores the text in an escaped part of entry %d: %d bytes for a text of %d bytes", threadID, sequences[index], len(part), len(run))
			}
		}
	}
	var shapes []string
	for index, entryParts := range parts {
		for _, part := range entryParts {
			shapes = append(shapes, fmt.Sprintf("%d: %d bytes %.80q", sequences[index], len(part), part))
		}
	}
	s.t.Fatalf("the thread %s stores no part holding the text of %d bytes; its entries: %s; its parts: %v", threadID, len(run), s.entriesOf(threadID), shapes)
	return 0, ""
}

func (s *rowsSession) storedRowHolding(inputID, text string) string {
	s.t.Helper()
	var content string
	if err := s.admin.QueryRowContext(s.ctx, `SELECT content_json FROM session_runtime_inbox WHERE workspace_id='default' AND runtime_input_id=$1`, inputID).Scan(&content); err != nil {
		s.t.Fatal(err)
	}
	if strings.Contains(content, escapedAngle) || !strings.Contains(content, text) || len(content)-len(text) > 512 {
		s.t.Fatalf("the mailbox row %s stores %d bytes for a text of %d bytes, escaped %t", inputID, len(content), len(text), strings.Contains(content, escapedAngle))
	}
	s.t.Logf("the mailbox row %s stores %d bytes for a text of %d bytes", inputID, len(content), len(text))
	return content
}

func (s *rowsSession) loadsEveryStoredPartOnce(threadID string, sequence int64) {
	s.t.Helper()
	reader, ctx := s.overGRPC()
	storedSequences, storedParts := s.storedOwnEntries(threadID)
	stored := make(map[int64][]string, len(storedSequences))
	for index, entrySequence := range storedSequences {
		stored[entrySequence] = storedParts[index]
	}
	for attempt := range 2 {
		loaded := s.loadAllThrough(ctx, reader, s.scope(threadID), nil)
		seen := map[int64]int{}
		for index, loadedSequence := range loaded.sequences {
			if loaded.forks[index] {
				continue
			}
			seen[loadedSequence]++
			if !reflect.DeepEqual(loaded.parts[index], stored[loadedSequence]) {
				s.t.Fatalf("load %d of %s: the entry %d's parts differ from its stored parts", attempt+1, threadID, loadedSequence)
			}
		}
		for loadedSequence, count := range seen {
			if count != 1 {
				s.t.Fatalf("load %d of %s holds the entry %d %d times", attempt+1, threadID, loadedSequence, count)
			}
		}
		if seen[sequence] != 1 {
			s.t.Fatalf("load %d of %s holds no entry %d", attempt+1, threadID, sequence)
		}
	}
}

func TestEachWriterStoresATextOfAngleBracketsAtTheBytesItsBoundMeasuredAndTheThreadLoadsWholeThroughGRPC(t *testing.T) {
	for _, c := range []struct {
		name     string
		length   int
		exact    int
		overhead int
		write    func(s *rowsSession, text string) string
	}{
		{"an assistant text at its 16 MiB bound", runtimecontrol.RuntimeContextTextJSONMaxBytes - 2, runtimecontrol.RuntimeContextTextJSONMaxBytes - 2 + len(`{"text":"","type":"text"}`), 0,
			func(s *rowsSession, text string) string {
				s.answer(s.mainID, s.openAssistantRequest(), text)
				return s.mainID
			}},
		{"a user text block at its 1,000,000-byte bound", 1_000_000, 0, 256,
			func(s *rowsSession, text string) string {
				input := s.message(text)
				s.acceptByTheRuntime(input)
				content := s.storedRowHolding(input, text)
				reader, ctx := s.overGRPC()
				for attempt := range 2 {
					loaded, err := reader.LoadContext(ctx, &bridgev1.LoadContextRequest{Scope: s.scope(s.mainID)})
					if err != nil || len(loaded.GetInputs()) != 1 || loaded.GetInputs()[0].GetContentJson() != content {
						s.t.Fatalf("load %d before the commit = %d inputs, %v; want the row's stored content byte for byte", attempt+1, len(loaded.GetInputs()), err)
					}
				}
				s.running(s.mainID, input)
				if committed := s.commit(s.mainID, input); committed.GetCommitted() == nil {
					s.t.Fatalf("the message's commit = %v", committed)
				}
				return s.mainID
			}},
		{"a mail at its 2 MiB bound", runtimecontrol.AgentMailContentMaxBytes, 0, 256,
			func(s *rowsSession, text string) string {
				requestID := s.openAssistantRequest()
				childID, _ := s.spawn(requestID, "task_bound_form", "read the mail")
				s.childRun(childID, "started", s.mailRows(childID)[0].InputID)
				s.send(requestID, childID, text)
				mail := s.mailRows(childID)[1].InputID
				s.storedRowHolding(mail, text)
				s.childRun(childID, "done", mail)
				return childID
			}},
		{"a tool input at its 4 MiB bound", runtimecontrol.RuntimeToolInputJSONMaxBytes - len(`{"path":""}`), 0, 1024,
			func(s *rowsSession, text string) string {
				s.call(s.mainID, s.openAssistantRequest(), "call_bound_input", "Read", fmt.Sprintf(`{"path":%q}`, text), "allow")
				return s.mainID
			}},
		{"a tool output at its 512 KiB bound", runtimecontrol.RuntimeToolOutputJSONMaxBytes - len(`{"text":"","truncated":false}`), 0, 1024,
			func(s *rowsSession, text string) string {
				call := s.call(s.mainID, s.openAssistantRequest(), "call_bound_output", "Read", `{"path":"/tmp/example"}`, "allow")
				s.settle(s.mainID, call, text)
				return s.mainID
			}},
	} {
		t.Run(c.name, func(t *testing.T) {
			s := newRowsSession(t)
			s.configure()
			text := strings.Repeat("<", c.length)
			threadID := c.write(s, text)
			sequence, part := s.storedPartHolding(threadID, text)
			if c.exact != 0 && len(part) != c.exact {
				t.Fatalf("the stored part = %d bytes; want %d", len(part), c.exact)
			}
			if c.exact == 0 && (strings.Contains(part, escapedAngle) || len(part)-len(text) > c.overhead) {
				t.Fatalf("the stored part = %d bytes for a text of %d bytes; want the text as bounded and at most %d bytes more", len(part), len(text), c.overhead)
			}
			t.Logf("the entry %d of %s stores a part of %d bytes for a text of %d bytes", sequence, threadID, len(part), len(text))
			s.loadsEveryStoredPartOnce(threadID, sequence)
		})
	}
}

func TestAPartStoredEscapedBeforeLoadsAsStoredAndIsRefusedWhenNoAnswerCanCarryIt(t *testing.T) {
	escape := func(part string) string {
		var value any
		if err := json.Unmarshal([]byte(part), &value); err != nil {
			t.Fatal(err)
		}
		encoded, err := json.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		return string(encoded)
	}
	for _, c := range []struct {
		name   string
		texts  int
		length int
		fits   bool
	}{
		{"parts that travel over consecutive answers", 4, 3_000_000, true},
		{"a part larger than one answer", 1, runtimecontrol.RuntimeContextTextJSONMaxBytes - 2, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			s := newRowsSession(t)
			s.configure()
			requestID := s.openAssistantRequest()
			texts := make([]string, 0, c.texts)
			for index := range c.texts {
				texts = append(texts, strings.Repeat("<", c.length-1)+string(rune('a'+index)))
				s.answer(s.mainID, requestID, texts[index])
			}
			if response := s.end(s.mainID, &bridgev1.WriteRequestEndRequest{ModelRequestId: requestID, FinishReason: "end_turn"}); response.GetCommitted() == nil {
				t.Fatalf("the request's end = %v", response)
			}
			var sequence int64
			if err := s.admin.QueryRowContext(s.ctx, `SELECT sequence FROM session_messages WHERE workspace_id='default' AND session_id=$1 AND model_request_id=$2`,
				s.sessionID, requestID).Scan(&sequence); err != nil {
				t.Fatal(err)
			}
			for index, part := range s.storedParts(sequence) {
				if _, err := s.admin.ExecContext(s.ctx, `UPDATE session_message_parts p SET data_json=$3 FROM session_messages m
					WHERE p.workspace_id=m.workspace_id AND p.message_id=m.message_id AND m.workspace_id='default' AND m.session_id=$1 AND m.model_request_id=$2 AND p.part_index=$4`,
					s.sessionID, requestID, escape(part), index); err != nil {
					t.Fatal(err)
				}
			}
			stored := s.storedParts(sequence)
			if len(stored[0]) != 6*(c.length-1)+1+len(`{"text":"","type":"text"}`) {
				t.Fatalf("the escaped part = %d bytes", len(stored[0]))
			}
			reader, ctx := s.overGRPC()
			if !c.fits {
				for attempt := range 2 {
					loaded, err := reader.LoadContext(ctx, &bridgev1.LoadContextRequest{Scope: s.scope(s.mainID)})
					if err != nil || loaded.GetContinuation() == "" {
						t.Fatalf("cold load %d = continuation %q, %v; want the entry's content left out", attempt+1, loaded.GetContinuation(), err)
					}
					_, err = reader.ReadInputContent(ctx, &bridgev1.ReadInputContentRequest{Scope: s.scope(s.mainID), Continuation: loaded.GetContinuation()})
					if status.Code(err) != codes.ResourceExhausted || status.Convert(err).Message() != "input content does not fit its transport" {
						t.Fatalf("read %d of the part of %d bytes = %v; want Bridge's ResourceExhausted refusal", attempt+1, len(stored[0]), err)
					}
				}
				return
			}
			s.loadsEveryStoredPartOnce(s.mainID, sequence)
			loaded := s.loadAllThrough(ctx, reader, s.scope(s.mainID), nil)
			own, _ := s.assistantEntry(loaded, requestID)
			for index, loadedSequence := range loaded.sequences {
				if loadedSequence != own || loaded.forks[index] {
					continue
				}
				if loaded.spans[index] < 2 {
					t.Fatalf("the escaped entry travels in %d answers; want more than one", loaded.spans[index])
				}
				for part, raw := range loaded.parts[index] {
					var block struct {
						Text string `json:"text"`
					}
					if err := json.Unmarshal([]byte(raw), &block); err != nil || block.Text != texts[part] {
						t.Fatalf("the loaded part %d does not decode to its text: %v", part, err)
					}
				}
			}
			childID := s.forkWith(loaded.sequences)
			for attempt := range 2 {
				child := s.loadAllThrough(ctx, reader, s.scope(childID), nil)
				found := false
				for index, loadedSequence := range child.sequences {
					if loadedSequence == sequence && child.forks[index] {
						found = true
						if !reflect.DeepEqual(child.parts[index], stored) {
							t.Fatalf("the child's load %d: the fork copy's entry %d differs from the parent's stored escaped parts", attempt+1, sequence)
						}
					}
				}
				if !found {
					t.Fatalf("the child's load %d holds no fork copy entry %d", attempt+1, sequence)
				}
			}
		})
	}
}
