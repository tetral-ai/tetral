package integration

import (
	"fmt"
	"reflect"
	"strings"
	"testing"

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

func (s *rowsSession) loadsTheForkCopyAsStored(childID string, sequences []int64, parts [][]string) {
	s.t.Helper()
	reader, ctx := s.overGRPC()
	for attempt := range 2 {
		loaded := s.loadAllThrough(ctx, reader, s.scope(childID), nil)
		var forkSequences []int64
		var forkParts [][]string
		for index, loadedSequence := range loaded.sequences {
			if loaded.forks[index] {
				forkSequences = append(forkSequences, loadedSequence)
				forkParts = append(forkParts, loaded.parts[index])
			}
		}
		if !reflect.DeepEqual(forkSequences, sequences) || !reflect.DeepEqual(forkParts, parts) {
			s.t.Fatalf("load %d of %s: the fork copy holds the entries %v; want the parent's entries %v at their stored bytes", attempt+1, childID, forkSequences, sequences)
		}
	}
}

func TestAForkCopyHoldsEachInheritedPartAtTheBytesOfTheParentsStoredPartAcrossARestartAndARebinding(t *testing.T) {
	s := newRowsSession(t)
	s.configure()
	requestID := s.openAssistantRequest()
	text := strings.Repeat("<", runtimecontrol.RuntimeContextTextJSONMaxBytes-2)
	s.answer(s.mainID, requestID, text)
	if response := s.end(s.mainID, &bridgev1.WriteRequestEndRequest{ModelRequestId: requestID, FinishReason: "end_turn"}); response.GetCommitted() == nil {
		t.Fatalf("the request's end = %v", response)
	}
	sequence, part := s.storedPartHolding(s.mainID, text)
	if len(part) != len(text)+len(`{"text":"","type":"text"}`) {
		t.Fatalf("the parent's stored part = %d bytes", len(part))
	}
	parentSequences, parentParts := s.storedOwnEntries(s.mainID)
	s.loadsEveryStoredPartOnce(s.mainID, sequence)

	childID := s.forkWith(parentSequences)
	forkSequences, forkParts := s.storedForkCopy(childID)
	if !reflect.DeepEqual(forkSequences, parentSequences) || !reflect.DeepEqual(forkParts, parentParts) {
		for index := range forkParts {
			for partIndex := range forkParts[index] {
				t.Logf("the fork copy's entry %d part %d = %d bytes", forkSequences[index], partIndex, len(forkParts[index][partIndex]))
			}
		}
		t.Fatalf("the stored fork copy holds the entries %v; want the parent's entries %v at the bytes of their stored parts", forkSequences, parentSequences)
	}
	t.Logf("the parent's entry %d stores a part of %d bytes; the fork copy of %s stores %s bytes and the same part", sequence, len(part), childID,
		s.queryString(`SELECT octet_length(entries_json)::text FROM session_thread_context_prefixes WHERE workspace_id='default' AND session_id=$1 AND child_thread_id=$2`, childID))
	mail := s.queuedInputs(childID)[0]
	s.acceptByTheRuntime(mail)
	s.running(childID, mail)
	if committed := s.commit(childID, mail); committed.GetCommitted() == nil {
		t.Fatalf("the child's commit of its opening input = %v", committed)
	}

	s.loadsEveryStoredPartOnce(s.mainID, sequence)
	s.loadsTheForkCopyAsStored(childID, parentSequences, parentParts)

	lost := s.scope(s.mainID).GetBinding().GetBindingId()
	s.unbind()
	s.startNewRuntime()
	for s.count(`SELECT count(*) FROM queue_jobs WHERE kind='runtime_recovery' AND status='pending' AND payload_json::jsonb->>'session_id'=$1`) > 0 {
		leased := s.leaseRecovery()
		s.prepare(leased)
		s.ack(leased)
	}
	if s.scope(s.mainID).GetBinding().GetBindingId() == lost {
		t.Fatalf("the Session is still bound to %s", lost)
	}
	s.loadsEveryStoredPartOnce(s.mainID, sequence)
	s.loadsTheForkCopyAsStored(childID, parentSequences, parentParts)
}
