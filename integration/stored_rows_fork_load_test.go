package integration

import (
	"encoding/json"
	"fmt"
	"reflect"
	"testing"

	"github.com/tetral-ai/tetral/internal/id"
	"github.com/tetral-ai/tetral/internal/sessionevent"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
)

func (s *rowsSession) forkWith(sequences []int64) string {
	s.t.Helper()
	requestID := id.New("mreq_")
	s.start(s.mainID, requestID, s.through(s.mainID))
	toolUseEventID := s.call(s.mainID, requestID, id.New("call_"), "spawn_agent", `{"task_name":"forked","prompt":"continue"}`, "allow")
	created, err := s.bridge.CreateSubagentThread(s.ctx, &bridgev1.CreateSubagentThreadRequest{
		Scope: s.scope(s.mainID), SourceToolUseEventId: toolUseEventID, TaskName: "forked", AgentType: "worker",
		InitialPrompt: "continue", ParentMessageSequences: sequences,
	})
	if err != nil || created.GetCommitted().GetChildThreadId() == "" {
		s.t.Fatalf("the fork of %d entries = %v, %v", len(sequences), created, err)
	}
	s.settle(s.mainID, toolUseEventID, "spawned")
	if response := s.end(s.mainID, &bridgev1.WriteRequestEndRequest{ModelRequestId: requestID, FinishReason: "tool_calls"}); response.GetCommitted() == nil {
		s.t.Fatalf("the end of the request that forks = %v", response)
	}
	return created.GetCommitted().GetChildThreadId()
}

func (s *rowsSession) storedForkCopy(childID string) ([]int64, [][]string) {
	s.t.Helper()
	var entriesJSON string
	if err := s.admin.QueryRowContext(s.ctx, `SELECT entries_json FROM session_thread_context_prefixes
		WHERE workspace_id='default' AND session_id=$1 AND child_thread_id=$2`, s.sessionID, childID).Scan(&entriesJSON); err != nil {
		s.t.Fatal(err)
	}
	var stored []struct {
		MessageSequence int64             `json:"messageSequence"`
		Parts           []json.RawMessage `json:"parts"`
	}
	if err := json.Unmarshal([]byte(entriesJSON), &stored); err != nil {
		s.t.Fatal(err)
	}
	sequences := make([]int64, 0, len(stored))
	parts := make([][]string, 0, len(stored))
	for _, entry := range stored {
		sequences = append(sequences, entry.MessageSequence)
		entryParts := make([]string, 0, len(entry.Parts))
		for _, part := range entry.Parts {
			entryParts = append(entryParts, string(part))
		}
		parts = append(parts, entryParts)
	}
	return sequences, parts
}

func (s *rowsSession) storedOwnEntries(threadID string) ([]int64, [][]string) {
	s.t.Helper()
	rows, err := s.admin.QueryContext(s.ctx, `SELECT m.sequence, COALESCE((SELECT json_agg(p.data_json ORDER BY p.part_index)::text
		FROM session_message_parts p WHERE p.workspace_id = m.workspace_id AND p.message_id = m.message_id), '[]')
		FROM session_messages m WHERE m.workspace_id='default' AND m.session_id=$1 AND m.session_thread_id=$2 ORDER BY m.sequence`, s.sessionID, threadID)
	if err != nil {
		s.t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	var sequences []int64
	var parts [][]string
	for rows.Next() {
		var sequence int64
		var partsJSON string
		if err := rows.Scan(&sequence, &partsJSON); err != nil {
			s.t.Fatal(err)
		}
		var entryParts []string
		if err := json.Unmarshal([]byte(partsJSON), &entryParts); err != nil {
			s.t.Fatal(err)
		}
		sequences = append(sequences, sequence)
		parts = append(parts, entryParts)
	}
	if err := rows.Err(); err != nil {
		s.t.Fatal(err)
	}
	return sequences, parts
}

func TestAForkCopyLargerThanOneAnswerLoadsEachInheritedEntryOnceBeforeTheChildsOwnEntries(t *testing.T) {
	for _, c := range []struct {
		name    string
		batches int
		entries int
		paged   bool
	}{
		{"a fork copy that fits one answer", 1, 23, false},
		{"a fork copy of a compacted parent larger than one answer", 3, 70, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			s := newRowsSession(t)
			s.configure()
			var retained []int64
			for batch := range c.batches {
				events := make([]sessionevent.IncomingEvent, 0, 23)
				for message := range 23 {
					events = append(events, sessionevent.IncomingEvent{Type: sessionevent.EventTypeUserMessage, Content: []sessionevent.ContentBlock{{Type: "text", Text: largeText(batch*23 + message)}}})
				}
				input := s.accept(events...)[0]
				s.acceptByTheRuntime(input)
				if batch == 0 {
					s.running(s.mainID, input)
				}
				if committed := s.commit(s.mainID, input); committed.GetCommitted() == nil {
					t.Fatalf("the commit of batch %d = %v", batch, committed)
				}
				if batch == 1 {
					for _, entry := range s.load(s.mainID).GetEntries() {
						retained = append(retained, entry.GetSequence())
					}
					s.compact(id.New("mreq_"))
				}
			}
			sequences := append([]int64{}, retained...)
			for _, entry := range s.load(s.mainID).GetEntries() {
				sequences = append(sequences, entry.GetSequence())
			}
			if len(sequences) != c.entries {
				t.Fatalf("the parent's entries to fork = %d; want %d", len(sequences), c.entries)
			}
			childID := s.forkWith(sequences)
			mail := s.queuedInputs(childID)[0]
			s.acceptByTheRuntime(mail)
			s.running(childID, mail)
			if committed := s.commit(childID, mail); committed.GetCommitted() == nil {
				t.Fatalf("the child's commit of its opening input = %v", committed)
			}
			if c.paged {
				lost := s.scope(childID)
				held, err := s.bridge.LoadContext(s.ctx, &bridgev1.LoadContextRequest{Scope: lost})
				if err != nil || held.GetContinuation() == "" {
					t.Fatalf("the load before the rebind = continuation %q, %v; want one", held.GetContinuation(), err)
				}
				s.unbind()
				s.startNewPod()
				for s.count(`SELECT count(*) FROM queue_jobs WHERE kind='runtime_recovery' AND status='pending' AND payload_json::jsonb->>'session_id'=$1`) > 0 {
					leased := s.leaseRecovery()
					s.prepare(leased)
					s.ack(leased)
				}
				if s.scope(childID).GetBinding().GetBindingId() == lost.GetBinding().GetBindingId() {
					t.Fatalf("the Session is still bound to %s", lost.GetBinding().GetBindingId())
				}
				stale, err := s.bridge.ReadInputContent(s.ctx, &bridgev1.ReadInputContentRequest{Scope: lost, Continuation: held.GetContinuation()})
				if err != nil || stale.GetStale() == nil {
					t.Fatalf("the lost binding's next read of the fork copy = %v, %v; want stale", stale, err)
				}

				requestID := id.New("mreq_")
				s.start(s.mainID, requestID, s.through(s.mainID))
				for index := range c.entries {
					s.settle(s.mainID, s.send(requestID, childID, fmt.Sprintf("mail %d", index)), "sent")
				}
				if response := s.end(s.mainID, &bridgev1.WriteRequestEndRequest{ModelRequestId: requestID, FinishReason: "tool_calls"}); response.GetCommitted() == nil {
					t.Fatalf("the end of the request that mails the child = %v", response)
				}
				var mails []string
				if err := json.Unmarshal([]byte(s.queryString(`SELECT COALESCE(json_agg(runtime_input_id ORDER BY accept_order), '[]')::text FROM session_runtime_inbox
					WHERE workspace_id='default' AND session_id=$1 AND session_thread_id=$2 AND input_kind='agent_mail' AND status='delivering'`, childID)), &mails); err != nil || len(mails) != c.entries {
					t.Fatalf("the child's delivered mail = %v, %v; want %d", mails, err, c.entries)
				}
				for _, mail := range mails {
					if committed := s.commit(childID, mail); committed.GetCommitted() == nil {
						t.Fatalf("the child's commit of %s = %v", mail, committed)
					}
				}
			}

			forkSequences, forkParts := s.storedForkCopy(childID)
			ownSequences, ownParts := s.storedOwnEntries(childID)
			if !reflect.DeepEqual(forkSequences, sequences) || len(ownSequences) == 0 || ownSequences[0] != forkSequences[0] {
				t.Fatalf("the stored fork copy %v and own entries %v; want the forked sequences and an own entry that shares the first one", forkSequences, ownSequences)
			}
			wantSequences := append(append([]int64{}, forkSequences...), ownSequences...)
			wantParts := append(append([][]string{}, forkParts...), ownParts...)
			wantForks := make([]bool, 0, len(wantSequences))
			for range forkSequences {
				wantForks = append(wantForks, true)
			}
			for range ownSequences {
				wantForks = append(wantForks, false)
			}

			scope := s.scope(childID)
			var loads []loadedContents
			for attempt := range 2 {
				got := s.loadAll(scope, nil)
				if !reflect.DeepEqual(got.sequences, wantSequences) || !reflect.DeepEqual(got.forks, wantForks) {
					t.Fatalf("load %d: entries %v (fork copy %v); want %v (fork copy %v)", attempt+1, got.sequences, got.forks, wantSequences, wantForks)
				}
				if !reflect.DeepEqual(got.parts, wantParts) {
					t.Fatalf("load %d: the entries' parts differ from the stored fork copy and own entries", attempt+1)
				}
				inherited := 0
				for _, text := range got.entries {
					if inherited < 23*c.batches && text == largeText(inherited) {
						inherited++
					}
				}
				if inherited != 23*c.batches {
					t.Fatalf("load %d: %d of the parent's %d messages arrive in order", attempt+1, inherited, 23*c.batches)
				}
				if paged := len(got.sizes) > 1; paged != c.paged {
					t.Fatalf("load %d answers %v; want paged %t", attempt+1, got.sizes, c.paged)
				}
				if c.paged {
					forkInPage := map[[2]int64]bool{}
					shared := 0
					for index, sequence := range got.sequences {
						if got.answers[index] > 0 && got.forks[index] {
							forkInPage[[2]int64{int64(got.answers[index]), sequence}] = true
						}
					}
					for index, sequence := range got.sequences {
						if got.answers[index] > 0 && !got.forks[index] && forkInPage[[2]int64{int64(got.answers[index]), sequence}] {
							shared++
						}
					}
					if shared == 0 {
						t.Fatalf("load %d: no page holds a fork entry and an own entry of the same sequence", attempt+1)
					}
				}
				t.Logf("load %d answers: %v", attempt+1, got.sizes)
				loads = append(loads, got)
			}
			if !reflect.DeepEqual(loads[0], loads[1]) {
				t.Fatal("the second load differs from the first")
			}
		})
	}
}
