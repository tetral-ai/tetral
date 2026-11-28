package integration

import (
	"context"
	"reflect"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/id"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/sessionevent"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
)

type loadedEntryFields struct {
	Sequence       int64
	Kind           string
	Source         string
	InputKey       string
	ModelRequestID string
	ContentBytes   int64
	Parts          []string
}

func (s *rowsSession) loadedEntryFields(scope *bridgev1.RuntimeScope, forkCopy bool) []loadedEntryFields {
	s.t.Helper()
	loaded, err := s.bridge.LoadContext(s.ctx, &bridgev1.LoadContextRequest{Scope: scope})
	if err != nil {
		s.t.Fatalf("the cold load: %v", err)
	}
	all := s.loadAll(scope, nil)
	parts := map[int64][]string{}
	for index, sequence := range all.sequences {
		if all.forks[index] == forkCopy {
			parts[sequence] = all.parts[index]
		}
	}
	entries := loaded.GetEntries()
	if forkCopy {
		entries = loaded.GetForkCopy().GetEntries()
	}
	fields := make([]loadedEntryFields, 0, len(entries))
	for _, entry := range entries {
		fields = append(fields, loadedEntryFields{Sequence: entry.GetSequence(), Kind: entry.GetKind(), Source: entry.GetSource(), InputKey: entry.GetInputKey(),
			ModelRequestID: entry.GetModelRequestId(), ContentBytes: entry.GetContentBytes(), Parts: parts[entry.GetSequence()]})
	}
	return fields
}

func TestAForkCopyCarriesEachInheritedEntryWithTheFieldsOfTheParentsLoad(t *testing.T) {
	for _, c := range []struct {
		name    string
		batches int
		paged   bool
	}{
		{"a fork copy that fits one answer", 0, false},
		{"a fork copy larger than one answer", 3, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			s := newRowsSession(t)
			s.configure()
			opener := s.message("hello")
			s.acceptByTheRuntime(opener)
			s.running(s.mainID, opener)
			if committed := s.commit(s.mainID, opener); committed.GetCommitted() == nil {
				t.Fatalf("the opener's commit = %v", committed)
			}
			answered := func(text string) {
				requestID := id.New("mreq_")
				s.start(s.mainID, requestID, s.through(s.mainID))
				s.answer(s.mainID, requestID, text)
				if response := s.end(s.mainID, &bridgev1.WriteRequestEndRequest{ModelRequestId: requestID, FinishReason: "end_turn"}); response.GetCommitted() == nil {
					t.Fatalf("the end of %s = %v", requestID, response)
				}
			}
			answered("the first answer")
			s.compactSaying(id.New("mreq_"), "a summary")
			next := s.message("after the summary")
			s.acceptByTheRuntime(next)
			if committed := s.commit(s.mainID, next); committed.GetCommitted() == nil {
				t.Fatalf("the second message's commit = %v", committed)
			}
			answered("the second answer")
			if err := dbconnect.NewClientForTesting(s.workloads.DB).WithWorkspaceTx(s.ctx, "default", "test.fork_fields_notification", func(tx *dbconnect.Tx) error {
				_, _, err := runtimecontrol.InsertHistoryEntryTx(context.Background(), tx, runtimecontrol.HistoryEntry{Scope: s.scope(s.mainID), Kind: "runtime_notification",
					InputKey: "task_notification:task_fork_fields", Parts: []map[string]any{runtimecontrol.TextPart(`{"status":"success"}`)}, Now: time.Now().UTC()})
				return err
			}); err != nil {
				t.Fatalf("the notification entry: %v", err)
			}
			for batch := range c.batches {
				events := make([]sessionevent.IncomingEvent, 0, 23)
				for message := range 23 {
					events = append(events, sessionevent.IncomingEvent{Type: sessionevent.EventTypeUserMessage, Content: []sessionevent.ContentBlock{{Type: "text", Text: largeText(batch*23 + message)}}})
				}
				input := s.accept(events...)[0]
				s.acceptByTheRuntime(input)
				if committed := s.commit(s.mainID, input); committed.GetCommitted() == nil {
					t.Fatalf("the commit of batch %d = %v", batch, committed)
				}
			}

			parent := s.loadedEntryFields(s.scope(s.mainID), false)
			kinds := map[string]int{}
			sequences := make([]int64, 0, len(parent))
			for _, entry := range parent {
				kinds[entry.Kind]++
				if entry.Kind == "assistant" && entry.ModelRequestID == "" {
					t.Fatalf("the parent's assistant entry %d has no model request", entry.Sequence)
				}
				sequences = append(sequences, entry.Sequence)
			}
			if kinds["compaction"] != 1 || kinds["user"] == 0 || kinds["assistant"] != 1 || kinds["runtime_notification"] != 1 {
				t.Fatalf("the parent's entries by kind = %v; want one compaction, a user entry, one assistant and one runtime_notification", kinds)
			}

			childID := s.forkWith(sequences)
			for attempt := range 2 {
				all := s.loadAll(s.scope(childID), nil)
				if paged := len(all.sizes) > 1; paged != c.paged {
					t.Fatalf("load %d of the child answers %v; want paged %t", attempt+1, all.sizes, c.paged)
				}
				if got := s.loadedEntryFields(s.scope(childID), true); !reflect.DeepEqual(got, parent) {
					t.Fatalf("load %d: the child's fork copy differs from the parent's load:\n got  %+v\n want %+v", attempt+1, withoutParts(got), withoutParts(parent))
				}
			}
		})
	}
}

func withoutParts(entries []loadedEntryFields) []loadedEntryFields {
	out := make([]loadedEntryFields, 0, len(entries))
	for _, entry := range entries {
		entry.Parts = []string{string(rune('0' + len(entry.Parts)))}
		out = append(out, entry)
	}
	return out
}
