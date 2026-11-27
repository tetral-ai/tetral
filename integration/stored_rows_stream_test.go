package integration

import (
	"testing"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/eventstream"
	"github.com/tetral-ai/tetral/internal/workspace"
)

func TestACommittedMessageIsServedAgainWithItsProcessingTime(t *testing.T) {
	s := newRowsSession(t)
	reader := eventstream.NewPostgreSQLReader(dbconnect.NewClientForTesting(s.workloads.OpenWorkload(t, "event_stream", nil)), eventstream.WithPageTokenSecret([]byte("stored-rows-stream-page-secret!!")))
	var position int64
	subscriber := func(eventID string) []eventstream.StreamChange {
		t.Helper()
		changes, err := reader.ListSessionEventChanges(s.ctx, workspace.DefaultID, s.sessionID, position, 100)
		if err != nil {
			t.Fatal(err)
		}
		var served []eventstream.StreamChange
		for _, change := range changes {
			position = change.StreamPosition
			if change.Event.ID == eventID {
				served = append(served, change)
			}
		}
		return served
	}

	inputID := s.message("hello")
	var eventID string
	if err := s.admin.QueryRowContext(s.ctx, `SELECT event_ids_json::jsonb->>0 FROM session_runtime_inbox WHERE workspace_id='default' AND runtime_input_id=$1`, inputID).Scan(&eventID); err != nil {
		t.Fatal(err)
	}
	accepted := subscriber(eventID)
	if len(accepted) != 1 || accepted[0].Event.ProcessedAt != nil {
		t.Fatalf("the stream after the acceptance = %+v; want the event once without a processing time", accepted)
	}
	s.acceptByTheRuntime(inputID)
	s.running(s.mainID, inputID)
	for range 2 {
		if committed := s.commit(s.mainID, inputID); committed.GetCommitted() == nil {
			t.Fatalf("the commit = %v", committed)
		}
	}
	processed := subscriber(eventID)
	if len(processed) != 1 || processed[0].Event.ProcessedAt == nil || processed[0].StreamPosition <= accepted[0].StreamPosition {
		t.Fatalf("the stream after both commits = %+v; want the same event once more at a later position with its processing time", processed)
	}
	listed, err := reader.ListSessionEvents(s.ctx, workspace.DefaultID, s.sessionID, eventstream.ListOptions{Limit: 100})
	if err != nil {
		t.Fatal(err)
	}
	count := 0
	for _, event := range listed.Data {
		if event.ID == eventID {
			count++
		}
	}
	if count != 1 {
		t.Fatalf("the list holds the message %d times; want once", count)
	}
}
