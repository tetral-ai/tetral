package integration

import (
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
)

func TestAnInputThatAnInterruptsCommitCancelledStaysCancelledAndTheNextInputIsCommittedOnce(t *testing.T) {
	s := newRowsSession(t)
	s.openRun(s.mainID, "hello")
	earlier := s.message("the message before the interrupt")
	s.acceptByTheRuntime(earlier)
	interrupt := s.interrupt(s.mainID)
	follower := s.message("the message after the interrupt")

	if response := s.commit(s.mainID, earlier); response.GetBarrierStale() == nil || s.mailbox(earlier) != "accepted" {
		t.Fatalf("the commit of the earlier input while the interrupt waits = %v, row %s; want barrier_stale and the row accepted", response, s.mailbox(earlier))
	}
	processedAt := func() string {
		return s.queryString(`SELECT string_agg((event.processed_at IS NOT NULL)::text, ',') FROM session_runtime_inbox inbox
			JOIN session_events event ON event.workspace_id = inbox.workspace_id AND event.session_id = inbox.session_id
			 AND event.event_id IN (SELECT jsonb_array_elements_text(inbox.event_ids_json::jsonb))
			WHERE inbox.workspace_id='default' AND inbox.session_id=$1 AND inbox.runtime_input_id=$2`, earlier)
	}
	if processed := processedAt(); processed != "false" {
		t.Fatalf("the delivered message's processed_at set before the interrupt's commit = %s; want false for its one event", processed)
	}
	lease := s.deliverInterrupt(interrupt)
	s.commitDeliveredInterrupt(s.mainID, interrupt, lease)
	if got := s.mailbox(earlier) + " " + s.mailbox(interrupt) + " " + s.mailbox(follower); got != "cancelled committed queued" {
		t.Fatalf("the rows after the interrupt's commit = %s", got)
	}
	if processed := processedAt(); processed != "true" {
		t.Fatalf("the cancelled message's processed_at set = %s; want true for its one event", processed)
	}
	entries := s.userEntries(s.mainID)

	_, err := s.bridge.CommitInputs(s.ctx, &bridgev1.CommitInputsRequest{Scope: s.scope(s.mainID), RuntimeInputId: earlier})
	if status.Code(err) != codes.FailedPrecondition || s.mailbox(earlier) != "cancelled" {
		t.Fatalf("the commit of the cancelled input after the interrupt's commit = %v, row %s; want FailedPrecondition and the row cancelled", err, s.mailbox(earlier))
	}

	s.ack(lease)
	s.acceptByTheRuntime(follower)
	committed := s.commit(s.mainID, follower)
	if committed.GetCommitted() == nil {
		t.Fatalf("the follower's commit after its delivery = %v; want committed", committed)
	}
	if repeated := s.commit(s.mainID, follower); !proto.Equal(repeated, committed) {
		t.Fatalf("the repeated commit of the follower = %v; want the stored answer %v", repeated, committed)
	}
	if got := s.inputRows(earlier, follower); got != "[cancelled run=false job=acknowledged][committed run=true job=acknowledged]" {
		t.Fatalf("the rows after the follower's commit = %s", got)
	}
	after := s.userEntries(s.mainID)
	if len(after) != len(entries)+1 || !strings.Contains(after[len(after)-1], "the message after the interrupt") {
		t.Fatalf("the user entries after the follower's commits = %v; want %v and the follower once", after, entries)
	}
	for _, entry := range after {
		if strings.Contains(entry, "the message before the interrupt") {
			t.Fatalf("the user entries = %v; want no entry of the cancelled input", after)
		}
	}
}
