package integration

import (
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/id"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
)

func TestAColdLoadTakesTheLatestEndedRequestsOnlyFromAfterTheLatestCompaction(t *testing.T) {
	s := newRowsSession(t)
	s.openRun(s.mainID, "hello")
	latest := func(label, ended, completed string) {
		t.Helper()
		loaded := s.load(s.mainID)
		if got := loaded.GetLatestEndedRequest().GetModelRequestId(); got != ended {
			t.Fatalf("%s: the latest ended request = %q; want %q", label, got, ended)
		}
		if got := loaded.GetLatestCompletedRequest().GetModelRequestId(); got != completed {
			t.Fatalf("%s: the latest completed request = %q; want %q", label, got, completed)
		}
	}
	complete := func(text string) string {
		t.Helper()
		requestID := id.New("mreq_")
		s.start(s.mainID, requestID, s.through(s.mainID))
		s.answer(s.mainID, requestID, text)
		if response := s.end(s.mainID, &bridgev1.WriteRequestEndRequest{ModelRequestId: requestID, FinishReason: "end_turn"}); response.GetCommitted() == nil {
			t.Fatalf("the end of %s = %v", requestID, response)
		}
		return requestID
	}

	completedBefore := complete("one")
	failedBefore := id.New("mreq_")
	s.start(s.mainID, failedBefore, s.through(s.mainID))
	if response := s.end(s.mainID, &bridgev1.WriteRequestEndRequest{ModelRequestId: failedBefore, FinishReason: "error", IsError: true, ErrorKind: "provider_error",
		Reschedule: &bridgev1.RequestEndReschedule{Attempt: 1, Deadline: time.Now().Add(time.Minute).UTC().Format(time.RFC3339Nano), BackoffMs: 1}}); response.GetCommitted().GetRescheduled() == nil {
		t.Fatalf("the failed end with a retry = %v", response)
	}
	latest("before the compaction", failedBefore, completedBefore)

	s.compact(id.New("mreq_"))
	latest("after the compaction", "", "")

	failedAfter := id.New("mreq_")
	s.start(s.mainID, failedAfter, s.through(s.mainID))
	if response := s.end(s.mainID, &bridgev1.WriteRequestEndRequest{ModelRequestId: failedAfter, FinishReason: "error", IsError: true, ErrorKind: "provider_error",
		Reschedule: &bridgev1.RequestEndReschedule{Attempt: 2, Deadline: time.Now().Add(time.Minute).UTC().Format(time.RFC3339Nano), BackoffMs: 1}}); response.GetCommitted().GetRescheduled() == nil {
		t.Fatalf("the failed end after the compaction = %v", response)
	}
	latest("after a failed request that follows the compaction", failedAfter, "")

	completedAfter := complete("two")
	latest("after a completed request that follows the compaction", completedAfter, completedAfter)
}
