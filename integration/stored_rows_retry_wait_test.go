package integration

import (
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/id"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
)

func (s *rowsSession) retryWait(threadID string) (time.Duration, time.Time) {
	s.t.Helper()
	var waitMicros int64
	var retryAt time.Time
	if err := s.admin.QueryRowContext(s.ctx, `SELECT (EXTRACT(EPOCH FROM retry_at - last_active_at) * 1000000)::bigint, retry_at FROM session_threads
		WHERE workspace_id='default' AND session_id=$1 AND id=$2 AND status='rescheduling'`, s.sessionID, threadID).Scan(&waitMicros, &retryAt); err != nil {
		s.t.Fatal(err)
	}
	return time.Duration(waitMicros) * time.Microsecond, retryAt
}

func TestTheWaitBeforeARetryIsTheProvidersTimeOrTheDoubledDelayAndAtMostTwoMinutes(t *testing.T) {
	s := newRowsSession(t)
	s.openRun(s.mainID, "hello")
	for _, end := range []struct {
		attempt   int32
		backoffMs int64
		want      time.Duration
	}{
		{attempt: 1, backoffMs: 3_000, want: 3 * time.Second},
		{attempt: 2, backoffMs: 600_000, want: 120 * time.Second},
	} {
		requestID := id.New("mreq_")
		s.start(s.mainID, requestID, s.through(s.mainID))
		response := s.end(s.mainID, &bridgev1.WriteRequestEndRequest{ModelRequestId: requestID, FinishReason: "error", IsError: true, ErrorKind: "provider_error",
			Reschedule: &bridgev1.RequestEndReschedule{Attempt: end.attempt, Deadline: time.Now().Add(time.Hour).UTC().Format(time.RFC3339Nano), BackoffMs: end.backoffMs}})
		if response.GetCommitted().GetRescheduled() == nil {
			t.Fatalf("the end of attempt %d with a retry after %d ms = %v; want rescheduled", end.attempt, end.backoffMs, response)
		}
		wait, retryAt := s.retryWait(s.mainID)
		if wait != end.want {
			t.Fatalf("the wait after attempt %d with a retry after %d ms = %s; want %s", end.attempt, end.backoffMs, wait, end.want)
		}
		loaded, err := time.Parse(time.RFC3339Nano, s.load(s.mainID).GetThread().GetRetryAt())
		if err != nil || !loaded.Equal(retryAt) {
			t.Fatalf("the cold load's retry_at after attempt %d = %s, %v; want the stored %s", end.attempt, s.load(s.mainID).GetThread().GetRetryAt(), err, retryAt)
		}
	}

	s.start(s.mainID, id.New("mreq_"), s.through(s.mainID))
	s.repairTheRuntime()
	if row := s.threadRow(s.mainID); row.Attempts != "3/0" {
		t.Fatalf("the thread after the repair of the third attempt = %+v; want three attempts counted", row)
	}
	if wait, _ := s.retryWait(s.mainID); wait != 4*time.Second {
		t.Fatalf("the wait after the repair of the third attempt = %s; want 4s, one second doubled for each of the two earlier attempts", wait)
	}
}
