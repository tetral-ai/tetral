package runtimeapistore

import (
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

func TestARescheduledRequestEndWaitsTheSmallestOfItsBackoffItsDeadlineAndTwoMinutes(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 8, 19, 12, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name      string
		backoffMs int64
		deadline  time.Time
		want      time.Duration
	}{
		{name: "the backoff before the deadline", backoffMs: 3_000, deadline: now.Add(time.Minute), want: 3 * time.Second},
		{name: "the deadline before the backoff", backoffMs: 30_000, deadline: now.Add(5 * time.Second), want: 5 * time.Second},
		{name: "a backoff over two minutes", backoffMs: 600_000, deadline: now.Add(time.Hour), want: 120 * time.Second},
		{name: "a backoff too large for a duration", backoffMs: 1 << 62, deadline: now.Add(time.Hour), want: 120 * time.Second},
		{name: "a deadline already passed", backoffMs: 3_000, deadline: now.Add(-time.Second), want: 0},
		{name: "no backoff", backoffMs: 0, deadline: now.Add(time.Minute), want: 0},
	} {
		request := &agentcontrollerv1.WriteRequestEndRequest{IsError: true, Reschedule: &agentcontrollerv1.RequestEndReschedule{
			Attempt: 1, BackoffMs: tc.backoffMs, Deadline: tc.deadline.Format(time.RFC3339Nano)}}
		normalized, err := normalizeRequestEndReschedule(request, runtimecontrol.RequestKindAgentProviderRequest)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if got := effectiveRequestEndRescheduleDeadline(now, normalized).Sub(now); got != tc.want {
			t.Errorf("%s: wait = %s; want %s", tc.name, got, tc.want)
		}
	}
}
