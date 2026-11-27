package integration

import (
	"context"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/tetral-ai/tetral/internal/queue"
	"github.com/tetral-ai/tetral/internal/sessionevent"
	agentruntimev1 "github.com/tetral-ai/tetral/services/agent-runtime/gen/tetral/agent_runtime/v1"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
	jobrunner "github.com/tetral-ai/tetral/services/job-runner"
)

type interruptCommittingRuntime struct {
	*recordingRuntimeCommandSender
	s          *rowsSession
	commitOn   int
	deliveries int
	committed  bool
}

func (r *interruptCommittingRuntime) Interrupt(ctx context.Context, target jobrunner.RuntimePodTarget, request *agentruntimev1.InterruptRequest) (*agentruntimev1.InterruptResponse, error) {
	r.deliveries++
	if r.deliveries == r.commitOn {
		lease := request.GetInterruptLeaseRef()
		response, err := r.s.bridge.CommitInputs(r.s.ctx, &bridgev1.CommitInputsRequest{
			Scope: r.s.scope(request.GetSessionThreadId()), RuntimeInputId: request.GetRuntimeInputId(),
			InterruptLeaseRef: &bridgev1.InterruptLeaseRef{JobId: lease.GetJobId(), LeaseToken: lease.GetLeaseToken(), PartitionKey: lease.GetPartitionKey(), DedupeKey: lease.GetDedupeKey()},
		})
		if err != nil || response.GetCommitted() == nil {
			r.s.t.Errorf("the Runtime's commit of the delivered interrupt = %v, %v", response, err)
		}
		r.committed = true
	}
	return r.recordingRuntimeCommandSender.Interrupt(ctx, target, request)
}

func TestAnInterruptCommittedOnItsLastDeliveryWhoseRunNeverEndsTerminatesTheThread(t *testing.T) {
	s := newRowsSession(t)
	s.openRun(s.mainID, "a long task")
	interrupt := s.accept(sessionevent.IncomingEvent{Type: sessionevent.EventTypeUserInterrupt})[0]
	runtime := s.unavailableRuntime()
	committing := &interruptCommittingRuntime{
		recordingRuntimeCommandSender: &recordingRuntimeCommandSender{err: status.Error(codes.Unavailable, "runtime unavailable")},
		s:                             s, commitOn: queue.DefaultMaxAttempts - 1,
	}
	runtime.recorded.Sender = committing
	dedupe := queue.FormatRuntimeInputDedupeKey("default", s.sessionID, interrupt)
	for deadline := time.Now().Add(time.Minute); s.count(`SELECT count(*) FROM queue_jobs WHERE dedupe_key=$2 AND status IN ('pending','leased') AND $1<>''`, dedupe) != 0; {
		if time.Now().After(deadline) {
			t.Fatalf("the interrupt's job did not end: %s", s.inputRows(interrupt))
		}
		if _, err := acquireAndJoinJobRunnerJobs(s.ctx, runtime.runner, 1); err != nil {
			t.Fatalf("Job Runner on the interrupt's job after %d deliveries: %v", committing.deliveries, err)
		}
	}
	if !committing.committed || committing.deliveries != queue.DefaultMaxAttempts-1 {
		t.Fatalf("the Runtime got %d deliveries and committed %t; want %d and the commit on the last", committing.deliveries, committing.committed, queue.DefaultMaxAttempts-1)
	}
	if got := s.mailbox(interrupt); got != "committed" {
		t.Fatalf("the interrupt's mailbox row = %s; want committed", got)
	}
	if got := s.threadEvents(s.mainID, "session.error"); got != 1 {
		t.Fatalf("the main thread has %d session.error; want one", got)
	}
	if got := s.count(`SELECT count(*) FROM session_threads WHERE workspace_id='default' AND session_id=$1 AND id=$2 AND status='failed' AND run_id IS NULL AND NOT run_interrupted`, s.mainID); got != 1 {
		t.Fatal("the main thread is not failed with its run ended")
	}
	if got := s.count(`SELECT count(*) FROM sessions WHERE workspace_id='default' AND id=$1 AND status='terminated'`); got != 1 {
		t.Fatal("the Session is not terminated")
	}
	if got := s.count(`SELECT count(*) FROM session_runtime_bindings WHERE workspace_id='default' AND session_id=$1`); got != 0 {
		t.Fatalf("the Session has %d bindings after its termination; want none", got)
	}
}
