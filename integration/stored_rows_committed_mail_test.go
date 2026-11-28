package integration

import (
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/queue"
	"github.com/tetral-ai/tetral/internal/workspace"
	agentruntimev1 "github.com/tetral-ai/tetral/services/agent-runtime/gen/tetral/agent_runtime/v1"
)

func TestACommittedMailStaysCommittedWhateverItsJobDoesAfterwards(t *testing.T) {
	t.Run("the Runtime commits it before Job Runner records its acceptance", func(t *testing.T) {
		s := newRowsSession(t)
		s.openRun(s.mainID, "delegate")
		child := s.child()
		mail := s.queuedInputs(child)[0]
		leased := s.leaseInput(mail)
		job := s.runtimeJob(leased)
		plan := s.prepare(leased)
		s.running(child, mail)
		if committed := s.commit(child, mail); committed.GetCommitted() == nil {
			t.Fatalf("the child's commit of its opening mail = %v", committed)
		}
		requireACommandTheSenderSends(t, plan)
		settled, err := s.runner.MarkRuntimeInputAccepted(s.ctx, job, plan.AttemptedBinding)
		if err != nil {
			t.Fatalf("Job Runner's record of the acceptance: %v", err)
		}
		if got := s.mailbox(mail); got != "committed" {
			t.Fatalf("the mail's row after the late acceptance = %s; want committed", got)
		}
		if !settled {
			s.ack(leased)
		}
		if got := s.mailbox(mail); got != "committed" {
			t.Fatalf("the mail's row after its job's end = %s; want committed", got)
		}
	})

	t.Run("its job's lease runs out after the commit", func(t *testing.T) {
		s := newRowsSession(t)
		s.openRun(s.mainID, "delegate")
		child := s.child()
		mail := s.queuedInputs(child)[0]
		leased := s.leaseInput(mail)
		job := s.runtimeJob(leased)
		plan := s.prepare(leased)
		requireACommandTheSenderSends(t, plan)
		if _, err := s.runner.MarkRuntimeInputAccepted(s.ctx, job, plan.AttemptedBinding); err != nil {
			t.Fatalf("Job Runner's record of the acceptance: %v", err)
		}
		s.running(child, mail)
		if committed := s.commit(child, mail); committed.GetCommitted() == nil {
			t.Fatalf("the child's commit of its opening mail = %v", committed)
		}
		s.exec(`UPDATE queue_jobs SET leased_until = clock_timestamp() - interval '1 second' WHERE workspace_id='default' AND id=$1`, leased.ID)
		if reclaimed, err := s.queue.ReclaimExpiredLeases(s.ctx, queue.ReclaimExpiredLeasesRequest{WorkspaceID: workspace.DefaultID}); err != nil || reclaimed != 1 {
			t.Fatalf("the Queue's reclaim of the lease = %d, %v; want one", reclaimed, err)
		}

		runtime := s.unavailableRuntime()
		for deadline := time.Now().Add(time.Minute); s.count(`SELECT count(*) FROM queue_jobs WHERE workspace_id='default' AND id=$2 AND status IN ('pending','leased') AND $1<>''`, leased.ID) > 0; {
			if time.Now().After(deadline) {
				t.Fatalf("the mail's job did not end: %s", s.inputRows(mail))
			}
			if _, err := acquireAndJoinJobRunnerJobs(s.ctx, runtime.runner, 1); err != nil {
				t.Fatalf("Job Runner: %v", err)
			}
		}
		if got := s.count(`SELECT count(*) FROM queue_jobs WHERE workspace_id='default' AND id=$2 AND status='acknowledged' AND $1<>''`, leased.ID); got != 1 {
			t.Fatalf("the mail's job after the lease ran out: %s; want acknowledged", s.inputRows(mail))
		}
		for _, request := range runtime.sender.requests {
			if accept, ok := request.(*agentruntimev1.AcceptInputRequest); ok && accept.GetRuntimeInputId() == mail {
				t.Fatalf("Job Runner delivered the committed mail again: %v", accept)
			}
		}
		if got := s.mailbox(mail); got != "committed" {
			t.Fatalf("the mail's row = %s; want committed", got)
		}
		if row := s.threadRow(child); row.Status == "failed" || s.threadEvents(child, "session.error") != 0 {
			t.Fatalf("the child after its mail's job = %+v with %d errors; want it untouched", row, s.threadEvents(child, "session.error"))
		}
	})
}
