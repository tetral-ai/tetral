package integration

import (
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/agent"
	"github.com/tetral-ai/tetral/internal/queue"
	"github.com/tetral-ai/tetral/internal/session"
	"github.com/tetral-ai/tetral/internal/workspace"
	jobrunner "github.com/tetral-ai/tetral/services/job-runner"
)

type heldAnswer struct {
	kind    string
	entered chan struct{}
	release chan struct{}
}

func (s *rowsSession) holdAnswersOf(runtime *fakeRuntime, kind string, holds int) []*heldAnswer {
	s.t.Helper()
	held := make([]*heldAnswer, holds)
	for index := range held {
		held[index] = &heldAnswer{kind: kind, entered: make(chan struct{}), release: make(chan struct{})}
	}
	next := make(chan *heldAnswer, holds)
	for _, answer := range held {
		next <- answer
	}
	runtime.mu.Lock()
	runtime.gate = func(got string) {
		if got != kind {
			return
		}
		select {
		case answer := <-next:
			close(answer.entered)
			<-answer.release
		default:
		}
	}
	runtime.mu.Unlock()
	return held
}

func (h *heldAnswer) wait(t *testing.T) {
	t.Helper()
	select {
	case <-h.entered:
	case <-time.After(time.Minute):
		t.Fatalf("no %s request reached the Runtime", h.kind)
	}
}

func (s *rowsSession) takeOverLease(first *queue.Job, lease func() *queue.Job) *queue.Job {
	s.t.Helper()
	s.exec(`UPDATE queue_jobs SET leased_until=clock_timestamp()-interval '1 second' WHERE workspace_id='default' AND id=$1`, first.ID)
	if reclaimed, err := s.queue.ReclaimExpiredLeases(s.ctx, queue.ReclaimExpiredLeasesRequest{WorkspaceID: workspace.DefaultID, Kind: first.Kind, Limit: 10}); err != nil || reclaimed != 1 {
		s.t.Fatalf("the reclaim of the first worker's lease = %d, %v", reclaimed, err)
	}
	second := lease()
	if second.ID != first.ID || second.LeaseToken == first.LeaseToken {
		s.t.Fatalf("the second worker leased %s with the first worker's token %t; want the same job under a new lease", second.ID, second.LeaseToken == first.LeaseToken)
	}
	return second
}

type guardedRows struct {
	bindings int
	row      string
	claim    string
	job      string
}

func (s *rowsSession) guardedRows(inputID string, job *queue.Job) guardedRows {
	s.t.Helper()
	out := guardedRows{
		bindings: s.count(`SELECT count(*) FROM session_runtime_bindings WHERE workspace_id='default' AND session_id=$1`),
		claim:    s.queryString(`SELECT COALESCE(cleanup_job_id, '-') || ' ' || (cleanup_claimed_at IS NOT NULL)::text FROM session_runtime_status WHERE workspace_id='default' AND session_id=$1`),
		job:      s.queryString(`SELECT status || ' ' || COALESCE(lease_token, '-') FROM queue_jobs WHERE workspace_id='default' AND id=$2 AND payload_json::jsonb->>'session_id'=$1`, job.ID),
	}
	if inputID != "" {
		out.row = s.mailbox(inputID)
	}
	return out
}

func (s *rowsSession) changeTools(name string) {
	s.t.Helper()
	tools := agent.RawArray{json.RawMessage(`{"type":"tetral_agent_toolset"}`), json.RawMessage(fmt.Sprintf(`{"type":"custom","name":%q,"description":"looks something up","input_schema":{"type":"object"}}`, name))}
	if _, err := s.sessions.Update(s.ctx, workspace.DefaultID, s.sessionID, session.UpdateRequest{ToolsPatch: &tools}); err != nil {
		s.t.Fatalf("the API changes the Session's tools: %v", err)
	}
}

func (s *rowsSession) leaseConfig() *queue.Job {
	s.t.Helper()
	partition := queue.FormatSessionPartitionKey(workspace.DefaultID, s.sessionID)
	return s.leaseJob("the configuration's delivery", func(job *queue.Job) bool {
		return job.Kind == queue.KindRuntimeConfigUpdate && job.PartitionKey == partition
	})
}

func (s *rowsSession) leaseDeleteCleanup() *queue.Job {
	s.t.Helper()
	partition := queue.FormatSessionPartitionKey(workspace.DefaultID, s.sessionID)
	return s.leaseJob("the deleted Session's cleanup", func(job *queue.Job) bool {
		return job.Kind == queue.KindSessionDeleteCleanup && job.PartitionKey == partition
	})
}

type leaseGuardCase struct {
	name     string
	set      func(s *rowsSession) (inputID string, lease func() *queue.Job)
	requests int
	kind     string
	ended    guardedRows
}

func TestAWorkerWhoseLeaseIsGonePreparesNothingAndTheHoldersDeliveryEndsAsWithNoFormerWorker(t *testing.T) {
	cases := []leaseGuardCase{
		{name: "a message of an unbound Session", requests: 1, kind: "messages", ended: guardedRows{bindings: 1, row: "accepted", claim: "- false", job: "acknowledged -"}, set: func(s *rowsSession) (string, func() *queue.Job) {
			inputID := s.message("hello")
			return inputID, func() *queue.Job { return s.leaseInput(inputID) }
		}},
		{name: "a configuration of an unbound Session", requests: 0, kind: "runtime_config", ended: guardedRows{bindings: 0, claim: "- false", job: "acknowledged -"}, set: func(s *rowsSession) (string, func() *queue.Job) {
			s.changeTools("unbound_lookup")
			return "", s.leaseConfig
		}},
		{name: "a configuration of a bound Session", requests: 1, kind: "runtime_config", ended: guardedRows{bindings: 1, claim: "- false", job: "acknowledged -"}, set: func(s *rowsSession) (string, func() *queue.Job) {
			s.bindWithAnEarlierTurn()
			s.changeTools("bound_lookup")
			return "", s.leaseConfig
		}},
		{name: "the cleanup of a deleted Session", requests: 1, kind: "cleanup", ended: guardedRows{bindings: 0, claim: "- false", job: "acknowledged -"}, set: func(s *rowsSession) (string, func() *queue.Job) {
			s.acceptByTheRuntime(s.message("bind the Session"))
			if _, err := s.sessions.Delete(s.ctx, workspace.DefaultID, s.sessionID); err != nil {
				s.t.Fatalf("the deletion of the Session: %v", err)
			}
			return "", s.leaseDeleteCleanup
		}},
	}
	for _, c := range cases {
		for _, twin := range []bool{false, true} {
			if twin && c.requests == 0 {
				continue
			}
			name := c.name + ", the first worker before the second"
			if twin {
				name = c.name + ", the first worker while the second's request is held"
			}
			t.Run(name, func(t *testing.T) {
				s := newRowsSession(t)
				runtime, deliverer := s.runtimeBehindTheCommandClient()
				s.runtime, s.sender = runtime, &deliverer
				inputID, lease := c.set(s)
				before := len(runtime.received())
				first := lease()
				second := s.takeOverLease(first, lease)
				held := s.holdAnswersOf(runtime, c.kind, map[bool]int{false: 0, true: 1}[twin])

				secondResult := make(chan jobrunner.RuntimeDeliveryResult, 1)
				if twin {
					go func() {
						result, _ := deliverer.DeliverRuntimeJob(s.ctx, s.runtimeJob(second))
						secondResult <- result
					}()
					held[0].wait(t)
				}
				untouched := s.guardedRows(inputID, second)
				result, err := deliverer.DeliverRuntimeJob(s.ctx, s.runtimeJob(first))
				if err != nil {
					t.Fatalf("the first worker's delivery: %v", err)
				}
				requestsBefore := len(runtime.received()) - before
				if after := s.guardedRows(inputID, second); after != untouched || requestsBefore != map[bool]int{false: 0, true: c.requests}[twin] {
					t.Fatalf("after the first worker (%s) the rows are %+v with %d requests; want %+v and no request of its own", result.Status, after, requestsBefore, untouched)
				}

				if twin {
					close(held[0].release)
					result = <-secondResult
				} else {
					result, err = deliverer.DeliverRuntimeJob(s.ctx, s.runtimeJob(second))
					if err != nil {
						t.Fatalf("the second worker's delivery: %v", err)
					}
				}
				if !result.QueueLeaseSettled {
					s.ack(second)
				}
				if requests := len(runtime.received()) - before; requests != c.requests || (result.Status != jobrunner.RuntimeDeliveryAccepted && result.Status != jobrunner.RuntimeDeliveryDuplicate) {
					t.Fatalf("the second worker's delivery = %s with %d requests; want it to end with %d", result.Status, requests, c.requests)
				}
				if ended := s.guardedRows(inputID, second); ended != c.ended {
					t.Fatalf("the second worker ended with the rows %+v; want %+v", ended, c.ended)
				}
			})
		}
	}

	t.Run("the cleanup of a deleted Session whose first request left before the lease was lost", func(t *testing.T) {
		s := newRowsSession(t)
		runtime, deliverer := s.runtimeBehindTheCommandClient()
		s.runtime, s.sender = runtime, &deliverer
		s.acceptByTheRuntime(s.message("bind the Session"))
		if _, err := s.sessions.Delete(s.ctx, workspace.DefaultID, s.sessionID); err != nil {
			t.Fatalf("the deletion of the Session: %v", err)
		}
		held := s.holdAnswersOf(runtime, "cleanup", 2)
		first := s.leaseDeleteCleanup()
		firstResult := make(chan jobrunner.RuntimeDeliveryResult, 1)
		go func() {
			result, _ := deliverer.DeliverRuntimeJob(s.ctx, s.runtimeJob(first))
			firstResult <- result
		}()
		held[0].wait(t)
		second := s.takeOverLease(first, s.leaseDeleteCleanup)
		secondResult := make(chan jobrunner.RuntimeDeliveryResult, 1)
		go func() {
			result, _ := deliverer.DeliverRuntimeJob(s.ctx, s.runtimeJob(second))
			secondResult <- result
		}()
		held[1].wait(t)
		claimed := s.guardedRows("", second)

		close(held[0].release)
		if result := <-firstResult; result.Status != jobrunner.RuntimeDeliveryAuthorityLost {
			t.Fatalf("the first worker's late answer = %s; want its authority lost", result.Status)
		}
		if after := s.guardedRows("", second); after != claimed || after.bindings != 1 {
			t.Fatalf("after the first worker's late answer the rows are %+v; want the binding and the second worker's claim %+v", after, claimed)
		}
		if acked, err := s.queue.Ack(s.ctx, queue.AckRequest{WorkspaceID: first.WorkspaceID, JobID: first.ID, LeaseToken: first.LeaseToken, Now: time.Now().UTC()}); err != nil || acked {
			t.Fatalf("the first worker's acknowledgement = %t, %v; want it refused", acked, err)
		}

		close(held[1].release)
		result := <-secondResult
		if result.Status != jobrunner.RuntimeDeliveryAccepted {
			t.Fatalf("the second worker's delivery = %s; want it accepted", result.Status)
		}
		if !result.QueueLeaseSettled {
			s.ack(second)
		}
		if ended := s.guardedRows("", second); ended.bindings != 0 || ended.job != "acknowledged -" {
			t.Fatalf("after the second worker the rows are %+v; want the binding cleared and the job settled once", ended)
		}
		if requests := len(runtime.received()); requests != 3 {
			t.Fatalf("the Runtime received %d requests; want the binding message and the two workers' cleanups", requests)
		}
	})
}
