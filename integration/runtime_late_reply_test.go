package integration

import (
	"testing"
	"time"

	jobrunner "github.com/tetral-ai/tetral/services/job-runner"
	tetralqueue "github.com/tetral-ai/tetral/services/queue"
)

func TestAnAnswerHeldAcrossItsRuntimesRetirementLeavesTheInputOwedWithItsOriginalEvent(t *testing.T) {
	s := newRowsSession(t)
	runtime, deliverer := s.runtimeBehindTheCommandClient()
	s.runtime, s.sender = runtime, &deliverer
	inputID := s.message("held across the retirement")
	events := s.queryString(`SELECT event_ids_json FROM session_runtime_inbox WHERE workspace_id='default' AND session_id=$1 AND runtime_input_id=$2`, inputID)
	held := s.holdAnswersOf(runtime, "messages", 1)
	runner := &jobrunner.JobRunner{Queue: tetralqueue.NewServer(s.queue, nil), Deliverer: deliverer,
		Config: jobrunner.JobRunnerConfig{LeaseOwner: "late-reply", MaxJobs: 1, LeaseDuration: time.Minute, HeartbeatInterval: time.Hour}}
	ran := make(chan error, 1)
	go func() {
		_, err := acquireAndJoinJobRunnerJobs(s.ctx, runner, 1)
		ran <- err
	}()
	held[0].wait(t)
	retired := s.runtimeID
	s.runTheRepair()
	close(held[0].release)
	if err := <-ran; err != nil {
		t.Fatalf("Job Runner's run of the delivery whose answer was held: %v", err)
	}
	owed := s.rowState(inputID) + " " + s.queryString(`SELECT coalesce(binding_id, 'unbound') || ' ' || (SELECT string_agg(status, ',' ORDER BY status) FROM queue_jobs WHERE kind='runtime_input' AND payload_json::jsonb->>'runtime_input_id'=$2) FROM session_runtime_inbox WHERE workspace_id='default' AND session_id=$1 AND runtime_input_id=$2`, inputID)
	if owed != "messages queued - unbound dead_lettered,pending" {
		t.Fatalf("after the held answer of the retired Runtime arrived: %s; want the input owed, unbound, its old job ended and one new job pending", owed)
	}
	s.startNewRuntime()
	if _, err := acquireAndJoinJobRunnerJobs(s.ctx, runner, 1); err != nil {
		t.Fatalf("Job Runner's run after a new Runtime registered: %v", err)
	}
	holder := s.queryString(`SELECT status || ' ' || target_runtime_id || ' ' || event_ids_json FROM session_runtime_inbox WHERE workspace_id='default' AND session_id=$1 AND runtime_input_id=$2`, inputID)
	if holder != "accepted "+s.runtimeID+" "+events || s.runtimeID == retired || s.events("user.message") != 1 {
		t.Fatalf("the input after its held answer (%s) and a new Runtime: %s, %d user messages; want accepted by %s with its original event %s, once", owed, holder, s.events("user.message"), s.runtimeID, events)
	}
}
