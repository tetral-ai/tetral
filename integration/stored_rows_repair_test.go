package integration

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/id"
	"github.com/tetral-ai/tetral/internal/kubernetes"
	"github.com/tetral-ai/tetral/internal/queue"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
	jobrunner "github.com/tetral-ai/tetral/services/job-runner"
)

type mapEnv map[string]string

func (e mapEnv) Getenv(name string) string { return e[name] }

func (s *rowsSession) runnerWithRescheduleBudget(budget string) *jobrunner.PostgreSQLRuntimeDeliveryStore {
	s.t.Helper()
	cfg, err := jobrunner.JobRunnerConfigFromEnv(mapEnv{
		runtimecontrol.EnvProviderRescheduleBudget: budget,
		jobrunner.EnvQueueGRPCAddress:              "queue:9090",
		jobrunner.EnvDatabaseURL:                   "postgres://job-runner",
		jobrunner.EnvKubernetesNamespace:           "tetral-agent-runtime",
		jobrunner.EnvAgentRuntimeLabelSelector:     "app=agent-runtime",
		jobrunner.EnvRuntimePodServiceTokenPath:    "/var/run/token",
	})
	if err != nil || cfg.ProviderRescheduleBudget != 1 {
		s.t.Fatalf("Job Runner's config with the budget %s = %+v, %v", budget, cfg.ProviderRescheduleBudget, err)
	}
	cfg.AgentRuntimeGRPCPort = 9090
	seedFixtureRuntimeProcess(s.t, dbconnect.NewClientForTesting(s.admin), "tetral-agent-runtime", "pod_next")
	store := jobrunner.NewJobRunnerRuntimeDeliveryStore(dbconnect.NewClientForTesting(s.workloads.OpenWorkload(s.t, "job_runner", nil)), nil, cfg, func() kubernetes.BindingVisibilitySnapshot {
		return kubernetes.NewBindingVisibilitySnapshotForTest(true, []kubernetes.BindingCandidate{{Namespace: "tetral-agent-runtime", PodName: "runtime-next", PodUID: "pod_next", PodIP: "10.255.0.11"}})
	})
	installFixtureRuntimeLoad(s.t, store)
	return store
}

func (s *rowsSession) recoveryJobs(threadID string) []string {
	s.t.Helper()
	rows, err := s.admin.QueryContext(s.ctx, `SELECT id || ' ' || status FROM queue_jobs WHERE kind='runtime_recovery'
		AND payload_json::jsonb->>'session_id'=$1 AND payload_json::jsonb->>'session_thread_id'=$2 ORDER BY queue_partition_sequence`, s.sessionID, threadID)
	if err != nil {
		s.t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	var out []string
	for rows.Next() {
		var job string
		if err := rows.Scan(&job); err != nil {
			s.t.Fatal(err)
		}
		out = append(out, job)
	}
	return out
}

func (s *rowsSession) threadRows(threadID string) string {
	s.t.Helper()
	var requests, calls string
	if err := s.admin.QueryRowContext(s.ctx, `SELECT
		COALESCE((SELECT string_agg(model_request_id || '=' || state || '/' || COALESCE(error_kind,''), ',' ORDER BY model_request_id) FROM session_model_requests
		  WHERE workspace_id='default' AND session_id=$1 AND session_thread_id=$2),''),
		COALESCE((SELECT string_agg(tool_use_event_id || '=' || status || '/' || (result_event_id IS NOT NULL)::text, ',' ORDER BY tool_use_event_id) FROM session_tool_calls
		  WHERE workspace_id='default' AND session_id=$1 AND session_thread_id=$2),'')`, s.sessionID, threadID).Scan(&requests, &calls); err != nil {
		s.t.Fatal(err)
	}
	return fmt.Sprintf("%+v requests[%s] calls[%s] events=%d", s.threadRow(threadID), requests, calls,
		s.count(`SELECT count(*) FROM session_events WHERE workspace_id='default' AND session_id=$1 AND session_thread_id=$2`, threadID))
}

func (s *rowsSession) failWithRetry(threadID string) {
	s.t.Helper()
	requestID := id.New("mreq_")
	s.start(threadID, requestID, s.through(threadID))
	if response := s.end(threadID, &bridgev1.WriteRequestEndRequest{ModelRequestId: requestID, FinishReason: "error", IsError: true, ErrorKind: "provider_error",
		Reschedule: &bridgev1.RequestEndReschedule{Attempt: 1, Deadline: time.Now().Add(time.Minute).UTC().Format(time.RFC3339Nano), BackoffMs: 1}}); response.GetCommitted().GetRescheduled() == nil {
		s.t.Fatalf("the failed end with a retry = %v", response)
	}
}

func TestThePodLossRepairRecoversEachThreadWithOwedWork(t *testing.T) {
	for _, spent := range []bool{false, true} {
		t.Run(fmt.Sprintf("budget spent=%t", spent), func(t *testing.T) {
			s := newRowsSession(t)
			fixture, runner := s.runner, s.runnerWithRescheduleBudget("1")
			repair := func() {
				t.Helper()
				s.runner = runner
				s.repairThePod()
				s.runner = fixture
			}
			requesting, idle, interrupted := s.child(id.New("sthr_")), s.child(id.New("sthr_")), s.child(id.New("sthr_"))
			s.openRun(s.mainID, "hello")

			s.openRun(requesting, "")
			if spent {
				s.failWithRetry(requesting)
			}
			open := id.New("mreq_")
			s.start(requesting, open, s.through(requesting))

			idleRun, _ := s.openRun(idle, "")
			s.idle(idle, idleRun, "end_turn")

			s.openRun(interrupted, "")
			if spent {
				s.failWithRetry(interrupted)
			}
			interruptedRequest := id.New("mreq_")
			s.start(interrupted, interruptedRequest, s.through(interrupted))
			s.call(interrupted, interruptedRequest, id.New("call_"), "Read", `{"file_path":"a.txt"}`, "allow")
			interrupt := s.interrupt(interrupted)

			idleBefore, interruptedBefore := s.threadRows(idle), s.threadRows(interrupted)
			repair()

			for threadID, want := range map[string]int{s.mainID: 1, requesting: 1, idle: 0, interrupted: 0} {
				if got := s.recoveryJobs(threadID); len(got) != want {
					t.Fatalf("the recovery jobs of %s = %v; want %d", threadID, got, want)
				}
			}
			if got := s.threadRows(idle); got != idleBefore {
				t.Fatalf("the idle thread's rows changed:\n%s\nto\n%s", idleBefore, got)
			}
			if got := s.threadRows(interrupted); got != interruptedBefore {
				t.Fatalf("the interrupted thread's rows changed:\n%s\nto\n%s", interruptedBefore, got)
			}
			if got := s.inputRows(interrupt); got != "[queued run=false job=pending]" {
				t.Fatalf("the interrupt's row = %s; want queued with its job", got)
			}
			if state := s.requestRow(open); state != "failed/runtime_pod_lost" {
				t.Fatalf("the request with no stored end = %s; want failed", state)
			}
			row := s.threadRow(requesting)
			errors := s.threadEvents(requesting, "session.error")
			if !spent && (row.Status != "rescheduling" || row.Attempts != "1/0" || !row.RetryAt || errors != 0) {
				t.Fatalf("the thread with a retry left = %+v with %d errors; want rescheduling with one more attempt", row, errors)
			}
			if spent && (row.Status != "idle" || row.StopReason.String != "retries_exhausted" || row.RunID.Valid || row.TurnError.Valid || errors != 1) {
				t.Fatalf("the thread with its budget spent = %+v with %d errors; want its error and idle with retries_exhausted", row, errors)
			}
			if spent {
				return
			}

			s.startNewPod()
			s.deliverUnanswered(s.leaseRecovery())
			repair()
			jobs := s.recoveryJobs(s.mainID)
			if len(jobs) != 2 {
				t.Fatalf("the main thread's recovery jobs after the second repair = %v; want two", jobs)
			}
			firstID, secondID := strings.Fields(jobs[0])[0], strings.Fields(jobs[1])[0]
			state := func() string {
				return s.threadRows(s.mainID) + fmt.Sprint(s.recoveryJobs(s.mainID)) + s.queryString(`SELECT status || '/' || COALESCE(binding_id,'') FROM session_runtime_status WHERE workspace_id='default' AND session_id=$1`) +
					s.queryString(`SELECT status FROM sessions WHERE workspace_id='default' AND id=$1`)
			}

			leased := s.leaseJob("the first repair's job", func(job *queue.Job) bool { return job.ID == firstID })
			first := s.runtimeJob(leased)
			before := state()
			plan, err := runner.PrepareRuntimeCommand(s.ctx, first)
			if err != nil || plan.RecoveryPrepared || plan.RecoverThread != nil {
				t.Fatalf("the first job's delivery = %+v, %v; want no recovery", plan, err)
			}
			finalized, err := runner.FinalizeRuntimeDelivery(s.ctx, first, jobrunner.RuntimeDeliveryResult{Status: jobrunner.RuntimeDeliveryRejected,
				ErrorKind: "runtime_delivery_exhausted", ErrorMessage: "runtime delivery attempts are exhausted"})
			if err != nil || finalized.Status != jobrunner.RuntimeDeliveryDuplicate {
				t.Fatalf("the end of the first job's deliveries = %+v, %v; want nothing written", finalized, err)
			}
			if after := state(); after != before {
				t.Fatalf("the first job changed the thread, the Session or the second job:\n%s\nto\n%s", before, after)
			}
			if dead, err := s.queue.DeadLetter(s.ctx, queue.DeadLetterRequest{WorkspaceID: leased.WorkspaceID, JobID: leased.ID, LeaseToken: leased.LeaseToken,
				ErrorKind: "runtime_delivery_exhausted", ErrorMessage: "runtime delivery attempts are exhausted", Now: time.Now().UTC()}); err != nil || !dead {
				t.Fatalf("the first job's dead letter = %t, %v", dead, err)
			}

			second := s.runtimeJob(s.leaseJob("the second repair's job", func(job *queue.Job) bool { return job.ID == secondID }))
			if prepared, err := runner.PrepareRuntimeCommand(s.ctx, second); err != nil || !prepared.RecoveryPrepared {
				t.Fatalf("the second job's preparation = %+v, %v; want a recovery", prepared, err)
			}
			activated, err := runner.ActivateRuntimeRecovery(s.ctx, second)
			if err != nil || activated.RecoverThread == nil || activated.AttemptedBinding.BindingID == "" {
				t.Fatalf("the second job's delivery = %+v, %v; want a recovery on a new binding", activated, err)
			}
			if _, err := s.bridge.LoadContext(s.ctx, &bridgev1.LoadContextRequest{Scope: observedAttemptScope(second, activated.AttemptedBinding)}); err != nil {
				t.Fatalf("the cold load under the second job's binding: %v", err)
			}
		})
	}
}
