package integration

import (
	"context"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/integration/enginetest"
	"github.com/tetral-ai/tetral/internal/workspace"
	tetralqueue "github.com/tetral-ai/tetral/services/queue"

	"github.com/tetral-ai/tetral/internal/queue"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
	jobrunner "github.com/tetral-ai/tetral/services/job-runner"
)

func fixtureRuntimeDeliveryStore(client *dbconnect.Client) *jobrunner.PostgreSQLRuntimeDeliveryStore {
	return jobrunner.NewPostgreSQLRuntimeDeliveryStore(client, jobrunner.ProcessTargetResolver{})
}

func observedAttemptScope(job jobrunner.RuntimeJob, attempt jobrunner.RuntimeAttemptedBinding) *bridgev1.RuntimeScope {
	return &bridgev1.RuntimeScope{WorkspaceId: job.WorkspaceID, SessionId: job.SessionID, SessionThreadId: job.SessionThreadID, Binding: &bridgev1.RuntimeBindingRef{BindingId: attempt.BindingID, BindingGeneration: attempt.Generation, TargetRuntimeId: attempt.TargetRuntimeID, RuntimeProcessId: attempt.RuntimeProcessID}}
}

func declareReplacementScope(t *testing.T, registrar, client *dbconnect.Client, jobs *queue.PostgreSQLQueueStore, previous *bridgev1.RuntimeScope) *bridgev1.RuntimeScope {
	t.Helper()
	seedFixtureRuntimeProcess(t, registrar, "runtime_replacement")
	store := jobrunner.NewJobRunnerRuntimeDeliveryStore(client, nil, jobrunner.JobRunnerConfig{})
	return bindBySessionHead(t, jobs, store, previous.GetWorkspaceId(), previous.GetSessionId(), previous.GetSessionThreadId())
}

func bindBySessionHead(t *testing.T, jobs *queue.PostgreSQLQueueStore, store *jobrunner.PostgreSQLRuntimeDeliveryStore, workspaceID, sessionID, threadID string) *bridgev1.RuntimeScope {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	partition := queue.FormatSessionPartitionKey(workspace.ID(workspaceID), sessionID)
	runtimeSender := &recordingRuntimeCommandSender{result: jobrunner.RuntimeDeliveryResult{Status: jobrunner.RuntimeDeliveryAccepted}}
	runner := &jobrunner.JobRunner{Queue: tetralqueue.NewServer(jobs, nil), Deliverer: jobrunner.RuntimeDirectDeliverer{Store: store, Sender: runtimeSender},
		Config: jobrunner.JobRunnerConfig{LeaseOwner: "session-head-delivery", MaxJobs: 1, LeaseDuration: time.Minute, HeartbeatInterval: time.Hour}}
	for {
		result, err := jobs.LeaseJobRunnerJobs(ctx, queue.LeaseJobRunnerJobsRequest{LeaseOwner: "session-head-delivery", MaxJobs: 10, LeaseDuration: time.Minute})
		if err != nil {
			t.Fatal(err)
		}
		var head *queue.Job
		for _, job := range result.Jobs {
			if job.PartitionKey == partition && head == nil {
				head = job
				continue
			}
			if _, err := jobs.ReleaseUnstartedJob(ctx, queue.ReleaseUnstartedJobRequest{WorkspaceID: job.WorkspaceID, JobID: job.ID, LeaseToken: job.LeaseToken}); err != nil {
				t.Fatal(err)
			}
		}
		if head != nil {
			if err := runIssuedLeaseThroughRunner(ctx, runner, queueJobProto(head), runner.Config); err != nil {
				t.Fatalf("deliver the Session's first job %s: %v", head.DedupeKey, err)
			}
			if len(runtimeSender.requests) != 1 {
				t.Fatalf("the delivery of %s sent %#v; want one command", head.DedupeKey, runtimeSender.requests)
			}
			delivered, ok := runtimeSender.requests[0].(enginetest.DeliveredCommand)
			if !ok || delivered.GetBindingId() == "" {
				t.Fatalf("the delivery of %s sent %#v, which names no binding", head.DedupeKey, runtimeSender.requests[0])
			}
			return &bridgev1.RuntimeScope{WorkspaceId: workspaceID, SessionId: sessionID, SessionThreadId: threadID, Binding: &bridgev1.RuntimeBindingRef{
				BindingId: delivered.GetBindingId(), BindingGeneration: delivered.GetBindingGeneration(), TargetRuntimeId: delivered.GetTargetRuntimeId(), RuntimeProcessId: delivered.GetRuntimeProcessId()}}
		}
		if err := awaitJobRunnerLeaseRetry(ctx, result); err != nil {
			t.Fatalf("no queued job of %s binds it: %v", sessionID, err)
		}
	}
}
