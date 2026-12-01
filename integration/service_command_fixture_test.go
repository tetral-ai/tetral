package integration

import (
	"context"
	"database/sql"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/integration/enginetest"
	"github.com/tetral-ai/tetral/internal/workspace"
	tetralqueue "github.com/tetral-ai/tetral/services/queue"

	"github.com/tetral-ai/tetral/internal/kubernetes"
	"github.com/tetral-ai/tetral/internal/queue"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
	jobrunner "github.com/tetral-ai/tetral/services/job-runner"
	"github.com/tetral-ai/tetral/services/job-runner/jobrunnertest"
)

func fixtureRuntimeTargetResolver(observer *sql.DB) jobrunner.KubernetesRuntimeTargetResolver {
	visibility := jobrunnertest.NewBindingVisibility(observer)
	return jobrunner.KubernetesRuntimeTargetResolver{Snapshot: visibility.Snapshot, GetPod: visibility.GetPod, LoadClient: jobrunnertest.UnavailableLoadClient()}
}

func fixtureRuntimeDeliveryStore(client *dbconnect.Client, observer *sql.DB, port int) *jobrunner.PostgreSQLRuntimeDeliveryStore {
	return jobrunner.NewPostgreSQLRuntimeDeliveryStore(client, port, fixtureRuntimeTargetResolver(observer))
}

func observedAttemptScope(job jobrunner.RuntimeJob, attempt jobrunner.RuntimeAttemptedBinding) *bridgev1.RuntimeScope {
	return &bridgev1.RuntimeScope{WorkspaceId: job.WorkspaceID, SessionId: job.SessionID, SessionThreadId: job.SessionThreadID, Binding: &bridgev1.RuntimeBindingRef{BindingId: attempt.BindingID, BindingGeneration: attempt.Generation, TargetRuntimeId: attempt.TargetRuntimeID, RuntimeProcessId: attempt.RuntimeProcessID}}
}

func declareReplacementScope(t *testing.T, registrar, client *dbconnect.Client, jobs *queue.PostgreSQLQueueStore, previous *bridgev1.RuntimeScope) *bridgev1.RuntimeScope {
	t.Helper()
	seedFixtureRuntimeProcess(t, registrar, "tetral-agent-runtime", "pod_replacement")
	store := jobrunner.NewJobRunnerRuntimeDeliveryStore(client, nil, jobrunner.JobRunnerConfig{AgentRuntimeGRPCPort: 9090}, func() kubernetes.BindingVisibilitySnapshot {
		return kubernetes.NewBindingVisibilitySnapshotForTest(true, []kubernetes.BindingCandidate{{Namespace: "tetral-agent-runtime", PodName: "runtime-replacement", PodUID: "pod_replacement", PodIP: "10.255.0.10"}})
	})
	installFixtureRuntimeLoad(t, store)
	return bindBySessionHead(t, jobs, store, previous.GetWorkspaceId(), previous.GetSessionId(), previous.GetSessionThreadId())
}

func bindBySessionHead(t *testing.T, jobs *queue.PostgreSQLQueueStore, store *jobrunner.PostgreSQLRuntimeDeliveryStore, workspaceID, sessionID, threadID string) *bridgev1.RuntimeScope {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	partition := queue.FormatSessionPartitionKey(workspace.ID(workspaceID), sessionID)
	runtimePod := &recordingRuntimeCommandSender{result: jobrunner.RuntimeDeliveryResult{Status: jobrunner.RuntimeDeliveryAccepted}}
	runner := &jobrunner.JobRunner{Queue: tetralqueue.NewServer(jobs, nil), Deliverer: jobrunner.RuntimeDirectDeliverer{Store: store, Sender: runtimePod},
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
			if len(runtimePod.requests) != 1 {
				t.Fatalf("the delivery of %s sent %#v; want one command", head.DedupeKey, runtimePod.requests)
			}
			delivered, ok := runtimePod.requests[0].(enginetest.DeliveredCommand)
			if !ok || delivered.GetBindingId() == "" {
				t.Fatalf("the delivery of %s sent %#v, which names no binding", head.DedupeKey, runtimePod.requests[0])
			}
			return &bridgev1.RuntimeScope{WorkspaceId: workspaceID, SessionId: sessionID, SessionThreadId: threadID, Binding: &bridgev1.RuntimeBindingRef{
				BindingId: delivered.GetBindingId(), BindingGeneration: delivered.GetBindingGeneration(), TargetRuntimeId: delivered.GetTargetRuntimeId(), RuntimeProcessId: delivered.GetRuntimeProcessId()}}
		}
		if err := awaitJobRunnerLeaseRetry(ctx, result); err != nil {
			t.Fatalf("no queued job of %s binds it: %v", sessionID, err)
		}
	}
}

func fixtureRuntimeLoadClient(t *testing.T) *http.Client {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/metrics/placement" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		_, _ = io.WriteString(w, "runtimepod_active_sessions 1\nruntimepod_session_capacity 8\nruntimepod_container_memory_usage_bytes 100\nruntimepod_container_memory_limit_bytes 1000\nruntimepod_ready 1\nruntimepod_accepting_commands 1\n")
	}))
	t.Cleanup(server.Close)
	address := strings.TrimPrefix(server.URL, "http://")
	transport := &http.Transport{DialContext: func(ctx context.Context, network, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, network, address)
	}}
	t.Cleanup(transport.CloseIdleConnections)
	return &http.Client{Transport: transport}
}
func installFixtureRuntimeLoad(t *testing.T, store *jobrunner.PostgreSQLRuntimeDeliveryStore) {
	t.Helper()
	resolver, ok := store.TargetResolver.(jobrunner.KubernetesRuntimeTargetResolver)
	if !ok {
		t.Fatalf("fixture expected production Kubernetes target resolver, got %T", store.TargetResolver)
	}
	resolver.LoadClient = fixtureRuntimeLoadClient(t)
	store.TargetResolver = resolver
}
