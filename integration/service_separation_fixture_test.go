package integration

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"reflect"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/agent"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/id"
	enginekubernetes "github.com/tetral-ai/tetral/internal/kubernetes"
	"github.com/tetral-ai/tetral/internal/queue"
	"github.com/tetral-ai/tetral/internal/session"
	"github.com/tetral-ai/tetral/internal/sessionevent"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/sessionfixture"
	"github.com/tetral-ai/tetral/internal/workspace"
	agentruntimev1 "github.com/tetral-ai/tetral/services/agent-runtime/gen/tetral/agent_runtime/v1"
	agentruntimebridge "github.com/tetral-ai/tetral/services/bridge"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
	jobrunner "github.com/tetral-ai/tetral/services/job-runner"
	tetralqueue "github.com/tetral-ai/tetral/services/queue"
)

type separatedOwners struct {
	ctx                       context.Context
	admin, runnerDB, bridgeDB *sql.DB
	peerDB                    *sql.DB
	runner                    *jobrunner.PostgreSQLRuntimeDeliveryStore
	bridge                    *agentruntimebridge.PostgreSQLBridgeAPIStore
	bridgeTrace               *bridgeExecutionQueryTracer
	queue                     *queue.PostgreSQLQueueStore
	workloads                 *storagetest.WorkloadDB
	sessionID, threadID       string
}

func newSeparatedOwners(t *testing.T, suffix string, mcp bool) *separatedOwners {
	t.Helper()
	if os.Getenv(storagetest.EnvTestDatabaseURL) == "" {
		t.Fatal("separated-owner acceptance requires managed PostgreSQL; missing TETRAL_TEST_DATABASE_URL")
	}
	peerDB, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	installed := storagetest.OpenWorkloadDB(t, admin, "job_runner")
	bridgeTrace := &bridgeExecutionQueryTracer{}
	bridgeDB := installed.OpenWorkload(t, "bridge", bridgeTrace)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	t.Cleanup(cancel)
	f := &separatedOwners{ctx: ctx, admin: admin, runnerDB: installed.DB, bridgeDB: bridgeDB, peerDB: peerDB, bridgeTrace: bridgeTrace, workloads: installed, sessionID: "sesn_separated_" + suffix, threadID: "thr_separated_" + suffix}
	if mcp {
		seedMCPFamilySession(t, admin, f.sessionID, f.threadID, "claude")
	} else {
		sessionfixture.SeedBridgeAPISession(t, admin, "default", f.sessionID, f.threadID)
	}
	if _, err := admin.ExecContext(ctx, `INSERT INTO session_runtime_status(workspace_id,session_id,status,created_at,updated_at) VALUES('default',$1,'idle',clock_timestamp(),clock_timestamp()) ON CONFLICT (workspace_id,session_id) DO NOTHING`, f.sessionID); err != nil {
		t.Fatalf("seed Session runtime-status invariant: %v", err)
	}
	runnerClient := dbconnect.NewClientForTesting(installed.DB)
	bridgeClient := dbconnect.NewClientForTesting(bridgeDB)
	seedFixtureRuntimeProcess(t, bridgeClient, "tetral-agent-runtime", "pod_separation")
	f.runner = jobrunner.NewJobRunnerRuntimeDeliveryStore(runnerClient, nil, jobrunner.JobRunnerConfig{AgentRuntimeGRPCPort: 9090, SessionIdleCleanup: time.Hour}, func() enginekubernetes.BindingVisibilitySnapshot {
		return enginekubernetes.NewBindingVisibilitySnapshotForTest(true, []enginekubernetes.BindingCandidate{{Namespace: "tetral-agent-runtime", PodName: "runtime-separation", PodUID: "pod_separation", PodIP: "127.0.0.1"}})
	})
	installFixtureRuntimeLoad(t, f.runner)
	f.bridge = agentruntimebridge.NewPostgreSQLBridgeAPIStore(bridgeClient)
	f.bridge.RuntimeBindingTokenHMACKey = []byte("test-only-separation-token-signing-key")
	f.queue = queue.NewPostgreSQLStore(dbconnect.NewClientForTesting(peerDB))
	roles := map[string]string{}
	for owner, db := range map[string]*sql.DB{"job_runner": installed.DB, "bridge": bridgeDB} {
		var role string
		var super, bypass bool
		if err := db.QueryRowContext(ctx, `SELECT current_user, rolsuper, rolbypassrls FROM pg_roles WHERE rolname=current_user`).Scan(&role, &super, &bypass); err != nil || super || bypass {
			t.Fatalf("restricted %s owner role=%q super=%t bypass=%t err=%v", owner, role, super, bypass, err)
		}
		roles[owner] = role
	}
	if installed.DB == bridgeDB || roles["job_runner"] == roles["bridge"] {
		t.Fatal("owner pools must be distinct and authenticate as distinct production roles")
	}
	t.Logf("independent owner pools authenticate as installed job_runner and bridge roles; watchdog=60s")
	return f
}

func (f *separatedOwners) configJob(t *testing.T, generation int64) jobrunner.RuntimeJob {
	t.Helper()
	payload, err := json.Marshal(map[string]any{"workspace_id": "default", "session_id": f.sessionID, "config_generation": generation})
	if err != nil {
		t.Fatal(err)
	}
	return leasedRuntimeJob(t, f.admin, queue.EnqueueRequest{
		WorkspaceID: workspace.DefaultID, Kind: queue.KindRuntimeConfigUpdate,
		PartitionKey:   queue.FormatSessionPartitionKey(workspace.DefaultID, f.sessionID),
		DedupeKey:      queue.FormatRuntimeConfigUpdateDedupeKey(workspace.DefaultID, f.sessionID, strconv.FormatInt(generation, 10)),
		PayloadVersion: 2, PayloadJSON: payload, Now: time.Now().UTC(),
	})
}

func (f *separatedOwners) declare(t *testing.T) *bridgev1.RuntimeScope {
	t.Helper()
	job, lease := f.input(t)
	sender := separatedSender()
	worker := f.worker(sender)
	if err := runIssuedLeaseThroughRunner(f.ctx, worker, cleanupQueueJobProto(lease), worker.Config); err != nil {
		t.Fatalf("deliver the input that binds the Session: %v", err)
	}
	for _, request := range sender.requests {
		if accepted, ok := request.(*agentruntimev1.AcceptInputRequest); ok && accepted.GetRuntimeInputId() == job.RuntimeInputID {
			return &bridgev1.RuntimeScope{WorkspaceId: job.WorkspaceID, SessionId: job.SessionID, SessionThreadId: f.threadID, Binding: &bridgev1.RuntimeBindingRef{
				BindingId: accepted.GetBindingId(), BindingGeneration: accepted.GetBindingGeneration(), TargetPodUid: accepted.GetTargetPodUid(), RuntimeProcessId: accepted.GetRuntimeProcessId()}}
		}
	}
	t.Fatalf("Runner requests = %#v; want the input %s accepted", sender.requests, job.RuntimeInputID)
	return nil
}

func (f *separatedOwners) cold(t *testing.T, scope *bridgev1.RuntimeScope) *bridgev1.LoadContextResponse {
	t.Helper()
	response, err := f.bridge.LoadContext(f.ctx, &bridgev1.LoadContextRequest{Scope: scope})
	if err != nil || response.GetRuntimeBindingToken() == "" {
		t.Fatalf("Bridge cold load/token: %v/%v", response, err)
	}
	return response
}

func (f *separatedOwners) worker(sender jobrunner.RuntimeCommandSender) *jobrunner.JobRunner {
	return &jobrunner.JobRunner{Queue: tetralqueue.NewServer(f.queue, nil), Deliverer: jobrunner.RuntimePodDirectDeliverer{Store: f.runner, Sender: sender}, Config: jobrunner.JobRunnerConfig{LeaseOwner: "separated-owners", MaxJobs: 1, LeaseDuration: time.Minute, HeartbeatInterval: time.Hour}}
}

func separatedEqual(t *testing.T, got, want any) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		actual, _ := json.Marshal(got)
		expected, _ := json.Marshal(want)
		t.Fatalf("wire/state = %s; want literal %s", actual, expected)
	}
}

func separatedSender() *recordingRuntimeCommandSender {
	return &recordingRuntimeCommandSender{result: jobrunner.RuntimeDeliveryResult{Status: jobrunner.RuntimeDeliveryAccepted}}
}

func separatedWait[T any](ctx context.Context, t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case value := <-ch:
		return value
	case <-ctx.Done():
		t.Fatalf("bounded owner operation: %v", ctx.Err())
		var zero T
		return zero
	}
}

func (f *separatedOwners) sql(t *testing.T, query string, args ...any) {
	t.Helper()
	if _, err := f.admin.ExecContext(f.ctx, query, args...); err != nil {
		t.Fatalf("admin fixture/fault SQL: %v", err)
	}
}

func (f *separatedOwners) count(t *testing.T, query string, args ...any) int {
	t.Helper()
	var count int
	if err := f.admin.QueryRowContext(f.ctx, query, args...).Scan(&count); err != nil {
		t.Fatal(err)
	}
	return count
}

func (f *separatedOwners) input(t *testing.T) (jobrunner.RuntimeJob, *queue.Job) {
	t.Helper()
	service := sessionevent.NewService(sessionevent.NewPostgreSQLStore(dbconnect.NewClientForTesting(f.peerDB)))
	if _, err := service.AppendClientEvents(f.ctx, workspace.DefaultID, f.sessionID, id.New("separated_input_"), sessionevent.AppendRequest{Events: []sessionevent.IncomingEvent{{Type: sessionevent.EventTypeUserMessage, Content: []sessionevent.ContentBlock{{Type: sessionevent.ContentBlockTypeText, Text: "exercise separated owners"}}}}}); err != nil {
		t.Fatal(err)
	}
	leased, err := leaseJobRunnerJobs(f.queue, "separation-input", 1)
	if err != nil || len(leased) != 1 {
		t.Fatalf("actual input custody lease=%v/%v", leased, err)
	}
	var payload struct {
		WorkspaceID string   `json:"workspace_id"`
		SessionID   string   `json:"session_id"`
		ThreadID    string   `json:"session_thread_id"`
		InputID     string   `json:"runtime_input_id"`
		Events      []string `json:"event_ids"`
		From        int64    `json:"sequence_from"`
		To          int64    `json:"sequence_to"`
		Kind        string   `json:"input_kind"`
	}
	row := leased[0]
	if err := json.Unmarshal(row.PayloadJSON, &payload); err != nil {
		t.Fatal(err)
	}
	return jobrunner.RuntimeJob{JobID: row.ID, LeaseToken: row.LeaseToken, Kind: row.Kind, PartitionKey: row.PartitionKey, DedupeKey: row.DedupeKey, WorkspaceID: payload.WorkspaceID, SessionID: payload.SessionID, SessionThreadID: payload.ThreadID, RuntimeInputID: payload.InputID, EventIDs: payload.Events, SequenceFrom: payload.From, SequenceTo: payload.To, InputKind: payload.Kind, PayloadJSON: string(row.PayloadJSON), AttemptCount: int32(row.AttemptCount), MaxAttempts: int32(row.MaxAttempts)}, row
}

const jobRunnerFixtureEmptyAcquisitions = 2

func acquireAndJoinJobRunner(ctx context.Context, runner *jobrunner.JobRunner) error {
	_, err := acquireAndJoinJobRunnerActive(ctx, runner)
	return err
}

func acquireAndJoinJobRunnerActive(ctx context.Context, runner *jobrunner.JobRunner) (bool, error) {
	dispatched, err := acquireAndJoinJobRunnerJobs(ctx, runner, 1)
	return dispatched > 0, err
}

func acquireAndJoinJobRunnerJobs(ctx context.Context, runner *jobrunner.JobRunner, want int) (int, error) {
	dispatched, acquireErr := acquireJobRunnerJobs(ctx, runner, want)
	joinErr := runner.JoinDispatched(ctx)
	if joinErr != nil {
		joinErr = fmt.Errorf("join dispatched Job Runner jobs: %w", joinErr)
	}
	return dispatched, errors.Join(acquireErr, joinErr)
}

const jobRunnerFixtureActiveRetryAfter = 100 * time.Millisecond

var jobRunnerFixtureAcquisitionBackoff = []time.Duration{
	100 * time.Millisecond, 200 * time.Millisecond, 400 * time.Millisecond, 800 * time.Millisecond, time.Second,
}

var errJobRunnerFixtureCutShort = errors.New("queue cut every acquisition short through the backoff")

func acquireJobRunnerJobs(ctx context.Context, runner *jobrunner.JobRunner, want int) (int, error) {
	dispatched, empty, cutShort := 0, 0, 0
	for dispatched < want && empty < jobRunnerFixtureEmptyAcquisitions {
		acquisition, err := runner.AcquireAndDispatch(ctx)
		dispatched += acquisition.Dispatched
		if err != nil {
			if ctx.Err() != nil {
				err = errors.Join(err, ctx.Err())
			}
			return dispatched, fmt.Errorf("acquire Job Runner jobs: %w", err)
		}
		switch {
		case acquisition.Dispatched > 0:
			empty, cutShort = 0, 0
			continue
		case acquisition.RetryAfter != jobRunnerFixtureActiveRetryAfter:
			empty, cutShort = empty+1, 0
			continue
		case cutShort == len(jobRunnerFixtureAcquisitionBackoff):
			return dispatched, fmt.Errorf("acquire Job Runner jobs: %w (%d in a row)", errJobRunnerFixtureCutShort, cutShort+1)
		}
		retry := time.NewTimer(jobRunnerFixtureAcquisitionBackoff[cutShort])
		select {
		case <-retry.C:
			cutShort++
		case <-ctx.Done():
			retry.Stop()
			return dispatched, fmt.Errorf("acquire Job Runner jobs: %w", ctx.Err())
		}
	}
	return dispatched, nil
}

func repairRuntimePodLoss(ctx context.Context, store *jobrunner.PostgreSQLRuntimeDeliveryStore) (int, error) {
	run := jobrunner.NewRuntimePodLossRepair(store, nil, nil).RepairRun(ctx)
	if run.FirstFailure != nil {
		return run.Repaired, fmt.Errorf("%w: %w", run.Err(), run.FirstFailure)
	}
	return run.Repaired, run.Err()
}

type lockedBuffer struct {
	mu     sync.Mutex
	buffer bytes.Buffer
}

func (b *lockedBuffer) Write(data []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buffer.Write(data)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buffer.String()
}

func (f *separatedOwners) declareIdle(t *testing.T) *bridgev1.RuntimeScope {
	t.Helper()
	scope := f.declare(t)
	inputID := f.row(t, `SELECT runtime_input_id FROM session_runtime_inbox WHERE session_id=$1 AND status='accepted'`, f.sessionID)
	running, err := f.bridge.WriteEvent(f.ctx, &bridgev1.WriteEventRequest{Scope: scope, RuntimeWriteId: "rwrite_running_" + inputID,
		EventType: "session.status_running", PayloadJson: `{"type":"session.status_running"}`, RunInputIds: []string{inputID}})
	if err != nil || running.GetCommitted() == nil {
		t.Fatalf("open the run of the input that bound the Session = %v, %v", running, err)
	}
	if committed, err := f.bridge.CommitInputs(f.ctx, &bridgev1.CommitInputsRequest{Scope: scope, RuntimeInputId: inputID}); err != nil || committed.GetCommitted() == nil {
		t.Fatalf("commit the input that bound the Session = %v, %v", committed, err)
	}
	if idle, err := f.bridge.FinishIdle(f.ctx, &bridgev1.FinishIdleRequest{Scope: scope, RunId: running.GetCommitted().GetEventId(),
		StopReason: &bridgev1.IdleStopReason{Type: "end_turn"}}); err != nil || idle.GetCommitted() == nil {
		t.Fatalf("end the run of the input that bound the Session = %v, %v", idle, err)
	}
	return scope
}

func (f *separatedOwners) row(t *testing.T, query string, args ...any) string {
	t.Helper()
	var value string
	if err := f.admin.QueryRowContext(f.ctx, query, args...).Scan(&value); err != nil {
		t.Fatal(err)
	}
	return value
}

func (f *separatedOwners) updateTools(t *testing.T, tools string) {
	t.Helper()
	client := dbconnect.NewClientForTesting(f.workloads.OpenWorkload(t, "api", nil))
	service := session.NewService(agent.NewService(agent.NewPostgreSQLAgentStore(client)), nil, session.NewPostgreSQLSessionStore(client), nil)
	patch := agent.RawArray{}
	if err := json.Unmarshal([]byte(tools), &patch); err != nil {
		t.Fatal(err)
	}
	if _, err := service.Update(f.ctx, workspace.DefaultID, f.sessionID, session.UpdateRequest{ToolsPatch: &patch}); err != nil {
		t.Fatalf("the API's update of the Session's tools: %v", err)
	}
}
