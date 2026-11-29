package integration

import (
	"context"
	"encoding/json"
	"os"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/queue"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/sessionfixture"
	"github.com/tetral-ai/tetral/internal/workspace"
	agentruntimev1 "github.com/tetral-ai/tetral/services/agent-runtime/gen/tetral/agent_runtime/v1"
	jobrunner "github.com/tetral-ai/tetral/services/job-runner"
)

func TestPostgreSQLSeparatedOwnersRuntimeConfiguration(t *testing.T) {
	raw, err := os.ReadFile("testdata/service-configuration.json")
	if err != nil {
		t.Fatal(err)
	}
	var vectors map[string]string
	if err := json.Unmarshal(raw, &vectors); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"configured", "empty"} {
		t.Run(name, func(t *testing.T) {
			f := newSeparatedOwners(t, "config_"+name, false)
			agent := `{"name":"original","model":"anthropic/claude-opus-5-5","system":null,"tools":[{"type":"tetral_agent_toolset"},{"type":"mcp_toolset","mcp_server_name":"obsolete"}],"mcp_servers":[{"type":"url","name":"obsolete","url":"https://obsolete.example/mcp"}]}`
			installed := `{"tools":[{"type":"tetral_agent_toolset"}],"mcp_servers":[]}`
			if name == "configured" {
				agent = `{"name":"original","model":"anthropic/claude-opus-5-5","system":"Operate as the session specialist.","tools":[{"type":"tetral_agent_toolset"}],"mcp_servers":[]}`
				installed = `{"tools":[{"type":"tetral_agent_toolset"},{"type":"mcp_toolset","mcp_server_name":"github","default_config":{"enabled":false,"permission_policy":{"type":"always_ask"}},"configs":[{"name":"github_search","enabled":true,"permission_policy":{"type":"always_allow"}}]}],"mcp_servers":[{"type":"url","name":"github","url":"https://api.githubcopilot.com/mcp/"}]}`
			}
			sessionfixture.SeedBridgeAPIAgentConfig(t, f.admin, "default", f.sessionID, agent)
			f.sql(t, `UPDATE sessions SET config_generation=7,installed_tools_json=$1 WHERE workspace_id='default' AND id=$2`, installed, f.sessionID)
			scope := f.declare(t)
			sender := separatedSender()
			result, err := (jobrunner.RuntimePodDirectDeliverer{Store: f.runner, Sender: sender}).DeliverRuntimeJob(f.ctx, f.configJob(t, 1))
			if err != nil || result.Status != jobrunner.RuntimeDeliveryAccepted || len(sender.requests) != 1 {
				t.Fatalf("hot delivery result/send count=%#v/%v/%d", result, err, len(sender.requests))
			}
			request, ok := sender.requests[0].(*agentruntimev1.ApplyRuntimeConfigRequest)
			if !ok || request.GetSessionConfig().GetGeneration() != 7 {
				t.Fatalf("hot current generation: %v", sender.requests[0])
			}
			if hot := request.GetSessionConfig().GetContentJson(); hot != vectors[name] {
				t.Fatalf("hot config text = %s; want %s", hot, vectors[name])
			}
			if cold := f.cold(t, scope).GetRuntimeConfigJson(); cold != vectors[name] {
				t.Fatalf("cold config text = %s; want %s", cold, vectors[name])
			}
			t.Logf("hot and cold texts equal the literal; stale queued generation=1 rebuilt=7; sends=1")
		})
	}
}

type configAnswerSender struct {
	*recordingRuntimeCommandSender
	answers []*agentruntimev1.ApplyRuntimeConfigResponse
	sent    int
}

func (s *configAnswerSender) ApplyRuntimeConfig(_ context.Context, _ jobrunner.RuntimePodTarget, _ *agentruntimev1.ApplyRuntimeConfigRequest) (*agentruntimev1.ApplyRuntimeConfigResponse, error) {
	answer := s.answers[min(s.sent, len(s.answers)-1)]
	s.sent++
	return answer, nil
}

func configRejected(reason agentruntimev1.ApplyRuntimeConfigFailure, retryable bool) *agentruntimev1.ApplyRuntimeConfigResponse {
	return &agentruntimev1.ApplyRuntimeConfigResponse{Outcome: &agentruntimev1.ApplyRuntimeConfigResponse_Rejected{Rejected: &agentruntimev1.ApplyRuntimeConfigRejected{Reason: reason, Retryable: retryable}}}
}

func TestPostgreSQLSeparatedOwnersRuntimeConfigAnswers(t *testing.T) {
	busy := configRejected(agentruntimev1.ApplyRuntimeConfigFailure_APPLY_RUNTIME_CONFIG_FAILURE_CONTROL_BUSY, true)
	applied := &agentruntimev1.ApplyRuntimeConfigResponse{Outcome: &agentruntimev1.ApplyRuntimeConfigResponse_Applied{Applied: &agentruntimev1.ApplyRuntimeConfigApplied{}}}
	for _, tc := range []struct {
		name         string
		expiredLease bool
		answers      []*agentruntimev1.ApplyRuntimeConfigResponse
		sends        int
		status       string
		attempts     int
		waiting      int
	}{
		{name: "deferred_three_times_then_applied", answers: []*agentruntimev1.ApplyRuntimeConfigResponse{busy, busy, busy, applied}, sends: 4, status: queue.StatusAcknowledged, attempts: 1, waiting: 0},
		{name: "deferred_after_an_expired_lease", expiredLease: true, answers: []*agentruntimev1.ApplyRuntimeConfigResponse{busy, busy, busy, applied}, sends: 4, status: queue.StatusAcknowledged, attempts: 2, waiting: 1},
		{name: "rejected_not_retryable", answers: []*agentruntimev1.ApplyRuntimeConfigResponse{configRejected(agentruntimev1.ApplyRuntimeConfigFailure_APPLY_RUNTIME_CONFIG_FAILURE_CONFIG_INVALID, false)}, sends: 1, status: queue.StatusDeadLettered, attempts: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newSeparatedOwners(t, "config_answer_"+tc.name, false)
			f.declareIdle(t)
			f.updateTools(t, `[{"type":"tetral_agent_toolset","default_config":{"enabled":false}}]`)
			job := func() (string, int) {
				t.Helper()
				var status string
				var attempts int
				if err := f.admin.QueryRowContext(f.ctx, `SELECT status, attempt_count FROM queue_jobs WHERE dedupe_key=$1`,
					queue.FormatRuntimeConfigUpdateDedupeKey("default", f.sessionID, "2")).Scan(&status, &attempts); err != nil {
					t.Fatal(err)
				}
				return status, attempts
			}
			if tc.expiredLease {
				leased, err := leaseJobRunnerJobs(f.queue, "config-answer-lost", 1)
				if err != nil || len(leased) != 1 || leased[0].Kind != queue.KindRuntimeConfigUpdate {
					t.Fatalf("lease the config job = %v, %v", leased, err)
				}
				f.sql(t, `UPDATE queue_jobs SET leased_until=clock_timestamp()-interval '1 second' WHERE id=$1`, leased[0].ID)
				if reclaimed, err := f.queue.ReclaimExpiredLeases(f.ctx, queue.ReclaimExpiredLeasesRequest{WorkspaceID: workspace.DefaultID, Kind: queue.KindRuntimeConfigUpdate}); err != nil || reclaimed != 1 {
					t.Fatalf("the Queue's sweep of the expired lease = %d, %v; want one reclaimed", reclaimed, err)
				}
			}
			sender := &configAnswerSender{recordingRuntimeCommandSender: separatedSender(), answers: tc.answers}
			worker := f.worker(sender)
			for deadline := time.Now().Add(45 * time.Second); sender.sent < tc.sends; {
				before := sender.sent
				if _, err := acquireAndJoinJobRunnerActive(f.ctx, worker); err != nil {
					t.Fatal(err)
				}
				if sender.sent > before && sender.sent < tc.sends {
					if status, attempts := job(); status != queue.StatusPending || attempts != tc.waiting {
						t.Fatalf("after deferral %d the job is %s with %d attempts; want pending with %d", sender.sent, status, attempts, tc.waiting)
					}
				}
				if time.Now().After(deadline) {
					t.Fatalf("%d sends before the deadline; want %d", sender.sent, tc.sends)
				}
			}
			if status, attempts := job(); status != tc.status || attempts != tc.attempts || sender.sent != tc.sends {
				t.Fatalf("the job is %s with %d attempts after %d sends; want %s with %d after %d", status, attempts, sender.sent, tc.status, tc.attempts, tc.sends)
			}
		})
	}
}
