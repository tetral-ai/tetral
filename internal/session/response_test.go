package session

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/agent"
)

func TestAThreadAnswerShowsOnlyThePublicUsageAndNoStats(t *testing.T) {
	t.Parallel()
	createdAt := time.Date(2026, 5, 11, 12, 31, 0, 0, time.UTC)
	ephemeral1h := int64(4)
	response, err := assembleThreadResponse(&Thread{
		ID: "thrd_usage", SessionID: "sesn_usage", Role: ThreadRoleMain, Visibility: ThreadVisibilityPublic,
		Status: ThreadStatusIdle, CreatedAt: createdAt, LastActiveAt: createdAt, UpdatedAt: createdAt,
		Usage: Usage{
			InputTokens: 13, OutputTokens: 8, CacheReadInputTokens: 5,
			CacheCreation: UsageCacheCreation{Ephemeral1hInputTokens: &ephemeral1h},
		},
	}, threadAgentResponse(&agent.Agent{
		ID: "agent_test", Type: "agent", Version: 1,
		AgentConfig: agent.AgentConfig{Name: "Agent", Model: "anthropic/claude-opus-5-5"},
		CreatedAt:   createdAt, UpdatedAt: createdAt,
	}, agent.EffectiveEffort{Level: "medium", Source: agent.EffortDefault}, nil))
	if err != nil {
		t.Fatal(err)
	}
	encoded, err := json.Marshal(response)
	if err != nil {
		t.Fatal(err)
	}
	body := string(encoded)
	for _, want := range []string{
		`"usage":{"input_tokens":13,"output_tokens":8,"cache_creation":{"ephemeral_1h_input_tokens":4,"ephemeral_5m_input_tokens":null},"cache_read_input_tokens":5}`,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("thread answer %s; want %s", body, want)
		}
	}
	for _, internal := range []string{`"stats"`, "workflow_run_id", "server_tool_use", "input_total_tokens", "input_uncached_tokens", "reasoning_output_tokens", "provider_usage_json", "cache_creation_input_tokens", "request_count"} {
		if strings.Contains(body, internal) {
			t.Fatalf("thread answer %s shows the internal usage field %s", body, internal)
		}
	}
}

func TestSessionStatsCountRunningTimeAndStopAtTermination(t *testing.T) {
	t.Parallel()
	created := time.Date(2026, 7, 13, 10, 0, 0, 0, time.UTC)
	runningSince := created.Add(20 * time.Second)
	running := &Session{Status: StatusRunning, CreatedAt: created, RunningSince: &runningSince, ActiveSecondsTotal: 7}
	if got := sessionStats(running, created.Add(50*time.Second)); got.ActiveSeconds != 37 || got.DurationSeconds != 50 {
		t.Fatalf("running stats = %+v; want active 37 duration 50", got)
	}
	idle := &Session{Status: StatusIdle, CreatedAt: created, RunningSince: &runningSince, ActiveSecondsTotal: 7}
	if got := sessionStats(idle, created.Add(50*time.Second)); got.ActiveSeconds != 7 || got.DurationSeconds != 50 {
		t.Fatalf("idle stats = %+v; want active 7 duration 50", got)
	}
	terminatedAt := created.Add(80 * time.Second)
	terminated := &Session{Status: StatusTerminated, CreatedAt: created, TerminatedAt: &terminatedAt, ActiveSecondsTotal: 42}
	if got := sessionStats(terminated, created.Add(5*time.Minute)); got.ActiveSeconds != 42 || got.DurationSeconds != 80 {
		t.Fatalf("terminated stats = %+v; want active 42 duration 80", got)
	}
	if got := sessionStats(running, created.Add(10*time.Second)); got.ActiveSeconds != 7 || got.DurationSeconds != 10 {
		t.Fatalf("stats read before the run's start = %+v; want active 7 duration 10", got)
	}
}

func TestOnlyThePublicSessionStatusesAreRead(t *testing.T) {
	t.Parallel()
	for _, status := range []Status{StatusIdle, StatusRunning, StatusRescheduling, StatusTerminated} {
		if err := validateStatus(status); err != nil {
			t.Fatalf("status %q: %v", status, err)
		}
	}
	for _, status := range []Status{"preparing", "ready", "sandbox_running", "creating", "active", "releasing", "released", "failed"} {
		if err := validateStatus(status); err == nil {
			t.Fatalf("status %q was read; want a refusal", status)
		}
	}
}
