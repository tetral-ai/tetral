package upkeep

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/tetral-ai/tetral/internal/upkeepstore"

	"github.com/tetral-ai/tetral/internal/workload"
	agentcontroller "github.com/tetral-ai/tetral/services/agent-controller"
)

type Metrics struct {
	Operations          *workload.OperationMetrics
	mu                  sync.Mutex
	idleReleaseRuns     int64
	idleReleases        int64
	idleReleaseDuration time.Duration
	// retentionBudgetExhausted counts, per retention phase, the phases that
	// stopped on their batch budget with a full last batch.
	retentionBudgetExhausted map[string]int64
	// requestsExpired counts, per cause, the Controller requests the
	// computer phase returned to pending or expired.
	requestsExpired map[string]int64
}

func NewMetrics() *Metrics {
	return &Metrics{Operations: workload.NewOperationMetrics(agentcontroller.ServiceName, "idle_release")}
}

// ObserveRetention records one retention phase. Only a phase that spent its
// batch budget while its last probe still found an eligible row increments the
// budget-exhausted counter; running out of candidates or failing does not.
func (m *Metrics) ObserveRetention(result upkeepstore.RetentionResult) {
	if m == nil || !result.BudgetExhausted {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.retentionBudgetExhausted == nil {
		m.retentionBudgetExhausted = map[string]int64{}
	}
	m.retentionBudgetExhausted[result.Phase]++
}

// ObserveComputerPhase records the Controller requests one computer phase
// returned to pending (claim_expired) and expired (pending_expired).
func (m *Metrics) ObserveComputerPhase(result upkeepstore.ComputerResult) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.requestsExpired == nil {
		m.requestsExpired = map[string]int64{}
	}
	m.requestsExpired[upkeepstore.RequestCauseClaimExpired] += int64(result.ClaimsExpired)
	m.requestsExpired[upkeepstore.RequestCausePendingExpired] += int64(result.PendingExpired)
}

// ObserveClaimDue records one scheduling phase: its outcome and duration in the
// operation histogram, and its committed claims and duration in the counters.
func (m *Metrics) ObserveIdleRelease(released int, duration time.Duration, err error) {
	if m == nil {
		return
	}
	m.Operations.Observe("idle_release", passOutcome(err), duration)
	if released < 0 {
		released = 0
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.idleReleaseRuns++
	m.idleReleases += int64(released)
	if duration > 0 {
		m.idleReleaseDuration += duration
	}
}

func (m *Metrics) Collector() workload.MetricsCollector {
	return func(context.Context) ([]workload.Metric, error) {
		if m == nil {
			return nil, nil
		}
		m.mu.Lock()
		runs := m.idleReleaseRuns
		releases := m.idleReleases
		durationMS := m.idleReleaseDuration.Milliseconds()
		idempotencyExhausted := m.retentionBudgetExhausted[upkeepstore.RetentionPhaseIdempotency]
		streamChangesExhausted := m.retentionBudgetExhausted[upkeepstore.RetentionPhaseStreamChanges]
		claimsExpired := m.requestsExpired[upkeepstore.RequestCauseClaimExpired]
		pendingExpired := m.requestsExpired[upkeepstore.RequestCausePendingExpired]
		m.mu.Unlock()
		samples := []workload.Metric{
			{
				Name:  "tetral_agent_controller_idle_release_runs_total",
				Help:  "Idle release passes.",
				Type:  "counter",
				Value: float64(runs),
			},
			{
				Name:  "tetral_agent_controller_idle_releases_total",
				Help:  "Sessions released by an idle release pass.",
				Type:  "counter",
				Value: float64(releases),
			},
			{
				Name:  "tetral_agent_controller_idle_release_duration_ms_total",
				Help:  "Total idle release pass duration in milliseconds.",
				Type:  "counter",
				Value: float64(durationMS),
			},
			{
				Name:   "tetral_agent_controller_retention_budget_exhausted_total",
				Help:   "Retention phases that stopped on their batch budget while eligible rows remained.",
				Type:   "counter",
				Labels: []workload.MetricLabel{{Name: "phase", Value: upkeepstore.RetentionPhaseIdempotency}},
				Value:  float64(idempotencyExhausted),
			},
			{
				Name:   "tetral_agent_controller_retention_budget_exhausted_total",
				Help:   "Retention phases that stopped on their batch budget while eligible rows remained.",
				Type:   "counter",
				Labels: []workload.MetricLabel{{Name: "phase", Value: upkeepstore.RetentionPhaseStreamChanges}},
				Value:  float64(streamChangesExhausted),
			},
			{
				Name:   "tetral_agent_controller_computer_requests_expired_total",
				Help:   "Computer requests the upkeep pass returned to pending or expired.",
				Type:   "counter",
				Labels: []workload.MetricLabel{{Name: "cause", Value: upkeepstore.RequestCauseClaimExpired}},
				Value:  float64(claimsExpired),
			},
			{
				Name:   "tetral_agent_controller_computer_requests_expired_total",
				Help:   "Computer requests the upkeep pass returned to pending or expired.",
				Type:   "counter",
				Labels: []workload.MetricLabel{{Name: "cause", Value: upkeepstore.RequestCausePendingExpired}},
				Value:  float64(pendingExpired),
			},
		}
		observations, _ := m.Operations.Collector()(context.Background())
		return append(samples, observations...), nil
	}
}

// passOutcome classifies the phase itself. A phase that finished with
// failed candidate claims is an error, even when a claim failed on its own
// deadline.
func passOutcome(err error) string {
	var failures *idleReleaseFailuresError
	switch {
	case err == nil:
		return "success"
	case errors.As(err, &failures):
		return "error"
	case errors.Is(err, context.Canceled):
		return "cancelled"
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	default:
		return "error"
	}
}
