package delivery

import (
	"context"
	"sync"
	"time"

	"github.com/tetral-ai/tetral/internal/workload"
)

const (
	outcomeDone           = "done"
	outcomePaused         = "paused"
	outcomeFailed         = "failed"
	outcomeRefusedForGood = "refused_for_good"
)

type Metrics struct {
	mu       sync.Mutex
	outcomes map[string]int64
	owed     map[[2]string]owedSession
}

type owedSession struct {
	since   time.Time
	stalled bool
}

type owedChange struct {
	session [2]string
	owed    time.Duration
}

func (m *Metrics) sawOwed(sessions [][2]string, now time.Time, stalledAfter time.Duration) (stalled, resumed []owedChange) {
	if m == nil {
		return nil, nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	seen := make(map[[2]string]owedSession, len(sessions))
	for _, session := range sessions {
		owed, found := m.owed[session]
		if !found {
			owed = owedSession{since: now}
		}
		if !owed.stalled && now.Sub(owed.since) >= stalledAfter {
			owed.stalled = true
			stalled = append(stalled, owedChange{session: session, owed: now.Sub(owed.since)})
		}
		seen[session] = owed
	}
	for session, owed := range m.owed {
		if _, still := seen[session]; !still && owed.stalled {
			resumed = append(resumed, owedChange{session: session, owed: now.Sub(owed.since)})
		}
	}
	m.owed = seen
	return stalled, resumed
}

func (m *Metrics) observe(outcome string) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.outcomes == nil {
		m.outcomes = map[string]int64{}
	}
	m.outcomes[outcome]++
}

func (m *Metrics) Collector() workload.MetricsCollector {
	return func(context.Context) ([]workload.Metric, error) {
		m.mu.Lock()
		defer m.mu.Unlock()
		metrics := make([]workload.Metric, 0, 6)
		for _, outcome := range []string{outcomeDone, outcomeFailed, outcomePaused, outcomeRefusedForGood} {
			metrics = append(metrics, workload.Metric{
				Name:   "tetral_agent_controller_delivery_steps_total",
				Help:   "Delivery steps by outcome.",
				Type:   "counter",
				Labels: []workload.MetricLabel{{Name: "outcome", Value: outcome}},
				Value:  float64(m.outcomes[outcome]),
			})
		}
		stalled := 0
		for _, owed := range m.owed {
			if owed.stalled {
				stalled++
			}
		}
		metrics = append(metrics,
			workload.Metric{Name: "tetral_agent_controller_owed_sessions", Help: "Sessions that owed work at the last complete scan.", Type: "gauge", Value: float64(len(m.owed))},
			workload.Metric{Name: "tetral_agent_controller_stalled_sessions", Help: "Sessions found owing work at every scan for longer than the stall limit.", Type: "gauge", Value: float64(stalled)},
		)
		return metrics, nil
	}
}
