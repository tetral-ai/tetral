package delivery

import (
	"context"
	"sync"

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
		metrics := make([]workload.Metric, 0, 4)
		for _, outcome := range []string{outcomeDone, outcomeFailed, outcomePaused, outcomeRefusedForGood} {
			metrics = append(metrics, workload.Metric{
				Name:   "tetral_agent_controller_delivery_steps_total",
				Help:   "Delivery steps by outcome.",
				Type:   "counter",
				Labels: []workload.MetricLabel{{Name: "outcome", Value: outcome}},
				Value:  float64(m.outcomes[outcome]),
			})
		}
		return metrics, nil
	}
}
