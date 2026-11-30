package workload

import (
	"context"
	"log/slog"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

type operationKey struct{ operation, outcome string }
type operationObservation struct {
	long    bool
	count   uint64
	sum     float64
	buckets []uint64
}

type OperationMetrics struct {
	mu         sync.Mutex
	service    string
	operations map[string]bool
	records    map[operationKey]operationObservation
}

func NewOperationMetrics(service string, operations ...string) *OperationMetrics {
	switch service {
	case "api", "auth", "queue", "bridge", "job-runner", "event-stream", "git-proxy", "cleanup", "computer-hub":
	default:
		panic("workload: operation metrics service " + strconv.Quote(service) + " is outside the closed workload domain")
	}
	m := &OperationMetrics{service: service, operations: map[string]bool{}, records: map[operationKey]operationObservation{}}
	m.addOperations(append(operations, "shutdown_http_drain", "shutdown_http_join", "shutdown_grpc_drain", "shutdown_grpc_cancel_join"))
	return m
}

func (m *OperationMetrics) SetOperations(operations []string) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.addOperations(operations)
}

func (m *OperationMetrics) addOperations(operations []string) {
	registered := RegisteredDeclarations(m.service) != nil
	for _, operation := range operations {
		if _, declared := lookupOperation(m.service, operation); registered && !declared {
			undeclared("operation", operation)
		}
		m.operations[operation] = true
	}
}

func (m *OperationMetrics) Observe(operation, outcome string, duration time.Duration) {
	m.record(operation, outcome, duration)
}

func (m *OperationMetrics) ObserveShutdown(logger *slog.Logger, operation, outcome string, duration time.Duration) {
	operation, outcome, count := m.record(operation, outcome, duration)
	if count == 0 || logger == nil {
		return
	}
	defer func() { _ = recover() }()
	logger.Info("workload.shutdown.phase_completed", "operation", operation, "outcome", outcome,
		"component", "workload", "duration.seconds", duration.Seconds(), "metric.observation.count", count)
}

func (m *OperationMetrics) record(operation, outcome string, duration time.Duration) (string, string, uint64) {
	if m == nil || duration < 0 {
		return "", "", 0
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.operations[operation] {
		operation = "unknown_method"
	}
	declared, _ := lookupOperation(m.service, operation)
	switch {
	case outcome == "success":
		outcome = "ok"
	case outcome == "ok", outcome == "error", outcome == "rejected", slices.Contains(declared.Errors, outcome):
	default:
		outcome = "error"
	}
	key := operationKey{operation, outcome}
	value, seen := m.records[key]
	if !seen {
		value.long = declared.Long
		value.buckets = make([]uint64, len(operationBuckets(value.long)))
	}
	value.count++
	value.sum += duration.Seconds()
	for i, bound := range operationBuckets(value.long) {
		if duration.Seconds() <= bound {
			value.buckets[i]++
		}
	}
	m.records[key] = value
	return operation, outcome, value.count
}

func (m *OperationMetrics) Collector() MetricsCollector {
	return func(context.Context) ([]Metric, error) {
		if m == nil {
			return nil, nil
		}
		m.mu.Lock()
		defer m.mu.Unlock()
		keys := make([]operationKey, 0, len(m.records))
		for key := range m.records {
			keys = append(keys, key)
		}
		sort.Slice(keys, func(i, j int) bool {
			if keys[i].operation == keys[j].operation {
				return keys[i].outcome < keys[j].outcome
			}
			return keys[i].operation < keys[j].operation
		})
		var metrics []Metric
		for _, key := range keys {
			value := m.records[key]
			name, help := "tetral_operation_duration_seconds", "Duration of a completed operation."
			if value.long {
				name, help = "tetral_long_operation_duration_seconds", "Duration of a completed long operation."
			}
			labels := []MetricLabel{{"service", m.service}, {"operation", key.operation}, {"outcome", key.outcome}}
			appendSample := func(suffix string, labels []MetricLabel, value float64) {
				metrics = append(metrics, Metric{Name: name + suffix, Family: name, Help: help, Type: "histogram", Labels: labels, Value: value})
			}
			for i, bound := range operationBuckets(value.long) {
				appendSample("_bucket", append(append([]MetricLabel(nil), labels...), MetricLabel{"le", strconv.FormatFloat(bound, 'g', -1, 64)}), float64(value.buckets[i]))
			}
			appendSample("_bucket", append(append([]MetricLabel(nil), labels...), MetricLabel{"le", "+Inf"}), float64(value.count))
			appendSample("_count", labels, float64(value.count))
			appendSample("_sum", labels, value.sum)
		}
		return metrics, nil
	}
}

func operationBuckets(long bool) []float64 {
	if long {
		return LongOperationDurationBuckets
	}
	return RequestDurationBuckets
}

func (m *OperationMetrics) Text() string {
	samples, _ := m.Collector()(context.Background())
	var builder strings.Builder
	headers := map[string]bool{}
	for _, sample := range samples {
		writeMetric(&builder, headers, sample)
	}
	return builder.String()
}
