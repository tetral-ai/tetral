package computerhub

import (
	"context"
	"time"

	"github.com/tetral-ai/tetral/internal/hubstore"

	"github.com/tetral-ai/tetral/internal/computer"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/instance"
	"github.com/tetral-ai/tetral/internal/workload"
)

type hubMetrics struct {
	registry         *workload.Registry
	openStreams      *workload.Gauge
	started          *workload.Counter
	ended            *workload.Counter
	queueWait        *workload.Histogram
	requestQueueWait *workload.Histogram
	requests         *workload.PressurePoint
}

const (
	requestsPoint      = "computerhub_controller_requests"
	requestCauseFailed = "failed"
)

const (
	endDrain           = "drain"
	endAgeLimit        = "age_limit"
	endStalled         = "stalled"
	endConnectionEnded = "connection_ended"
	endMoved           = "moved"
	endClientClosed    = "client_closed"
)

func newHubMetrics() *hubMetrics {
	registry := workload.NewRegistry(ServiceName)
	m := &hubMetrics{
		registry:         registry,
		openStreams:      registry.Gauge("computerhub_open_streams", "Client streams this process holds."),
		started:          registry.Counter("computerhub_connections_started_total", "Connected events written, by new or resumed connection.", "kind"),
		ended:            registry.Counter("computerhub_streams_ended_total", "Streams this process held, each counted once when it ends, by the first cause that ended it.", "cause"),
		queueWait:        registry.Histogram("computerhub_instructions_queue_wait_seconds", "Time from storing a Session instruction to its first write to a stream."),
		requestQueueWait: registry.Histogram("computerhub_controller_requests_queue_wait_seconds", "Time from creating a Controller request to its claim."),
		requests:         workload.NewPressurePoint(registry, requestsPoint, requestCauseFailed),
	}
	m.openStreams.Set(0)
	return m
}

func (m *hubMetrics) streamStarted(resumed bool) {
	if m == nil {
		return
	}
	kind := "new"
	if resumed {
		kind = "resumed"
	}
	m.started.Add(1, kind)
	m.openStreams.Add(1)
}

func (m *hubMetrics) streamEnded() {
	if m != nil {
		m.openStreams.Add(-1)
	}
}

func (m *hubMetrics) streamEndedBy(cause string) {
	if m != nil {
		m.ended.Add(1, cause)
	}
}

func (m *hubMetrics) instructionDelivered(queued time.Duration) {
	if m != nil {
		m.queueWait.Observe(queued.Seconds())
	}
}

func (m *hubMetrics) requestClaimed(ctx context.Context, queued time.Duration) {
	if m != nil {
		m.requests.Admit(ctx)
		m.requestQueueWait.Observe(queued.Seconds())
	}
}

func (m *hubMetrics) requestFailed(ctx context.Context) {
	if m != nil {
		_ = m.requests.Reject(ctx, requestCauseFailed)
	}
}

func requestPressure(database *dbconnect.Client) workload.MetricsCollector {
	return func(ctx context.Context) ([]workload.Metric, error) {
		var pressure computer.RequestPressure
		pressure, err := (&hubstore.Store{Database: database}).RequestPressure(ctx)
		if err != nil {
			return nil, err
		}
		return []workload.Metric{
			{Name: "computerhub_controller_requests_queued", Help: "Controller requests pending.", Type: "gauge", Value: float64(pressure.Queued)},
			{Name: "computerhub_controller_requests_oldest_queued_seconds", Help: "Age of the oldest pending Controller request.", Type: "gauge", Value: pressure.OldestQueuedSeconds},
			{Name: "computerhub_controller_requests_in_progress", Help: "Controller requests claimed and not yet fulfilled.", Type: "gauge", Value: float64(pressure.InProgress)},
		}, nil
	}
}

func instructionPressure(database *dbconnect.Client) workload.MetricsCollector {
	return func(ctx context.Context) ([]workload.Metric, error) {
		var pressure instance.InstructionPressure
		pressure, err := (&hubstore.Store{Database: database}).InstructionPressure(ctx)
		if err != nil {
			return nil, err
		}
		return []workload.Metric{
			{Name: "computerhub_instructions_in_progress", Help: "Session instructions written to a stream whose final report is not stored.", Type: "gauge", Value: float64(pressure.InProgress)},
			{Name: "computerhub_instructions_queued", Help: "Session instructions stored and not yet written to any stream.", Type: "gauge", Value: float64(pressure.Queued)},
			{Name: "computerhub_instructions_oldest_queued_seconds", Help: "Age of the oldest Session instruction not yet written to any stream.", Type: "gauge", Value: pressure.OldestQueuedSeconds},
		}, nil
	}
}
