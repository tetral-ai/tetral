package workload

import (
	"context"
	"log/slog"
	"sync/atomic"
	"time"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

type Telemetry struct {
	service    string
	logger     *slog.Logger
	tracing    *tracing
	metrics    *Registry
	slowQuery  time.Duration
	operations *Histogram
	long       *Histogram
	phases     *Histogram
	coldStarts *Histogram
	statements *Histogram
	shutdown   func(context.Context)
}

type TelemetryOptions struct {
	Service     string
	Environment string
	Version     string
	Logger      *slog.Logger

	Exporter sdktrace.SpanExporter

	SyncExporter sdktrace.SpanExporter

	SampleRatio float64
	SlowQuery   time.Duration
}

func NewTelemetry(options TelemetryOptions) *Telemetry {
	if options.SlowQuery <= 0 {
		options.SlowQuery = defaultSlowQuery
	}
	if options.Logger == nil {
		options.Logger = NewLogger(discardWriter{}, options.Service, options.Environment, options.Version)
	}
	t := &Telemetry{
		service:   options.Service,
		logger:    options.Logger,
		tracing:   newTracing(tracingOptions{service: options.Service, environment: defaultString(options.Environment, DefaultDeploymentEnvironment), version: defaultString(options.Version, DefaultServiceVersion), sampleRatio: options.SampleRatio, exporter: options.Exporter}),
		metrics:   NewRegistry(options.Service),
		slowQuery: options.SlowQuery,
	}
	t.operations = t.metrics.Histogram("tetral_operation_duration_seconds", "Duration of a completed operation.", "service", "operation", "outcome")
	t.long = t.metrics.Histogram("tetral_long_operation_duration_seconds", "Duration of a completed long operation.", "service", "operation", "outcome")
	t.phases = t.metrics.Histogram("cold_start_phase_seconds", "Duration of one completed cold start phase.", "service", "kind", "phase")
	t.coldStarts = t.metrics.Histogram("cold_start_seconds", "Duration of a completed cold start, in total and Engine's part.", "service", "kind", "scope")
	t.statements = t.metrics.Histogram("db_client_operation_duration_seconds", "Elapsed client time of one named database operation or lock acquisition.", "service", "operation", "outcome")
	if options.SyncExporter != nil {
		t.tracing.provider.RegisterSpanProcessor(sdktrace.NewSimpleSpanProcessor(options.SyncExporter))
	}
	t.shutdown = t.tracing.shutdown
	return t
}

type discardWriter struct{}

func (discardWriter) Write(line []byte) (int, error) { return len(line), nil }

const defaultSlowQuery = 250 * time.Millisecond

var installedTelemetry atomic.Pointer[Telemetry]

var fallbackTelemetry = NewTelemetry(TelemetryOptions{Service: "unknown"})

func InstallTelemetry(t *Telemetry) func() {
	previous := installedTelemetry.Swap(t)
	return func() { installedTelemetry.Store(previous) }
}

func CurrentTelemetry() *Telemetry {
	if t := installedTelemetry.Load(); t != nil {
		return t
	}
	return fallbackTelemetry
}

func (t *Telemetry) Service() string { return t.service }

func (t *Telemetry) Registry() *Registry { return t.metrics }

func (t *Telemetry) Tracer() trace.Tracer { return t.tracing.tracer }

func (t *Telemetry) SlowQueryThreshold() time.Duration { return t.slowQuery }

func (t *Telemetry) Logger() *slog.Logger { return t.logger }

func (t *Telemetry) Collector() MetricsCollector {
	return func(ctx context.Context) ([]Metric, error) {
		metrics, _ := t.metrics.Collector()(ctx)
		return append(metrics, Metric{Name: "tetral_diagnostic_spans_dropped_total", Help: "Spans refused because the export queue was full.", Type: "counter", Value: float64(t.tracing.droppedSpans())}), nil
	}
}

func (t *Telemetry) Shutdown(ctx context.Context) {
	if t != nil && t.shutdown != nil {
		t.shutdown(ctx)
	}
}

func (t *Telemetry) ObserveStatement(ctx context.Context, operation string, started time.Time, err error) {
	elapsed := time.Since(started)
	outcome := "ok"
	if err != nil {
		outcome = "error"
	}
	t.statements.Observe(elapsed.Seconds(), t.service, operation, outcome)
	if elapsed > t.slowQuery {
		t.logger.LogAttrs(ctx, slog.LevelWarn, "db.query.slow", slog.String("operation", operation), slog.Int64("duration_ms", elapsed.Milliseconds()))
	}
}
