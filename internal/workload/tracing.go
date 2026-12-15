package workload

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

const spanQueueCapacity = 2048

const spanExportBatch = 256

var TraceContext propagation.TextMapPropagator = traceparentOnly{}

type traceparentOnly struct{ propagation.TraceContext }

func (traceparentOnly) Inject(ctx context.Context, carrier propagation.TextMapCarrier) {
	sc := trace.SpanContextFromContext(ctx)
	if !sc.IsValid() {
		return
	}
	carrier.Set("traceparent", Traceparent(sc))
}

func (traceparentOnly) Extract(ctx context.Context, carrier propagation.TextMapCarrier) context.Context {
	sc := ParseTraceparent(carrier.Get("traceparent"))
	if !sc.IsValid() {
		return ctx
	}
	return trace.ContextWithRemoteSpanContext(ctx, sc)
}

func (traceparentOnly) Fields() []string { return []string{"traceparent"} }

func Traceparent(sc trace.SpanContext) string {
	flags := "00"
	if sc.IsSampled() {
		flags = "01"
	}
	return "00-" + sc.TraceID().String() + "-" + sc.SpanID().String() + "-" + flags
}

func ParseTraceparent(value string) trace.SpanContext {
	if len(value) != 55 || value[:3] != "00-" {
		return trace.SpanContext{}
	}
	carrier := propagation.MapCarrier{"traceparent": value}
	sc := trace.SpanContextFromContext(propagation.TraceContext{}.Extract(context.Background(), carrier))
	return sc.WithTraceState(trace.TraceState{})
}

type tracing struct {
	provider  *sdktrace.TracerProvider
	tracer    trace.Tracer
	processor *boundedSpanProcessor
}

type tracingOptions struct {
	service, environment, version string
	sampleRatio                   float64
	exporter                      sdktrace.SpanExporter
}

func newTracing(options tracingOptions) *tracing {
	res := resource.NewSchemaless(
		attribute.String("service.name", options.service),
		attribute.String("service.version", options.version),
		attribute.String("service.instance.id", diagnosticInstanceID),
		attribute.String("deployment.environment", options.environment),
	)
	providerOptions := []sdktrace.TracerProviderOption{
		sdktrace.WithResource(res),
		sdktrace.WithSampler(sdktrace.ParentBased(sdktrace.TraceIDRatioBased(options.sampleRatio))),
	}
	var processor *boundedSpanProcessor
	if options.exporter != nil {
		processor = newBoundedSpanProcessor(options.exporter)
		providerOptions = append(providerOptions, sdktrace.WithSpanProcessor(processor))
	}
	provider := sdktrace.NewTracerProvider(providerOptions...)
	return &tracing{provider: provider, tracer: provider.Tracer("github.com/tetral-ai/tetral/internal/workload"), processor: processor}
}

func newOTLPExporter(endpoint string) (sdktrace.SpanExporter, error) {
	return otlptracegrpc.New(context.Background(), otlptracegrpc.WithEndpointURL(endpoint))
}

func (t *tracing) shutdown(ctx context.Context) {
	if t == nil {
		return
	}
	_ = t.provider.Shutdown(ctx)
}

func (t *tracing) droppedSpans() uint64 {
	if t == nil || t.processor == nil {
		return 0
	}
	return t.processor.dropped.Load()
}

type boundedSpanProcessor struct {
	exporter sdktrace.SpanExporter
	queue    chan sdktrace.ReadOnlySpan
	flushes  chan chan struct{}
	dropped  atomic.Uint64
	stop     chan struct{}
	done     chan struct{}
	once     sync.Once
}

func newBoundedSpanProcessor(exporter sdktrace.SpanExporter) *boundedSpanProcessor {
	p := &boundedSpanProcessor{exporter: exporter, queue: make(chan sdktrace.ReadOnlySpan, spanQueueCapacity), flushes: make(chan chan struct{}), stop: make(chan struct{}), done: make(chan struct{})}
	go p.run()
	return p
}

func (p *boundedSpanProcessor) OnStart(context.Context, sdktrace.ReadWriteSpan) {}

func (p *boundedSpanProcessor) OnEnd(span sdktrace.ReadOnlySpan) {
	if !span.SpanContext().IsSampled() {
		return
	}
	select {
	case p.queue <- span:
	default:
		p.dropped.Add(1)
	}
}

func (p *boundedSpanProcessor) run() {
	defer close(p.done)
	batch := make([]sdktrace.ReadOnlySpan, 0, spanExportBatch)
	timer := time.NewTicker(time.Second)
	defer timer.Stop()
	flush := func() {
		if len(batch) == 0 {
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		_ = p.exporter.ExportSpans(ctx, batch)
		cancel()
		batch = batch[:0]
	}
	drain := func() {
		for {
			select {
			case span := <-p.queue:
				batch = append(batch, span)
				if len(batch) == spanExportBatch {
					flush()
				}
			default:
				flush()
				return
			}
		}
	}
	for {
		select {
		case span := <-p.queue:
			batch = append(batch, span)
			if len(batch) == spanExportBatch {
				flush()
			}
		case <-timer.C:
			flush()
		case flushed := <-p.flushes:
			drain()
			close(flushed)
		case <-p.stop:
			drain()
			return
		}
	}
}

func (p *boundedSpanProcessor) Shutdown(ctx context.Context) error {
	p.once.Do(func() { close(p.stop) })
	select {
	case <-p.done:
	case <-ctx.Done():
		return ctx.Err()
	}
	return p.exporter.Shutdown(ctx)
}

func (p *boundedSpanProcessor) ForceFlush(ctx context.Context) error {
	flushed := make(chan struct{})
	select {
	case p.flushes <- flushed:
	case <-p.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case <-flushed:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

type Span struct{ span trace.Span }

func StartRequestSpan(ctx context.Context, name, incomingTraceparent string) (context.Context, *Span) {
	options := []trace.SpanStartOption{trace.WithNewRoot(), trace.WithSpanKind(trace.SpanKindServer), trace.WithAttributes(contextAttributes(ctx)...)}
	if incoming := ParseTraceparent(incomingTraceparent); incoming.IsValid() {
		options = append(options, trace.WithLinks(trace.Link{SpanContext: incoming}))
	}
	ctx, span := CurrentTelemetry().Tracer().Start(ctx, name, options...)
	return ctx, &Span{span}
}

func StartServerSpan(ctx context.Context, name, callerTraceparent string) (context.Context, *Span) {
	if caller := ParseTraceparent(callerTraceparent); caller.IsValid() {
		ctx = trace.ContextWithRemoteSpanContext(ctx, caller)
	}
	ctx, span := CurrentTelemetry().Tracer().Start(ctx, name, trace.WithSpanKind(trace.SpanKindServer), trace.WithAttributes(contextAttributes(ctx)...))
	return ctx, &Span{span}
}

func StartRemoteChildSpan(ctx context.Context, name, parentTraceparent string) (context.Context, *Span) {
	parent := ParseTraceparent(parentTraceparent)
	if !parent.IsValid() {
		return ctx, nil
	}
	ctx = trace.ContextWithRemoteSpanContext(ctx, parent)
	ctx, span := CurrentTelemetry().Tracer().Start(ctx, name, trace.WithSpanKind(trace.SpanKindProducer), trace.WithAttributes(contextAttributes(ctx)...))
	return ctx, &Span{span}
}

func StartSpan(ctx context.Context, name string) (context.Context, *Span) {
	ctx, span := CurrentTelemetry().Tracer().Start(ctx, name, trace.WithAttributes(contextAttributes(ctx)...))
	return ctx, &Span{span}
}

func StartRemoteChildSpanAt(ctx context.Context, name, parentTraceparent string, start time.Time) (context.Context, *Span) {
	parent := ParseTraceparent(parentTraceparent)
	if !parent.IsValid() {
		return ctx, nil
	}
	options := []trace.SpanStartOption{trace.WithTimestamp(start)}
	if carrier := trace.SpanContextFromContext(ctx); carrier.IsValid() {
		options = append(options, trace.WithLinks(trace.Link{SpanContext: carrier}))
	}
	return startSpan(trace.ContextWithRemoteSpanContext(ctx, parent), name, options...)
}

func StartSpanAt(ctx context.Context, name string, start time.Time) (context.Context, *Span) {
	return startSpan(ctx, name, trace.WithTimestamp(start))
}

func startSpan(ctx context.Context, name string, options ...trace.SpanStartOption) (context.Context, *Span) {
	ctx, span := CurrentTelemetry().Tracer().Start(ctx, name, append(options, trace.WithAttributes(contextAttributes(ctx)...))...)
	return ctx, &Span{span}
}

func ContextTraceparent(ctx context.Context) string {
	sc := trace.SpanContextFromContext(ctx)
	if !sc.IsValid() {
		return ""
	}
	return Traceparent(sc)
}

func ContextWithTraceparent(ctx context.Context, traceparent string) context.Context {
	if parent := ParseTraceparent(traceparent); parent.IsValid() {
		return trace.ContextWithRemoteSpanContext(ctx, parent)
	}
	return trace.ContextWithSpanContext(ctx, trace.SpanContext{})
}

func ContextTraceSampled(ctx context.Context) bool {
	return trace.SpanContextFromContext(ctx).IsSampled()
}

func (s *Span) SetName(name string) {
	if s != nil {
		s.span.SetName(name)
	}
}

func (s *Span) SetString(key, value string) {
	if s != nil {
		s.span.SetAttributes(attribute.String(key, value))
	}
}

func (s *Span) SetInt(key string, value int64) {
	if s != nil {
		s.span.SetAttributes(attribute.Int64(key, value))
	}
}

func (s *Span) SetFailure(class, code string) {
	if s != nil {
		s.span.SetAttributes(attribute.String("error.class", class), attribute.String("error.code", code))
	}
}

func (s *Span) End() {
	if s != nil {
		s.span.End()
	}
}

func (s *Span) EndAt(end time.Time) {
	if s != nil {
		s.span.End(trace.WithTimestamp(end))
	}
}
