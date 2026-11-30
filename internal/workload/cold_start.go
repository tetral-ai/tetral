package workload

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"
)

var processStarted = time.Now()

type ColdStart struct {
	mu           sync.Mutex
	telemetry    *Telemetry
	kind         string
	startKind    string
	phases       []string
	external     map[string]bool
	started      time.Time
	phaseStarted time.Time
	current      int
	durations    []time.Duration
	finished     bool
}

func BeginServiceColdStart(ctx context.Context) *ColdStart {
	c := beginColdStartAt(ctx, CurrentTelemetry(), processStarted, "service_pod", "new", []string{"config", "dependencies", "ready"})
	processColdStart.Store(c)
	return c
}

var processColdStart atomic.Pointer[ColdStart]

func failProcessColdStart(code string) {
	if c := processColdStart.Swap(nil); c != nil {
		c.Fail(context.Background(), code)
	}
}

func completeProcessColdStart() {
	if c := processColdStart.Swap(nil); c != nil {
		c.Complete(context.Background())
	}
}

func BeginColdStart(ctx context.Context, kind, startKind string, phases ...string) *ColdStart {
	return beginColdStartAt(ctx, CurrentTelemetry(), time.Now(), kind, startKind, phases)
}

type ReportedPhase struct {
	Name     string
	Duration time.Duration
}

func BeginReportedColdStart(ctx context.Context, kind, startKind string, started time.Time, reported []ReportedPhase, local ...string) *ColdStart {
	phases := make([]string, 0, len(reported)+len(local))
	for _, phase := range reported {
		phases = append(phases, phase.Name)
	}
	phases = append(phases, local...)
	c := &ColdStart{telemetry: CurrentTelemetry(), kind: kind, startKind: startKind, phases: phases, external: map[string]bool{}, started: started, phaseStarted: started, current: len(reported), durations: make([]time.Duration, len(phases))}
	for i, phase := range reported {
		c.durations[i] = phase.Duration
	}
	c.recordPhaseStarted(ctx)
	return c
}

type StoredPhase struct {
	Name       string
	Start, End time.Time
}

func RecordStoredPhase(ctx context.Context, kind string, phase StoredPhase) {
	attrs := []slog.Attr{slog.String("cold_start.kind", kind), slog.String("cold_start.phase", phase.Name)}
	event := "cold_start.phase_started"
	if !phase.End.IsZero() {
		event = "cold_start.phase_completed"
		attrs = append(attrs, slog.Int64(phase.Name+"_ms", phase.End.Sub(phase.Start).Milliseconds()))
	}
	CurrentTelemetry().logger.LogAttrs(ctx, slog.LevelInfo, event, attrs...)
}

func RecordStoredColdStart(ctx context.Context, kind, startKind, outcome string, phases []StoredPhase, external ...string) {
	c := &ColdStart{telemetry: CurrentTelemetry(), kind: kind, startKind: startKind, external: map[string]bool{}}
	for _, phase := range phases {
		c.phases = append(c.phases, phase.Name)
		c.durations = append(c.durations, phase.End.Sub(phase.Start))
	}
	for _, phase := range external {
		c.external[phase] = true
	}
	c.complete(ctx, outcome)
}

func beginColdStartAt(ctx context.Context, t *Telemetry, started time.Time, kind, startKind string, phases []string) *ColdStart {
	c := &ColdStart{telemetry: t, kind: kind, startKind: startKind, phases: phases, external: map[string]bool{}, started: started, phaseStarted: started, durations: make([]time.Duration, len(phases))}
	c.recordPhaseStarted(ctx)
	return c
}

func (c *ColdStart) External(phases ...string) *ColdStart {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, phase := range phases {
		c.external[phase] = true
	}
	return c
}

func (c *ColdStart) Phase() string {
	if c == nil {
		return ""
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.finished || c.current >= len(c.phases) {
		return ""
	}
	return c.phases[c.current]
}

func (c *ColdStart) Advance(ctx context.Context) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.finished {
		return
	}
	c.completePhase(ctx)
	if c.current == len(c.phases) {
		c.complete(ctx, "ok")
		return
	}
	c.recordPhaseStarted(ctx)
}

func (c *ColdStart) Complete(ctx context.Context) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.finished {
		return
	}
	for c.current < len(c.phases) {
		c.completePhase(ctx)
		if c.current < len(c.phases) {
			c.recordPhaseStarted(ctx)
		}
	}
	c.complete(ctx, "ok")
}

func (c *ColdStart) Fail(ctx context.Context, code string) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.finished {
		return
	}
	c.durations[min(c.current, len(c.phases)-1)] = time.Since(c.phaseStarted)
	c.complete(ctx, code)
}

func (c *ColdStart) completePhase(ctx context.Context) {
	now := time.Now()
	elapsed := now.Sub(c.phaseStarted)
	c.durations[c.current] = elapsed
	phase := c.phases[c.current]
	c.telemetry.logger.LogAttrs(ctx, slog.LevelInfo, "cold_start.phase_completed",
		slog.String("cold_start.kind", c.kind), slog.String("cold_start.phase", phase), slog.Int64(phase+"_ms", elapsed.Milliseconds()))
	c.current++
	c.phaseStarted = now
}

func (c *ColdStart) recordPhaseStarted(ctx context.Context) {
	c.telemetry.logger.LogAttrs(ctx, slog.LevelInfo, "cold_start.phase_started",
		slog.String("cold_start.kind", c.kind), slog.String("cold_start.phase", c.phases[c.current]))
}

func (c *ColdStart) complete(ctx context.Context, outcome string) {
	c.finished = true
	attrs := []slog.Attr{slog.String("cold_start.kind", c.kind), slog.String("cold_start.start_kind", c.startKind), slog.String("outcome", outcome)}
	var total, engine time.Duration
	for i, phase := range c.phases {
		attrs = append(attrs, slog.Int64(phase+"_ms", c.durations[i].Milliseconds()))
		total += c.durations[i]
		if !c.external[phase] {
			engine += c.durations[i]
		}
	}
	c.telemetry.logger.LogAttrs(ctx, slog.LevelInfo, "cold_start.completed", attrs...)
	if outcome != "ok" {
		return
	}
	service := c.telemetry.service
	for i, phase := range c.phases {
		c.telemetry.phases.Observe(c.durations[i].Seconds(), service, c.kind, phase)
	}
	c.telemetry.coldStarts.Observe(total.Seconds(), service, c.kind, "total")
	c.telemetry.coldStarts.Observe(engine.Seconds(), service, c.kind, "engine")
}
