package workload

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"
)

type processGuardKey struct{}
type processGuard struct {
	mu       sync.Mutex
	started  time.Time
	budget   time.Duration
	owner    *ProcessLogger
	timer    *time.Timer
	finished bool
}

func RunProcess(run func(context.Context) error) error {
	signalCtx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	guard := &processGuard{}
	ctx := context.WithValue(signalCtx, processGuardKey{}, guard)
	done := make(chan struct{})
	defer close(done)
	defer guard.finish()
	go func() {
		select {
		case <-signalCtx.Done():
			BeginProcessShutdown(ctx)
		case <-done:
		}
	}()
	return run(ctx)
}

func ConfigureProcessShutdown(ctx context.Context, budget time.Duration, owner *ProcessLogger) {
	if ctx == nil {
		return
	}
	guard, _ := ctx.Value(processGuardKey{}).(*processGuard)
	if guard == nil {
		return
	}
	if budget <= 0 {
		panic("process shutdown budget must be positive")
	}
	guard.mu.Lock()
	defer guard.mu.Unlock()
	if guard.budget != 0 {
		panic("process shutdown budget already configured")
	}
	guard.budget, guard.owner = budget, owner
	guard.arm()
}

func BeginProcessShutdown(ctx context.Context) {
	if ctx == nil {
		return
	}
	guard, _ := ctx.Value(processGuardKey{}).(*processGuard)
	if guard == nil {
		return
	}
	guard.mu.Lock()
	defer guard.mu.Unlock()
	if guard.started.IsZero() {
		guard.started = time.Now()
	}
	guard.arm()
}

func ProcessCleanup(ctx context.Context, cleanup func()) {
	BeginProcessShutdown(ctx)
	cleanup()
}

func (g *processGuard) arm() {
	if g.finished || g.timer != nil || g.started.IsZero() || g.budget == 0 {
		return
	}
	g.timer = time.AfterFunc(time.Until(g.started.Add(g.budget)), func() {
		g.mu.Lock()
		defer g.mu.Unlock()
		if g.finished {
			return
		}
		if g.owner != nil {
			WriteFailure(context.Background(), g.owner.Logger, "workload.shutdown.incomplete", "process_shutdown_timeout",
				CauseOf(fmt.Errorf("shutdown still running %s after it began; the process exits", g.budget)),
				"operation", "workload.shutdown", "event.kind", "shutdown", "component", "workload", "duration.ms", time.Since(g.started).Milliseconds())
		}
		os.Exit(1)
	})
}

func (g *processGuard) finish() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.finished = true
	if g.timer != nil {
		g.timer.Stop()
	}
}
