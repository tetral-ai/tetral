package diskguard

import (
	"context"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/tetral-ai/tetral/internal/workload"
)

const (
	EnvPaths           = "TETRAL_DISK_PATHS"
	EnvWarnUsedPercent = "TETRAL_DISK_WARN_USED_PERCENT"
	EnvWarnFreeBytes   = "TETRAL_DISK_WARN_FREE_BYTES"
	EnvStopFreeBytes   = "TETRAL_DISK_STOP_FREE_BYTES"

	defaultWarnUsedPercent = 80
	defaultWarnFreeBytes   = 10 << 30
	defaultStopFreeBytes   = 2 << 30
	defaultInterval        = 15 * time.Second
)

type Config struct {
	Paths           []string
	WarnUsedPercent int
	WarnFreeBytes   uint64
	StopFreeBytes   uint64
	Interval        time.Duration
}

type Space struct {
	TotalBytes uint64
	FreeBytes  uint64
}

type Measure func(path string) (Space, error)

func ConfigFromEnv(getenv func(string) string, always ...string) (Config, error) {
	cfg := Config{WarnUsedPercent: defaultWarnUsedPercent, WarnFreeBytes: defaultWarnFreeBytes, StopFreeBytes: defaultStopFreeBytes, Interval: defaultInterval}
	seen := map[string]bool{}
	for _, path := range append(always, strings.Split(getenv(EnvPaths), ",")...) {
		if path = strings.TrimSpace(path); path != "" && !seen[path] {
			seen[path] = true
			cfg.Paths = append(cfg.Paths, path)
		}
	}
	if raw := getenv(EnvWarnUsedPercent); raw != "" {
		value, err := strconv.Atoi(raw)
		if err != nil || value < 1 || value > 99 {
			return Config{}, workload.NewConfigError(EnvWarnUsedPercent + " must be a whole number from 1 to 99")
		}
		cfg.WarnUsedPercent = value
	}
	for _, item := range []struct {
		name string
		dest *uint64
	}{{EnvWarnFreeBytes, &cfg.WarnFreeBytes}, {EnvStopFreeBytes, &cfg.StopFreeBytes}} {
		if raw := getenv(item.name); raw != "" {
			value, err := strconv.ParseUint(raw, 10, 63)
			if err != nil || value == 0 {
				return Config{}, workload.NewConfigError(item.name + " must be a positive number of bytes")
			}
			*item.dest = value
		}
	}
	if cfg.StopFreeBytes > cfg.WarnFreeBytes {
		return Config{}, workload.NewConfigError(EnvStopFreeBytes + " must not be above " + EnvWarnFreeBytes)
	}
	return cfg, nil
}

func Statfs(path string) (Space, error) {
	var stat syscall.Statfs_t
	if err := syscall.Statfs(path, &stat); err != nil {
		return Space{}, err
	}
	block := uint64(stat.Bsize) //nolint:gosec
	return Space{TotalBytes: stat.Blocks * block, FreeBytes: stat.Bavail * block}, nil
}

type Guard struct {
	cfg     Config
	measure Measure
	logger  *slog.Logger

	mu      sync.Mutex
	warned  map[string]bool
	stopped map[string]bool
	failed  map[string]bool
	stop    atomic.Bool
}

func New(cfg Config, measure Measure, logger *slog.Logger) *Guard {
	if measure == nil {
		measure = Statfs
	}
	if logger == nil {
		logger = workload.ComponentLogger("diskguard")
	}
	if cfg.Interval <= 0 {
		cfg.Interval = defaultInterval
	}
	return &Guard{cfg: cfg, measure: measure, logger: logger, warned: map[string]bool{}, stopped: map[string]bool{}, failed: map[string]bool{}}
}

func (g *Guard) GrowthStopped() bool { return g != nil && g.stop.Load() }

func (g *Guard) Metrics(context.Context) ([]workload.Metric, error) {
	var stopped float64
	if g.GrowthStopped() {
		stopped = 1
	}
	return []workload.Metric{{Name: "tetral_disk_growth_stopped", Help: "Whether a watched disk is below its floor, so that requests that store are refused.", Type: "gauge", Value: stopped}}, nil
}

func (g *Guard) Run(ctx context.Context) {
	if g == nil || len(g.cfg.Paths) == 0 {
		return
	}
	tick := time.NewTicker(g.cfg.Interval)
	defer tick.Stop()
	for {
		g.Check(ctx)
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

func (g *Guard) Check(ctx context.Context) {
	g.mu.Lock()
	defer g.mu.Unlock()
	for _, path := range g.cfg.Paths {
		space, err := g.measure(path)
		if err != nil {
			if !g.failed[path] {
				g.failed[path] = true
				workload.WriteFailure(ctx, g.logger, "disk.measure_failed", "disk_measure_failed", workload.CauseOf(err), slog.String("disk.path", path))
			}
			continue
		}
		g.failed[path] = false
		used := 0
		if space.TotalBytes > 0 {
			used = int((space.TotalBytes - min(space.FreeBytes, space.TotalBytes)) * 100 / space.TotalBytes) //nolint:gosec
		}
		attrs := []any{slog.String("disk.path", path), slog.Uint64("disk.free_bytes", space.FreeBytes), slog.Uint64("disk.total_bytes", space.TotalBytes), slog.Int("disk.used_percent", used)}
		warn := used >= g.cfg.WarnUsedPercent && space.FreeBytes < g.cfg.WarnFreeBytes
		if warn != g.warned[path] {
			g.warned[path] = warn
			if warn {
				g.logger.WarnContext(ctx, "disk.space_low", attrs...)
			} else {
				g.logger.InfoContext(ctx, "disk.space_recovered", attrs...)
			}
		}
		stop := space.FreeBytes < g.cfg.StopFreeBytes
		if g.stopped[path] && !stop && space.FreeBytes < g.cfg.StopFreeBytes+g.cfg.StopFreeBytes/2 {
			stop = true
		}
		if stop != g.stopped[path] {
			g.stopped[path] = stop
			if stop {
				workload.WriteFailure(ctx, g.logger, "disk.growth_stopped", "disk_growth_stopped", workload.CauseOf(fmt.Errorf("%d bytes are free and the floor is %d", space.FreeBytes, g.cfg.StopFreeBytes)), attrs...)
			} else {
				g.logger.InfoContext(ctx, "disk.growth_resumed", attrs...)
			}
		}
	}
	stopped := false
	for _, stop := range g.stopped {
		stopped = stopped || stop
	}
	g.stop.Store(stopped)
}
