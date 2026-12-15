package workload

import (
	"context"
	"log/slog"
	"sync"
	"time"
)

const rejectionEpisodeGap = 60 * time.Second

type Rejection struct {
	Point string
	Cause string
}

func (r *Rejection) Error() string { return r.Point + " refused work: " + r.Cause }

type PressurePoint struct {
	name     string
	causes   map[string]bool
	rejected *Counter
	clock    func() time.Time
	mu       sync.Mutex
	episodes map[string]*rejectionEpisode
}

type rejectionEpisode struct {
	last  time.Time
	count int64
}

func NewPressurePoint(registry *Registry, point string, causes ...string) *PressurePoint {
	p := &PressurePoint{name: point, causes: map[string]bool{}, clock: time.Now, episodes: map[string]*rejectionEpisode{}}
	for _, cause := range causes {
		p.causes[cause] = true
	}
	p.rejected = registry.Counter(point+"_rejected_total", "Work refused at this point, by cause.", "cause")
	return p
}

func (p *PressurePoint) WithClock(clock func() time.Time) *PressurePoint {
	p.clock = clock
	return p
}

func (p *PressurePoint) Reject(ctx context.Context, cause string) error {
	if !p.causes[cause] {
		panic("workload: pressure point " + p.name + " has no cause " + cause)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	now := p.clock()
	p.endQuietEpisodes(ctx, now)
	episode := p.episodes[cause]
	if episode == nil {
		episode = &rejectionEpisode{}
		p.episodes[cause] = episode
		p.record(ctx, "pressure.rejecting_started", cause)
	}
	episode.last = now
	episode.count++
	p.rejected.Add(1, cause)
	return &Rejection{Point: p.name, Cause: cause}
}

func (p *PressurePoint) Admit(ctx context.Context) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.episodes) > 0 {
		p.endQuietEpisodes(ctx, p.clock())
	}
}

func (p *PressurePoint) endQuietEpisodes(ctx context.Context, now time.Time) {
	for cause, episode := range p.episodes {
		if now.Sub(episode.last) >= rejectionEpisodeGap {
			p.record(ctx, "pressure.rejecting_ended", cause, slog.Int64("pressure.rejected", episode.count))
			delete(p.episodes, cause)
		}
	}
}

func (p *PressurePoint) record(ctx context.Context, event, cause string, extra ...slog.Attr) {
	attrs := append([]slog.Attr{slog.String("pressure.point", p.name), slog.String("pressure.cause", cause)}, extra...)
	CurrentTelemetry().logger.LogAttrs(ctx, slog.LevelWarn, event, attrs...)
}
