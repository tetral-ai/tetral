package reference

import (
	"sync"
	"time"
)

type Clock struct {
	mu      sync.Mutex
	now     time.Time
	changed chan struct{}
}

func NewClock(start time.Time) *Clock {
	return &Clock{now: start, changed: make(chan struct{})}
}

func (clock *Clock) Now() time.Time {
	clock.mu.Lock()
	defer clock.mu.Unlock()
	return clock.now
}

func (clock *Clock) Advance(step time.Duration) time.Time {
	clock.mu.Lock()
	defer clock.mu.Unlock()
	if step > 0 {
		clock.now = clock.now.Add(step)
	}
	close(clock.changed)
	clock.changed = make(chan struct{})
	return clock.now
}

func (clock *Clock) Changed() <-chan struct{} {
	clock.mu.Lock()
	defer clock.mu.Unlock()
	return clock.changed
}
