package ratelimit

import (
	"sync"
	"time"
)

type Budget struct {
	PerMinute  int
	Concurrent int
}

type Limiter struct {
	mu          sync.Mutex
	total       Budget
	each        Budget
	now         func() time.Time
	start       time.Time
	totalCount  int
	totalActive int
	counts      map[string]int
	active      map[string]int
}

func New(total, each Budget) *Limiter {
	return NewAt(total, each, time.Now)
}

func NewAt(total, each Budget, now func() time.Time) *Limiter {
	return &Limiter{total: total, each: each, now: now, counts: map[string]int{}, active: map[string]int{}}
}

func (l *Limiter) Acquire(key string) (release func(), admitted bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	if l.start.IsZero() || !now.Before(l.start.Add(time.Minute)) {
		l.start = now
		l.totalCount = 0
		l.counts = map[string]int{}
	}
	if l.counts[key] >= l.each.PerMinute || l.active[key] >= l.each.Concurrent {
		return nil, false
	}
	if l.totalCount >= l.total.PerMinute || l.totalActive >= l.total.Concurrent {
		return nil, false
	}
	l.counts[key]++
	l.active[key]++
	l.totalCount++
	l.totalActive++
	var once sync.Once
	return func() {
		once.Do(func() {
			l.mu.Lock()
			defer l.mu.Unlock()
			l.totalActive--
			if l.active[key] <= 1 {
				delete(l.active, key)
			} else {
				l.active[key]--
			}
		})
	}, true
}
