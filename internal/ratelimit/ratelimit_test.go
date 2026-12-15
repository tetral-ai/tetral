package ratelimit

import (
	"strconv"
	"testing"
	"time"
)

func TestOneKeyAtItsLimitLeavesAnotherServedAndTheNextMinuteServesItAgain(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 12, 13, 8, 0, 0, 0, time.UTC)
	limiter := NewAt(Budget{PerMinute: 7, Concurrent: 100}, Budget{PerMinute: 3, Concurrent: 100}, func() time.Time { return now })
	admitted := func(key string) bool {
		release, ok := limiter.Acquire(key)
		if ok {
			release()
		}
		return ok
	}
	var got []bool
	for _, key := range []string{"a", "a", "a", "a", "b", "b", "b", "b", "c", "c"} {
		got = append(got, admitted(key))
	}
	want := []bool{true, true, true, false, true, true, true, false, true, false}
	for index := range want {
		if got[index] != want[index] {
			t.Fatalf("the minute's requests were admitted %v; want %v: three of each key, and seven in all", got, want)
		}
	}
	now = now.Add(59 * time.Second)
	if admitted("a") {
		t.Fatal("a key at its limit was served before the minute ended")
	}
	now = now.Add(time.Second)
	if !admitted("a") || !admitted("c") {
		t.Fatal("the next minute did not serve the keys the last one refused")
	}
}

func TestAKeyHoldsOnlyItsShareOfRunningRequestsAndAnEndedOneGivesItsPlaceBack(t *testing.T) {
	t.Parallel()
	limiter := New(Budget{PerMinute: 1000, Concurrent: 3}, Budget{PerMinute: 1000, Concurrent: 2})
	first, ok := limiter.Acquire("a")
	if !ok {
		t.Fatal("the first request of a key was refused")
	}
	second, ok := limiter.Acquire("a")
	if !ok {
		t.Fatal("the second request of a key was refused")
	}
	if _, ok := limiter.Acquire("a"); ok {
		t.Fatal("a key ran three requests at once; its share is two")
	}
	other, ok := limiter.Acquire("b")
	if !ok {
		t.Fatal("another key was refused while one key held its share")
	}
	if _, ok := limiter.Acquire("c"); ok {
		t.Fatal("four requests ran at once; the limit of all is three")
	}
	first()
	first()
	third, ok := limiter.Acquire("a")
	if !ok {
		t.Fatal("an ended request did not give its place back")
	}
	if _, ok := limiter.Acquire("c"); ok {
		t.Fatal("ending one request twice gave two places back")
	}
	second()
	third()
	other()
	if len(limiter.active) != 0 || limiter.totalActive != 0 {
		t.Fatalf("after every request ended the limiter still holds %v and %d", limiter.active, limiter.totalActive)
	}
}

func TestTheLimiterRemembersNoMoreKeysThanItAdmitsInAMinute(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 12, 13, 8, 0, 0, 0, time.UTC)
	limiter := NewAt(Budget{PerMinute: 50, Concurrent: 10}, Budget{PerMinute: 5, Concurrent: 5}, func() time.Time { return now })
	for minute := range 3 {
		for source := range 10000 {
			if release, ok := limiter.Acquire(strconv.Itoa(minute) + "/" + strconv.Itoa(source)); ok {
				release()
			}
		}
		if len(limiter.counts) != 50 || len(limiter.active) != 0 {
			t.Fatalf("after ten thousand sources in minute %d the limiter remembers %d and holds %d; want 50 and 0", minute, len(limiter.counts), len(limiter.active))
		}
		now = now.Add(time.Minute)
	}
}
