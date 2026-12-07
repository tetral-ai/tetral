package runtimecontrol

import (
	"testing"
	"time"
)

func TestTheRetryDelayDoublesForEachEarlierAttemptAtMostSixTimes(t *testing.T) {
	t.Parallel()
	for earlier, want := range map[int64]time.Duration{
		-1: time.Second, 0: time.Second, 1: 2 * time.Second, 2: 4 * time.Second, 3: 8 * time.Second,
		4: 16 * time.Second, 5: 32 * time.Second, 6: 64 * time.Second, 7: 64 * time.Second, 40: 64 * time.Second,
	} {
		if got := RetryDelay(earlier); got != want {
			t.Errorf("RetryDelay(%d) = %s; want %s", earlier, got, want)
		}
	}
}
