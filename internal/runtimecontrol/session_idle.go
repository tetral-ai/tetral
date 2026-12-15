package runtimecontrol

import (
	"errors"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/tetral-ai/tetral/internal/workload"
)

const DefaultSessionIdleCleanup = 30 * time.Minute

var errSessionIdleTimeMissing = errors.New("session idle time is required to make a running session idle")

func SessionIdleCleanupFromEnv(getenv func(string) string, key string) (time.Duration, error) {
	raw := strings.TrimSpace(getenv(key))
	if raw == "" {
		return DefaultSessionIdleCleanup, nil
	}
	milliseconds, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || milliseconds <= 0 || milliseconds > math.MaxInt64/int64(time.Millisecond) {
		return 0, workload.NewConfigError(key + " must be a positive integer of milliseconds")
	}
	return time.Duration(milliseconds) * time.Millisecond, nil
}
