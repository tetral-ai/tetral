package runtimecontrol

import (
	"strconv"
	"strings"

	"github.com/tetral-ai/tetral/internal/workload"
)

const (
	EnvProviderRescheduleBudget       = "TETRAL_PROVIDER_RESCHEDULE_BUDGET"
	EnvCompactionRescheduleBudget     = "TETRAL_COMPACTION_RESCHEDULE_BUDGET"
	DefaultProviderRescheduleBudget   = int64(3)
	DefaultCompactionRescheduleBudget = int64(2)
	MaxRescheduleBudget               = int64(10)
)

func RescheduleBudgetsFromEnv(getenv func(string) string) (provider, compaction int64, err error) {
	if provider, err = parseRescheduleBudget(getenv(EnvProviderRescheduleBudget), EnvProviderRescheduleBudget, DefaultProviderRescheduleBudget); err != nil {
		return 0, 0, err
	}
	if compaction, err = parseRescheduleBudget(getenv(EnvCompactionRescheduleBudget), EnvCompactionRescheduleBudget, DefaultCompactionRescheduleBudget); err != nil {
		return 0, 0, err
	}
	return provider, compaction, nil
}

func parseRescheduleBudget(raw string, key string, fallback int64) (int64, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return fallback, nil
	}
	value, err := strconv.ParseInt(trimmed, 10, 64)
	if err != nil || value < 0 || value > MaxRescheduleBudget {
		return 0, workload.NewConfigError(key + " must be an integer between 0 and " + strconv.FormatInt(MaxRescheduleBudget, 10))
	}
	return value, nil
}
