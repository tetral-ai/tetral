package delivery

import (
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/tetral-ai/tetral/internal/workload"
	agentcontroller "github.com/tetral-ai/tetral/services/agent-controller"
	"github.com/tetral-ai/tetral/services/agent-controller/runtimes"
)

const (
	EnvMaxSessions    = "TETRAL_AGENT_CONTROLLER_DELIVERY_MAX_SESSIONS"
	EnvMaxWorkers     = "TETRAL_AGENT_CONTROLLER_DELIVERY_MAX_WORKERS"
	EnvScanIntervalMS = "TETRAL_AGENT_CONTROLLER_DELIVERY_SCAN_INTERVAL_MS"
	EnvStalledAfterMS = "TETRAL_AGENT_CONTROLLER_STALLED_AFTER_MS"

	defaultMaxSessions  = 8
	maxMaxSessions      = 256
	defaultMaxWorkers   = 1024
	maxMaxWorkers       = 65536
	defaultScanInterval = 2 * time.Second
	defaultStalledAfter = 10 * time.Minute
	pauseBase           = time.Second
	pauseMaximum        = time.Minute
	discoveryPageSize   = 256
)

type Config struct {
	agentcontroller.Shared
	CommandPolicy runtimes.CommandPolicy
	MaxSessions   int
	MaxWorkers    int
	ScanInterval  time.Duration
	StalledAfter  time.Duration
}

func ConfigFromEnv(getenv func(string) string, shared agentcontroller.Shared) (Config, error) {
	cfg := Config{Shared: shared, MaxSessions: defaultMaxSessions, MaxWorkers: defaultMaxWorkers, ScanInterval: defaultScanInterval, StalledAfter: defaultStalledAfter}
	var err error
	if raw := getenv(EnvMaxSessions); raw != "" {
		if cfg.MaxSessions, err = parsePositiveInt(raw, EnvMaxSessions); err != nil {
			return Config{}, err
		}
		if cfg.MaxSessions > maxMaxSessions {
			return Config{}, workload.NewConfigError(EnvMaxSessions + " must be at most " + strconv.Itoa(maxMaxSessions))
		}
	}
	if raw := getenv(EnvMaxWorkers); raw != "" {
		if cfg.MaxWorkers, err = parsePositiveInt(raw, EnvMaxWorkers); err != nil {
			return Config{}, err
		}
		if cfg.MaxWorkers > maxMaxWorkers {
			return Config{}, workload.NewConfigError(EnvMaxWorkers + " must be at most " + strconv.Itoa(maxMaxWorkers))
		}
	}
	if cfg.MaxWorkers < cfg.MaxSessions {
		return Config{}, workload.NewConfigError(EnvMaxWorkers + " must not be below " + EnvMaxSessions)
	}
	if raw := getenv(EnvScanIntervalMS); raw != "" {
		if cfg.ScanInterval, err = parsePositiveMilliseconds(raw, EnvScanIntervalMS); err != nil {
			return Config{}, err
		}
	}
	if raw := getenv(EnvStalledAfterMS); raw != "" {
		if cfg.StalledAfter, err = parsePositiveMilliseconds(raw, EnvStalledAfterMS); err != nil {
			return Config{}, err
		}
	}
	if cfg.CommandPolicy, err = runtimes.CommandPolicyFromEnv(getenv); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

func parsePositiveMilliseconds(raw string, envName string) (time.Duration, error) {
	value, err := parsePositiveInt(raw, envName)
	if err != nil {
		return 0, err
	}
	if value > math.MaxInt64/int(time.Millisecond) {
		return 0, workload.NewConfigError(envName + " is too large")
	}
	return time.Duration(value) * time.Millisecond, nil
}

func parsePositiveInt(raw string, envName string) (int, error) {
	value, err := strconv.Atoi(strings.TrimSpace(raw))
	if err != nil || value <= 0 {
		return 0, workload.NewConfigError(envName + " must be a positive integer")
	}
	return value, nil
}

func valueOrDefault(value string, fallback string) string {
	if value == "" {
		return fallback
	}
	return value
}
