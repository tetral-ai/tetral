package upkeep

import (
	"fmt"
	"strings"
	"time"

	"github.com/tetral-ai/tetral/internal/workload"
)

const (
	EnvPhasesInterval       = "TETRAL_AGENT_CONTROLLER_UPKEEP_INTERVAL"
	EnvDrivesInterval       = "TETRAL_AGENT_CONTROLLER_UPKEEP_DRIVES_INTERVAL"
	EnvRequestClaimTimeout  = "TETRAL_AGENT_CONTROLLER_REQUEST_CLAIM_TIMEOUT"
	EnvRequestPendingExpiry = "TETRAL_AGENT_CONTROLLER_REQUEST_PENDING_EXPIRY"

	defaultPhasesInterval       = time.Minute
	defaultDrivesInterval       = 24 * time.Hour
	defaultRequestClaimTimeout  = 5 * time.Minute
	defaultRequestPendingExpiry = 10 * time.Minute
)

type Env interface {
	Getenv(string) string
}

type Config struct {
	PhasesInterval       time.Duration
	DrivesInterval       time.Duration
	RequestClaimTimeout  time.Duration
	RequestPendingExpiry time.Duration
}

func ConfigFromEnv(env Env) (Config, error) {
	if env == nil {
		return Config{}, workload.NewConfigError("environment reader is required")
	}
	var cfg Config
	for _, d := range []struct {
		name     string
		value    *time.Duration
		fallback time.Duration
	}{
		{EnvPhasesInterval, &cfg.PhasesInterval, defaultPhasesInterval},
		{EnvDrivesInterval, &cfg.DrivesInterval, defaultDrivesInterval},
		{EnvRequestClaimTimeout, &cfg.RequestClaimTimeout, defaultRequestClaimTimeout},
		{EnvRequestPendingExpiry, &cfg.RequestPendingExpiry, defaultRequestPendingExpiry},
	} {
		*d.value = d.fallback
		if raw := strings.TrimSpace(env.Getenv(d.name)); raw != "" {
			parsed, err := time.ParseDuration(raw)
			if err != nil || parsed <= 0 {
				return Config{}, workload.NewConfigError(fmt.Sprintf("%s must be a positive duration", d.name))
			}
			*d.value = parsed
		}
	}
	return cfg, nil
}
