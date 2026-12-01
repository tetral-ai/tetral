package tetralcleanup

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/tetral-ai/tetral/internal/blob"
	"github.com/tetral-ai/tetral/internal/workload"
)

const (
	EnvClaimLimit           = "TETRAL_CLEANUP_CLAIM_LIMIT"
	EnvHTTPAddress          = "TETRAL_CLEANUP_HTTP_ADDR"
	EnvPhasesInterval       = "TETRAL_CLEANUP_INTERVAL"
	EnvDrivesInterval       = "TETRAL_CLEANUP_DRIVES_INTERVAL"
	EnvRequestClaimTimeout  = "TETRAL_CLEANUP_REQUEST_CLAIM_TIMEOUT"
	EnvRequestPendingExpiry = "TETRAL_CLEANUP_REQUEST_PENDING_EXPIRY"

	defaultHTTPAddress          = "127.0.0.1:8090"
	defaultPhasesInterval       = time.Minute
	defaultDrivesInterval       = 24 * time.Hour
	defaultRequestClaimTimeout  = 5 * time.Minute
	defaultRequestPendingExpiry = 10 * time.Minute
)

type Env interface {
	Getenv(string) string
}

type Config struct {
	ClaimLimit           int
	HTTPAddress          string
	PhasesInterval       time.Duration
	DrivesInterval       time.Duration
	RequestClaimTimeout  time.Duration
	RequestPendingExpiry time.Duration
}

func ConfigFromEnv(env Env) (Config, error) {
	if env == nil {
		return Config{}, workload.NewConfigError("environment reader is required")
	}
	limit := defaultClaimLimit
	if raw := strings.TrimSpace(env.Getenv(EnvClaimLimit)); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil || parsed <= 0 {
			return Config{}, workload.NewConfigError(fmt.Sprintf("%s must be a positive integer", EnvClaimLimit))
		}
		limit = parsed
	}
	cfg := Config{ClaimLimit: limit, HTTPAddress: strings.TrimSpace(env.Getenv(EnvHTTPAddress))}
	if cfg.HTTPAddress == "" {
		cfg.HTTPAddress = defaultHTTPAddress
	}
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

func DriveBlobConfig() (*blob.Config, error) {
	cfg, err := blob.LoadConfig()
	if err != nil {
		return nil, err
	}
	if err := cfg.AssertProductionReady(); err != nil {
		return nil, err
	}
	return cfg, nil
}
