package entry

import (
	"strconv"
	"time"

	"github.com/tetral-ai/tetral/internal/diskguard"
	"github.com/tetral-ai/tetral/internal/quota"
	"github.com/tetral-ai/tetral/internal/workload"
	tetralapi "github.com/tetral-ai/tetral/services/entry/api"
	tetralauth "github.com/tetral-ai/tetral/services/entry/auth"
	"github.com/tetral-ai/tetral/services/entry/computerhub"
	"github.com/tetral-ai/tetral/services/entry/eventstream"
	"github.com/tetral-ai/tetral/services/entry/observability"
)

const (
	ServiceName       = observability.ServiceName
	EnvHTTPAddress    = "TETRAL_ENTRY_HTTP_ADDR"
	EnvMetricsAddress = "TETRAL_ENTRY_METRICS_ADDR"

	EnvMaxStreams          = "TETRAL_ENTRY_MAX_STREAMS"
	EnvMaxWorkspaceStreams = "TETRAL_ENTRY_MAX_WORKSPACE_STREAMS"
	EnvMaxConnections      = "TETRAL_ENTRY_HTTP_MAX_CONNECTIONS"
	EnvIdleTimeoutMS       = "TETRAL_ENTRY_HTTP_IDLE_TIMEOUT_MS"

	defaultMaxStreams          = 2048
	defaultMaxWorkspaceStreams = 64
	defaultMaxConnections      = 8192
	defaultIdleTimeoutMS       = 120_000
	maxLimit                   = 1 << 20
)

type Env interface {
	Getenv(string) string
}

type Config struct {
	HTTPAddress           string
	MetricsAddress        string
	DeploymentEnvironment string
	ServiceVersion        string
	API                   tetralapi.Config
	Auth                  tetralauth.Config
	EventStream           eventstream.Config
	ComputerHub           computerhub.Config
	MaxStreams            int
	MaxWorkspaceStreams   int
	MaxConnections        int
	IdleTimeout           time.Duration
	Disk                  diskguard.Config
	Quotas                quota.Limits
}

func ConfigFromEnv(env Env) (Config, error) {
	cfg := Config{HTTPAddress: env.Getenv(EnvHTTPAddress), MetricsAddress: env.Getenv(EnvMetricsAddress)}
	if cfg.HTTPAddress == "" {
		return Config{}, workload.NewConfigError(EnvHTTPAddress + " is required")
	}
	if cfg.MetricsAddress == "" {
		return Config{}, workload.NewConfigError(EnvMetricsAddress + " is required")
	}
	if cfg.MetricsAddress == cfg.HTTPAddress {
		return Config{}, workload.NewConfigError(EnvMetricsAddress + " must not equal " + EnvHTTPAddress)
	}
	resource := workload.ResourceConfigFromEnv(env.Getenv)
	cfg.DeploymentEnvironment = resource.DeploymentEnvironment
	cfg.ServiceVersion = resource.ServiceVersion
	cfg.API = tetralapi.ConfigFromEnv(env)
	var err error
	if cfg.Auth, err = tetralauth.ConfigFromEnv(env); err != nil {
		return Config{}, err
	}
	if cfg.EventStream, err = eventstream.ConfigFromEnv(env.Getenv); err != nil {
		return Config{}, err
	}
	if cfg.ComputerHub, err = computerhub.ConfigFromEnv(env); err != nil {
		return Config{}, err
	}
	idleMS := 0
	for _, item := range []struct {
		name     string
		dest     *int
		fallback int
	}{
		{EnvMaxStreams, &cfg.MaxStreams, defaultMaxStreams},
		{EnvMaxWorkspaceStreams, &cfg.MaxWorkspaceStreams, defaultMaxWorkspaceStreams},
		{EnvMaxConnections, &cfg.MaxConnections, defaultMaxConnections},
		{EnvIdleTimeoutMS, &idleMS, defaultIdleTimeoutMS},
	} {
		*item.dest = item.fallback
		if raw := env.Getenv(item.name); raw != "" {
			value, err := strconv.Atoi(raw)
			if err != nil || value < 1 || value > maxLimit {
				return Config{}, workload.NewConfigError(item.name + " must be a whole number from 1 to " + strconv.Itoa(maxLimit))
			}
			*item.dest = value
		}
	}
	cfg.IdleTimeout = time.Duration(idleMS) * time.Millisecond
	if cfg.MaxWorkspaceStreams > cfg.MaxStreams {
		return Config{}, workload.NewConfigError(EnvMaxWorkspaceStreams + " must not be above " + EnvMaxStreams)
	}
	if cfg.MaxStreams >= cfg.MaxConnections {
		return Config{}, workload.NewConfigError(EnvMaxStreams + " must be below " + EnvMaxConnections)
	}
	if cfg.Disk, err = diskguard.ConfigFromEnv(env.Getenv, cfg.API.DataDir); err != nil {
		return Config{}, err
	}
	if cfg.Quotas, err = quota.LimitsFromEnv(env.Getenv); err != nil {
		return Config{}, err
	}
	return cfg, nil
}
