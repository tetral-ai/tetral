package entry

import (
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
	return cfg, nil
}
