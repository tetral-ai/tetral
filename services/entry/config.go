package entry

import (
	"net/url"
	"time"

	"github.com/tetral-ai/tetral/internal/workload"
)

const (
	ServiceName          = "entry"
	EnvHTTPAddress       = "TETRAL_ENTRY_HTTP_ADDR"
	EnvAuthGRPCAddress   = "TETRAL_ENTRY_AUTH_GRPC_ADDR"
	EnvAuthURL           = "TETRAL_ENTRY_AUTH_URL"
	EnvAPIURL            = "TETRAL_ENTRY_API_URL"
	EnvEventStreamURL    = "TETRAL_ENTRY_EVENT_STREAM_URL"
	EnvComputerHubURL    = "TETRAL_ENTRY_COMPUTER_HUB_URL"
	CheckTimeout         = 5 * time.Second
	StreamIdleTimeout    = 1800 * time.Second
	maxRequestHeaderSize = 64 << 10
)

type Env interface {
	Getenv(string) string
}

type Upstreams struct {
	Auth, API, EventStream, ComputerHub *url.URL
}

type Config struct {
	HTTPAddress           string
	AuthGRPCAddress       string
	Upstreams             Upstreams
	DeploymentEnvironment string
	ServiceVersion        string
}

func ConfigFromEnv(env Env) (Config, error) {
	cfg := Config{
		HTTPAddress:     env.Getenv(EnvHTTPAddress),
		AuthGRPCAddress: env.Getenv(EnvAuthGRPCAddress),
	}
	if cfg.HTTPAddress == "" {
		return Config{}, workload.NewConfigError(EnvHTTPAddress + " is required")
	}
	if cfg.AuthGRPCAddress == "" {
		return Config{}, workload.NewConfigError(EnvAuthGRPCAddress + " is required")
	}
	for _, upstream := range []struct {
		key    string
		target **url.URL
	}{
		{EnvAuthURL, &cfg.Upstreams.Auth},
		{EnvAPIURL, &cfg.Upstreams.API},
		{EnvEventStreamURL, &cfg.Upstreams.EventStream},
		{EnvComputerHubURL, &cfg.Upstreams.ComputerHub},
	} {
		parsed, err := url.Parse(env.Getenv(upstream.key))
		if err != nil || parsed.Scheme != "http" || parsed.Host == "" || (parsed.Path != "" && parsed.Path != "/") || parsed.RawQuery != "" || parsed.User != nil {
			return Config{}, workload.NewConfigError(upstream.key + " must be an http URL of a host and port")
		}
		parsed.Path = ""
		*upstream.target = parsed
	}
	resource := workload.ResourceConfigFromEnv(env.Getenv)
	cfg.DeploymentEnvironment = resource.DeploymentEnvironment
	cfg.ServiceVersion = resource.ServiceVersion
	return cfg, nil
}
