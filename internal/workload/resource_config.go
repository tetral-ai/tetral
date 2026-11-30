package workload

const (
	EnvDeploymentEnvironment     = "TETRAL_DEPLOYMENT_ENVIRONMENT"
	EnvServiceVersion            = "TETRAL_SERVICE_VERSION"
	DefaultDeploymentEnvironment = "local"
	DefaultServiceVersion        = "unknown"
)

type ResourceConfig struct{ DeploymentEnvironment, ServiceVersion string }

func ResourceConfigFromEnv(getenv func(string) string) ResourceConfig {
	cfg := ResourceConfig{DefaultDeploymentEnvironment, DefaultServiceVersion}
	if getenv == nil {
		return cfg
	}
	read := func(key, fallback string) string {
		if value := getenv(key); value != "" {
			return value
		}
		return fallback
	}
	cfg.DeploymentEnvironment = read(EnvDeploymentEnvironment, cfg.DeploymentEnvironment)
	cfg.ServiceVersion = read(EnvServiceVersion, cfg.ServiceVersion)
	return cfg
}
