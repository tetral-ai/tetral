package workload

import "testing"

func TestResourceMetadataDefaultsOnlyExactEmptyValues(t *testing.T) {
	cfg := ResourceConfigFromEnv(func(string) string { return "" })
	if cfg.DeploymentEnvironment != "local" || cfg.ServiceVersion != "unknown" {
		t.Fatalf("defaults: %+v", cfg)
	}
	values := map[string]string{EnvDeploymentEnvironment: "prod-west", EnvServiceVersion: "revision-42"}
	cfg = ResourceConfigFromEnv(func(key string) string { return values[key] })
	if cfg.DeploymentEnvironment != "prod-west" || cfg.ServiceVersion != "revision-42" {
		t.Fatalf("overrides: %+v", cfg)
	}
	exact := ResourceConfigFromEnv(func(string) string { return " " })
	if exact.DeploymentEnvironment != " " || exact.ServiceVersion != " " {
		t.Fatalf("blank values: %+v", exact)
	}
	padded := map[string]string{EnvDeploymentEnvironment: " production ", EnvServiceVersion: " release-1 "}
	if exact := ResourceConfigFromEnv(func(key string) string { return padded[key] }); exact.DeploymentEnvironment != " production " || exact.ServiceVersion != " release-1 " {
		t.Fatalf("nonblank values: %+v", exact)
	}
	if defaults := ResourceConfigFromEnv(nil); defaults.DeploymentEnvironment != "local" || defaults.ServiceVersion != "unknown" {
		t.Fatalf("nil-env defaults: %+v", defaults)
	}
}
