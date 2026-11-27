package tetralapi_test

import (
	"context"
	"os"
	"strings"
	"testing"

	"github.com/tetral-ai/tetral/internal/blob"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	"github.com/tetral-ai/tetral/internal/workload"
	tetralapi "github.com/tetral-ai/tetral/services/api"
)

type startupConfigSurface struct {
	inventoryID   string
	envKey        string
	valueSentinel string
	configure     func(t *testing.T, env *envFixture, config *tetralapi.RouterConfig)
}

type envFixture map[string]string

func (e envFixture) Getenv(key string) string { return e[key] }

func TestBuildRouterConfigValidationSurfacesClassifyAndRedact(t *testing.T) {
	if os.Getenv(storagetest.EnvTestDatabaseURL) == "" {
		t.Skip(storagetest.EnvTestDatabaseURL + " is not set")
	}
	for _, surface := range []startupConfigSurface{
		{
			inventoryID:   "drive upload budget",
			envKey:        "TETRAL_API_DRIVE_UPLOAD_BUDGET_BYTES_PER_MINUTE",
			valueSentinel: "tetral_sk_upload_budget_sentinel",
			configure: func(t *testing.T, env *envFixture, _ *tetralapi.RouterConfig) {
				(*env)["TETRAL_API_DRIVE_UPLOAD_BUDGET_BYTES_PER_MINUTE"] = "tetral_sk_upload_budget_sentinel"
			},
		},
		{
			inventoryID:   "object store without its region",
			envKey:        blob.EnvRegion,
			valueSentinel: "tetral_sk_blob_secret_sentinel",
			configure: func(t *testing.T, _ *envFixture, _ *tetralapi.RouterConfig) {
				t.Setenv(blob.EnvRegion, "")
				t.Setenv(blob.EnvBucket, "tetral-skills")
				t.Setenv(blob.EnvAccessKey, "AKIDEXAMPLE")
				t.Setenv(blob.EnvSecretKey, "tetral_sk_blob_secret_sentinel")
				t.Setenv(blob.EnvEndpoint, "https://blob.example.com")
			},
		},
		{
			inventoryID:   "object store endpoint with credentials",
			envKey:        blob.EnvEndpoint,
			valueSentinel: "tetral_sk_blob_endpoint_sentinel",
			configure: func(t *testing.T, _ *envFixture, _ *tetralapi.RouterConfig) {
				t.Setenv(blob.EnvRegion, "us-east-1")
				t.Setenv(blob.EnvBucket, "tetral-skills")
				t.Setenv(blob.EnvAccessKey, "AKIDEXAMPLE")
				t.Setenv(blob.EnvSecretKey, "secret-not-leaked")
				t.Setenv(blob.EnvEndpoint, "https://tetral_sk_blob_endpoint_sentinel@blob.example.com")
			},
		},
	} {
		t.Run(surface.inventoryID, func(t *testing.T) {
			runtimeDB, adminDB := storagetest.NewPostgreSQLDBWithAdmin(t)
			env := envFixture{}
			config := tetralapi.RouterConfig{
				RuntimeClient:     dbconnect.NewClientForTesting(runtimeDB),
				RawDatabase:       adminDB,
				VaultKey:          tetralAPITestVaultKey,
				DataDir:           secureTetralAPIDataDir(t),
				Env:               env,
				PrincipalVerifier: tetralAPITestPrincipalVerifier(t),
			}
			surface.configure(t, &env, &config)
			config.Env = env

			_, err := tetralapi.BuildRouter(context.Background(), config)
			if err == nil {
				t.Fatalf("%s: BuildRouter accepted an invalid config value", surface.inventoryID)
			}
			configErr, ok := workload.AsConfigError(err)
			if !ok {
				t.Fatalf("%s: BuildRouter returned %T; want a workload.ConfigError (error.class=config_error)", surface.inventoryID, err)
			}
			message := configErr.Error()
			if !strings.Contains(message, surface.envKey) {
				t.Fatalf("%s: config error %q does not name the offending key %q", surface.inventoryID, message, surface.envKey)
			}
			if code := workload.StartupFailureCode(err); code != "config_error" {
				t.Fatalf("%s: startup code = %q; want config_error", surface.inventoryID, code)
			}
			if strings.Contains(message, surface.valueSentinel) {
				t.Fatalf("%s: surfaced text leaked value-position sentinel %q: %s", surface.inventoryID, surface.valueSentinel, message)
			}
		})
	}
}
