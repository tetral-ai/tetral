package tetralapi

const (
	EnvVaultKey = "ENGINE_VAULT_KEY"
	EnvDataDir  = "ENGINE_DATA_DIR"

	defaultDataDir = "/var/tetral"
)

type Env interface {
	Getenv(string) string
}

type Config struct {
	VaultKey string
	DataDir  string
}

func ConfigFromEnv(env Env) Config {
	dataDir := env.Getenv(EnvDataDir)
	if dataDir == "" {
		dataDir = defaultDataDir
	}
	return Config{VaultKey: env.Getenv(EnvVaultKey), DataDir: dataDir}
}
