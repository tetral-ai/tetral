package auth

import (
	"github.com/tetral-ai/tetral/internal/roletoken"
	"github.com/tetral-ai/tetral/internal/workload"
)

type Env interface {
	Getenv(string) string
}

func AuthenticatorFromEnv(env Env) (*RoleAuthenticator, error) {
	if env == nil {
		return nil, workload.NewConfigError("environment is required")
	}
	key, err := roletoken.ParsePublicKey(env.Getenv(roletoken.EnvPublicKey))
	if err != nil {
		return nil, workload.NewConfigError(roletoken.EnvPublicKey + " is required and must be an Ed25519 public key")
	}
	verifier, err := roletoken.NewVerifier(key)
	if err != nil {
		return nil, workload.NewConfigError(roletoken.EnvPublicKey + " must be an Ed25519 public key")
	}
	return NewRoleAuthenticator(verifier), nil
}

func CredentialsFromEnv(env Env) (RoleCredentials, error) {
	if env == nil {
		return RoleCredentials{}, workload.NewConfigError("environment is required")
	}
	token := env.Getenv(roletoken.EnvToken)
	if token == "" || len(token) > 512 {
		return RoleCredentials{}, workload.NewConfigError(roletoken.EnvToken + " is required")
	}
	return RoleCredentials{token: token}, nil
}
