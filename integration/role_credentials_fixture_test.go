package integration

import (
	"testing"

	internalgrpcauth "github.com/tetral-ai/tetral/internal/internalgrpc/auth"
	"github.com/tetral-ai/tetral/internal/roletoken"
)

func jobRunnerCredentials(t testing.TB, token string) internalgrpcauth.RoleCredentials {
	t.Helper()
	credentials, err := internalgrpcauth.CredentialsFromEnv(mapEnv{roletoken.EnvToken: token})
	if err != nil {
		t.Fatal(err)
	}
	return credentials
}

func signedJobRunnerCredentials(t testing.TB) internalgrpcauth.RoleCredentials {
	t.Helper()
	_, private, err := roletoken.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	token, err := roletoken.Sign(private, roletoken.RoleJobRunner)
	if err != nil {
		t.Fatal(err)
	}
	return jobRunnerCredentials(t, token)
}
