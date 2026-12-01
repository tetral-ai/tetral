package integration

import (
	"crypto/ed25519"
	"sync"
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

var integrationRoleKey = sync.OnceValues(func() (ed25519.PublicKey, ed25519.PrivateKey) {
	public, private, err := roletoken.GenerateKey()
	if err != nil {
		panic(err)
	}
	return public, private
})

func integrationRolePublicKey() string {
	public, _ := integrationRoleKey()
	return roletoken.EncodePublicKey(public)
}

func integrationRoleToken(role roletoken.Role) (string, error) {
	_, private := integrationRoleKey()
	return roletoken.Sign(private, role)
}
