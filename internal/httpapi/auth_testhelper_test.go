package httpapi_test

import (
	"database/sql"
	"net/http"
	"testing"

	"github.com/tetral-ai/tetral/integration/enginetest"
	"github.com/tetral-ai/tetral/internal/auth"
	"github.com/tetral-ai/tetral/internal/auth/authtest"
	"github.com/tetral-ai/tetral/internal/httpapi"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	"github.com/tetral-ai/tetral/internal/workspace"
)

const testKey = "tetral_test_key_xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"

type authTestEnv struct {
	t       *testing.T
	runtime *sql.DB
	admin   *sql.DB
	envKey  string
}

func newAuthTestEnv(t *testing.T) *authTestEnv {
	t.Helper()
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	if _, err := authtest.SeedKey(defaultWorkspaceContext(), runtime, workspace.DefaultID, "test", testKey); err != nil {
		t.Fatalf("seed the test key: %v", err)
	}
	return &authTestEnv{
		t:       t,
		runtime: runtime,
		admin:   admin,
		envKey:  testKey,
	}
}

func (e *authTestEnv) router(opts ...httpapi.RouterOption) http.Handler {
	return enginetest.NewDeveloper(e.t).Handler(e.unchecked(opts...))
}

func (e *authTestEnv) unchecked(opts ...httpapi.RouterOption) http.Handler {
	options := []httpapi.RouterOption{
		httpapi.WithAuthenticator(auth.AuthenticatorFunc(auth.NewAuthorityResolver(e.runtime, nil).AuthenticateKey)),
	}
	return httpapi.NewRouter(nil, "", append(options, opts...)...)
}

func (e *authTestEnv) seedWorkspace(t *testing.T, id, name string) {
	t.Helper()
	_, err := e.admin.ExecContext(defaultWorkspaceContext(),
		`INSERT INTO workspaces (id, type, name, created_at) VALUES ($1, 'workspace', $2, '2026-01-01T00:00:00Z')
		 ON CONFLICT (id) DO NOTHING`, id, name)
	if err != nil {
		t.Fatalf("seed workspace %s: %v", id, err)
	}
}
