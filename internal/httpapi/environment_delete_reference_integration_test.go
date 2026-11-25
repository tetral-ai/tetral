package httpapi_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/agent"
	"github.com/tetral-ai/tetral/internal/auth"
	"github.com/tetral-ai/tetral/internal/blob"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/environment"
	"github.com/tetral-ai/tetral/internal/files"
	"github.com/tetral-ai/tetral/internal/httpapi"
	"github.com/tetral-ai/tetral/internal/id"
	"github.com/tetral-ai/tetral/internal/memory"
	"github.com/tetral-ai/tetral/internal/session"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	"github.com/tetral-ai/tetral/internal/vault"
	"github.com/tetral-ai/tetral/internal/workspace"
)

func TestEnvironmentDeleteRefusedWhileAComputerOfASessionNamesIt(t *testing.T) {
	if os.Getenv(storagetest.EnvTestDatabaseURL) == "" {
		t.Skip(storagetest.EnvTestDatabaseURL + " is not set")
	}
	runtimeDB, adminDB := storagetest.NewPostgreSQLDBWithAdmin(t)
	ctx := context.Background()
	if _, err := adminDB.ExecContext(ctx, `INSERT INTO workspaces (id, type, name, created_at) VALUES ($1, 'workspace', $1, '2026-01-01T00:00:00Z')
		ON CONFLICT DO NOTHING`, string(workspace.DefaultID)); err != nil {
		t.Fatalf("seed workspace: %v", err)
	}
	runtimeClient := dbconnect.NewClientForTesting(runtimeDB)
	agentService := agent.NewService(agent.NewPostgreSQLAgentStore(runtimeClient), nil)
	environmentService := environment.NewService(environment.NewPostgreSQLEnvironmentStore(runtimeClient))
	vaultService := vault.NewService(
		vault.NewPostgreSQLVaultStore(runtimeClient),
		vault.NewPostgreSQLCredentialStore(runtimeClient, sessionRealDependenciesVaultEncryptor{}),
	)
	sessionService := session.NewService(
		agentService,
		files.NewService(files.NewPostgreSQLStore(runtimeClient, blob.NewFakeBlobStore())),
		memory.NewService(memory.NewPostgreSQLStore(runtimeClient)),
		vaultService,
		session.NewPostgreSQLSessionStore(runtimeClient, session.WithPageTokenSecret([]byte("environment-delete-reference-secret"))),
		sessionRealDependenciesVaultEncryptor{},
		session.WithClock(func() time.Time { return time.Date(2026, 5, 11, 12, 0, 0, 0, time.UTC) }),
	)
	authenticator := auth.AuthenticatorFunc(func(context.Context, string) (auth.Principal, error) {
		return auth.IndependentKeyPrincipal(workspace.Workspace{ID: workspace.DefaultID}, "ak_environment_delete_reference"), nil //nolint:gosec // G101: synthetic test API key id
	})
	router := newRouter(t, httpapi.NewSessionHandler(sessionService), httpapi.WithAuthenticator(authenticator),
		httpapi.WithEnvironmentHandler(httpapi.NewEnvironmentHandler(environmentService)))
	request := func(method, path, body string) *httptest.ResponseRecorder {
		recorder := httptest.NewRecorder()
		sent := httptest.NewRequest(method, path, strings.NewReader(body))
		sent.Header.Set("Idempotency-Key", id.New("request_"))
		if body != "" {
			sent.Header.Set("Content-Type", "application/json")
		}
		setAuthHeader(sent)
		router.ServeHTTP(recorder, sent)
		return recorder
	}

	agentID := createSessionRealDependenciesAgent(t, agentService, workspace.DefaultID, "Environment Reference Agent")
	first := createSessionRealDependenciesEnvironment(t, environmentService, workspace.DefaultID, "First Computer Environment")
	second := createSessionRealDependenciesEnvironment(t, environmentService, workspace.DefaultID, "Second Computer Environment")
	unnamed := createSessionRealDependenciesEnvironment(t, environmentService, workspace.DefaultID, "Unnamed Environment")

	created := request(http.MethodPost, "/v1/sessions?beta=true", `{"agent":"`+agentID+`","environment_id":"`+first+`","vault_ids":[]}`)
	assertHTTPStatus(t, created, http.StatusOK)
	var createdSession sessionIntegrationSessionResponse
	decodeSessionIntegrationJSON(t, created, &createdSession)
	if createdSession.Status != string(session.StatusIdle) {
		t.Fatalf("created Session status = %s; want idle", createdSession.Status)
	}
	added := request(http.MethodPost, "/v1/sessions/"+createdSession.ID+"/computers", `{"environment_id":"`+second+`"}`)
	assertHTTPStatus(t, added, http.StatusCreated)
	var addedComputer struct {
		ID string `json:"id"`
	}
	decodeSessionIntegrationJSON(t, added, &addedComputer)

	environmentExists := func(environmentID string) bool {
		var count int
		if err := adminDB.QueryRowContext(ctx, `SELECT count(*) FROM environments WHERE workspace_id = $1 AND id = $2`, string(workspace.DefaultID), environmentID).Scan(&count); err != nil {
			t.Fatalf("count environment %s: %v", environmentID, err)
		}
		return count == 1
	}
	assertRefused := func(environmentID string) {
		t.Helper()
		recorder := request(http.MethodDelete, "/v1/environments/"+environmentID, "")
		var answer struct {
			Error struct {
				Type    string `json:"type"`
				Message string `json:"message"`
			} `json:"error"`
		}
		if recorder.Code != http.StatusBadRequest {
			t.Fatalf("DELETE environment %s = %d %s; want 400", environmentID, recorder.Code, recorder.Body.String())
		}
		if err := json.Unmarshal(recorder.Body.Bytes(), &answer); err != nil {
			t.Fatalf("decode DELETE environment %s answer: %v", environmentID, err)
		}
		if answer.Error.Type != "invalid_request_error" || answer.Error.Message != "environment has session references" {
			t.Fatalf("DELETE environment %s error = %+v; want invalid_request_error environment has session references", environmentID, answer.Error)
		}
		if !environmentExists(environmentID) {
			t.Fatalf("environment %s row is gone after a refused deletion", environmentID)
		}
	}

	assertRefused(first)
	assertRefused(second)
	assertHTTPStatus(t, request(http.MethodDelete, "/v1/environments/"+unnamed, ""), http.StatusOK)
	if environmentExists(unnamed) {
		t.Fatalf("environment %s row remains after its deletion", unnamed)
	}

	assertHTTPStatus(t, request(http.MethodDelete, "/v1/sessions/"+createdSession.ID+"/computers/"+addedComputer.ID, ""), http.StatusNoContent)
	assertHTTPStatus(t, request(http.MethodPost, "/v1/sessions/"+createdSession.ID+"/archive?beta=true", ""), http.StatusOK)
	var associationState string
	var archivedAt sql.NullTime
	if err := adminDB.QueryRowContext(ctx, `SELECT c.association_state, s.archived_at FROM computers c JOIN sessions s ON s.workspace_id = c.workspace_id AND s.id = c.session_id
		WHERE c.workspace_id = $1 AND c.id = $2`, string(workspace.DefaultID), addedComputer.ID).Scan(&associationState, &archivedAt); err != nil {
		t.Fatalf("read removed computer: %v", err)
	}
	if associationState != "detached" || !archivedAt.Valid {
		t.Fatalf("removed computer association_state = %s, Session archived_at valid = %v; want detached and archived", associationState, archivedAt.Valid)
	}

	assertRefused(first)
	assertRefused(second)
}
