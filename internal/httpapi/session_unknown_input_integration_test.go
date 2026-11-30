package httpapi_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"

	"github.com/tetral-ai/tetral/internal/auth"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/httpapi"
	"github.com/tetral-ai/tetral/internal/session"
	"github.com/tetral-ai/tetral/internal/sessionevent"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	"github.com/tetral-ai/tetral/internal/workspace"
)

func TestSessionIntegrationRefusesNonTextBlocksWithoutRowChanges(t *testing.T) {
	if os.Getenv(storagetest.EnvTestDatabaseURL) == "" {
		t.Skip(storagetest.EnvTestDatabaseURL + " is not set")
	}
	runtimeDB, adminDB := storagetest.NewPostgreSQLDBWithAdmin(t)
	env := newSessionIntegrationEnvOn(t, runtimeDB, adminDB)
	events := sessionevent.NewService(sessionevent.NewPostgreSQLStore(dbconnect.NewClientForTesting(runtimeDB)))
	authenticator := auth.AuthenticatorFunc(func(context.Context, string) (auth.Principal, error) {
		return auth.IndependentKeyPrincipal(workspace.Workspace{ID: workspace.DefaultID}, "ak_session_unknown_input"), nil
	})
	env.router = newRouter(t, httpapi.NewSessionHandler(env.service),
		httpapi.WithAuthenticator(authenticator),
		httpapi.WithSessionEventHandler(httpapi.NewSessionEventHandler(events)))

	created := env.createSession(t, `{"agent":{"type":"agent","id":"agent_http_session","version":2},"environment_id":"env_http_session","vault_ids":[]}`)
	if created.Status != string(session.StatusIdle) {
		t.Fatalf("created session status = %s; want idle", created.Status)
	}
	counts := loadSessionIntegrationOwnedRowCounts(t, adminDB, workspace.DefaultID)
	rows := loadSessionRowsSnapshot(t, adminDB, created.ID)

	const unknownBlock = "content block type must be text, image or document"
	requests := []struct {
		name     string
		outside  bool
		path     string
		body     string
		wantText string
	}{
		{name: "user message with an audio block", outside: true, path: "/v1/sessions/" + created.ID + "/events?beta=true",
			body:     `{"events":[{"type":"user.message","content":[{"type":"audio","source":{"type":"base64","media_type":"audio/wav","data":"UklGRg=="}}]}]}`,
			wantText: unknownBlock},
	}
	for _, request := range requests {
		t.Run(request.name, func(t *testing.T) {
			sender := env
			if request.outside {
				sender = env.outside()
			}
			recorder := sender.request(http.MethodPost, request.path, request.body)
			assertHTTPStatus(t, recorder, http.StatusBadRequest)
			assertErrorType(t, recorder, "invalid_request_error")
			if message := decodeSessionErrorMessage(t, recorder); message != request.wantText {
				t.Fatalf("error message = %q; want %q", message, request.wantText)
			}
		})
	}

	_, err := events.AppendClientEvents(t.Context(), workspace.DefaultID, created.ID, sessionevent.NoIdempotencyKey, sessionevent.AppendRequest{
		Events: []sessionevent.IncomingEvent{{Type: "user.message", Content: []sessionevent.ContentBlock{{Type: "audio"}}}},
	})
	var validation *sessionevent.ValidationError
	if !errors.As(err, &validation) || validation.Message != unknownBlock {
		t.Fatalf("event service answer to an audio block = %v; want ValidationError %q", err, unknownBlock)
	}

	assertSessionIntegrationOwnedRowCounts(t, adminDB, workspace.DefaultID, counts)
	if after := loadSessionRowsSnapshot(t, adminDB, created.ID); after != rows {
		t.Fatalf("the Session's rows changed:\nbefore %s\nafter  %s", rows, after)
	}
}

func decodeSessionErrorMessage(t *testing.T, recorder *httptest.ResponseRecorder) string {
	t.Helper()
	var response struct {
		Error struct {
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &response); err != nil {
		t.Fatalf("decode error response: %v body=%s", err, recorder.Body.String())
	}
	return response.Error.Message
}

func loadSessionRowsSnapshot(t *testing.T, db *sql.DB, sessionID string) string {
	t.Helper()
	var snapshot string
	if err := db.QueryRowContext(context.Background(),
		`SELECT (SELECT coalesce(jsonb_agg(to_jsonb(s))::text, '[]') FROM sessions s WHERE s.id = $1)
		     || coalesce(string_agg(c.table_name || '=' || query_to_xml(
		          format('SELECT coalesce(jsonb_agg(to_jsonb(r) ORDER BY to_jsonb(r)::text), ''[]'') AS rows FROM %I r WHERE r.session_id = %L', c.table_name, $1),
		          false, true, '')::text, E'\n' ORDER BY c.table_name), '')
		   FROM information_schema.columns c
		  WHERE c.table_schema = current_schema() AND c.column_name = 'session_id'`,
		sessionID,
	).Scan(&snapshot); err != nil {
		t.Fatalf("load rows of session %s: %v", sessionID, err)
	}
	return snapshot
}
