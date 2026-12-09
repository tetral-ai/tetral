package httpapi_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/integration/enginetest"
	agentpkg "github.com/tetral-ai/tetral/internal/agent"
	"github.com/tetral-ai/tetral/internal/auth"
	"github.com/tetral-ai/tetral/internal/auth/authtest"
	"github.com/tetral-ai/tetral/internal/computer"
	"github.com/tetral-ai/tetral/internal/httpapi"
	"github.com/tetral-ai/tetral/internal/session"
	"github.com/tetral-ai/tetral/internal/sessionevent"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	"github.com/tetral-ai/tetral/internal/workspace"
)

const testAPIKey = "test-api-key-xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx" //nolint:gosec

func defaultWorkspaceContext() context.Context {
	return workspace.WithContext(context.Background(), workspace.Workspace{ID: workspace.DefaultID})
}

func setAuthHeader(r *http.Request) {
	r.Header.Set("x-api-key", testAPIKey)
	addSDKBetaQueryMarker(r)
}

func addSDKBetaQueryMarker(r *http.Request) {
	path := r.URL.Path
	mapped := path == "/v1/agents" || strings.HasPrefix(path, "/v1/agents/") ||
		path == "/v1/sessions" || strings.HasPrefix(path, "/v1/sessions/") ||
		path == "/v1/vaults" || strings.HasPrefix(path, "/v1/vaults/")
	if !mapped {
		return
	}
	if _, ok := r.URL.Query()["beta"]; ok {
		return
	}
	if r.URL.RawQuery == "" {
		r.URL.RawQuery = "beta=true"
		return
	}
	r.URL.RawQuery += "&beta=true"
}

func assertErrorType(t *testing.T, recorder *httptest.ResponseRecorder, want string) {
	t.Helper()
	var response struct {
		Type  string `json:"type"`
		Error struct {
			Type string `json:"type"`
		} `json:"error"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &response); err != nil {
		t.Fatalf("decode error response: %v body=%s", err, recorder.Body.String())
	}
	if response.Type != "error" {
		t.Fatalf("response type = %q; want error body=%s", response.Type, recorder.Body.String())
	}
	if response.Error.Type != want {
		t.Fatalf("error type = %q; want %q body=%s", response.Error.Type, want, recorder.Body.String())
	}
}

func newTestDBFromStorage(t *testing.T) *sql.DB {
	t.Helper()
	db := storagetest.NewPostgreSQLDB(t)
	if _, err := authtest.SeedKey(defaultWorkspaceContext(), db, workspace.DefaultID, "test", testAPIKey); err != nil {
		t.Fatalf("seed the test key: %v", err)
	}
	return db
}

func newAuthenticatedRouter(t *testing.T, sessionHandler *httpapi.SessionHandler, options ...httpapi.RouterOption) http.Handler {
	t.Helper()
	authDB := newTestDBFromStorage(t)
	allOptions := []httpapi.RouterOption{
		httpapi.WithAdmission(&auth.RequestAuthenticator{Resolver: auth.NewAuthorityResolver(authDB, nil)}),
	}
	allOptions = append(allOptions, options...)
	return newRouter(t, sessionHandler, allOptions...)
}

func newRouter(t testing.TB, sessionHandler *httpapi.SessionHandler, options ...httpapi.RouterOption) http.Handler {
	return enginetest.NewDeveloper(t).Handler(httpapi.NewRouter(sessionHandler, options...))
}

func newHandlerRouter(sessionHandler *httpapi.SessionHandler, options ...httpapi.RouterOption) http.Handler {
	return httpapi.NewRouter(sessionHandler, append([]httpapi.RouterOption{admitTestKey(workspace.DefaultID, "ak_handler_test")}, options...)...)
}

type keyAdmission map[string]auth.Principal

func (a keyAdmission) AuthenticateRequest(_ context.Context, r auth.CredentialRequest) (auth.Principal, error) {
	principal, ok := a[r.APIKey]
	if !ok {
		return auth.Principal{}, &auth.AuthenticationError{Message: "invalid api key"}
	}
	return principal, nil
}

func (a keyAdmission) AuthenticateConnection(ctx context.Context, r auth.CredentialRequest) (auth.Principal, error) {
	return a.AuthenticateRequest(ctx, r)
}

func admitTestKey(ws workspace.ID, keyID string) httpapi.RouterOption {
	return httpapi.WithAdmission(keyAdmission{testAPIKey: auth.IndependentKeyPrincipal(workspace.Workspace{ID: ws}, keyID)})
}

func newTestHandler(t *testing.T) *httpapi.SessionHandler {
	t.Helper()
	return httpapi.NewSessionHandler(fakeSessionService{})
}

func newTestRouter(t *testing.T) http.Handler {
	t.Helper()
	return newHandlerRouter(newTestHandler(t))
}

func outside(router http.Handler) http.Handler { return enginetest.InvalidRequests(router) }

type fakeSessionService struct{}

func (fakeSessionService) Create(context.Context, workspace.ID, session.CreateRequest) (*session.Response, error) {
	now := time.Now().UTC()
	return &session.Response{
		ID:        "sesn_router",
		Type:      "session",
		Status:    session.StatusIdle,
		Agent:     fakePublicAgent(now),
		Metadata:  map[string]string{},
		VaultIDs:  []string{},
		CreatedAt: now,
		UpdatedAt: now,
	}, nil
}

func (fakeSessionService) Get(context.Context, workspace.ID, string) (*session.Response, error) {
	now := time.Now().UTC()
	return &session.Response{
		ID:        "sesn_router",
		Type:      "session",
		Status:    session.StatusIdle,
		Agent:     fakePublicAgent(now),
		Metadata:  map[string]string{},
		VaultIDs:  []string{},
		CreatedAt: now,
		UpdatedAt: now,
	}, nil
}

func fakePublicAgent(_ time.Time) *session.SessionAgentResponse {
	return &session.SessionAgentResponse{
		ID:         "agent_router",
		Type:       "agent",
		Version:    1,
		Name:       "router-agent",
		Model:      agentpkg.ModelConfig{ID: "anthropic/claude-opus-5-5"},
		Tools:      agentpkg.RawArray{},
		MCPServers: agentpkg.RawArray{},
	}
}

func (fakeSessionService) List(context.Context, workspace.ID, session.ListOptions) (*session.ListResult, error) {
	return &session.ListResult{Data: []*session.Response{}}, nil
}

func (fakeSessionService) ListThreads(context.Context, workspace.ID, string, session.ThreadListOptions) (*session.ThreadListResult, error) {
	response := fakeThreadResponse()
	return &session.ThreadListResult{Data: []*session.ThreadResponse{&response}}, nil
}

func (fakeSessionService) GetThread(context.Context, workspace.ID, string, string) (*session.ThreadResponse, error) {
	response := fakeThreadResponse()
	return &response, nil
}

func (fakeSessionService) ArchiveThread(context.Context, workspace.ID, string, string) (*session.ThreadResponse, error) {
	response := fakeThreadResponse()
	now := time.Now().UTC()
	response.ArchivedAt = &now
	response.UpdatedAt = now
	return &response, nil
}

func (fakeSessionService) Update(context.Context, workspace.ID, string, session.UpdateRequest) (*session.Response, error) {
	return fakeSessionService{}.Get(context.Background(), workspace.DefaultID, "sesn_router")
}

func (fakeSessionService) Archive(context.Context, workspace.ID, string) (*session.Response, error) {
	return fakeSessionService{}.Get(context.Background(), workspace.DefaultID, "sesn_router")
}

func (fakeSessionService) Delete(context.Context, workspace.ID, string) (*session.DeleteResponse, error) {
	return &session.DeleteResponse{ID: "sesn_router", Type: "session_deleted"}, nil
}

func (fakeSessionService) AddComputer(context.Context, workspace.ID, string, computer.Entry, session.Idempotency) (*computer.Object, error) {
	return &computer.Object{ID: "comp_router", Kind: computer.KindEphemeral}, nil
}

func (fakeSessionService) GetComputer(context.Context, workspace.ID, string, string) (*computer.Object, error) {
	return &computer.Object{ID: "comp_router", Kind: computer.KindEphemeral}, nil
}

func (fakeSessionService) RemoveComputer(context.Context, workspace.ID, string, string) (*computer.Object, error) {
	return nil, nil
}

func (fakeSessionService) AddDrive(_ context.Context, _ workspace.ID, _ string, binding session.DriveBinding) (*session.DriveBinding, error) {
	return &binding, nil
}

func (fakeSessionService) UpdateDrive(_ context.Context, _ workspace.ID, _ string, driveID string, access string) (*session.DriveBinding, error) {
	return &session.DriveBinding{DriveID: driveID, Access: access}, nil
}

func (fakeSessionService) RemoveDrive(context.Context, workspace.ID, string, string) error {
	return nil
}

func fakeThreadResponse() session.ThreadResponse {
	now := time.Now().UTC()
	return session.ThreadResponse{
		ID:        "thread_router",
		Type:      "session_thread",
		SessionID: "sesn_router",
		Agent: session.ThreadAgentResponse{
			ID:      "agent_router",
			Type:    "agent",
			Version: 1,
			Name:    "router agent",
			Model:   session.ThreadAgentModelConfig{ID: "anthropic/claude-opus-5-5"},
		},
		Status:    session.StatusIdle,
		CreatedAt: now,
		UpdatedAt: now,
	}
}
func (fakeSessionService) LookupSession(_ context.Context, _ workspace.ID, id string) (string, error) {
	return id, nil
}
func (fakeSessionService) LookupThread(_ context.Context, _ workspace.ID, _ string, id string) (string, error) {
	return id, nil
}
func (fakeSessionService) LookupSessionDeletion(_ context.Context, _ workspace.ID, id string) (string, error) {
	return id, nil
}

type sessionEventHTTPFacts struct {
	fakeSessionService
	lookupCalls int
}

func (s *sessionEventHTTPFacts) LookupSession(_ context.Context, _ workspace.ID, sessionID string) (string, error) {
	s.lookupCalls++
	return sessionID, nil
}

type recordingSessionEventHTTPService struct {
	calls  []sessionEventHTTPCall
	result *sessionevent.AppendResult
	err    error
}

type sessionEventHTTPCall struct {
	workspaceID    workspace.ID
	sessionID      string
	idempotencyKey string
	request        sessionevent.AppendRequest
}

func (s *recordingSessionEventHTTPService) AppendClientEvents(_ context.Context, workspaceID workspace.ID, sessionID string, idempotencyKey string, request sessionevent.AppendRequest) (*sessionevent.AppendResult, error) {
	s.calls = append(s.calls, sessionEventHTTPCall{workspaceID: workspaceID, sessionID: sessionID, idempotencyKey: idempotencyKey, request: request})
	return s.result, s.err
}
