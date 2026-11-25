package httpapi_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/api"
	agentpkg "github.com/tetral-ai/tetral/internal/agent"
	"github.com/tetral-ai/tetral/internal/computer"
	"github.com/tetral-ai/tetral/internal/httpapi"
	"github.com/tetral-ai/tetral/internal/session"
	"github.com/tetral-ai/tetral/internal/workspace"
)

// newTestHandler creates a SessionHandler backed by a lightweight fake service.
// Suitable for router-level tests that don't exercise session logic.
func newTestHandler(t *testing.T) *httpapi.SessionHandler {
	t.Helper()
	return httpapi.NewSessionHandler(fakeSessionService{})
}

func newTestRouter(t *testing.T) http.Handler {
	t.Helper()
	return newHandlerRouter(newTestHandler(t))
}

type fakeSessionService struct{}

func (fakeSessionService) Create(context.Context, workspace.ID, session.CreateRequest) (*session.Response, error) {
	now := time.Now().UTC()
	return &session.Response{
		ID:            "sesn_router",
		Type:          "session",
		Status:        session.StatusIdle,
		Agent:         fakePublicAgent(now),
		EnvironmentID: "env_router",
		Metadata:      map[string]string{},
		VaultIDs:      []string{},
		CreatedAt:     now,
		UpdatedAt:     now,
	}, nil
}

func (fakeSessionService) Get(context.Context, workspace.ID, string) (*session.Response, error) {
	now := time.Now().UTC()
	return &session.Response{
		ID:            "sesn_router",
		Type:          "session",
		Status:        session.StatusIdle,
		Agent:         fakePublicAgent(now),
		EnvironmentID: "env_router",
		Metadata:      map[string]string{},
		VaultIDs:      []string{},
		CreatedAt:     now,
		UpdatedAt:     now,
	}, nil
}

func fakePublicAgent(_ time.Time) *session.SessionAgentResponse {
	return &session.SessionAgentResponse{
		ID:           "agent_router",
		Type:         "agent",
		Version:      1,
		Name:         "router-agent",
		Model:        agentpkg.ModelConfig{ID: "anthropic/claude-opus-4-8"},
		ApprovalMode: agentpkg.ApprovalModeAskForApproval,
		Tools:        agentpkg.RawArray{},
		MCPServers:   agentpkg.RawArray{},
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

func (fakeSessionService) AddResource(context.Context, workspace.ID, string, session.ResourceRequest) (*session.ResourceResponse, error) {
	now := time.Now().UTC()
	return &session.ResourceResponse{
		ID:        "sesrsc_router",
		Type:      string(session.ResourceTypeGitHubRepository),
		MountPath: "/workspace/router.txt",
		CreatedAt: now,
		UpdatedAt: now,
	}, nil
}

func (fakeSessionService) ListResources(context.Context, workspace.ID, string, session.ResourceListOptions) (*session.ResourceListResult, error) {
	return &session.ResourceListResult{Data: []*session.ResourceResponse{}}, nil
}

func (fakeSessionService) GetResource(context.Context, workspace.ID, string, string) (*session.ResourceResponse, error) {
	return fakeSessionService{}.AddResource(context.Background(), workspace.DefaultID, "sesn_router", session.ResourceRequest{})
}

func (fakeSessionService) UpdateResource(context.Context, workspace.ID, string, string, string) (*session.ResourceResponse, error) {
	return &session.ResourceResponse{ID: "sesrsc_router", Type: string(session.ResourceTypeGitHubRepository)}, nil
}

func (fakeSessionService) DeleteResource(context.Context, workspace.ID, string, string) (*session.ResourceDeleteResponse, error) {
	return &session.ResourceDeleteResponse{ID: "sesrsc_router", Type: "session_resource_deleted"}, nil
}

func (fakeSessionService) AddComputer(context.Context, workspace.ID, string, session.ComputerRequest, session.Idempotency) (*computer.Object, error) {
	return &computer.Object{ID: "comp_router", Kind: computer.KindCloud}, nil
}

func (fakeSessionService) GetComputer(context.Context, workspace.ID, string, string) (*computer.Object, error) {
	return &computer.Object{ID: "comp_router", Kind: computer.KindCloud}, nil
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
			ID:           "agent_router",
			Type:         "agent",
			Version:      1,
			Name:         "router agent",
			Model:        session.ThreadAgentModelConfig{ID: "anthropic/claude-opus-4-8"},
			ApprovalMode: "ask_for_approval",
		},
		Status:    session.StatusIdle,
		CreatedAt: now,
		UpdatedAt: now,
	}
}

func TestHealthReturns200(t *testing.T) {
	router := newTestRouter(t)
	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, "/health", nil)
	// No auth header — health is exempt.

	router.ServeHTTP(recorder, request)

	if recorder.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", recorder.Code)
	}
	if recorder.Body.String() != "ok" {
		t.Errorf("expected body 'ok', got %q", recorder.Body.String())
	}
}

func TestHealthExemptFromAuth(t *testing.T) {
	router := newTestRouter(t)
	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, "/health", nil)
	// Explicitly no auth header.

	router.ServeHTTP(recorder, request)

	if recorder.Code != http.StatusOK {
		t.Fatalf("expected 200 for /health without auth, got %d", recorder.Code)
	}
	if recorder.Body.String() != "ok" {
		t.Errorf("expected body 'ok', got %q", recorder.Body.String())
	}
}

// Every path the OpenAPI file lists as an SDK surface Engine does not serve
// is answered 400, whatever the method.
func TestUnsupportedGeneratedSDKSurfaceFamiliesReturnInvalidRequest(t *testing.T) {
	router := newTestRouter(t)
	data, err := api.Files.ReadFile(api.File)
	if err != nil {
		t.Fatal(err)
	}
	var file struct {
		Undeclared struct {
			Unsupported []string `json:"unsupported"`
		} `json:"x-undeclared-paths"`
	}
	if err := json.Unmarshal(data, &file); err != nil || len(file.Undeclared.Unsupported) == 0 {
		t.Fatalf("the file's list of unsupported surfaces = %v, %v", file.Undeclared.Unsupported, err)
	}
	for _, pattern := range file.Undeclared.Unsupported {
		for _, method := range []string{http.MethodGet, http.MethodPost} {
			t.Run(method+" "+pattern, func(t *testing.T) {
				recorder := httptest.NewRecorder()
				request := httptest.NewRequest(method, strings.ReplaceAll(pattern, "*", "x"), strings.NewReader(`{}`))
				setAuthHeader(request)

				router.ServeHTTP(recorder, request)

				if recorder.Code != http.StatusBadRequest {
					t.Fatalf("status = %d; want 400 body=%s", recorder.Code, recorder.Body.String())
				}
				assertErrorType(t, recorder, "invalid_request_error")
				assertErrorRequestID(t, recorder)
			})
		}
	}
}

func TestUnknownV1RouteStillReturnsNotFound(t *testing.T) {
	router := newTestRouter(t)
	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, "/v1/unknown_surface", nil)
	setAuthHeader(request)

	router.ServeHTTP(recorder, request)

	if recorder.Code != http.StatusNotFound {
		t.Fatalf("status = %d; want 404 body=%s", recorder.Code, recorder.Body.String())
	}
}

func TestAllRoutesReturn501(t *testing.T) {
	router := newTestRouter(t)

	routes := []struct {
		method string
		path   string
	}{
		// Agents
		{http.MethodPost, "/v1/agents"},
		{http.MethodGet, "/v1/agents"},
		{http.MethodGet, "/v1/agents/agent_test"},
		{http.MethodPost, "/v1/agents/agent_test"},
		{http.MethodPost, "/v1/agents/agent_test/archive"},
		{http.MethodGet, "/v1/agents/agent_test/versions"},

		// Environments
		{http.MethodPost, "/v1/environments"},
		{http.MethodGet, "/v1/environments"},
		{http.MethodGet, "/v1/environments/env_test"},
		{http.MethodPost, "/v1/environments/env_test"},
		{http.MethodDelete, "/v1/environments/env_test"},
		{http.MethodPost, "/v1/environments/env_test/archive"},

		// Vaults
		{http.MethodPost, "/v1/vaults"},
		{http.MethodGet, "/v1/vaults"},
		{http.MethodGet, "/v1/vaults/vlt_test"},
		{http.MethodPost, "/v1/vaults/vlt_test"},
		{http.MethodDelete, "/v1/vaults/vlt_test"},
		{http.MethodPost, "/v1/vaults/vlt_test/archive"},

		// Credentials
		{http.MethodPost, "/v1/vaults/vlt_test/credentials"},
		{http.MethodGet, "/v1/vaults/vlt_test/credentials"},
		{http.MethodGet, "/v1/vaults/vlt_test/credentials/cred_test"},
		{http.MethodPost, "/v1/vaults/vlt_test/credentials/cred_test"},
		{http.MethodDelete, "/v1/vaults/vlt_test/credentials/cred_test"},
		{http.MethodPost, "/v1/vaults/vlt_test/credentials/cred_test/archive"},
	}

	for _, route := range routes {
		t.Run(route.method+" "+route.path, func(t *testing.T) {
			recorder := httptest.NewRecorder()
			request := httptest.NewRequest(route.method, route.path, nil)
			setAuthHeader(request)

			router.ServeHTTP(recorder, request)

			if recorder.Code != http.StatusNotImplemented {
				t.Fatalf("expected 501, got %d", recorder.Code)
			}

			var response struct {
				Type  string `json:"type"`
				Error struct {
					Type    string `json:"type"`
					Message string `json:"message"`
				} `json:"error"`
				RequestID string `json:"request_id"`
			}
			if err := json.Unmarshal(recorder.Body.Bytes(), &response); err != nil {
				t.Fatalf("invalid JSON response: %v", err)
			}
			if response.Type != "error" {
				t.Errorf("expected type 'error', got %q", response.Type)
			}
			if response.Error.Type != "not_implemented" {
				t.Errorf("expected error type 'not_implemented', got %q", response.Error.Type)
			}
			if response.RequestID == "" {
				t.Error("request_id is empty")
			}
		})
	}
}

func TestEnvironmentHandlerOnlyMakesEnvironmentArchiveLive(t *testing.T) {
	router := newEnvironmentTestRouter(t)

	createRecorder := httptest.NewRecorder()
	createRequest := httptest.NewRequest(http.MethodPost, "/v1/environments", strings.NewReader(`{"name":"archive-live","config":{}}`))
	createRequest.Header.Set("Content-Type", "application/json")
	setAuthHeader(createRequest)
	router.ServeHTTP(createRecorder, createRequest)
	if createRecorder.Code != http.StatusOK {
		t.Fatalf("create environment status = %d; body=%s", createRecorder.Code, createRecorder.Body.String())
	}
	var created struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(createRecorder.Body.Bytes(), &created); err != nil {
		t.Fatalf("decode create response: %v", err)
	}

	archiveRecorder := httptest.NewRecorder()
	archiveRequest := httptest.NewRequest(http.MethodPost, "/v1/environments/"+created.ID+"/archive", nil)
	setAuthHeader(archiveRequest)
	router.ServeHTTP(archiveRecorder, archiveRequest)
	if archiveRecorder.Code == http.StatusNotImplemented {
		t.Fatalf("Environment archive routed to stub: %s", archiveRecorder.Body.String())
	}
	if archiveRecorder.Code != http.StatusOK {
		t.Fatalf("Environment archive status = %d; want 200 body=%s", archiveRecorder.Code, archiveRecorder.Body.String())
	}

	stubRoutes := []struct {
		method string
		path   string
	}{
		// Agents
		{http.MethodPost, "/v1/agents"},
		{http.MethodGet, "/v1/agents"},
		{http.MethodGet, "/v1/agents/agent_test"},
		{http.MethodPost, "/v1/agents/agent_test"},
		{http.MethodPost, "/v1/agents/agent_test/archive"},
		{http.MethodGet, "/v1/agents/agent_test/versions"},

		// Vaults
		{http.MethodPost, "/v1/vaults"},
		{http.MethodGet, "/v1/vaults"},
		{http.MethodGet, "/v1/vaults/vlt_test"},
		{http.MethodPost, "/v1/vaults/vlt_test"},
		{http.MethodDelete, "/v1/vaults/vlt_test"},
		{http.MethodPost, "/v1/vaults/vlt_test/archive"},

		// Credentials
		{http.MethodPost, "/v1/vaults/vlt_test/credentials"},
		{http.MethodGet, "/v1/vaults/vlt_test/credentials"},
		{http.MethodGet, "/v1/vaults/vlt_test/credentials/cred_test"},
		{http.MethodPost, "/v1/vaults/vlt_test/credentials/cred_test"},
		{http.MethodDelete, "/v1/vaults/vlt_test/credentials/cred_test"},
		{http.MethodPost, "/v1/vaults/vlt_test/credentials/cred_test/archive"},
	}
	// No deployment wires the Environment handler alone, so the stubs'
	// answers are no part of the public API: a router of its own.
	stubs := newHandlerRouter(newTestHandler(t), httpapi.WithEnvironmentHandler(httpapi.NewEnvironmentHandler(nil)))
	for _, route := range stubRoutes {
		t.Run(route.method+" "+route.path, func(t *testing.T) {
			recorder := httptest.NewRecorder()
			request := httptest.NewRequest(route.method, route.path, nil)
			setAuthHeader(request)
			stubs.ServeHTTP(recorder, request)
			if recorder.Code != http.StatusNotImplemented {
				t.Fatalf("status = %d; want 501 body=%s", recorder.Code, recorder.Body.String())
			}
		})
	}
}

func TestUnregisteredPathReturns404(t *testing.T) {
	router := newTestRouter(t)
	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, "/v1/nonexistent", nil)
	setAuthHeader(request)

	router.ServeHTTP(recorder, request)

	if recorder.Code != http.StatusNotFound {
		t.Fatalf("expected 404, got %d", recorder.Code)
	}
}

func TestWrongMethodReturns405(t *testing.T) {
	router := newTestRouter(t)
	recorder := httptest.NewRecorder()
	// DELETE /v1/agents is not registered (only POST and GET)
	request := httptest.NewRequest(http.MethodDelete, "/v1/agents", nil)
	setAuthHeader(request)

	router.ServeHTTP(recorder, request)

	if recorder.Code != http.StatusMethodNotAllowed {
		t.Fatalf("expected 405, got %d", recorder.Code)
	}
}

// The edge sends GET /v1/oauth/token, which only Auth serves and only for
// POST, here: it answers 405 like any declared path called with another method.
func TestTheTokenExchangeCalledWithAnotherMethodReturns405(t *testing.T) {
	router := newTestRouter(t)
	for _, test := range []struct {
		method, path string
		status       int
	}{
		{http.MethodGet, "/v1/oauth/token", http.StatusMethodNotAllowed},
		{http.MethodDelete, "/v1/oauth/token", http.StatusMethodNotAllowed},
		{http.MethodGet, "/v1/oauth/other", http.StatusNotFound},
	} {
		recorder := httptest.NewRecorder()
		request := httptest.NewRequest(test.method, test.path, nil)
		setAuthHeader(request)
		router.ServeHTTP(recorder, request)
		if recorder.Code != test.status {
			t.Errorf("%s %s = %d; want %d", test.method, test.path, recorder.Code, test.status)
		}
	}
}

func TestRecoveryMiddlewareCatchesPanic(t *testing.T) {
	router := httpapi.NewRouterWithPanicHandler(newTestHandler(t), testAPIKey)
	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, "/__test_panic", nil)

	router.ServeHTTP(recorder, request)

	if recorder.Code != http.StatusInternalServerError {
		t.Fatalf("expected 500, got %d", recorder.Code)
	}

	contentType := recorder.Header().Get("Content-Type")
	if contentType != "application/json" {
		t.Errorf("expected Content-Type application/json, got %s", contentType)
	}

	var response struct {
		Type  string `json:"type"`
		Error struct {
			Type    string `json:"type"`
			Message string `json:"message"`
		} `json:"error"`
		RequestID string `json:"request_id"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &response); err != nil {
		t.Fatalf("invalid JSON response: %v", err)
	}
	if response.Type != "error" {
		t.Errorf("expected type 'error', got %q", response.Type)
	}
	if response.Error.Type != "api_error" {
		t.Errorf("expected error type 'api_error', got %q", response.Error.Type)
	}
	if response.Error.Message != "internal error" {
		t.Errorf("expected message 'internal error', got %q", response.Error.Message)
	}
	if response.RequestID == "" {
		t.Error("request_id is empty in panic recovery response")
	}
}

func TestLoggingMiddlewareRunsWithoutError(t *testing.T) {
	router := newTestRouter(t)
	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, "/health", nil)

	router.ServeHTTP(recorder, request)

	if recorder.Code != http.StatusOK {
		t.Fatalf("expected 200 through full middleware chain, got %d", recorder.Code)
	}
}

func (fakeSessionService) LookupSession(_ context.Context, _ workspace.ID, id string) (string, error) {
	return id, nil
}
func (fakeSessionService) LookupThread(_ context.Context, _ workspace.ID, _ string, id string) (string, error) {
	return id, nil
}
func (fakeSessionService) LookupResource(_ context.Context, _ workspace.ID, _ string, id string) (string, error) {
	return id, nil
}
func (fakeSessionService) LookupSessionDeletion(_ context.Context, _ workspace.ID, id string) (string, error) {
	return id, nil
}
func (fakeSessionService) LookupResourceDeletion(_ context.Context, _ workspace.ID, _ string, id string) (string, error) {
	return id, nil
}
