package httpapi_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"strings"
	"testing"

	"github.com/go-chi/chi/v5"

	"github.com/tetral-ai/tetral/internal/auth"
	"github.com/tetral-ai/tetral/internal/auth/authtest"
	"github.com/tetral-ai/tetral/internal/eventstream"
	"github.com/tetral-ai/tetral/internal/httpapi"
	"github.com/tetral-ai/tetral/internal/httpapi/httpapitest"
	"github.com/tetral-ai/tetral/internal/session"
	"github.com/tetral-ai/tetral/internal/sessionevent"
	"github.com/tetral-ai/tetral/internal/workspace"
)

func TestPublicOperationRouteCoverage(t *testing.T) {
	t.Parallel()
	routers := map[string]http.Handler{
		"api without optional handlers": httpapi.NewRouter(nil),
		"api configured": httpapi.NewRouter(httpapi.NewSessionHandler(nil),
			httpapi.WithAgentHandler(httpapi.NewAgentHandler(nil)),
			httpapi.WithVaultHandler(httpapi.NewVaultHandler(nil)),
			httpapi.WithSessionEventHandler(httpapi.NewSessionEventHandler(nil)),
			httpapi.WithSessionEventListHandler(eventstream.NewListHandler(nil))),
	}
	for name, router := range routers {
		t.Run(name, func(t *testing.T) {
			if err := httpapitest.PublicRouteCoverage(router); err != nil {
				t.Fatal(err)
			}
		})
	}
	unclassified := chi.NewRouter()
	unclassified.Get("/v1/new_business", func(http.ResponseWriter, *http.Request) {})
	if err := httpapitest.PublicRouteCoverage(unclassified); err == nil {
		t.Fatal("unclassified registration was accepted")
	}
	invalid := chi.NewRouter()
	handler := httpapi.DeclarePublicOperation(http.MethodGet, "/v1/models", func(http.ResponseWriter, *http.Request) {})
	handler.(*httpapi.PublicOperationHandler).Operation = "unknown.operation"
	invalid.Method(http.MethodGet, "/v1/models", handler)
	if err := httpapitest.PublicRouteCoverage(invalid); err == nil {
		t.Fatal("unknown operation was accepted")
	}
}

func identityAdmissionFixture(kind string) auth.Principal {
	ws := workspace.Workspace{ID: workspace.DefaultID}
	return auth.Principal{Workspace: ws, Identity: &auth.Identity{ID: "identity_" + kind, Kind: kind}, Credential: auth.Credential{Kind: auth.CredentialAccessToken, ID: "token_fixture_" + kind}, Authority: auth.Authority{Kind: auth.AuthorityIdentityGrant, RuleID: "rule_fixture", IdentityID: "identity_" + kind, GrantID: "grant_fixture", RuleRevision: 1, IdentityRevision: 1, GrantRevision: 1, PolicyVersion: auth.PolicyVersion, Operations: auth.RegisteredOperations(), Scope: auth.ResourceReference{WorkspaceID: ws.ID, Type: "workspace"}}}
}

func signedPublicCall(t *testing.T, router http.Handler, admission *authtest.Admission, principal auth.Principal, method, path, body string) *httptest.ResponseRecorder {
	t.Helper()
	request := httptest.NewRequest(method, path, strings.NewReader(body))
	token := admission.Token(principal)
	request.Header.Set("X-Api-Key", token)
	request.Header.Set("X-Tetral-API-Key-ID", "ak_forged")
	response := httptest.NewRecorder()
	router.ServeHTTP(response, request)
	return response
}

func TestPublicAuthorizationPreservesIngressValidationBeforeLookup(t *testing.T) {
	t.Parallel()
	admission := authtest.New()
	facts := &sessionEventHTTPFacts{}
	service := &recordingSessionEventHTTPService{}
	router := httpapi.NewRouter(httpapi.NewSessionHandler(facts),
		httpapi.WithSessionEventHandler(httpapi.NewSessionEventHandler(service)),
		httpapi.WithAdmission(admission))
	full := identityAdmissionFixture(auth.IdentityHuman)
	restricted := identityAdmissionFixture(auth.IdentityHuman)
	restricted.Authority.Operations = []auth.Operation{auth.OperationModelsList}
	for _, test := range []struct{ name, path, body, idempotency string }{
		{"event body", "/v1/sessions/sesn_fixture/events", "{", ""},
		{"event header", "/v1/sessions/sesn_fixture/events", `{"events":[{"type":"user.message","content":[{"type":"text","text":"hello"}]}]}`, " "},
	} {
		for _, principal := range []auth.Principal{full, restricted} {
			t.Run(test.name+"/"+fmt.Sprint(len(principal.Authority.Operations)), func(t *testing.T) {
				request := httptest.NewRequest(http.MethodPost, test.path, strings.NewReader(test.body))
				if test.idempotency != "" {
					request.Header.Set("Idempotency-Key", test.idempotency)
				}
				token := admission.Token(principal)
				request.Header.Set("X-Api-Key", token)
				response := httptest.NewRecorder()
				router.ServeHTTP(response, request)
				want := http.StatusBadRequest
				if len(principal.Authority.Operations) == 1 {
					want = http.StatusForbidden
				}
				if response.Code != want {
					t.Fatalf("status=%d body=%s; want %d", response.Code, response.Body.String(), want)
				}
				if facts.lookupCalls != 0 || len(service.calls) != 0 {
					t.Fatalf("validation/denial reached lookup or effects: lookups=%d effects=%d", facts.lookupCalls, len(service.calls))
				}
			})
		}
	}

	misconfigured := newRouter(t, nil, httpapi.WithSessionEventHandler(httpapi.NewSessionEventHandler(service)), httpapi.WithAdmission(admission))
	response := signedPublicCall(t, misconfigured, admission, full, http.MethodPost, "/v1/sessions/sesn_fixture/events", `{"events":[{"type":"user.message","content":[{"type":"text","text":"hello"}]}]}`)
	if response.Code != http.StatusInternalServerError || len(service.calls) != 0 {
		t.Fatalf("missing owner status=%d effects=%d", response.Code, len(service.calls))
	}
}

func TestEveryPublicOperationTakesItsOwnQueryNamesAndRefusesAnyOther(t *testing.T) {
	t.Parallel()
	full := identityAdmissionFixture(auth.IdentityHuman)
	routes := auth.OperationRoutes()
	if len(routes) != 81 {
		t.Fatalf("the route table holds %d operations; want the 81 that pass this check", len(routes))
	}
	for _, route := range routes {
		reached := 0
		handler := httpapi.DeclarePublicOperation(route.Method, route.Pattern, func(w http.ResponseWriter, _ *http.Request) {
			reached++
			w.WriteHeader(http.StatusNoContent)
		})
		principal := full
		if strings.HasPrefix(route.Pattern, "/v1/workspaces") {
			principal = auth.OperatorPrincipal()
		}
		answer := func(query string) *httptest.ResponseRecorder {
			request := httptest.NewRequest(route.Method, route.Pattern+"?"+query, nil)
			request = request.WithContext(auth.WithPrincipal(request.Context(), principal))
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, request)
			return response
		}
		for name, query := range map[string]string{"beta": "beta=true", "anthropic-beta": "anthropic-beta=x", "unknown": "unknown=1", "": "=1"} {
			response := answer(query)
			if response.Code != http.StatusBadRequest || !strings.Contains(response.Body.String(), `"type":"invalid_request_error"`) ||
				!strings.Contains(response.Body.String(), `"message":"unknown query parameter `+name+`"`) {
				t.Errorf("%s %s?%s = %d %s; want 400 invalid_request_error naming %q", route.Method, route.Pattern, query, response.Code, response.Body.String(), name)
			}
		}
		if reached != 0 {
			t.Errorf("%s %s: a refused query reached the operation %d times", route.Method, route.Pattern, reached)
		}
		for _, name := range route.Query {
			if response := answer(url.QueryEscape(name) + "=x"); response.Code != http.StatusNoContent {
				t.Errorf("%s %s?%s=x = %d %s; want the operation reached", route.Method, route.Pattern, name, response.Code, response.Body.String())
			}
		}
		if response := answer(""); response.Code != http.StatusNoContent || reached != len(route.Query)+1 {
			t.Errorf("%s %s reached its operation %d times; want once for each of its %d query names and once with none", route.Method, route.Pattern, reached, len(route.Query))
		}
	}
}

func TestTheWorkspaceHeaderIsReadUnderItsOneName(t *testing.T) {
	t.Parallel()
	full := identityAdmissionFixture(auth.IdentityHuman)
	for name, want := range map[string]int{
		"X-Tetral-Workspace-Id":  http.StatusForbidden,
		"x-tetral-workspace-id":  http.StatusForbidden,
		"anthropic-workspace-id": http.StatusNoContent,
		"Anthropic-Workspace-Id": http.StatusNoContent,
		"X-Workspace-Id":         http.StatusNoContent,
	} {
		handler := httpapi.DeclarePublicOperation(http.MethodGet, "/v1/sessions", func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusNoContent)
		})
		request := httptest.NewRequest(http.MethodGet, "/v1/sessions", nil)
		request.Header.Set(name, "another-workspace")
		request = request.WithContext(auth.WithPrincipal(request.Context(), full))
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request)
		if response.Code != want {
			t.Errorf("a request naming another workspace under %s = %d %s; want %d", name, response.Code, response.Body.String(), want)
		}
	}
}

type publicOperationAudit struct {
	events []auth.AuditEvent
}

func (a *publicOperationAudit) RecordAuthEvent(_ context.Context, event auth.AuditEvent) {
	a.events = append(a.events, event)
}

func TestPublicOperationRejectsUnstorableRequestTarget(t *testing.T) {
	t.Parallel()
	full := identityAdmissionFixture(auth.IdentityHuman)
	restricted := identityAdmissionFixture(auth.IdentityHuman)
	restricted.Authority.Operations = []auth.Operation{auth.OperationModelsList}
	connection := auth.ConnectionKeyPrincipal(full.Workspace, "inst_gate", "ccred_gate")
	for _, test := range []struct {
		name             string
		target           string
		principal        auth.Principal
		workspaceHeaders []string
		wantStatus       int
		wantMessage      string
	}{
		{"path with U+0000", "/v1/sessions/sesn%00x", full, nil, http.StatusBadRequest, "request path must be valid UTF-8 without U+0000"},
		{"query value with U+0000", "/v1/sessions?agent_id=agent%00", full, nil, http.StatusBadRequest, "query parameter agent_id must be valid UTF-8 without U+0000"},
		{"query value invalid UTF-8", "/v1/sessions?agent_id=%FF", full, nil, http.StatusBadRequest, "query parameter agent_id must be valid UTF-8 without U+0000"},
		{"query name with U+0000", "/v1/sessions?agent%00id=x", full, nil, http.StatusBadRequest, "query parameter names must be valid UTF-8 without U+0000"},
		{"denied operation answers first", "/v1/sessions/sesn%00x", restricted, nil, http.StatusForbidden, "permission denied"},
		{"ordinary request without workspace header reaches handler", "/v1/sessions?agent_id=agent_ok", full, nil, http.StatusNoContent, ""},
		{"matching workspace header", "/v1/sessions?agent_id=agent_ok", full, []string{string(full.Workspace.ID)}, http.StatusNoContent, ""},
		{"different workspace header", "/v1/sessions?agent_id=agent_ok", full, []string{"other-workspace"}, http.StatusForbidden, "permission denied"},
		{"empty workspace header", "/v1/sessions?agent_id=agent_ok", full, []string{""}, http.StatusForbidden, "permission denied"},
		{"undeclared query name", "/v1/sessions?beta=true", full, nil, http.StatusBadRequest, "unknown query parameter beta"},
		{"undeclared query name of a denied operation", "/v1/sessions?beta=true", restricted, nil, http.StatusForbidden, "permission denied"},
		{"duplicate matching workspace headers", "/v1/sessions?agent_id=agent_ok", full, []string{string(full.Workspace.ID), string(full.Workspace.ID)}, http.StatusForbidden, "permission denied"},
		{"connection key fails as a credential", "/v1/sessions/sesn_ok", connection, nil, http.StatusUnauthorized, "connection keys authenticate only client connection routes"},
		{"connection key fails as a credential before the workspace header", "/v1/sessions/sesn_ok", connection, []string{"other-workspace"}, http.StatusUnauthorized, "connection keys authenticate only client connection routes"},
	} {
		t.Run(test.name, func(t *testing.T) {
			reached := false
			handler := httpapi.DeclarePublicOperation(http.MethodGet, "/v1/sessions", func(w http.ResponseWriter, _ *http.Request) {
				reached = true
				w.WriteHeader(http.StatusNoContent)
			})
			request := httptest.NewRequest(http.MethodGet, test.target, nil)
			for _, value := range test.workspaceHeaders {
				request.Header.Add(auth.WorkspaceHeader, value)
			}
			audit := &publicOperationAudit{}
			ctx := auth.WithPrincipal(request.Context(), test.principal)
			request = request.WithContext(auth.WithAuditRecorder(ctx, audit))
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, request)
			if response.Code != test.wantStatus || !strings.Contains(response.Body.String(), test.wantMessage) {
				t.Fatalf("status=%d body=%s; want %d with %q", response.Code, response.Body.String(), test.wantStatus, test.wantMessage)
			}
			if reached != (test.wantStatus == http.StatusNoContent) {
				t.Fatalf("handler reached=%t for status %d", reached, response.Code)
			}
			if test.wantStatus == http.StatusForbidden || test.wantStatus == http.StatusUnauthorized {
				errorType, code := "permission_error", "auth_operation_denied"
				if test.wantStatus == http.StatusUnauthorized {
					errorType, code = "authentication_error", "auth_operation_invalid"
				}
				if !strings.Contains(response.Body.String(), `"type":"`+errorType+`"`) {
					t.Fatalf("denial body = %s; want %s", response.Body.String(), errorType)
				}
				if len(audit.events) != 1 || audit.events[0].Code != code || audit.events[0].Operation != auth.OperationSessionsList {
					t.Fatalf("denial audit = %+v; want one %s", audit.events, code)
				}
			} else if len(audit.events) != 0 {
				t.Fatalf("unexpected denial audit = %+v", audit.events)
			}
		})
	}
}

type sessionGateOwner struct {
	fakeSessionService
	calls     []string
	lookupErr error
}

func (s *sessionGateOwner) record(name string, ws workspace.ID, ids ...string) {
	s.calls = append(s.calls, name+" "+string(ws)+" "+strings.Join(ids, "/"))
}

func (s *sessionGateOwner) lookup(name string, ws workspace.ID, ids ...string) (string, error) {
	s.record(name, ws, ids...)
	if s.lookupErr != nil {
		return "", s.lookupErr
	}
	return ids[len(ids)-1], nil
}

func (s *sessionGateOwner) LookupSession(_ context.Context, ws workspace.ID, sessionID string) (string, error) {
	return s.lookup("LookupSession", ws, sessionID)
}

func (s *sessionGateOwner) LookupThread(_ context.Context, ws workspace.ID, sessionID, threadID string) (string, error) {
	return s.lookup("LookupThread", ws, sessionID, threadID)
}

func (s *sessionGateOwner) LookupSessionDeletion(_ context.Context, ws workspace.ID, sessionID string) (string, error) {
	return s.lookup("LookupSessionDeletion", ws, sessionID)
}

func (s *sessionGateOwner) Create(ctx context.Context, ws workspace.ID, request session.CreateRequest) (*session.Response, error) {
	s.record("Create", ws)
	return s.fakeSessionService.Create(ctx, ws, request)
}

func (s *sessionGateOwner) Get(ctx context.Context, ws workspace.ID, sessionID string) (*session.Response, error) {
	s.record("Get", ws, sessionID)
	return s.fakeSessionService.Get(ctx, ws, sessionID)
}

func (s *sessionGateOwner) List(ctx context.Context, ws workspace.ID, options session.ListOptions) (*session.ListResult, error) {
	s.record("List", ws)
	return s.fakeSessionService.List(ctx, ws, options)
}

func (s *sessionGateOwner) ListThreads(ctx context.Context, ws workspace.ID, sessionID string, options session.ThreadListOptions) (*session.ThreadListResult, error) {
	s.record("ListThreads", ws, sessionID)
	return s.fakeSessionService.ListThreads(ctx, ws, sessionID, options)
}

func (s *sessionGateOwner) GetThread(ctx context.Context, ws workspace.ID, sessionID, threadID string) (*session.ThreadResponse, error) {
	s.record("GetThread", ws, sessionID, threadID)
	return s.fakeSessionService.GetThread(ctx, ws, sessionID, threadID)
}

func (s *sessionGateOwner) ArchiveThread(ctx context.Context, ws workspace.ID, sessionID, threadID string) (*session.ThreadResponse, error) {
	s.record("ArchiveThread", ws, sessionID, threadID)
	return s.fakeSessionService.ArchiveThread(ctx, ws, sessionID, threadID)
}

func (s *sessionGateOwner) Update(ctx context.Context, ws workspace.ID, sessionID string, request session.UpdateRequest) (*session.Response, error) {
	s.record("Update", ws, sessionID)
	return s.fakeSessionService.Update(ctx, ws, sessionID, request)
}

func (s *sessionGateOwner) Archive(ctx context.Context, ws workspace.ID, sessionID string) (*session.Response, error) {
	s.record("Archive", ws, sessionID)
	return s.fakeSessionService.Archive(ctx, ws, sessionID)
}

func (s *sessionGateOwner) Delete(ctx context.Context, ws workspace.ID, sessionID string) (*session.DeleteResponse, error) {
	s.record("Delete", ws, sessionID)
	return s.fakeSessionService.Delete(ctx, ws, sessionID)
}

type sessionGateEvents struct{ owner *sessionGateOwner }

func (e sessionGateEvents) AppendClientEvents(_ context.Context, ws workspace.ID, sessionID string, _ string, _ sessionevent.AppendRequest) (*sessionevent.AppendResult, error) {
	e.owner.record("AppendClientEvents", ws, sessionID)
	return &sessionevent.AppendResult{}, nil
}

func (e sessionGateEvents) ListSessionEvents(_ context.Context, ws workspace.ID, sessionID string, _ eventstream.ListOptions) (eventstream.ListResult, error) {
	e.owner.record("ListSessionEvents", ws, sessionID)
	return eventstream.ListResult{}, nil
}

func (e sessionGateEvents) ListThreadEvents(_ context.Context, ws workspace.ID, sessionID, threadID string, _ eventstream.ListOptions) (eventstream.ListResult, error) {
	e.owner.record("ListThreadEvents", ws, sessionID, threadID)
	return eventstream.ListResult{}, nil
}

func TestPublicAuthorizationSessionRoutesResolveIdentityOnly(t *testing.T) {
	t.Parallel()
	owner := &sessionGateOwner{}
	authenticator := admitTestKey(workspace.DefaultID, "ak_session_gate")
	events := sessionGateEvents{owner: owner}
	router := httpapi.NewRouter(httpapi.NewSessionHandler(owner), authenticator,
		httpapi.WithSessionEventHandler(httpapi.NewSessionEventHandler(events)),
		httpapi.WithSessionEventListHandler(eventstream.NewListHandler(events)))
	const (
		sessionPath = "/v1/sessions/sesn_gate"
		threadPath  = sessionPath + "/threads/thread_gate"
	)
	call := func(name string, ids ...string) string {
		return name + " " + string(workspace.DefaultID) + " " + strings.Join(ids, "/")
	}
	sessionOnly := []string{"sesn_gate"}
	threadIDs := []string{"sesn_gate", "thread_gate"}
	routes := []struct {
		name, method, path, body string
		router                   http.Handler
		lookup                   string
		business                 string
		status                   int
	}{
		{"create", http.MethodPost, "/v1/sessions", `{"agent":"agent_gate","vault_ids":[]}`, router, "", call("Create"), http.StatusOK},
		{"list", http.MethodGet, "/v1/sessions", "", router, "", call("List"), http.StatusOK},
		{"retrieve", http.MethodGet, sessionPath, "", router, "", call("Get", sessionOnly...), http.StatusOK},
		{"update", http.MethodPost, sessionPath, `{"title":"gate"}`, router, call("LookupSession", sessionOnly...), call("Update", sessionOnly...), http.StatusOK},
		{"archive", http.MethodPost, sessionPath + "/archive", "", router, call("LookupSession", sessionOnly...), call("Archive", sessionOnly...), http.StatusOK},
		{"delete", http.MethodDelete, sessionPath, "", router, call("LookupSessionDeletion", sessionOnly...), call("Delete", sessionOnly...), http.StatusOK},
		{"append events", http.MethodPost, sessionPath + "/events", `{"events":[{"type":"user.message","content":[{"type":"text","text":"hello"}]}]}`, router, call("LookupSession", sessionOnly...), call("AppendClientEvents", sessionOnly...), http.StatusOK},
		{"list events", http.MethodGet, sessionPath + "/events", "", router, "", call("ListSessionEvents", sessionOnly...), http.StatusOK},
		{"list threads", http.MethodGet, sessionPath + "/threads", "", router, "", call("ListThreads", sessionOnly...), http.StatusOK},
		{"retrieve thread", http.MethodGet, threadPath, "", router, "", call("GetThread", threadIDs...), http.StatusOK},
		{"list thread events", http.MethodGet, threadPath + "/events", "", router, "", call("ListThreadEvents", threadIDs...), http.StatusOK},
		{"archive thread", http.MethodPost, threadPath + "/archive", "", router, call("LookupThread", threadIDs...), call("ArchiveThread", threadIDs...), http.StatusOK},
	}
	serve := func(t *testing.T, route http.Handler, method, path, body string) *httptest.ResponseRecorder {
		t.Helper()
		request := httptest.NewRequest(method, path, strings.NewReader(body))
		if body != "" {
			request.Header.Set("Content-Type", "application/json")
		}
		setAuthHeader(request)
		response := httptest.NewRecorder()
		route.ServeHTTP(response, request)
		return response
	}
	for _, route := range routes {
		t.Run(route.name, func(t *testing.T) {
			owner.calls, owner.lookupErr = nil, nil
			response := serve(t, route.router, route.method, route.path, route.body)
			if response.Code != route.status {
				t.Fatalf("status=%d body=%s; want %d", response.Code, response.Body.String(), route.status)
			}
			var want []string
			for _, step := range []string{route.lookup, route.business} {
				if step != "" {
					want = append(want, step)
				}
			}
			if !reflect.DeepEqual(owner.calls, want) {
				t.Fatalf("owner calls = %q; want %q", owner.calls, want)
			}
			if route.lookup == "" {
				return
			}
			for _, failure := range []struct {
				err    error
				status int
			}{
				{&session.NotFoundError{Message: "session not found"}, http.StatusNotFound},
				{errors.New("lookup store unavailable"), http.StatusInternalServerError},
			} {
				owner.calls, owner.lookupErr = nil, failure.err
				response := serve(t, route.router, route.method, route.path, route.body)
				if response.Code != failure.status || !reflect.DeepEqual(owner.calls, []string{route.lookup}) {
					t.Fatalf("lookup error %T: status=%d calls=%q; want %d and only %q", failure.err, response.Code, owner.calls, failure.status, route.lookup)
				}
			}
		})
	}
}

func TestAReadOfWhatASessionHoldsIsAuthorizedForThatSessionAfterItIsRead(t *testing.T) {
	t.Parallel()
	router := httpapi.NewRouter(httpapi.NewSessionHandler(fakeSessionService{}), admitTestKey(workspace.DefaultID, "ak_read_gate"))
	for _, held := range []string{"/threads", "/computers/comp_router"} {
		for id, want := range map[string]int{
			"sesn_" + strings.Repeat("a", 123): http.StatusOK,
			"sesn_" + strings.Repeat("a", 124): http.StatusForbidden,
		} {
			request := httptest.NewRequest(http.MethodGet, "/v1/sessions/"+id+held, nil)
			setAuthHeader(request)
			response := httptest.NewRecorder()
			router.ServeHTTP(response, request)
			if response.Code != want || (want == http.StatusForbidden && !strings.Contains(response.Body.String(), `"type":"permission_error"`)) {
				t.Errorf("GET %s of a Session whose ID is %d bytes = %d %s; want %d", held, len(id), response.Code, response.Body.String(), want)
			}
		}
	}
}
