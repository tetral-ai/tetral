package httpapi_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/tetral-ai/tetral/internal/agent"
	"github.com/tetral-ai/tetral/internal/auth"
	"github.com/tetral-ai/tetral/internal/httpapi"
	"github.com/tetral-ai/tetral/internal/workspace"
)

func TestBetaQueryMarkerRejectsInvalidRequestsBeforeDomainServices(t *testing.T) {
	router := newBetaQueryMarkerTestRouter(
		httpapi.WithAgentHandler(httpapi.NewAgentHandler((*agent.Service)(nil))),
		httpapi.WithEnvironmentHandler(httpapi.NewEnvironmentHandler(environmentListQueryTestService{})),
	)

	routes := []struct {
		name   string
		method string
		path   string
		body   string
	}{
		{"agents create", http.MethodPost, "/v1/agents", `{"name":"marker","model":"anthropic/claude-opus-4-8"}`},
		{"agents list", http.MethodGet, "/v1/agents", ""},
		{"agents retrieve", http.MethodGet, "/v1/agents/agent_marker", ""},
		{"agents update", http.MethodPost, "/v1/agents/agent_marker", `{"version":1}`},
		{"agents archive", http.MethodPost, "/v1/agents/agent_marker/archive", ""},
		{"agent versions list", http.MethodGet, "/v1/agents/agent_marker/versions", ""},
		{"environments create", http.MethodPost, "/v1/environments", `{"name":"marker"}`},
		{"environments list", http.MethodGet, "/v1/environments", ""},
		{"environments retrieve", http.MethodGet, "/v1/environments/env_marker", ""},
		{"environments update", http.MethodPost, "/v1/environments/env_marker", `{}`},
		{"environments delete", http.MethodDelete, "/v1/environments/env_marker", ""},
		{"environments archive", http.MethodPost, "/v1/environments/env_marker/archive", ""},
	}
	queries := []struct {
		name  string
		query string
	}{
		{"missing", ""},
		{"false", "?beta=false"},
		{"duplicate", "?beta=true&beta=true"},
		{"unknown", "?beta=true&unknown=1"},
	}

	for _, route := range routes {
		for _, query := range queries {
			t.Run(route.name+"/"+query.name, func(t *testing.T) {
				recorder := httptest.NewRecorder()
				request := httptest.NewRequest(route.method, route.path+query.query, strings.NewReader(route.body))
				request.Header.Set("x-api-key", testAPIKey)
				router.ServeHTTP(recorder, request)

				if recorder.Code != http.StatusBadRequest {
					t.Fatalf("status = %d, body = %s; want 400", recorder.Code, recorder.Body.String())
				}
				assertErrorType(t, recorder, "invalid_request_error")
			})
		}
	}
}

func TestFilesAndVaultsRequireBetaMarkerBeforeDomainServices(t *testing.T) {
	router := newBetaQueryMarkerTestRouter(
		httpapi.WithVaultHandler(httpapi.NewVaultHandler(nil)),
	)
	routes := []struct {
		method string
		path   string
	}{
		{http.MethodPost, "/v1/vaults"},
		{http.MethodGet, "/v1/vaults"},
		{http.MethodGet, "/v1/vaults/vlt_marker"},
		{http.MethodPost, "/v1/vaults/vlt_marker"},
		{http.MethodPost, "/v1/vaults/vlt_marker/archive"},
		{http.MethodDelete, "/v1/vaults/vlt_marker"},
		{http.MethodPost, "/v1/vaults/vlt_marker/credentials"},
		{http.MethodGet, "/v1/vaults/vlt_marker/credentials"},
		{http.MethodGet, "/v1/vaults/vlt_marker/credentials/cred_marker"},
		{http.MethodPost, "/v1/vaults/vlt_marker/credentials/cred_marker"},
		{http.MethodPost, "/v1/vaults/vlt_marker/credentials/cred_marker/archive"},
		{http.MethodPost, "/v1/vaults/vlt_marker/credentials/cred_marker/mcp_oauth_validate"},
		{http.MethodDelete, "/v1/vaults/vlt_marker/credentials/cred_marker"},
	}
	for _, route := range routes {
		for _, query := range []string{"", "?beta=false", "?beta=true&beta=true", "?beta=true&unknown=1"} {
			t.Run(route.method+" "+route.path+query, func(t *testing.T) {
				recorder := httptest.NewRecorder()
				request := httptest.NewRequest(route.method, route.path+query, strings.NewReader(`{}`))
				request.Header.Set("x-api-key", testAPIKey)
				router.ServeHTTP(recorder, request)
				if recorder.Code != http.StatusBadRequest {
					t.Fatalf("status = %d, body = %s; want 400", recorder.Code, recorder.Body.String())
				}
				assertErrorType(t, recorder, "invalid_request_error")
			})
		}
	}
}

func TestSessionSubresourcesRequireBetaMarkerBeforeDomainServices(t *testing.T) {
	authenticator := auth.AuthenticatorFunc(func(context.Context, string) (auth.Principal, error) {
		return auth.IndependentKeyPrincipal(workspace.Workspace{ID: workspace.DefaultID}, "ak_beta_marker"), nil
	})
	router := httpapi.NewRouter(httpapi.NewSessionHandler(nil), "", httpapi.WithAuthenticator(authenticator))
	routes := []struct {
		method string
		path   string
	}{
		{http.MethodGet, "/v1/sessions/sesn_marker/threads"},
		{http.MethodGet, "/v1/sessions/sesn_marker/threads/thr_marker"},
		{http.MethodPost, "/v1/sessions/sesn_marker/threads/thr_marker/archive"},
		{http.MethodPost, "/v1/sessions/sesn_marker/resources"},
		{http.MethodGet, "/v1/sessions/sesn_marker/resources"},
		{http.MethodGet, "/v1/sessions/sesn_marker/resources/sesrsc_marker"},
		{http.MethodPost, "/v1/sessions/sesn_marker/resources/sesrsc_marker"},
		{http.MethodDelete, "/v1/sessions/sesn_marker/resources/sesrsc_marker"},
	}
	for _, route := range routes {
		for _, query := range []string{"", "?beta=false", "?beta=true&beta=true", "?beta=true&unknown=1"} {
			t.Run(route.method+" "+route.path+query, func(t *testing.T) {
				recorder := httptest.NewRecorder()
				request := httptest.NewRequest(route.method, route.path+query, strings.NewReader(`{}`))
				request.Header.Set("x-api-key", testAPIKey)
				router.ServeHTTP(recorder, request)
				if recorder.Code != http.StatusBadRequest {
					t.Fatalf("status = %d, body = %s; want 400", recorder.Code, recorder.Body.String())
				}
				assertErrorType(t, recorder, "invalid_request_error")
			})
		}
	}
}

func newBetaQueryMarkerTestRouter(options ...httpapi.RouterOption) http.Handler {
	authenticator := auth.AuthenticatorFunc(func(context.Context, string) (auth.Principal, error) {
		return auth.IndependentKeyPrincipal(workspace.Workspace{ID: workspace.DefaultID}, "ak_beta_marker"), nil
	})
	options = append([]httpapi.RouterOption{httpapi.WithAuthenticator(authenticator)}, options...)
	return httpapi.NewRouter(nil, "", options...)
}
