package tetralauth

import (
	"bytes"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"strings"

	"github.com/go-chi/chi/v5"

	"github.com/tetral-ai/tetral/internal/auth"
	"github.com/tetral-ai/tetral/internal/clientip"
	"github.com/tetral-ai/tetral/internal/httpapi"
	"github.com/tetral-ai/tetral/internal/ratelimit"
	"github.com/tetral-ai/tetral/internal/workload"
	"github.com/tetral-ai/tetral/internal/workspace"
	"github.com/tetral-ai/tetral/services/entry/observability"
)

const apiKeyBodyByteCap = 1 << 20

type RouterConfig struct {
	ExchangeLimits    ExchangeLimits
	Resolver          *auth.AuthorityResolver
	AssertionVerifier *auth.AssertionVerifier
	ClientIP          clientip.Rule
	exchangeLimiter   *ratelimit.Limiter
	Store             *auth.APIKeyStore
	Workspaces        *auth.WorkspaceStore
	Admission         auth.Admitter
	Cursors           *auth.CursorSigner
	Logger            *slog.Logger
	RequestMetrics    httpapi.RequestMetricsRecorder
}

type apiKeyCreateRequest struct {
	Name string `json:"name"`
}

type workspaceRequest struct {
	Name string `json:"name"`
}

type workspaceListResponse struct {
	Data     []workspace.Workspace `json:"data"`
	NextPage *string               `json:"next_page"`
}

type workspaceCursor struct {
	Operator string `json:"operator"`
	AfterID  string `json:"after_id"`
	Limit    int    `json:"limit"`
}

type apiKeyListResponse struct {
	Data     []auth.APIKeyMetadata `json:"data"`
	NextPage *string               `json:"next_page"`
}

type apiKeyCursor struct {
	WorkspaceID string `json:"workspace_id"`
	AfterID     string `json:"after_id"`
	Limit       int    `json:"limit"`
}

func NewRouter(cfg RouterConfig) http.Handler {
	if cfg.ExchangeLimits == (ExchangeLimits{}) {
		cfg.ExchangeLimits = DefaultExchangeLimits()
	}
	if err := cfg.ExchangeLimits.Validate(); err != nil {
		panic(err)
	}
	cfg.exchangeLimiter = cfg.ExchangeLimits.limiter()
	r := chi.NewRouter()
	logger := cfg.Logger
	if logger == nil {
		logger = workload.ComponentLogger(observability.ServiceName)
	}
	cfg.Logger = logger
	r.Use(httpapi.RequestIDMiddleware)
	r.Use(httpapi.RequestLogMiddleware(logger, httpapi.WithRequestLogMetrics(cfg.RequestMetrics)))
	r.Use(httpapi.PublicRecoveryMiddleware(logger))
	r.Method(http.MethodPost, "/v1/oauth/token", &exchangeHandler{cfg: cfg})
	r.Route("/v1", func(r chi.Router) {
		r.Use(auth.AdmissionMiddleware(cfg.Admission, auth.RequestCredentials, writeAuthError))
		r.NotFound(httpapi.WriteUndeclaredPath)
		r.MethodNotAllowed(httpapi.WriteUndeclaredPath)
		r.Method(http.MethodGet, "/api_keys", httpapi.DeclarePublicOperation(http.MethodGet, "/v1/api_keys", cfg.listAPIKeys))
		r.Method(http.MethodPost, "/api_keys", httpapi.DeclarePublicOperation(http.MethodPost, "/v1/api_keys", cfg.createAPIKey))
		r.Method(http.MethodDelete, "/api_keys/{api_key_id}", httpapi.DeclarePublicOperation(http.MethodDelete, "/v1/api_keys/{api_key_id}", cfg.deleteAPIKey))
		r.Method(http.MethodGet, "/workspaces", httpapi.DeclarePublicOperation(http.MethodGet, "/v1/workspaces", cfg.listWorkspaces))
		r.Method(http.MethodPost, "/workspaces", httpapi.DeclarePublicOperation(http.MethodPost, "/v1/workspaces", cfg.createWorkspace))
		r.Method(http.MethodPost, "/workspaces/{workspace_id}", httpapi.DeclarePublicOperation(http.MethodPost, "/v1/workspaces/{workspace_id}", cfg.updateWorkspace))
	})
	return r
}

func (cfg RouterConfig) createAPIKey(w http.ResponseWriter, r *http.Request) {
	principal, ok := cfg.principalFromRequest(w, r)
	if !ok {
		return
	}
	var req apiKeyCreateRequest
	if err := decodeStrictBody(w, r, &req); err != nil {
		writeAuthError(w, r, err)
		return
	}
	if err := httpapi.AuthorizePublicRequest(r.Context(), auth.ResourceReference{WorkspaceID: principal.Workspace.ID, Type: "workspace"}); err != nil {
		writeAuthError(w, r, err)
		return
	}
	result, err := cfg.Store.CreateForPrincipal(r.Context(), principal, req.Name)
	if err != nil {
		writeAuthError(w, r, err)
		return
	}
	writeAuthJSON(w, r, http.StatusOK, result)
}

func (cfg RouterConfig) listAPIKeys(w http.ResponseWriter, r *http.Request) {
	principal, ok := cfg.principalFromRequest(w, r)
	if !ok {
		return
	}
	limit, err := parseLimit(r)
	if err != nil {
		writeAuthError(w, r, err)
		return
	}
	afterID := ""
	if rawPage := r.URL.Query().Get("page"); rawPage != "" {
		var cursor apiKeyCursor
		if err := cfg.Cursors.Verify(rawPage, &cursor); err != nil {
			writeAuthError(w, r, &auth.ValidationError{Message: "invalid page cursor"})
			return
		}
		if cursor.WorkspaceID != string(principal.Workspace.ID) || cursor.Limit != limit {
			writeAuthError(w, r, &auth.ValidationError{Message: "invalid page cursor"})
			return
		}
		afterID = cursor.AfterID
	}
	if err := httpapi.AuthorizePublicRequest(r.Context(), auth.ResourceReference{WorkspaceID: principal.Workspace.ID, Type: "workspace"}); err != nil {
		writeAuthError(w, r, err)
		return
	}
	keys, hasMore, err := cfg.Store.ListActiveForWorkspace(r.Context(), principal.Workspace.ID, limit, afterID, "")
	if err != nil {
		writeAuthError(w, r, err)
		return
	}
	var nextPage *string
	if hasMore && len(keys) > 0 {
		cursor := apiKeyCursor{
			WorkspaceID: string(principal.Workspace.ID),
			AfterID:     keys[len(keys)-1].ID,
			Limit:       limit,
		}
		token, err := cfg.Cursors.Sign(cursor)
		if err != nil {
			writeAuthError(w, r, err)
			return
		}
		nextPage = &token
	}
	writeAuthJSON(w, r, http.StatusOK, apiKeyListResponse{Data: keys, NextPage: nextPage})
}

func (cfg RouterConfig) deleteAPIKey(w http.ResponseWriter, r *http.Request) {
	principal, ok := cfg.principalFromRequest(w, r)
	if !ok {
		return
	}
	apiKeyID := chi.URLParam(r, "api_key_id")
	if !strings.HasPrefix(apiKeyID, "ak_") {
		writeAuthError(w, r, &auth.ValidationError{Message: "invalid api key id"})
		return
	}
	metadata, err := cfg.Store.GetForWorkspace(r.Context(), principal.Workspace.ID, apiKeyID)
	if err != nil {
		writeAuthError(w, r, err)
		return
	}
	if err := httpapi.AuthorizePublicRequest(r.Context(), auth.ResourceReference{WorkspaceID: principal.Workspace.ID, Type: "api_key", ID: metadata.ID}); err != nil {
		writeAuthError(w, r, err)
		return
	}
	if err := cfg.Store.RevokeForWorkspace(r.Context(), principal.Workspace.ID, apiKeyID); err != nil {
		writeAuthError(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (cfg RouterConfig) createWorkspace(w http.ResponseWriter, r *http.Request) {
	var req workspaceRequest
	if err := decodeStrictBody(w, r, &req); err != nil {
		writeAuthError(w, r, err)
		return
	}
	created, err := cfg.Workspaces.Create(r.Context(), req.Name)
	if err != nil {
		writeAuthError(w, r, err)
		return
	}
	writeAuthJSON(w, r, http.StatusOK, created)
}

func (cfg RouterConfig) updateWorkspace(w http.ResponseWriter, r *http.Request) {
	var req workspaceRequest
	if err := decodeStrictBody(w, r, &req); err != nil {
		writeAuthError(w, r, err)
		return
	}
	renamed, err := cfg.Workspaces.Rename(r.Context(), chi.URLParam(r, "workspace_id"), req.Name)
	if err != nil {
		writeAuthError(w, r, err)
		return
	}
	writeAuthJSON(w, r, http.StatusOK, renamed)
}

func (cfg RouterConfig) listWorkspaces(w http.ResponseWriter, r *http.Request) {
	limit, err := parseLimit(r)
	if err != nil {
		writeAuthError(w, r, err)
		return
	}
	afterID := ""
	if rawPage := r.URL.Query().Get("page"); rawPage != "" {
		var cursor workspaceCursor
		if err := cfg.Cursors.Verify(rawPage, &cursor); err != nil || cursor.Operator != auth.OperatorCredentialID || cursor.Limit != limit {
			writeAuthError(w, r, &auth.ValidationError{Message: "invalid page cursor"})
			return
		}
		afterID = cursor.AfterID
	}
	listed, hasMore, err := cfg.Workspaces.List(r.Context(), limit, afterID)
	if err != nil {
		writeAuthError(w, r, err)
		return
	}
	var nextPage *string
	if hasMore {
		token, err := cfg.Cursors.Sign(workspaceCursor{Operator: auth.OperatorCredentialID, AfterID: string(listed[len(listed)-1].ID), Limit: limit})
		if err != nil {
			writeAuthError(w, r, err)
			return
		}
		nextPage = &token
	}
	writeAuthJSON(w, r, http.StatusOK, workspaceListResponse{Data: listed, NextPage: nextPage})
}

func (cfg RouterConfig) principalFromRequest(w http.ResponseWriter, r *http.Request) (auth.Principal, bool) {
	principal, ok := auth.PrincipalFromContext(r.Context())
	if !ok {
		writeAuthError(w, r, &auth.AuthenticationError{Message: "missing or invalid credential"})
	}
	return principal, ok
}

func decodeStrictBody(w http.ResponseWriter, r *http.Request, target any) error {
	r.Body = http.MaxBytesReader(w, r.Body, apiKeyBodyByteCap)
	defer func() { _ = r.Body.Close() }()
	buffer := new(bytes.Buffer)
	if _, err := buffer.ReadFrom(r.Body); err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			return requestTooLargeError{message: "request body too large"}
		}
		return err
	}
	if err := auth.DecodeStrictJSON(buffer.Bytes(), target); err != nil {
		return &auth.ValidationError{Message: "invalid request body"}
	}

	return nil
}

func parseLimit(r *http.Request) (int, error) {
	given, present := r.URL.Query()["limit"]
	if !present {
		return 20, nil
	}
	if len(given) == 1 {
		if limit, err := strconv.Atoi(given[0]); err == nil && limit >= 1 && limit <= 100 {
			return limit, nil
		}
	}
	return 0, &auth.ValidationError{Message: "limit must be sent once and be an integer from 1 to 100"}
}
