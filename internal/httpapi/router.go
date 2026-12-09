package httpapi

import (
	"log/slog"
	"net/http"
	"strings"

	"github.com/go-chi/chi/v5"

	"github.com/tetral-ai/tetral/internal/auth"
	"github.com/tetral-ai/tetral/internal/workload"
)

func NewRouter(sessionHandler *SessionHandler, options ...RouterOption) http.Handler {
	router := chi.NewRouter()

	opts := &routerOptions{}
	for _, o := range options {
		o(opts)
	}
	applyRouterOptionDefaults(opts)

	router.Use(RequestIDMiddleware)
	router.Use(RequestLogMiddleware(opts.logger, WithRequestLogMetrics(opts.requestMetrics), WithLongRoutes(driveLongRoutes...)))
	router.Use(recoveryMiddleware(opts.logger))

	registerRoutes(router, sessionHandler, opts)

	return router
}

type RouterOption func(*routerOptions)

type routerOptions struct {
	agentHandler        *AgentHandler
	vaultHandler        *VaultHandler
	driveHandler        *DriveHandler
	sessionEventHandler *SessionEventHandler
	sessionEventList    SessionEventListHandler
	admission           auth.Admitter
	logger              *slog.Logger
	requestMetrics      RequestMetricsRecorder
}

type SessionEventListHandler interface {
	ServeSessionEvents(http.ResponseWriter, *http.Request)
	ServeThreadEvents(http.ResponseWriter, *http.Request)
}

func WithAgentHandler(h *AgentHandler) RouterOption {
	return func(o *routerOptions) { o.agentHandler = h }
}

func WithVaultHandler(h *VaultHandler) RouterOption {
	return func(o *routerOptions) { o.vaultHandler = h }
}

func WithDriveHandler(h *DriveHandler) RouterOption {
	return func(o *routerOptions) { o.driveHandler = h }
}

func WithSessionEventHandler(h *SessionEventHandler) RouterOption {
	return func(o *routerOptions) { o.sessionEventHandler = h }
}

func WithSessionEventListHandler(h SessionEventListHandler) RouterOption {
	return func(o *routerOptions) { o.sessionEventList = h }
}

func WithAdmission(a auth.Admitter) RouterOption {
	return func(o *routerOptions) { o.admission = a }
}

func WithLogger(logger *slog.Logger) RouterOption {
	return func(o *routerOptions) { o.logger = logger }
}

func WithRequestMetrics(metrics RequestMetricsRecorder) RouterOption {
	return func(o *routerOptions) { o.requestMetrics = metrics }
}

func applyRouterOptionDefaults(opts *routerOptions) {
	if opts.logger == nil {
		opts.logger = workload.ComponentLogger("entry")
	}
}

func registerRoutes(router chi.Router, sessionHandler *SessionHandler, opts *routerOptions) {
	router.Route("/v1", func(r chi.Router) {
		r.Use(auth.AdmissionMiddleware(opts.admission, auth.RequestCredentials, WriteError))

		registerPublicRoute(r, http.MethodPost, "/sessions", sessionHandler.createSession, sessionHandler, opts)
		registerPublicRoute(r, http.MethodGet, "/sessions", sessionHandler.listSessions, sessionHandler, opts)
		registerPublicRoute(r, http.MethodGet, "/sessions/{session_id}", sessionHandler.getSession, sessionHandler, opts)
		registerPublicRoute(r, http.MethodPost, "/sessions/{session_id}", sessionHandler.updateSession, sessionHandler, opts)
		registerPublicRoute(r, http.MethodDelete, "/sessions/{session_id}", sessionHandler.deleteSession, sessionHandler, opts)
		registerPublicRoute(r, http.MethodPost, "/sessions/{session_id}/archive", sessionHandler.archiveSession, sessionHandler, opts)
		registerPublicRoute(r, http.MethodGet, "/sessions/{session_id}/threads", sessionHandler.listThreads, sessionHandler, opts)
		registerPublicRoute(r, http.MethodGet, "/sessions/{session_id}/threads/{thread_id}", sessionHandler.getThread, sessionHandler, opts)
		registerPublicRoute(r, http.MethodPost, "/sessions/{session_id}/threads/{thread_id}/archive", sessionHandler.archiveThread, sessionHandler, opts)
		if opts.sessionEventHandler != nil {
			registerPublicRoute(r, http.MethodPost, "/sessions/{session_id}/events", opts.sessionEventHandler.appendClientEvents, sessionHandler, opts)
		}
		if opts.sessionEventList != nil {
			registerPublicRoute(r, http.MethodGet, "/sessions/{session_id}/events", opts.sessionEventList.ServeSessionEvents, sessionHandler, opts)
			registerPublicRoute(r, http.MethodGet, "/sessions/{session_id}/threads/{thread_id}/events", opts.sessionEventList.ServeThreadEvents, sessionHandler, opts)
		}

		registerPublicRoute(r, http.MethodGet, "/models", listModels, sessionHandler, opts)
		registerPublicRoute(r, http.MethodGet, "/models/*", retrieveModel, sessionHandler, opts)

		registerPublicRoute(r, http.MethodPost, "/sessions/{session_id}/computers", sessionHandler.addComputer, sessionHandler, opts)
		registerPublicRoute(r, http.MethodGet, "/sessions/{session_id}/computers/{computer_id}", sessionHandler.getComputer, sessionHandler, opts)
		registerPublicRoute(r, http.MethodDelete, "/sessions/{session_id}/computers/{computer_id}", sessionHandler.removeComputer, sessionHandler, opts)

		registerPublicRoute(r, http.MethodPost, "/sessions/{session_id}/drives", sessionHandler.addDrive, sessionHandler, opts)
		registerPublicRoute(r, http.MethodPost, "/sessions/{session_id}/drives/{drive_id}", sessionHandler.updateDrive, sessionHandler, opts)
		registerPublicRoute(r, http.MethodDelete, "/sessions/{session_id}/drives/{drive_id}", sessionHandler.removeDrive, sessionHandler, opts)

		if opts.agentHandler != nil {
			registerPublicRoute(r, http.MethodPost, "/agents", opts.agentHandler.createAgent, sessionHandler, opts)
			registerPublicRoute(r, http.MethodGet, "/agents", opts.agentHandler.listAgents, sessionHandler, opts)
			registerPublicRoute(r, http.MethodGet, "/agents/{agent_id}", opts.agentHandler.getAgent, sessionHandler, opts)
			registerPublicRoute(r, http.MethodPost, "/agents/{agent_id}", opts.agentHandler.updateAgent, sessionHandler, opts)
			registerPublicRoute(r, http.MethodPost, "/agents/{agent_id}/archive", opts.agentHandler.archiveAgent, sessionHandler, opts)
			registerPublicRoute(r, http.MethodGet, "/agents/{agent_id}/versions", opts.agentHandler.listAgentVersions, sessionHandler, opts)
		}

		if opts.vaultHandler != nil {
			registerPublicRoute(r, http.MethodPost, "/vaults", opts.vaultHandler.createVault, sessionHandler, opts)
			registerPublicRoute(r, http.MethodGet, "/vaults", opts.vaultHandler.listVaults, sessionHandler, opts)
			registerPublicRoute(r, http.MethodGet, "/vaults/{vault_id}", opts.vaultHandler.getVault, sessionHandler, opts)
			registerPublicRoute(r, http.MethodPost, "/vaults/{vault_id}", opts.vaultHandler.updateVault, sessionHandler, opts)
			registerPublicRoute(r, http.MethodDelete, "/vaults/{vault_id}", opts.vaultHandler.deleteVault, sessionHandler, opts)
		}
		if opts.vaultHandler != nil {
			registerPublicRoute(r, http.MethodPost, "/vaults/{vault_id}/archive", opts.vaultHandler.archiveVault, sessionHandler, opts)
		}

		if opts.vaultHandler != nil {
			registerPublicRoute(r, http.MethodPost, "/vaults/{vault_id}/credentials", opts.vaultHandler.createCredential, sessionHandler, opts)
			registerPublicRoute(r, http.MethodGet, "/vaults/{vault_id}/credentials", opts.vaultHandler.listCredentials, sessionHandler, opts)
			registerPublicRoute(r, http.MethodGet, "/vaults/{vault_id}/credentials/{credential_id}", opts.vaultHandler.getCredential, sessionHandler, opts)
			registerPublicRoute(r, http.MethodPost, "/vaults/{vault_id}/credentials/{credential_id}", opts.vaultHandler.updateCredential, sessionHandler, opts)
			registerPublicRoute(r, http.MethodPost, "/vaults/{vault_id}/credentials/{credential_id}/mcp_oauth_validate", opts.vaultHandler.validateMCPOAuthCredential, sessionHandler, opts)
			registerPublicRoute(r, http.MethodDelete, "/vaults/{vault_id}/credentials/{credential_id}", opts.vaultHandler.deleteCredential, sessionHandler, opts)
		}
		if opts.vaultHandler != nil {
			registerPublicRoute(r, http.MethodPost, "/vaults/{vault_id}/credentials/{credential_id}/archive", opts.vaultHandler.archiveCredential, sessionHandler, opts)
		}

		if opts.driveHandler != nil {
			registerDriveRoutes(r, opts.driveHandler, sessionHandler, opts)
		}

		r.NotFound(unsupportedV1SurfaceHandler)
		r.MethodNotAllowed(unsupportedV1SurfaceMethodNotAllowedHandler)
	})
}

var driveLongRoutes = []string{
	"GET /v1/drives/{drive_id}/changes/stream",
	"POST /v1/drives/{drive_id}/files",
	"GET /v1/drives/{drive_id}/files/content",
	"GET /v1/drives/{drive_id}/versions/{version_id}/content",
	"POST /v1/drives/{drive_id}/skills",
}

func registerDriveRoutes(r chi.Router, h *DriveHandler, sessionHandler *SessionHandler, opts *routerOptions) {
	registerPublicRoute(r, http.MethodPost, "/drives", h.createDrive, sessionHandler, opts)
	registerPublicRoute(r, http.MethodGet, "/drives", h.listDrives, sessionHandler, opts)
	registerPublicRoute(r, http.MethodGet, "/drives/usage", h.getUsage, sessionHandler, opts)
	registerPublicRoute(r, http.MethodGet, "/drives/{drive_id}", h.getDrive, sessionHandler, opts)
	registerPublicRoute(r, http.MethodPost, "/drives/{drive_id}", h.updateDrive, sessionHandler, opts)
	registerPublicRoute(r, http.MethodDelete, "/drives/{drive_id}", h.deleteDrive, sessionHandler, opts)
	registerPublicRoute(r, http.MethodPost, "/drives/{drive_id}/files", h.uploadFile, sessionHandler, opts)
	registerPublicRoute(r, http.MethodGet, "/drives/{drive_id}/files", h.listFiles, sessionHandler, opts)
	registerPublicRoute(r, http.MethodGet, "/drives/{drive_id}/files/content", h.downloadFile, sessionHandler, opts)
	registerPublicRoute(r, http.MethodDelete, "/drives/{drive_id}/files", h.deleteFile, sessionHandler, opts)
	registerPublicRoute(r, http.MethodGet, "/drives/{drive_id}/files/versions", h.listVersions, sessionHandler, opts)
	registerPublicRoute(r, http.MethodGet, "/drives/{drive_id}/versions/{version_id}", h.getVersion, sessionHandler, opts)
	registerPublicRoute(r, http.MethodGet, "/drives/{drive_id}/versions/{version_id}/content", h.getVersionContent, sessionHandler, opts)
	registerPublicRoute(r, http.MethodPost, "/drives/{drive_id}/versions/{version_id}/redact", h.redactVersion, sessionHandler, opts)
	registerPublicRoute(r, http.MethodGet, "/drives/{drive_id}/changes", h.listChanges, sessionHandler, opts)
	registerPublicRoute(r, http.MethodGet, "/drives/{drive_id}/changes/stream", h.streamChanges, sessionHandler, opts)
	registerPublicRoute(r, http.MethodPost, "/drives/{drive_id}/restore", h.restore, sessionHandler, opts)
	registerPublicRoute(r, http.MethodPost, "/drives/{drive_id}/skills", h.uploadSkill, sessionHandler, opts)
	registerPublicRoute(r, http.MethodGet, "/drives/{drive_id}/skills", h.listSkills, sessionHandler, opts)
	registerPublicRoute(r, http.MethodGet, "/drives/{drive_id}/skills/{name}", h.getSkill, sessionHandler, opts)
	registerPublicRoute(r, http.MethodDelete, "/drives/{drive_id}/skills/{name}", h.deleteSkill, sessionHandler, opts)
}

func unsupportedV1SurfaceHandler(w http.ResponseWriter, r *http.Request) {
	if isUnsupportedSDKSurfacePath(strings.TrimPrefix(r.URL.Path, "/v1")) {
		writeError(w, r, &ValidationError{Message: "unsupported SDK surface for this stage"})
		return
	}
	if DeclaresOnlyOtherMethods(r) {
		WriteMethodNotAllowed(w, r)
		return
	}
	http.NotFound(w, r)
}

func unsupportedV1SurfaceMethodNotAllowedHandler(w http.ResponseWriter, r *http.Request) {
	if isUnsupportedSDKSurfacePath(strings.TrimPrefix(r.URL.Path, "/v1")) {
		writeError(w, r, &ValidationError{Message: "unsupported SDK surface for this stage"})
		return
	}
	WriteMethodNotAllowed(w, r)
}

func isUnsupportedSDKSurfacePath(path string) bool {
	switch {
	case path == "/messages" || strings.HasPrefix(path, "/messages/"):
		return true
	case path == "/user_profiles" || strings.HasPrefix(path, "/user_profiles/"):
		return true
	case path == "/webhooks" || strings.HasPrefix(path, "/webhooks/"):
		return true
	case path == "/deployments" || strings.HasPrefix(path, "/deployments/"):
		return true
	case path == "/deployment_runs" || strings.HasPrefix(path, "/deployment_runs/"):
		return true
	case path == "/multiagent" || strings.HasPrefix(path, "/multiagent/") || strings.Contains(path, "/multiagent/"):
		return true
	default:
		return false
	}
}
