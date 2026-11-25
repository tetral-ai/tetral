package httpapi

import (
	"context"
	"log/slog"
	"net/http"
	"strings"

	"github.com/go-chi/chi/v5"

	"github.com/tetral-ai/tetral/internal/auth"
	"github.com/tetral-ai/tetral/internal/workload"
)

// NewRouter builds a chi router with all middleware and routes
// registered. Production public services pass
// WithInternalPrincipalVerifier so /v1 routes admit only the Auth-signed,
// request-bound principal. Without it, /v1 routes use the raw x-api-key
// test harness installed by WithAuthenticator. The apiKey parameter is
// unused.
func NewRouter(sessionHandler *SessionHandler, apiKey string, options ...RouterOption) http.Handler {
	router := chi.NewRouter()

	opts := &routerOptions{}
	for _, o := range options {
		o(opts)
	}
	applyRouterOptionDefaults(opts)

	router.Use(RequestIDMiddleware)
	router.Use(RequestLogMiddleware(opts.logger, WithRequestLogMetrics(opts.requestMetrics), WithLongRoutes(driveLongRoutes...)))
	router.Use(recoveryMiddleware(opts.logger))

	registerRoutes(router, sessionHandler, resolveAuthenticator(apiKey, opts), opts)

	return router
}

// NewRouterWithPanicHandler builds a router with an extra test-only panic route
// so that recovery middleware can be tested without exposing it in production.
func NewRouterWithPanicHandler(sessionHandler *SessionHandler, apiKey string, options ...RouterOption) http.Handler {
	router := chi.NewRouter()

	opts := &routerOptions{}
	for _, o := range options {
		o(opts)
	}
	applyRouterOptionDefaults(opts)

	router.Use(RequestIDMiddleware)
	router.Use(RequestLogMiddleware(opts.logger, WithRequestLogMetrics(opts.requestMetrics), WithLongRoutes(driveLongRoutes...)))
	router.Use(recoveryMiddleware(opts.logger))

	registerRoutes(router, sessionHandler, resolveAuthenticator(apiKey, opts), opts)

	router.Get("/__test_panic", func(_ http.ResponseWriter, _ *http.Request) {
		panic("test panic")
	})

	return router
}

// RouterOption configures optional handlers for NewRouter.
type RouterOption func(*routerOptions)

type routerOptions struct {
	agentHandler        *AgentHandler
	environmentHandler  *EnvironmentHandler
	vaultHandler        *VaultHandler
	driveHandler        *DriveHandler
	sessionEventHandler *SessionEventHandler
	sessionEventList    SessionEventListHandler
	authenticator       auth.Authenticator
	internalVerifier    *auth.InternalPrincipalVerifier
	logger              *slog.Logger
	requestMetrics      RequestMetricsRecorder
}

type SessionEventListHandler interface {
	ServeSessionEvents(http.ResponseWriter, *http.Request)
	ServeThreadEvents(http.ResponseWriter, *http.Request)
}

// WithAgentHandler adds real agent handlers to the router.
func WithAgentHandler(h *AgentHandler) RouterOption {
	return func(o *routerOptions) { o.agentHandler = h }
}

// WithEnvironmentHandler adds real environment handlers to the router.
func WithEnvironmentHandler(h *EnvironmentHandler) RouterOption {
	return func(o *routerOptions) { o.environmentHandler = h }
}

// WithVaultHandler adds real vault and credential handlers to the router.
func WithVaultHandler(h *VaultHandler) RouterOption {
	return func(o *routerOptions) { o.vaultHandler = h }
}

func WithDriveHandler(h *DriveHandler) RouterOption {
	return func(o *routerOptions) { o.driveHandler = h }
}

// WithSessionEventHandler installs the public session-event ingress
// endpoint. Without this option /v1/sessions/{session_id}/events
// returns the not_implemented stub.
func WithSessionEventHandler(h *SessionEventHandler) RouterOption {
	return func(o *routerOptions) { o.sessionEventHandler = h }
}

func WithSessionEventListHandler(h SessionEventListHandler) RouterOption {
	return func(o *routerOptions) { o.sessionEventList = h }
}

// WithAuthenticator installs the auth.Authenticator for the raw x-api-key
// test harness. It applies only when no internal principal verifier is
// installed; production public services use WithInternalPrincipalVerifier.
func WithAuthenticator(a auth.Authenticator) RouterOption {
	return func(o *routerOptions) { o.authenticator = a }
}

// WithInternalPrincipalVerifier installs the auth signed-principal
// verifier used by public target services behind the Edge/Auth boundary.
func WithInternalPrincipalVerifier(v *auth.InternalPrincipalVerifier) RouterOption {
	return func(o *routerOptions) { o.internalVerifier = v }
}

// WithLogger installs the boundary logger used by middleware.
func WithLogger(logger *slog.Logger) RouterOption {
	return func(o *routerOptions) { o.logger = logger }
}

func WithRequestMetrics(metrics RequestMetricsRecorder) RouterOption {
	return func(o *routerOptions) { o.requestMetrics = metrics }
}

func applyRouterOptionDefaults(opts *routerOptions) {
	if opts.logger == nil {
		opts.logger = workload.ComponentLogger("api")
	}
}

// resolveAuthenticator picks the raw-key harness authenticator supplied via
// WithAuthenticator if present. Without one, harness /v1 routes fail closed
// during authentication rather than manufacturing workspace.DefaultID.
func resolveAuthenticator(_ string, opts *routerOptions) auth.Authenticator {
	if opts.authenticator != nil {
		return opts.authenticator
	}
	return auth.AuthenticatorFunc(func(_ context.Context, _ string) (auth.Principal, error) {
		return auth.Principal{}, &auth.AuthenticationError{Message: "authentication unavailable"}
	})
}

func registerRoutes(router chi.Router, sessionHandler *SessionHandler, authenticator auth.Authenticator, opts *routerOptions) {
	router.Get("/health", healthHandler)

	router.Route("/v1", func(r chi.Router) {
		if opts.internalVerifier != nil {
			r.Use(internalPrincipalMiddleware(opts.internalVerifier))
		} else {
			r.Use(authMiddleware(authenticator, opts.logger))
		}
		// Sessions — real handlers
		registerPublicRoute(r, http.MethodPost, "/sessions", sessionHandler.createSession, sessionHandler, opts, false)
		registerPublicRoute(r, http.MethodGet, "/sessions", sessionHandler.listSessions, sessionHandler, opts, false)
		registerPublicRoute(r, http.MethodGet, "/sessions/{session_id}", sessionHandler.getSession, sessionHandler, opts, false)
		registerPublicRoute(r, http.MethodPost, "/sessions/{session_id}", sessionHandler.updateSession, sessionHandler, opts, false)
		registerPublicRoute(r, http.MethodDelete, "/sessions/{session_id}", sessionHandler.deleteSession, sessionHandler, opts, false)
		registerPublicRoute(r, http.MethodPost, "/sessions/{session_id}/archive", sessionHandler.archiveSession, sessionHandler, opts, false)
		registerPublicRoute(r, http.MethodGet, "/sessions/{session_id}/threads", sessionHandler.listThreads, sessionHandler, opts, false)
		registerPublicRoute(r, http.MethodGet, "/sessions/{session_id}/threads/{thread_id}", sessionHandler.getThread, sessionHandler, opts, false)
		registerPublicRoute(r, http.MethodPost, "/sessions/{session_id}/threads/{thread_id}/archive", sessionHandler.archiveThread, sessionHandler, opts, false)
		if opts.sessionEventHandler != nil {
			registerPublicRoute(r, http.MethodPost, "/sessions/{session_id}/events", opts.sessionEventHandler.appendClientEvents, sessionHandler, opts, false)
		} else {
			registerPublicRoute(r, http.MethodPost, "/sessions/{session_id}/events", stubHandler, sessionHandler, opts, true)
		}
		if opts.sessionEventList != nil {
			registerPublicRoute(r, http.MethodGet, "/sessions/{session_id}/events", opts.sessionEventList.ServeSessionEvents, sessionHandler, opts, false)
			registerPublicRoute(r, http.MethodGet, "/sessions/{session_id}/threads/{thread_id}/events", opts.sessionEventList.ServeThreadEvents, sessionHandler, opts, false)
		}

		// Models.
		registerPublicRoute(r, http.MethodGet, "/models", listModels, sessionHandler, opts, false)
		registerPublicRoute(r, http.MethodGet, "/models/*", retrieveModel, sessionHandler, opts, false)

		// Computers
		registerPublicRoute(r, http.MethodPost, "/sessions/{session_id}/computers", sessionHandler.addComputer, sessionHandler, opts, false)
		registerPublicRoute(r, http.MethodGet, "/sessions/{session_id}/computers/{computer_id}", sessionHandler.getComputer, sessionHandler, opts, false)
		registerPublicRoute(r, http.MethodDelete, "/sessions/{session_id}/computers/{computer_id}", sessionHandler.removeComputer, sessionHandler, opts, false)

		// Drive bindings
		registerPublicRoute(r, http.MethodPost, "/sessions/{session_id}/drives", sessionHandler.addDrive, sessionHandler, opts, false)
		registerPublicRoute(r, http.MethodPost, "/sessions/{session_id}/drives/{drive_id}", sessionHandler.updateDrive, sessionHandler, opts, false)
		registerPublicRoute(r, http.MethodDelete, "/sessions/{session_id}/drives/{drive_id}", sessionHandler.removeDrive, sessionHandler, opts, false)

		// Resources
		registerPublicRoute(r, http.MethodPost, "/sessions/{session_id}/resources", sessionHandler.addResource, sessionHandler, opts, false)
		registerPublicRoute(r, http.MethodGet, "/sessions/{session_id}/resources", sessionHandler.listResources, sessionHandler, opts, false)
		registerPublicRoute(r, http.MethodGet, "/sessions/{session_id}/resources/{resource_id}", sessionHandler.getResource, sessionHandler, opts, false)
		registerPublicRoute(r, http.MethodPost, "/sessions/{session_id}/resources/{resource_id}", sessionHandler.updateResource, sessionHandler, opts, false)
		registerPublicRoute(r, http.MethodDelete, "/sessions/{session_id}/resources/{resource_id}", sessionHandler.deleteResource, sessionHandler, opts, false)

		// Agents
		if opts.agentHandler != nil {
			registerPublicRoute(r, http.MethodPost, "/agents", opts.agentHandler.createAgent, sessionHandler, opts, false)
			registerPublicRoute(r, http.MethodGet, "/agents", opts.agentHandler.listAgents, sessionHandler, opts, false)
			registerPublicRoute(r, http.MethodGet, "/agents/{agent_id}", opts.agentHandler.getAgent, sessionHandler, opts, false)
			registerPublicRoute(r, http.MethodPost, "/agents/{agent_id}", opts.agentHandler.updateAgent, sessionHandler, opts, false)
			registerPublicRoute(r, http.MethodPost, "/agents/{agent_id}/archive", opts.agentHandler.archiveAgent, sessionHandler, opts, false)
			registerPublicRoute(r, http.MethodGet, "/agents/{agent_id}/versions", opts.agentHandler.listAgentVersions, sessionHandler, opts, false)
		} else {
			registerPublicRoute(r, http.MethodPost, "/agents", stubHandler, sessionHandler, opts, true)
			registerPublicRoute(r, http.MethodGet, "/agents", stubHandler, sessionHandler, opts, true)
			registerPublicRoute(r, http.MethodGet, "/agents/{agent_id}", stubHandler, sessionHandler, opts, true)
			registerPublicRoute(r, http.MethodPost, "/agents/{agent_id}", stubHandler, sessionHandler, opts, true)
			registerPublicRoute(r, http.MethodPost, "/agents/{agent_id}/archive", stubHandler, sessionHandler, opts, true)
			registerPublicRoute(r, http.MethodGet, "/agents/{agent_id}/versions", stubHandler, sessionHandler, opts, true)
		}

		// Environments
		if opts.environmentHandler != nil {
			registerPublicRoute(r, http.MethodPost, "/environments", opts.environmentHandler.createEnvironment, sessionHandler, opts, false)
			registerPublicRoute(r, http.MethodGet, "/environments", opts.environmentHandler.listEnvironments, sessionHandler, opts, false)
			registerPublicRoute(r, http.MethodGet, "/environments/{environment_id}", opts.environmentHandler.getEnvironment, sessionHandler, opts, false)
			registerPublicRoute(r, http.MethodPost, "/environments/{environment_id}", opts.environmentHandler.updateEnvironment, sessionHandler, opts, false)
			registerPublicRoute(r, http.MethodDelete, "/environments/{environment_id}", opts.environmentHandler.deleteEnvironment, sessionHandler, opts, false)
			registerPublicRoute(r, http.MethodPost, "/environments/{environment_id}/archive", opts.environmentHandler.archiveEnvironment, sessionHandler, opts, false)
		} else {
			registerPublicRoute(r, http.MethodPost, "/environments", stubHandler, sessionHandler, opts, true)
			registerPublicRoute(r, http.MethodGet, "/environments", stubHandler, sessionHandler, opts, true)
			registerPublicRoute(r, http.MethodGet, "/environments/{environment_id}", stubHandler, sessionHandler, opts, true)
			registerPublicRoute(r, http.MethodPost, "/environments/{environment_id}", stubHandler, sessionHandler, opts, true)
			registerPublicRoute(r, http.MethodDelete, "/environments/{environment_id}", stubHandler, sessionHandler, opts, true)
			registerPublicRoute(r, http.MethodPost, "/environments/{environment_id}/archive", stubHandler, sessionHandler, opts, true)
		}

		// Vaults
		if opts.vaultHandler != nil {
			registerPublicRoute(r, http.MethodPost, "/vaults", opts.vaultHandler.createVault, sessionHandler, opts, false)
			registerPublicRoute(r, http.MethodGet, "/vaults", opts.vaultHandler.listVaults, sessionHandler, opts, false)
			registerPublicRoute(r, http.MethodGet, "/vaults/{vault_id}", opts.vaultHandler.getVault, sessionHandler, opts, false)
			registerPublicRoute(r, http.MethodPost, "/vaults/{vault_id}", opts.vaultHandler.updateVault, sessionHandler, opts, false)
			registerPublicRoute(r, http.MethodDelete, "/vaults/{vault_id}", opts.vaultHandler.deleteVault, sessionHandler, opts, false)
		} else {
			registerPublicRoute(r, http.MethodPost, "/vaults", stubHandler, sessionHandler, opts, true)
			registerPublicRoute(r, http.MethodGet, "/vaults", stubHandler, sessionHandler, opts, true)
			registerPublicRoute(r, http.MethodGet, "/vaults/{vault_id}", stubHandler, sessionHandler, opts, true)
			registerPublicRoute(r, http.MethodPost, "/vaults/{vault_id}", stubHandler, sessionHandler, opts, true)
			registerPublicRoute(r, http.MethodDelete, "/vaults/{vault_id}", stubHandler, sessionHandler, opts, true)
		}
		if opts.vaultHandler != nil {
			registerPublicRoute(r, http.MethodPost, "/vaults/{vault_id}/archive", opts.vaultHandler.archiveVault, sessionHandler, opts, false)
		} else {
			registerPublicRoute(r, http.MethodPost, "/vaults/{vault_id}/archive", stubHandler, sessionHandler, opts, true)
		}

		// Credentials
		if opts.vaultHandler != nil {
			registerPublicRoute(r, http.MethodPost, "/vaults/{vault_id}/credentials", opts.vaultHandler.createCredential, sessionHandler, opts, false)
			registerPublicRoute(r, http.MethodGet, "/vaults/{vault_id}/credentials", opts.vaultHandler.listCredentials, sessionHandler, opts, false)
			registerPublicRoute(r, http.MethodGet, "/vaults/{vault_id}/credentials/{credential_id}", opts.vaultHandler.getCredential, sessionHandler, opts, false)
			registerPublicRoute(r, http.MethodPost, "/vaults/{vault_id}/credentials/{credential_id}", opts.vaultHandler.updateCredential, sessionHandler, opts, false)
			registerPublicRoute(r, http.MethodPost, "/vaults/{vault_id}/credentials/{credential_id}/mcp_oauth_validate", opts.vaultHandler.validateMCPOAuthCredential, sessionHandler, opts, false)
			registerPublicRoute(r, http.MethodDelete, "/vaults/{vault_id}/credentials/{credential_id}", opts.vaultHandler.deleteCredential, sessionHandler, opts, false)
		} else {
			registerPublicRoute(r, http.MethodPost, "/vaults/{vault_id}/credentials", stubHandler, sessionHandler, opts, true)
			registerPublicRoute(r, http.MethodGet, "/vaults/{vault_id}/credentials", stubHandler, sessionHandler, opts, true)
			registerPublicRoute(r, http.MethodGet, "/vaults/{vault_id}/credentials/{credential_id}", stubHandler, sessionHandler, opts, true)
			registerPublicRoute(r, http.MethodPost, "/vaults/{vault_id}/credentials/{credential_id}", stubHandler, sessionHandler, opts, true)
			registerPublicRoute(r, http.MethodPost, "/vaults/{vault_id}/credentials/{credential_id}/mcp_oauth_validate", stubHandler, sessionHandler, opts, true)
			registerPublicRoute(r, http.MethodDelete, "/vaults/{vault_id}/credentials/{credential_id}", stubHandler, sessionHandler, opts, true)
		}
		if opts.vaultHandler != nil {
			registerPublicRoute(r, http.MethodPost, "/vaults/{vault_id}/credentials/{credential_id}/archive", opts.vaultHandler.archiveCredential, sessionHandler, opts, false)
		} else {
			registerPublicRoute(r, http.MethodPost, "/vaults/{vault_id}/credentials/{credential_id}/archive", stubHandler, sessionHandler, opts, true)
		}

		// Drives
		if opts.driveHandler != nil {
			registerDriveRoutes(r, opts.driveHandler, sessionHandler, opts)
		}

		r.NotFound(unsupportedV1SurfaceHandler)
		r.MethodNotAllowed(unsupportedV1SurfaceMethodNotAllowedHandler)
	})
}

// driveLongRoutes stream content or change hints, so their duration is
// observed with the long-operation buckets.
var driveLongRoutes = []string{
	"GET /v1/drives/{drive_id}/changes/stream",
	"POST /v1/drives/{drive_id}/files",
	"GET /v1/drives/{drive_id}/files/content",
	"GET /v1/drives/{drive_id}/versions/{version_id}/content",
	"POST /v1/drives/{drive_id}/skills",
}

// registerDriveRoutes registers the developer drive API. The static usage
// route comes before the drive ID route.
func registerDriveRoutes(r chi.Router, h *DriveHandler, sessionHandler *SessionHandler, opts *routerOptions) {
	registerPublicRoute(r, http.MethodPost, "/drives", h.createDrive, sessionHandler, opts, false)
	registerPublicRoute(r, http.MethodGet, "/drives", h.listDrives, sessionHandler, opts, false)
	registerPublicRoute(r, http.MethodGet, "/drives/usage", h.getUsage, sessionHandler, opts, false)
	registerPublicRoute(r, http.MethodGet, "/drives/{drive_id}", h.getDrive, sessionHandler, opts, false)
	registerPublicRoute(r, http.MethodPost, "/drives/{drive_id}", h.updateDrive, sessionHandler, opts, false)
	registerPublicRoute(r, http.MethodDelete, "/drives/{drive_id}", h.deleteDrive, sessionHandler, opts, false)
	registerPublicRoute(r, http.MethodPost, "/drives/{drive_id}/files", h.uploadFile, sessionHandler, opts, false)
	registerPublicRoute(r, http.MethodGet, "/drives/{drive_id}/files", h.listFiles, sessionHandler, opts, false)
	registerPublicRoute(r, http.MethodGet, "/drives/{drive_id}/files/content", h.downloadFile, sessionHandler, opts, false)
	registerPublicRoute(r, http.MethodDelete, "/drives/{drive_id}/files", h.deleteFile, sessionHandler, opts, false)
	registerPublicRoute(r, http.MethodGet, "/drives/{drive_id}/files/versions", h.listVersions, sessionHandler, opts, false)
	registerPublicRoute(r, http.MethodGet, "/drives/{drive_id}/versions/{version_id}", h.getVersion, sessionHandler, opts, false)
	registerPublicRoute(r, http.MethodGet, "/drives/{drive_id}/versions/{version_id}/content", h.getVersionContent, sessionHandler, opts, false)
	registerPublicRoute(r, http.MethodPost, "/drives/{drive_id}/versions/{version_id}/redact", h.redactVersion, sessionHandler, opts, false)
	registerPublicRoute(r, http.MethodGet, "/drives/{drive_id}/changes", h.listChanges, sessionHandler, opts, false)
	registerPublicRoute(r, http.MethodGet, "/drives/{drive_id}/changes/stream", h.streamChanges, sessionHandler, opts, false)
	registerPublicRoute(r, http.MethodPost, "/drives/{drive_id}/restore", h.restore, sessionHandler, opts, false)
	registerPublicRoute(r, http.MethodPost, "/drives/{drive_id}/skills", h.uploadSkill, sessionHandler, opts, false)
	registerPublicRoute(r, http.MethodGet, "/drives/{drive_id}/skills", h.listSkills, sessionHandler, opts, false)
	registerPublicRoute(r, http.MethodGet, "/drives/{drive_id}/skills/{name}", h.getSkill, sessionHandler, opts, false)
	registerPublicRoute(r, http.MethodDelete, "/drives/{drive_id}/skills/{name}", h.deleteSkill, sessionHandler, opts, false)
}

// unsupportedV1SurfaceHandler answers a /v1 path no route of this router
// takes. The edge sends every /v1 path no other service owns here, so a path
// another service declares, such as the token exchange for another method,
// is answered here too.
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
	case strings.HasPrefix(path, "/environments/") && strings.Contains(path, "/work"):
		return true
	default:
		return false
	}
}
