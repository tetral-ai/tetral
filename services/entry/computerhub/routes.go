package computerhub

import (
	"log/slog"
	"net/http"

	"github.com/go-chi/chi/v5"

	"github.com/tetral-ai/tetral/internal/auth"
	"github.com/tetral-ai/tetral/internal/httpapi"
	"github.com/tetral-ai/tetral/internal/protocol"
	"github.com/tetral-ai/tetral/internal/workload"
)

var ManagementRoutePrefixes = []string{"/v1/instance_requests", "/v1/instances"}

type routerOptions struct {
	logger    *slog.Logger
	metrics   httpapi.RequestMetricsRecorder
	instances *InstanceRoutes
	clients   *ClientRoutes
}

type RouterOption func(*routerOptions)

func WithLogger(logger *slog.Logger) RouterOption {
	return func(o *routerOptions) { o.logger = logger }
}

func WithRequestMetrics(metrics httpapi.RequestMetricsRecorder) RouterOption {
	return func(o *routerOptions) { o.metrics = metrics }
}

func WithInstanceRoutes(routes InstanceRoutes) RouterOption {
	return func(o *routerOptions) { o.instances = &routes }
}

func WithClientRoutes(routes ClientRoutes) RouterOption {
	return func(o *routerOptions) { o.clients = &routes }
}

func NewRouter(admission auth.Admitter, opts ...RouterOption) http.Handler {
	options := &routerOptions{}
	for _, option := range opts {
		option(options)
	}
	if options.logger == nil {
		options.logger = workload.ComponentLogger(ServiceName)
	}
	router := chi.NewRouter()
	router.Use(httpapi.RequestIDMiddleware)

	router.Use(httpapi.RequestLogMiddleware(options.logger, httpapi.WithRequestLogMetrics(options.metrics),
		httpapi.WithLongRoutes(http.MethodGet+" "+routeInstanceStream, http.MethodGet+" "+routeRequestStream, http.MethodGet+" "+routeClientEvents),
		httpapi.WithQuietRequests(http.MethodPost+" "+routeClientHeartbeat),
		httpapi.WithUntracedRequests(http.MethodGet+" "+routeClientEvents)))
	router.Use(httpapi.PublicRecoveryMiddleware(options.logger))
	router.Group(func(r chi.Router) {
		r.Use(auth.AdmissionMiddleware(admission, auth.ConnectionCredentials, writeClientPrincipalError))
		r.Use(requireConnectionKey)
		r.Use(correlationFields)
		r.Handle(protocol.ClientRoutePrefix+"*", http.HandlerFunc(writeClientNotFound))
		if options.clients != nil {
			(&clientHandler{ClientRoutes: *options.clients, logger: options.logger}).register(r)
		}
	})
	router.Group(func(r chi.Router) {
		r.Use(auth.AdmissionMiddleware(admission, auth.RequestCredentials, httpapi.WriteError))
		r.Use(rejectConnectionKey)
		r.Use(correlationFields)
		for _, prefix := range ManagementRoutePrefixes {
			r.Handle(prefix, http.HandlerFunc(writeManagementNotFound))
			r.Handle(prefix+"/*", http.HandlerFunc(writeManagementNotFound))
		}
		if options.instances != nil {
			(&instanceHandler{InstanceRoutes: *options.instances, logger: options.logger}).register(r)
		}
	})

	unmatched := auth.AdmissionMiddleware(admission, auth.RequestCredentials, httpapi.WriteError)(http.HandlerFunc(writeManagementNotFound))
	router.NotFound(unmatched.ServeHTTP)
	router.MethodNotAllowed(unmatched.ServeHTTP)
	return router
}

func correlationFields(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		principal, _ := auth.PrincipalFromContext(r.Context())
		ctx := workload.WithFields(r.Context(), "workspace.id", string(principal.Workspace.ID), "request.id", httpapi.RequestIDFromContext(r.Context()))
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

func requireConnectionKey(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if principal, ok := auth.PrincipalFromContext(r.Context()); !ok || principal.Credential.Kind != auth.CredentialConnectionKey {
			writeCredentialInvalid(w)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func rejectConnectionKey(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if principal, ok := auth.PrincipalFromContext(r.Context()); ok && principal.Credential.Kind == auth.CredentialConnectionKey {
			err := &auth.AuthenticationError{Message: "connection keys authenticate only client connection routes"}
			auth.RecordDecision(r.Context(), "operation", err, auth.AuditFacts(principal))
			httpapi.WriteError(w, r, err)
			return
		}
		next.ServeHTTP(w, r)
	})
}
