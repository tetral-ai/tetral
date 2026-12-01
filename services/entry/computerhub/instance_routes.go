package computerhub

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/tetral-ai/tetral/internal/hubstore"

	"github.com/go-chi/chi/v5"

	"github.com/tetral-ai/tetral/internal/auth"
	"github.com/tetral-ai/tetral/internal/computer"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/httpapi"
	"github.com/tetral-ai/tetral/internal/hubflow"
	"github.com/tetral-ai/tetral/internal/instance"
)

// InstanceRoutes is what the instance and request routes need: the serving
// database client, the settings they apply, the process's instance and request
// event fan-outs and its metrics.
type InstanceRoutes struct {
	Database              *dbconnect.Client
	MaxCredentialLifetime time.Duration
	PageTokenKey          []byte
	// RecommendedCLIVersion decides each instance read's
	// cli_update_available.
	RecommendedCLIVersion string
	// ServerURL is the server_url of a claim's bootstrap.
	ServerURL string
	Events    *InstanceEvents
	Requests  *RequestEvents
	Metrics   *hubMetrics
}

const (
	routeInstances           = "/v1/instances"
	routeInstance            = "/v1/instances/{instance_id}"
	routeInstanceStream      = "/v1/instances/stream"
	routeInstanceCredentials = "/v1/instances/{instance_id}/credentials"
	routeInstanceCredential  = "/v1/instances/{instance_id}/credentials/{credential_id}"
)

type instanceHandler struct {
	InstanceRoutes
	logger *slog.Logger
}

func (h *instanceHandler) register(r chi.Router) {
	routes := []struct {
		method, pattern string
		handler         http.HandlerFunc
	}{
		{http.MethodPost, routeInstances, h.createInstance},
		{http.MethodGet, routeInstances, h.listInstances},
		{http.MethodGet, routeInstanceStream, h.streamInstances},
		{http.MethodGet, routeInstance, h.readInstance},
		{http.MethodDelete, routeInstance, h.deregisterInstance},
		{http.MethodPost, routeInstanceCredentials, h.issueCredential},
		{http.MethodGet, routeInstanceCredentials, h.listCredentials},
		{http.MethodDelete, routeInstanceCredential, h.revokeCredential},
		{http.MethodGet, routeRequests, h.listRequests},
		{http.MethodGet, routeRequestStream, h.streamRequests},
		{http.MethodPost, routeRequestClaim, h.claimRequest},
		{http.MethodPost, routeRequestRelease, h.releaseRequest},
		{http.MethodPost, routeRequestFail, h.failRequest},
	}
	// Another method on a route path answers 404 through this group, so the
	// credential class check still runs first.
	for _, route := range routes {
		r.Handle(route.pattern, http.HandlerFunc(writeManagementNotFound))
	}
	for _, route := range routes {
		r.Method(route.method, route.pattern, httpapi.DeclarePublicOperation(route.method, route.pattern, route.handler))
	}
}

func (h *instanceHandler) createInstance(w http.ResponseWriter, r *http.Request) {
	ctx, principal := r.Context(), mustPrincipal(r)
	ws := principal.Workspace.ID
	key, err := idempotencyKey(r)
	if err != nil {
		h.writeError(w, r, err)
		return
	}
	body, err := httpapi.ReadJSONBody(w, r)
	if err != nil {
		h.writeError(w, r, err)
		return
	}
	scope := instance.IdempotencyScope{PrincipalCredentialID: principal.Credential.ID, Route: r.Method + " " + r.URL.Path, Key: key}
	fingerprint, canonical := instance.Fingerprint(body)
	var issued hubstore.Issuance
	issued, err = h.store().CreateInstance(ctx, ws, scope, fingerprint, canonical, body)
	if err != nil {
		h.writeError(w, r, err)
		return
	}
	h.auditIssue(ctx, principal, issued)
	httpapi.WriteJSON(w, r, http.StatusCreated, struct {
		Instance   instance.InstanceObject         `json:"instance"`
		Credential instance.IssuedCredentialObject `json:"credential"`
	}{issued.Object, issued.CredentialObject()})
}

func (h *instanceHandler) issueCredential(w http.ResponseWriter, r *http.Request) {
	ctx, principal := r.Context(), mustPrincipal(r)
	ws, instanceID := principal.Workspace.ID, chi.URLParam(r, "instance_id")
	// The instance and the key are checked before the body is read; an
	// instance row is never deleted, so the transaction finds it again.
	if err := h.store().InstanceExists(ctx, ws, instanceID); err != nil {
		h.writeError(w, r, err)
		return
	}
	key, err := idempotencyKey(r)
	if err != nil {
		h.writeError(w, r, err)
		return
	}
	body, err := httpapi.ReadJSONBody(w, r)
	if err != nil {
		h.writeError(w, r, err)
		return
	}
	scope := instance.IdempotencyScope{PrincipalCredentialID: principal.Credential.ID, Route: r.Method + " " + r.URL.Path, Key: key}
	fingerprint, canonical := instance.Fingerprint(body)
	var issued hubstore.Issuance
	issued, err = h.store().IssueCredential(ctx, ws, instanceID, scope, fingerprint, canonical, body)
	if err != nil {
		h.writeError(w, r, err)
		return
	}
	h.auditIssue(ctx, principal, issued)
	httpapi.WriteJSON(w, r, issued.Status, issued.CredentialObject())
}

func (h *instanceHandler) listInstances(w http.ResponseWriter, r *http.Request) {
	ctx, ws := r.Context(), mustPrincipal(r).Workspace.ID
	binding := pageBinding{WorkspaceID: string(ws), Route: http.MethodGet + " " + routeInstances, Filters: map[string]string{}, Order: pageOrder}
	page, err := parseListPage(r, h.PageTokenKey, binding)
	if err != nil {
		h.writeError(w, r, err)
		return
	}
	response := listResponse[instance.InstanceObject]{Data: []instance.InstanceObject{}}
	objects, last, more, err := h.store().ListInstances(ctx, ws, page.after, page.limit)
	if err == nil {
		response.Data = append(response.Data, objects...)
		if more {
			response.NextPage = nextPage(h.PageTokenKey, binding, last, true)
		}
	}
	if err != nil {
		h.writeError(w, r, err)
		return
	}
	httpapi.WriteJSON(w, r, http.StatusOK, response)
}

func (h *instanceHandler) readInstance(w http.ResponseWriter, r *http.Request) {
	ctx, ws := r.Context(), mustPrincipal(r).Workspace.ID
	instanceID := chi.URLParam(r, "instance_id")
	var object instance.InstanceObject
	object, err := h.store().ReadInstanceObject(ctx, ws, instanceID)
	if err != nil {
		h.writeError(w, r, err)
		return
	}
	httpapi.WriteJSON(w, r, http.StatusOK, object)
}

func (h *instanceHandler) deregisterInstance(w http.ResponseWriter, r *http.Request) {
	ctx, principal := r.Context(), mustPrincipal(r)
	ws, instanceID := principal.Workspace.ID, chi.URLParam(r, "instance_id")
	var deregistration hubflow.Deregistration
	deregistration, err := h.store().Deregister(ctx, ws, instanceID)
	if err != nil {
		h.writeError(w, r, err)
		return
	}
	for _, credentialID := range deregistration.Revoked {
		instance.AuditCredentialOperation(ctx, h.logger, actorOf(principal), instanceID, credentialID, instance.AuditRevoke)
	}
	for _, ended := range deregistration.Failed {
		if !ended.At.IsZero() {
			computer.RecordRequestEnded(ctx, ended)
		}
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *instanceHandler) listCredentials(w http.ResponseWriter, r *http.Request) {
	ctx, ws := r.Context(), mustPrincipal(r).Workspace.ID
	instanceID := chi.URLParam(r, "instance_id")
	binding := pageBinding{WorkspaceID: string(ws), Route: http.MethodGet + " " + routeInstanceCredentials, Filters: map[string]string{"instance_id": instanceID}, Order: pageOrder}
	page, err := parseListPage(r, h.PageTokenKey, binding)
	if err != nil {
		h.writeError(w, r, err)
		return
	}
	response := listResponse[instance.CredentialObject]{Data: []instance.CredentialObject{}}
	objects, last, more, err := h.store().ListCredentials(ctx, ws, instanceID, page.after, page.limit)
	if err == nil {
		response.Data = append(response.Data, objects...)
		if more {
			response.NextPage = nextPage(h.PageTokenKey, binding, last, true)
		}
	}
	if err != nil {
		h.writeError(w, r, err)
		return
	}
	httpapi.WriteJSON(w, r, http.StatusOK, response)
}

func (h *instanceHandler) revokeCredential(w http.ResponseWriter, r *http.Request) {
	ctx, principal := r.Context(), mustPrincipal(r)
	ws, instanceID, credentialID := principal.Workspace.ID, chi.URLParam(r, "instance_id"), chi.URLParam(r, "credential_id")
	var revoked bool
	revoked, err := h.store().RevokeCredential(ctx, ws, instanceID, credentialID)
	if err != nil {
		h.writeError(w, r, err)
		return
	}
	if revoked {
		instance.AuditCredentialOperation(ctx, h.logger, actorOf(principal), instanceID, credentialID, instance.AuditRevoke)
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *instanceHandler) auditIssue(ctx context.Context, principal auth.Principal, issued hubstore.Issuance) {
	if issued.Created {
		instance.AuditCredentialOperation(ctx, h.logger, actorOf(principal), issued.Instance.ID, issued.Credential.ID, instance.AuditIssue)
	}
}

// writeError answers the API envelope. A failure that is not a request or
// state error the routes name is a database failure: 500, nothing changed.
func (h *instanceHandler) writeError(w http.ResponseWriter, r *http.Request, err error) {
	var (
		validation  *httpapi.ValidationError
		tooLarge    *httpapi.RequestTooLargeError
		conflict    *instance.IdempotencyConflictError
		limit       *instance.CredentialLimitError
		offline     *instance.OfflineError
		unavailable *instance.UnavailableError
		claimed     *computer.RequestAlreadyClaimedError
		notPending  *computer.RequestNotPendingError
		notClaimed  *computer.RequestNotClaimedError
	)
	switch {
	case errors.Is(err, instance.ErrNotFound), errors.Is(err, computer.ErrNotFound):
		err = &httpapi.NotFoundError{Message: "not found"}
	case errors.As(err, &validation), errors.As(err, &tooLarge), errors.As(err, &conflict), errors.As(err, &limit), errors.As(err, &offline), errors.As(err, &unavailable),
		errors.As(err, &claimed), errors.As(err, &notPending), errors.As(err, &notClaimed):
	default:
		httpapi.NoteRequestFailure(r, err)
		err = &httpapi.InternalError{Cause: "the instance store is unavailable"}
	}
	httpapi.WriteError(w, r, err)
}

// idempotencyKey returns the Idempotency-Key header, which must appear
// exactly once and hold, trimmed, 1 to 255 bytes.
func idempotencyKey(r *http.Request) (string, error) {
	values := r.Header.Values("Idempotency-Key")
	if len(values) != 1 {
		return "", &httpapi.ValidationError{Message: "Idempotency-Key must be sent exactly once"}
	}
	key := strings.TrimSpace(values[0])
	if key == "" || len(key) > 255 {
		return "", &httpapi.ValidationError{Message: "Idempotency-Key must hold 1 to 255 bytes"}
	}
	return key, nil
}

func mustPrincipal(r *http.Request) auth.Principal {
	// The operation gate admitted the request, so the principal is present.
	principal, _ := auth.PrincipalFromContext(r.Context())
	return principal
}

func actorOf(principal auth.Principal) instance.Actor {
	return instance.Actor{CredentialKind: principal.Credential.Kind, CredentialID: principal.Credential.ID}
}
