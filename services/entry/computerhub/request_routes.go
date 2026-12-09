package computerhub

import (
	"encoding/json"
	"net/http"
	"time"

	"github.com/tetral-ai/tetral/internal/hubstore"

	"github.com/go-chi/chi/v5"

	"github.com/tetral-ai/tetral/internal/auth"
	"github.com/tetral-ai/tetral/internal/computer"
	"github.com/tetral-ai/tetral/internal/httpapi"
	"github.com/tetral-ai/tetral/internal/instance"
)

const (
	routeRequests       = "/v1/instance_requests"
	routeRequestStream  = "/v1/instance_requests/stream"
	routeRequestClaim   = "/v1/instance_requests/{request_id}/claim"
	routeRequestRelease = "/v1/instance_requests/{request_id}/release"
	routeRequestFail    = "/v1/instance_requests/{request_id}/fail"
)

type claimResult struct {
	Request          computer.RequestObject `json:"request"`
	Bootstrap        bootstrap              `json:"bootstrap"`
	WorkingDirectory string                 `json:"working_directory"`
	Networking       json.RawMessage        `json:"networking"`
}

type bootstrap struct {
	ServerURL     string  `json:"server_url"`
	InstanceID    string  `json:"instance_id"`
	CredentialID  string  `json:"credential_id"`
	ConnectionKey *string `json:"connection_key"`
	ExpiresAt     string  `json:"expires_at"`
}

func (h *instanceHandler) listRequests(w http.ResponseWriter, r *http.Request) {
	ctx, ws := r.Context(), mustPrincipal(r).Workspace.ID
	if states := r.URL.Query()["state"]; len(states) > 1 || (len(states) == 1 && states[0] != computer.RequestPending) {
		h.writeError(w, r, &httpapi.ValidationError{Message: "state accepts only pending"})
		return
	}
	binding := pageBinding{WorkspaceID: string(ws), Route: http.MethodGet + " " + routeRequests,
		Filters: map[string]string{"state": computer.RequestPending}, Order: pageOrder}
	page, err := parseListPage(r, h.PageTokenKey, binding)
	if err != nil {
		h.writeError(w, r, err)
		return
	}
	response := listResponse[computer.RequestObject]{Data: []computer.RequestObject{}}
	objects, last, more, err := h.store().ListPendingRequests(ctx, ws, page.after, page.limit)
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

func (h *instanceHandler) claimRequest(w http.ResponseWriter, r *http.Request) {
	ctx, principal := r.Context(), mustPrincipal(r)
	ws := principal.Workspace.ID
	body, err := httpapi.ReadJSONBody(w, r)
	if err != nil {
		h.writeError(w, r, err)
		return
	}
	fields, err := hubstore.DecodeObject(body, "worker_id")
	if err != nil {
		h.writeError(w, r, err)
		return
	}
	var workerID string
	if raw := fields["worker_id"]; len(raw) == 0 || raw[0] != '"' || json.Unmarshal(raw, &workerID) != nil || workerID == "" {
		h.writeError(w, r, &httpapi.ValidationError{Message: "worker_id must be a nonempty string"})
		return
	}
	requestID := chi.URLParam(r, "request_id")
	var claim computer.Claim
	claim, err = h.store().ClaimRequest(ctx, ws, requestID, workerID)
	if err != nil {
		h.writeError(w, r, err)
		return
	}
	result := claimResult{Request: claim.Request.Object(), WorkingDirectory: claim.WorkingDirectory, Networking: claim.Networking, Bootstrap: bootstrap{
		ServerURL: h.ServerURL, InstanceID: claim.Credential.InstanceID, CredentialID: claim.Credential.ID, ExpiresAt: instance.FormatTime(claim.Credential.ExpiresAt),
	}}
	if claim.Key != nil {
		plaintext := claim.Key.Reveal()
		result.Bootstrap.ConnectionKey = &plaintext
		actor := actorOf(principal)
		for _, credentialID := range claim.Revoked {
			instance.AuditCredentialOperation(ctx, h.logger, actor, claim.Credential.InstanceID, credentialID, instance.AuditRevoke)
		}
		instance.AuditCredentialOperation(ctx, h.logger, actor, claim.Credential.InstanceID, claim.Credential.ID, instance.AuditIssue)
		h.Metrics.requestClaimed(ctx, claim.Request.ClaimedAt.Sub(claim.Request.CreatedAt))
		if claim.First {
			computer.RecordRequestPhase(ctx, claim.Request, "request", *claim.Request.FirstClaimedAt)
			computer.RecordRequestPhase(ctx, claim.Request, "instance", time.Time{})
		}
	}
	httpapi.WriteJSON(w, r, http.StatusOK, result)
}

func (h *instanceHandler) releaseRequest(w http.ResponseWriter, r *http.Request) {
	ctx, principal := r.Context(), mustPrincipal(r)
	result, err := h.store().ReleaseRequest(ctx, principal.Workspace.ID, chi.URLParam(r, "request_id"))
	h.answerClaimEnd(w, r, principal, result, err, false)
}

func (h *instanceHandler) failRequest(w http.ResponseWriter, r *http.Request) {
	ctx, principal := r.Context(), mustPrincipal(r)
	result, err := h.store().FailRequest(ctx, principal.Workspace.ID, chi.URLParam(r, "request_id"))
	h.answerClaimEnd(w, r, principal, result, err, true)
}

func (h *instanceHandler) answerClaimEnd(w http.ResponseWriter, r *http.Request, principal auth.Principal, result hubstore.ClaimEnd, err error, failed bool) {
	ctx := r.Context()
	if err != nil {
		h.writeError(w, r, err)
		return
	}
	if result.Revoked != "" {
		instance.AuditCredentialOperation(ctx, h.logger, actorOf(principal), *result.Request.InstanceID, result.Revoked, instance.AuditRevoke)
	}
	if result.Ended && result.Request.State == computer.RequestFailed {
		h.Metrics.requestFailed(ctx)
	}
	if result.Ended && failed {
		computer.RecordRequestEnded(ctx, result.Failed)
	}
	httpapi.WriteJSON(w, r, http.StatusOK, result.Request.Object())
}
