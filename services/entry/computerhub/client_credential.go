package computerhub

import (
	"context"
	"net/http"

	"github.com/tetral-ai/tetral/internal/hubstore"

	"github.com/tetral-ai/tetral/internal/auth"
	"github.com/tetral-ai/tetral/internal/instance"
	"github.com/tetral-ai/tetral/internal/protocol"
)

func (h *clientHandler) credential(w http.ResponseWriter, r *http.Request) {
	ctx, id := r.Context(), identityOf(r)
	body, err := readClientBody(r)
	if err != nil {
		writeClientFailure(w, r, err)
		return
	}
	request, err := protocol.DecodeCredentialRequest(body)
	if err != nil {
		writeClientFailure(w, r, err)
		return
	}
	fingerprint := fingerprintOf(body)
	var (
		fetched instance.Credential
		key     instance.ConnectionKey
	)
	fetched, key, err = h.store().FetchCredential(ctx, id, request, fingerprint)
	if err != nil {
		writeClientFailure(w, r, err)
		return
	}
	instance.AuditCredentialOperation(ctx, h.logger, clientActor(ctx), id.InstanceID, fetched.ID, instance.AuditFetch)
	w.Header().Set("Cache-Control", "no-store")
	writeClientAnswer(w, hubstore.ClientAnswer{Status: http.StatusOK, Body: protocol.Encode(protocol.CredentialResponse{
		CredentialID: fetched.ID, ConnectionKey: key.Reveal(), ExpiresAt: instance.FormatTime(fetched.ExpiresAt),
	})})
}

func (h *clientHandler) auditActivation(ctx context.Context, id hubstore.ClientIdentity, activated string, revoked []string) {
	if activated == "" {
		return
	}
	actor := clientActor(ctx)
	instance.AuditCredentialOperation(ctx, h.logger, actor, id.InstanceID, activated, instance.AuditActivate)
	for _, credentialID := range revoked {
		instance.AuditCredentialOperation(ctx, h.logger, actor, id.InstanceID, credentialID, instance.AuditRevoke)
	}
}

func clientActor(ctx context.Context) instance.Actor {
	principal, _ := auth.PrincipalFromContext(ctx)
	return instance.Actor{CredentialKind: principal.Credential.Kind, CredentialID: principal.Credential.ID}
}
