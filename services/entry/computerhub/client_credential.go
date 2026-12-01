package computerhub

import (
	"context"
	"net/http"

	"github.com/tetral-ai/tetral/internal/hubstore"

	"github.com/tetral-ai/tetral/internal/auth"
	"github.com/tetral-ai/tetral/internal/instance"
	"github.com/tetral-ai/tetral/internal/protocol"
)

// credential answers POST /v1/client/credential on the live connection: the
// one fetch of a pending credential delivered on the stream. The key is
// generated in the fetching transaction, which stores only its digest, and
// leaves the hub in this answer alone, with Cache-Control: no-store. An
// unknown credential, another instance's, one delivered in a response or
// renewing another connection, one that is not pending, is revoked or
// expired, or was already fetched answers 404 not_found and changes nothing. The replay record keeps the request's
// route and fingerprint, never the answer: a retry with the same message_id
// and content is checked again and answers 404, the same message_id with
// other content 409 message_conflict.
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

// auditActivation writes the audit records of an activation the events
// request committed: activated, and the credential it revoked when there is
// one.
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

// clientActor is the connection key principal of a client request as an
// audit actor.
func clientActor(ctx context.Context) instance.Actor {
	principal, _ := auth.PrincipalFromContext(ctx)
	return instance.Actor{CredentialKind: principal.Credential.Kind, CredentialID: principal.Credential.ID}
}
