package computerhub

import (
	"crypto/sha256"
	"errors"
	"io"
	"net/http"

	"github.com/tetral-ai/tetral/internal/hubstore"

	"github.com/tetral-ai/tetral/internal/auth"
	"github.com/tetral-ai/tetral/internal/httpapi"
	"github.com/tetral-ai/tetral/internal/instance"
	"github.com/tetral-ai/tetral/internal/protocol"
)

// Every /v1/client/* request runs the checks below in this order, and the
// first failing check answers:
//
//  1. size: readClientBody reads at most protocol.DefaultMessageJSONBytes of
//     a JSON body; a longer body answers 413 request_too_large;
//  2. shape: the route's protocol decoder answers 400 invalid_message, or
//     413 for a body over its complete limit;
//  3. identity, on GET /v1/client/events only (clientEvents);
//  4. authority: hubstore.Authorize locks the principal's instance and credential
//     in the request's transaction, FOR SHARE unless the request updates the
//     row: a ready, a request that ends a connection or closes a Session
//     and a use of a credential an activation revoked lock the instance FOR
//     NO KEY UPDATE, and an activating credential is locked FOR UPDATE;
//  5. connection, on every POST: the instance's live connection
//     (instance.LockLiveConnection), else 409 stale_connection; a ready and
//     a heartbeat lock it after its credential (hubstore.LockGrantedConnection);
//  6. the replay ledger (hubstore.ReplayOf);
//  7. the route's own checks.
//
// A refusal changes nothing, except one that records a credential reuse.
// A database failure at any step answers 500 and changes nothing, so the
// hubstore.Authority checks fail closed. Locks follow the order of internal/instance:
// instance, credentials, connection, each in its final mode at once; of two
// credentials, a pending one comes before the other, and the principal's
// before the connection's; a fetch locks the credential it names only when
// that credential is pending and the fetch's principal is active.

func writeClientAnswer(w http.ResponseWriter, answer hubstore.ClientAnswer) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(answer.Status)
	_, _ = w.Write(answer.Body)
}

// writeClientFailure answers a failed client request. Any failure that is
// not a refusal the routes name is a database failure: 500, the API
// envelope, since the client protocol defines no 5xx body.
func writeClientFailure(w http.ResponseWriter, r *http.Request, err error) {
	var (
		failure *hubstore.ClientFailure
		decode  *protocol.DecodeError
		stale   *instance.StaleConnectionError
	)
	switch {
	case errors.As(err, &failure):
		answer := hubstore.ErrorAnswer(failure.Code, failure.Message)
		if failure.RetryAfterMS.Set {
			answer.Body = protocol.Encode(protocol.ErrorBody{Code: failure.Code, Message: failure.Message, RetryAfterMS: failure.RetryAfterMS})
		}
		writeClientAnswer(w, answer)
	case errors.As(err, &decode):
		// Only a schema refusal's text can quote the request; a limit's is fixed.
		if answer, ok := w.(*transferAnswer); ok && decode.Code == protocol.ErrorInvalidMessage {
			answer.quotesRequest = true
		}
		writeClientAnswer(w, hubstore.ErrorAnswer(decode.Code, decode.Error()))
	case errors.As(err, &stale):
		writeClientAnswer(w, hubstore.ErrorAnswer(protocol.ErrorStaleConnection, stale.Error()))
	case instance.IsConnectionRace(err):
		writeClientAnswer(w, hubstore.ErrorAnswer(protocol.ErrorConnectionConflict, "another connection of the instance is active"))
	default:
		httpapi.NoteRequestFailure(r, err)
		httpapi.WriteError(w, r, &httpapi.InternalError{Cause: "the connection store is unavailable"})
	}
}

// readClientBody reads a JSON body of at most protocol.DefaultMessageJSONBytes;
// a longer one answers 413 request_too_large and is read no further.
func readClientBody(r *http.Request) ([]byte, error) {
	tooLarge := hubstore.Refuse(protocol.ErrorRequestTooLarge, "the request body exceeds 65,536 bytes")
	if r.ContentLength > protocol.DefaultMessageJSONBytes {
		return nil, tooLarge
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, protocol.DefaultMessageJSONBytes+1))
	if err != nil {
		return nil, hubstore.Refuse(protocol.ErrorInvalidMessage, "the request body could not be read")
	}
	if len(body) > protocol.DefaultMessageJSONBytes {
		return nil, tooLarge
	}
	return body, nil
}

func identityOf(r *http.Request) hubstore.ClientIdentity {
	// requireConnectionKey admitted only a connection key principal.
	principal, _ := auth.PrincipalFromContext(r.Context())
	return hubstore.ClientIdentity{Workspace: principal.Workspace.ID, InstanceID: principal.Authority.Scope.ID, CredentialID: principal.Credential.ID}
}

// fingerprintOf is the canonical fingerprint of a body the decoder accepted,
// which is one JSON object without repeated keys.
func fingerprintOf(body []byte) [sha256.Size]byte {
	fingerprint, _ := instance.Fingerprint(body)
	return fingerprint
}
