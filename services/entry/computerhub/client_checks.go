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

func writeClientAnswer(w http.ResponseWriter, answer hubstore.ClientAnswer) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(answer.Status)
	_, _ = w.Write(answer.Body)
}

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
	principal, _ := auth.PrincipalFromContext(r.Context())
	return hubstore.ClientIdentity{Workspace: principal.Workspace.ID, InstanceID: principal.Authority.Scope.ID, CredentialID: principal.Credential.ID}
}

func fingerprintOf(body []byte) [sha256.Size]byte {
	fingerprint, _ := instance.Fingerprint(body)
	return fingerprint
}
