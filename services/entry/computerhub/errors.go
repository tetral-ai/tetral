package computerhub

import (
	"errors"
	"net/http"

	"github.com/tetral-ai/tetral/internal/hubstore"

	"github.com/tetral-ai/tetral/internal/auth"
	"github.com/tetral-ai/tetral/internal/httpapi"
	"github.com/tetral-ai/tetral/internal/protocol"
)

func writeCredentialInvalid(w http.ResponseWriter) {
	writeClientAnswer(w, hubstore.ErrorAnswer(protocol.ErrorCredentialInvalid, "the connection key does not authenticate this request"))
}

func writeClientPrincipalError(w http.ResponseWriter, r *http.Request, err error) {
	var invalid *auth.AuthenticationError
	if errors.As(err, &invalid) {
		writeCredentialInvalid(w)
		return
	}
	httpapi.WriteError(w, r, err)
}

func writeClientNotFound(w http.ResponseWriter, _ *http.Request) {
	writeClientAnswer(w, hubstore.ErrorAnswer(protocol.ErrorNotFound, "no client endpoint has this method and path"))
}

func writeManagementNotFound(w http.ResponseWriter, r *http.Request) {
	httpapi.WriteUndeclaredPath(w, r)
}
