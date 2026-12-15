package computerhub

import (
	"net/http"

	"github.com/tetral-ai/tetral/internal/hubstore"

	"github.com/tetral-ai/tetral/internal/protocol"
)

func (h *clientHandler) disconnect(w http.ResponseWriter, r *http.Request) {
	ctx, id := r.Context(), identityOf(r)
	body, err := readClientBody(r)
	if err != nil {
		writeClientFailure(w, r, err)
		return
	}
	request, err := protocol.DecodeDisconnectRequest(body)
	if err != nil {
		writeClientFailure(w, r, err)
		return
	}
	var answer hubstore.ClientAnswer
	answer, err = h.store().Disconnect(ctx, id, request)
	if err != nil {
		writeClientFailure(w, r, err)
		return
	}
	writeClientAnswer(w, answer)
}
