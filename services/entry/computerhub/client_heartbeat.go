package computerhub

import (
	"net/http"

	"github.com/tetral-ai/tetral/internal/hubstore"

	"github.com/tetral-ai/tetral/internal/protocol"
)

// heartbeat answers POST /v1/client/heartbeat on the live connection. A
// replay of the latest accepted heartbeat returns its ACK. A heartbeat is
// accepted only after the ready, for the heartbeat its request_message_id
// names (hb_<connection_id>_<heartbeat_seq>) and with a heartbeat_seq above
// the latest accepted one; otherwise 400 invalid_message. Acceptance renews
// the lease by the grant rule of ready.
func (h *clientHandler) heartbeat(w http.ResponseWriter, r *http.Request) {
	ctx, id := r.Context(), identityOf(r)
	body, err := readClientBody(r)
	if err != nil {
		writeClientFailure(w, r, err)
		return
	}
	heartbeat, err := protocol.DecodeHeartbeat(body)
	if err != nil {
		writeClientFailure(w, r, err)
		return
	}
	fingerprint := fingerprintOf(body)
	var answer hubstore.ClientAnswer
	answer, err = h.store().Heartbeat(ctx, id, heartbeat, fingerprint)
	if err != nil {
		writeClientFailure(w, r, err)
		return
	}
	writeClientAnswer(w, answer)
}
