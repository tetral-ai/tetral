package computerhub

import (
	"net/http"

	"github.com/tetral-ai/tetral/internal/hubstore"

	"github.com/tetral-ai/tetral/internal/protocol"
)

func (h *clientHandler) mcpTools(w http.ResponseWriter, r *http.Request) {
	ctx, id := r.Context(), identityOf(r)
	body, err := readReportBody(w, r, protocol.McpToolsJSONBytes)
	if err != nil {
		writeClientFailure(w, r, err)
		return
	}
	report, err := protocol.DecodeMcpTools(body)
	if err != nil {
		writeClientFailure(w, r, err)
		return
	}
	fingerprint := fingerprintOf(body)
	var answer hubstore.ClientAnswer
	answer, err = h.store().ReportMCPTools(ctx, id, report, fingerprint)
	if err != nil {
		writeClientFailure(w, r, err)
		return
	}
	writeClientAnswer(w, answer)
}
