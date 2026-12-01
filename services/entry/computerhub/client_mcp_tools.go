package computerhub

import (
	"net/http"

	"github.com/tetral-ai/tetral/internal/hubstore"

	"github.com/tetral-ai/tetral/internal/protocol"
)

// mcpTools answers POST /v1/client/mcp-tools on any hub process. The first
// failing check answers, with nothing stored and no ACK:
//
//  1. the body: at most protocol.McpToolsJSONBytes read under the
//     large-report deadlines (readReportBody), then the McpTools schema,
//     which admits no tool name twice (400 invalid_message);
//  2. the credential and the instance (hubstore.Authorize);
//  3. the instance's live connection, else 409 stale_connection;
//  4. the replay ledger: an equal copy gets the stored ACK and nothing else.
//
// One transaction then replaces the instance's row of the server when the
// report is newer (instance.ReportMCPToolList), and saves the ACK, which
// answers an older report as well, in the replay ledger.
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
