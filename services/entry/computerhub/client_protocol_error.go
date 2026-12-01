package computerhub

import (
	"log/slog"
	"net/http"

	"github.com/tetral-ai/tetral/internal/hubstore"

	"github.com/tetral-ai/tetral/internal/protocol"
	"github.com/tetral-ai/tetral/internal/workload"
)

// protocolError answers POST /v1/client/protocol-error on the live
// connection: it stores the report and its ACK in the replay ledger, writes
// one client.protocol_error record after the commit and changes nothing
// else. A replay returns the stored ACK and records nothing again.
func (h *clientHandler) protocolError(w http.ResponseWriter, r *http.Request) {
	ctx, id := r.Context(), identityOf(r)
	body, err := readClientBody(r)
	if err != nil {
		writeClientFailure(w, r, err)
		return
	}
	report, err := protocol.DecodeProtocolErrorReport(body)
	if err != nil {
		writeClientFailure(w, r, err)
		return
	}
	fingerprint := fingerprintOf(body)
	var (
		answer   hubstore.ClientAnswer
		recorded bool
	)
	answer, recorded, err = h.store().ReportProtocolError(ctx, id, report, fingerprint)
	if err != nil {
		writeClientFailure(w, r, err)
		return
	}
	if recorded {
		attrs := []any{
			slog.String("connection.id", report.ConnectionID),
			slog.String("message.id", report.MessageID),
		}
		if report.RequestMessageID.Set {
			attrs = append(attrs, slog.String("request.message.id", report.RequestMessageID.Value))
		}
		// The CLI's own message is the report's only text and is not recorded.
		workload.WriteFailure(ctx, h.logger, "client.protocol_error", report.Error.Code, workload.NoCause, attrs...)
	}
	writeClientAnswer(w, answer)
}
