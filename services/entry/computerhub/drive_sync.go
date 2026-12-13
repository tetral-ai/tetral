package computerhub

import (
	"net/http"

	"github.com/tetral-ai/tetral/internal/hubstore"

	"github.com/tetral-ai/tetral/internal/protocol"
)

func (h *clientHandler) driveSync(w http.ResponseWriter, r *http.Request) {
	ctx, id := r.Context(), identityOf(r)
	body, err := readReportBody(w, r, protocol.DriveSyncReportJSONBytes)
	if err != nil {
		writeClientFailure(w, r, err)
		return
	}
	report, err := protocol.DecodeDriveSyncReport(body)
	if err != nil {
		writeClientFailure(w, r, err)
		return
	}
	fingerprint := fingerprintOf(body)
	var answer hubstore.ClientAnswer
	answer, err = h.store().ReportDriveSync(ctx, id, report, fingerprint)
	if err != nil {
		writeClientFailure(w, r, err)
		return
	}
	writeClientAnswer(w, answer)
}
