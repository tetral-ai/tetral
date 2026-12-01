package computerhub

import (
	"net/http"

	"github.com/tetral-ai/tetral/internal/hubstore"

	"github.com/tetral-ai/tetral/internal/protocol"
)

// driveSync answers POST /v1/client/drive-sync on the live connection. The
// first failing check answers, with nothing stored and no ACK:
//
//  1. the body: at most protocol.DriveSyncReportJSONBytes read under the
//     large-report deadlines (readReportBody), then the report schema, which
//     admits no downloading or unmounted and a drive_sync of at most
//     protocol.DriveSyncJSONBytes (400 invalid_message);
//  2. the instance's live connection, else 409 stale_connection;
//  3. the replay ledger: an equal copy gets the stored ACK and nothing else;
//  4. binding_id: a binding issued on this connection for session_id, in any
//     state, else 409 unknown_instruction;
//  5. task_id, when set: a task of a tool.execute record of the Session,
//     issued on any connection, else 409 unknown_instruction.
//
// One transaction then stores the report and its drive_sync input
// (runtimecontrol.StoreDriveSyncReportTx) for the thread
// runtimecontrol.DriveSyncThreadTx chooses, and saves the ACK in the replay
// ledger. The Session's runtime mutation lock is taken first, the order of
// every writer of a Session input.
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
