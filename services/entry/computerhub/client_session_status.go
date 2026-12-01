package computerhub

import (
	"context"
	"net/http"

	"github.com/tetral-ai/tetral/internal/hubstore"

	"github.com/tetral-ai/tetral/internal/computer"
	"github.com/tetral-ai/tetral/internal/protocol"
	"github.com/tetral-ai/tetral/internal/workload"
)

func (h *clientHandler) sessionStatus(w http.ResponseWriter, r *http.Request) {
	ctx, id := r.Context(), identityOf(r)
	body, err := readClientBody(r)
	if err != nil {
		writeClientFailure(w, r, err)
		return
	}
	report, err := protocol.DecodeSessionStatus(body)
	if err != nil {
		writeClientFailure(w, r, err)
		return
	}
	fingerprint := fingerprintOf(body)
	var (
		answer             hubstore.ClientAnswer
		coldStart          *computer.ColdStart
		reportBinding      computer.Binding
		skippedLostChanges []computer.SkippedLostChange
	)
	answer, coldStart, reportBinding, skippedLostChanges, err = h.store().ReportSessionStatus(ctx, id, report, fingerprint)
	if err != nil {
		writeClientFailure(w, r, err)
		return
	}
	h.logSkippedLostChanges(ctx, report.ConnectionID, report.MessageID, report.SessionID, report.BindingID, skippedLostChanges)
	if coldStart != nil {
		ctx = workload.WithFields(ctx, "session.id", reportBinding.SessionID, "computer.id", reportBinding.ComputerID, "instance.id", reportBinding.InstanceID, "connection.id", reportBinding.ConnectionID, "binding.id", reportBinding.BindingID)
		outcome := "ok"
		if report.Status == "failed" {
			outcome = report.Error.Value.Code
		}
		for _, phase := range coldStart.Phases {
			if phase.Name == "prepare" {
				workload.RecordStoredPhase(ctx, "session_computer", phase)
			}
		}
		workload.RecordStoredColdStart(ctx, "session_computer", coldStart.StartKind, outcome, coldStart.Phases, "request", "instance")
	}
	writeClientAnswer(w, answer)
}

func (h *clientHandler) logSkippedLostChanges(ctx context.Context, connectionID, messageID, sessionID, bindingID string, skipped []computer.SkippedLostChange) {
	for _, entry := range skipped {
		h.logger.WarnContext(ctx, "client.lost_changes_ignored", "connection.id", connectionID,
			"message.id", messageID, "request.message.id", entry.RequestMessageID,
			"session.id", sessionID, "binding.id", bindingID, "reason", entry.Reason)
	}
}
