package computerhub

import (
	"context"
	"errors"
	"net/http"

	"github.com/tetral-ai/tetral/internal/computer"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/instance"
	"github.com/tetral-ai/tetral/internal/protocol"
	"github.com/tetral-ai/tetral/internal/storage"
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
		answer             clientAnswer
		coldStart          *computer.ColdStart
		reportBinding      computer.Binding
		skippedLostChanges []computer.SkippedLostChange
	)
	err = h.clientTx(ctx, id.workspace, "computer_hub.client_session_status", func(tx *dbconnect.Tx) error {
		coldStart = nil
		skippedLostChanges = nil
		reportBinding = computer.Binding{}
		if err := storage.AcquireSessionRuntimeMutationLock(ctx, tx, string(id.workspace), report.SessionID); err != nil {
			return err
		}

		granted, err := authorize(ctx, tx, id, false, report.Status == "closed", "")
		if err != nil {
			return err
		}

		connection, err := instance.LockLiveConnection(ctx, tx, id.workspace, id.instanceID, report.ConnectionID, granted.now, true)
		if err != nil {
			return err
		}
		if entry, found, err := replayOf(ctx, tx, connection, instance.RouteSessionStatus, report.MessageID, fingerprint); found || err != nil {
			answer = clientAnswer{status: entry.Status, body: entry.Body}
			return err
		}
		var binding computer.Binding
		var reported bool
		switch report.Status {
		case "prepared", "failed":
			binding, err = computer.LockPreparation(ctx, tx, id.workspace, connection.ID, report.SessionID, report.BindingID, report.RequestMessageID)
		case "closed":
			binding, err = computer.LockClose(ctx, tx, id.workspace, connection.ID, report.SessionID, report.BindingID, report.RequestMessageID)
		default:
			binding, reported, err = computer.LockDrivesReport(ctx, tx, id.workspace, connection.ID, report.SessionID, report.BindingID, report.RequestMessageID)
		}
		var unknown *computer.UnknownPreparationError
		if errors.As(err, &unknown) {
			return refuse(protocol.ErrorUnknownInstruction, unknown.Message)
		}
		if err != nil {
			return err
		}
		if err := instance.MarkReported(ctx, tx, id.workspace, connection.ID, report.RequestMessageID); err != nil {
			return err
		}
		if err := instance.MarkFirstSessionReport(ctx, tx, id.workspace, connection.ID); err != nil {
			return err
		}
		var changed bool
		switch {
		case report.Status == "closed":
			skippedLostChanges, err = computer.StoreClosed(ctx, tx, id.workspace, binding, report, granted.now)
		case report.Status == "applied" && !reported:
			skippedLostChanges, err = computer.StoreApplied(ctx, tx, id.workspace, binding, report, granted.now)
		case report.Status != "applied":
			changed, err = computer.StoreReport(ctx, tx, id.workspace, connection, binding, reportOf(report), granted.now)
		}
		if err != nil {
			return err
		}
		if changed {
			read, err := computer.PreparationColdStart(ctx, tx, id.workspace, binding, granted.now)
			if err != nil {
				return err
			}
			coldStart = &read
			reportBinding = binding
		}
		answer = acknowledge(connection.ID, report.MessageID)
		return instance.SaveUpstreamMessage(ctx, tx, id.workspace, connection.ID, report.MessageID, instance.LedgerEntry{
			Route: instance.RouteSessionStatus, Fingerprint: fingerprint, Status: answer.status, Body: answer.body,
		})
	})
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

func reportOf(status protocol.SessionStatus) computer.Report {
	if status.Status == "failed" {
		return computer.Report{Error: status.Error.Value}
	}
	return computer.Report{Prepared: true, CWD: status.Cwd.Value, DriveMountFailures: status.DriveMountFailures.Value}
}

func (h *clientHandler) logSkippedLostChanges(ctx context.Context, connectionID, messageID, sessionID, bindingID string, skipped []computer.SkippedLostChange) {
	for _, entry := range skipped {
		h.logger.WarnContext(ctx, "client.lost_changes_ignored", "connection.id", connectionID,
			"message.id", messageID, "request.message.id", entry.RequestMessageID,
			"session.id", sessionID, "binding.id", bindingID, "reason", entry.Reason)
	}
}
