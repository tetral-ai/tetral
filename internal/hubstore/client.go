package hubstore

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"github.com/tetral-ai/tetral/internal/computer"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/drive"
	"github.com/tetral-ai/tetral/internal/hubflow"
	"github.com/tetral-ai/tetral/internal/imagestore"
	"github.com/tetral-ai/tetral/internal/instance"
	"github.com/tetral-ai/tetral/internal/protocol"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/storage"
)

func (s *Store) FetchCredential(ctx context.Context, id ClientIdentity, request protocol.CredentialRequest, fingerprint [32]byte) (fetched instance.Credential, key instance.ConnectionKey, err error) {
	err = s.clientTx(ctx, id.Workspace, "computer_hub.client_credential", func(tx *dbconnect.Tx) error {
		granted, err := Authorize(ctx, tx, id, false, false, request.CredentialID)
		if err != nil {
			return err
		}
		connection, err := instance.LockLiveConnection(ctx, tx, id.Workspace, id.InstanceID, request.ConnectionID, granted.Now, false)
		if err != nil {
			return err
		}
		_, replayed, err := ReplayOf(ctx, tx, connection, instance.RouteCredential, request.MessageID, fingerprint)
		if err != nil {
			return err
		}
		fetched, key, err = instance.FetchCredential(ctx, tx, id.Workspace, id.InstanceID, request.CredentialID, connection.ID, granted.Now)
		if errors.Is(err, instance.ErrNotFound) {
			return Refuse(protocol.ErrorNotFound, "no pending credential to fetch")
		}
		if err != nil || replayed {
			return err
		}
		return instance.SaveUpstreamMessage(ctx, tx, id.Workspace, connection.ID, request.MessageID,
			instance.LedgerEntry{Route: instance.RouteCredential, Fingerprint: fingerprint, Status: http.StatusOK, Body: []byte{}})
	})
	return
}

func (s *Store) Disconnect(ctx context.Context, id ClientIdentity, request protocol.DisconnectRequest) (answer ClientAnswer, err error) {
	err = s.clientTx(ctx, id.Workspace, "computer_hub.client_disconnect", func(tx *dbconnect.Tx) error {
		locks, err := hubflow.LockConnectionSessions(ctx, tx, id.Workspace, id.InstanceID, request.ConnectionID)
		if err != nil {
			return err
		}
		granted, err := Authorize(ctx, tx, id, false, true, "")
		if err != nil {
			return err
		}
		connection, err := instance.LockLiveConnection(ctx, tx, id.Workspace, id.InstanceID, request.ConnectionID, granted.Now, true)
		if err != nil {
			return err
		}
		if _, found, err := instance.FindUpstreamMessage(ctx, tx, id.Workspace, connection, request.MessageID); err != nil || found {
			if err == nil {
				err = Refuse(protocol.ErrorMessageConflict, "the message_id was used on this connection with different content")
			}
			return err
		}
		answer = acknowledge(connection.ID, request.MessageID)
		return hubflow.EndConnection(ctx, tx, id.Workspace, connection, instance.EndDisconnected, locks)
	})
	return
}

func (s *Store) OpenEvents(ctx context.Context, id ClientIdentity, query protocol.EventsQuery) (started instance.Connection, resumed bool, activated string, replaced []string, err error) {
	err = s.clientTx(ctx, id.Workspace, "computer_hub.client_events", func(tx *dbconnect.Tx) error {
		activated, replaced = "", nil
		locks, ending, err := hubflow.LockPredecessorSessions(ctx, tx, id.Workspace, id.InstanceID)
		if err != nil {
			return err
		}
		granted, err := Authorize(ctx, tx, id, true, ending, "")
		if err != nil {
			return err
		}
		activating := granted.Credential.State == instance.CredentialPending

		if activating && granted.Credential.Delivery == instance.DeliveryClaim {
			if err := instance.LockOtherCredentials(ctx, tx, id.Workspace, id.InstanceID, granted.Credential.ID); err != nil {
				return err
			}
		} else if activating && granted.Credential.ReplacesCredentialID != nil {
			if _, err := instance.LockCredential(ctx, tx, id.Workspace, id.InstanceID, *granted.Credential.ReplacesCredentialID); err != nil {
				return err
			}
		}
		activate := func() error {
			if !activating {
				return nil
			}
			activated = granted.Credential.ID
			replaced, err = instance.ActivateCredential(ctx, tx, id.Workspace, granted.Credential, granted.Now)
			return err
		}
		previous, found, err := instance.LockUnendedConnection(ctx, tx, id.Workspace, id.InstanceID)
		if err != nil {
			return err
		}
		if found && previous.Live(granted.Now) {
			if !query.PreviousConnectionID.Set || query.PreviousConnectionID.Value != previous.ID {
				return Refuse(protocol.ErrorConnectionConflict, "another connection of the instance is active")
			}
			if query.Resume.Value != "true" {
				return refuseRetryAfter(protocol.ErrorPreviousConnectionActive, "the previous connection's lease is still active", RetryAfterMS(previous.LeaseExpiresAt, granted.Now))
			}
			if err := activate(); err != nil {
				return err
			}
			credentialID := previous.CredentialID
			if activating {
				credentialID = granted.Credential.ID
			}
			started, err = instance.ResumeConnection(ctx, tx, id.Workspace, previous, s.Replica, credentialID)
			resumed = true
			return err
		}
		if found {
			if err := hubflow.EndConnection(ctx, tx, id.Workspace, previous, instance.EndLeaseExpired, locks); err != nil {
				return err
			}
		}
		leaseExpiresAt, _, _ := instance.Grant(granted.Now, granted.Credential.ExpiresAt)
		if !leaseExpiresAt.After(granted.Now) {
			return Refuse(protocol.ErrorCredentialExpired, "no lease grant remains before the credential expires")
		}
		if err := activate(); err != nil {
			return err
		}
		started, err = instance.CreateConnection(ctx, tx, id.Workspace, instance.NewConnection{
			ID: instance.NewConnectionID(), InstanceID: id.InstanceID, CredentialID: id.CredentialID, HubReplica: s.Replica,
			ConnectedAt: granted.Now, LeaseExpiresAt: leaseExpiresAt,
		})
		return err
	})
	return
}

func (s *Store) Heartbeat(ctx context.Context, id ClientIdentity, heartbeat protocol.Heartbeat, fingerprint [32]byte) (answer ClientAnswer, err error) {
	err = s.clientTx(ctx, id.Workspace, "computer_hub.client_heartbeat", func(tx *dbconnect.Tx) error {
		granted, err := Authorize(ctx, tx, id, false, false, "")
		if err != nil {
			return err
		}
		connection, credential, err := LockGrantedConnection(ctx, tx, id, granted, heartbeat.ConnectionID)
		if err != nil {
			return err
		}
		_, found, err := ReplayOf(ctx, tx, connection, instance.RouteHeartbeat, heartbeat.MessageID, fingerprint)
		if err != nil {
			return err
		}
		if found {
			answer = grantAcknowledge(connection.ID, heartbeat.MessageID, connection.Heartbeat.ValidForMS)
			return nil
		}
		switch {
		case connection.ReadyAcceptedAt == nil:
			return Refuse(protocol.ErrorInvalidMessage, "a heartbeat before the connection's ready was accepted")
		case heartbeat.RequestMessageID != instance.HeartbeatMessageID(connection.ID, heartbeat.HeartbeatSeq):
			return Refuse(protocol.ErrorInvalidMessage, "request_message_id does not name the heartbeat of this heartbeat_seq")
		case connection.Heartbeat != nil && heartbeat.HeartbeatSeq <= connection.Heartbeat.Seq:
			return Refuse(protocol.ErrorInvalidMessage, "heartbeat_seq is not above the last accepted heartbeat's")
		}
		leaseExpiresAt, validForMS, err := grantFor(credential, granted.Now)
		if err != nil {
			return err
		}
		answer = grantAcknowledge(connection.ID, heartbeat.MessageID, validForMS)
		return instance.AcceptHeartbeat(ctx, tx, id.Workspace, connection, instance.HeartbeatRecord{
			MessageID: heartbeat.MessageID, Fingerprint: fingerprint, Seq: heartbeat.HeartbeatSeq, At: granted.Now, ValidForMS: validForMS,
		}, leaseExpiresAt)
	})
	return
}

func (s *Store) ReportMCPTools(ctx context.Context, id ClientIdentity, report protocol.McpTools, fingerprint [32]byte) (answer ClientAnswer, err error) {
	err = s.clientTx(ctx, id.Workspace, "computer_hub.client_mcp_tools", func(tx *dbconnect.Tx) error {
		granted, err := Authorize(ctx, tx, id, false, false, "")
		if err != nil {
			return err
		}
		connection, err := instance.LockLiveConnection(ctx, tx, id.Workspace, id.InstanceID, report.ConnectionID, granted.Now, true)
		if err != nil {
			return err
		}
		if entry, found, err := ReplayOf(ctx, tx, connection, instance.RouteMCPTools, report.MessageID, fingerprint); found || err != nil {
			answer = ClientAnswer{Status: entry.Status, Body: entry.Body}
			return err
		}
		if _, err := instance.ReportMCPToolList(ctx, tx, id.Workspace, id.InstanceID, report, granted.Now); err != nil {
			return err
		}
		answer = acknowledge(connection.ID, report.MessageID)
		return instance.SaveUpstreamMessage(ctx, tx, id.Workspace, connection.ID, report.MessageID, instance.LedgerEntry{
			Route: instance.RouteMCPTools, Fingerprint: fingerprint, Status: answer.Status, Body: answer.Body,
		})
	})
	return
}

func (s *Store) ReportProtocolError(ctx context.Context, id ClientIdentity, report protocol.ProtocolErrorReport, fingerprint [32]byte) (answer ClientAnswer, recorded bool, err error) {
	err = s.clientTx(ctx, id.Workspace, "computer_hub.client_protocol_error", func(tx *dbconnect.Tx) error {
		recorded = false
		granted, err := Authorize(ctx, tx, id, false, false, "")
		if err != nil {
			return err
		}
		connection, err := instance.LockLiveConnection(ctx, tx, id.Workspace, id.InstanceID, report.ConnectionID, granted.Now, true)
		if err != nil {
			return err
		}
		if entry, found, err := ReplayOf(ctx, tx, connection, instance.RouteProtocolError, report.MessageID, fingerprint); found || err != nil {
			answer = ClientAnswer{Status: entry.Status, Body: entry.Body}
			return err
		}
		var requestMessageID *string
		if report.RequestMessageID.Set {
			requestMessageID = &report.RequestMessageID.Value
		}
		if err := instance.RecordProtocolError(ctx, tx, id.Workspace, connection.ID, instance.ProtocolErrorRecord{
			MessageID: report.MessageID, Code: report.Error.Code, Message: report.Error.Message, RequestMessageID: requestMessageID, At: granted.Now,
		}); err != nil {
			return err
		}
		answer, recorded = acknowledge(connection.ID, report.MessageID), true
		return instance.SaveUpstreamMessage(ctx, tx, id.Workspace, connection.ID, report.MessageID, instance.LedgerEntry{
			Route: instance.RouteProtocolError, Fingerprint: fingerprint, Status: answer.Status, Body: answer.Body,
		})
	})
	return
}

func (s *Store) Ready(ctx context.Context, id ClientIdentity, ready protocol.Ready, fingerprint [32]byte) (answer ClientAnswer, outcome ReadyOutcome, transitions hubflow.ReadyTransitions, acceptedAt time.Time, err error) {
	err = s.clientTx(ctx, id.Workspace, "computer_hub.client_ready", func(tx *dbconnect.Tx) error {
		answer, outcome = ClientAnswer{}, ReadyReplayed
		transitions = hubflow.ReadyTransitions{}
		acceptedAt = time.Time{}
		locks, err := hubflow.LockReadySessions(ctx, tx, id.Workspace, id.InstanceID, ready.LostChanges.Value)
		if err != nil {
			return err
		}
		granted, err := Authorize(ctx, tx, id, false, true, "")
		if err != nil {
			return err
		}
		connection, credential, err := LockGrantedConnection(ctx, tx, id, granted, ready.ConnectionID)
		if err != nil {
			return err
		}
		_, found, err := ReplayOf(ctx, tx, connection, instance.RouteReady, ready.MessageID, fingerprint)
		if err != nil {
			return err
		}
		if found {
			answer = ReadyAnswer(connection)
			return nil
		}
		if connection.ReadyAnswered() {
			return Refuse(protocol.ErrorInvalidMessage, "the connection's ready was already answered")
		}
		if instance.VersionBelow(ready.CLIVersion, s.MinCLIVersion) {
			message := "CLI " + ready.CLIVersion + " is older than the minimum supported version " + s.MinCLIVersion
			answer, outcome = ErrorAnswer(protocol.ErrorCLIUpgradeRequired, message), ReadyRefused
			return instance.RefuseReady(ctx, tx, id.Workspace, connection, instance.ReadyRefusal{
				MessageID: ready.MessageID, Fingerprint: fingerprint, Code: instance.RefusedCLIUpgradeRequired, Message: message, CLIVersion: ready.CLIVersion,
			})
		}
		leaseExpiresAt, validForMS, err := grantFor(credential, granted.Now)
		if err != nil {
			return err
		}
		answer, outcome = grantAcknowledge(connection.ID, ready.MessageID, validForMS), readyAccepted
		acceptedAt = granted.Now
		transitions, err = hubflow.AcceptReady(ctx, tx, id.Workspace, connection, instance.ReadyAcceptance{
			MessageID: ready.MessageID, Fingerprint: fingerprint, AcceptedAt: granted.Now, LeaseExpiresAt: leaseExpiresAt, ValidForMS: validForMS,
			OS: ready.OS, Arch: ready.Arch, CLIVersion: ready.CLIVersion, Capabilities: protocol.Encode(ready.Capabilities),
		}, ready.LostChanges.Value, locks)
		return err
	})
	return
}

func (s *Store) ReportSessionStatus(ctx context.Context, id ClientIdentity, report protocol.SessionStatus, fingerprint [32]byte) (answer ClientAnswer, coldStart *computer.ColdStart, reportBinding computer.Binding, skippedLostChanges []computer.SkippedLostChange, err error) {
	err = s.clientTx(ctx, id.Workspace, "computer_hub.client_session_status", func(tx *dbconnect.Tx) error {
		coldStart = nil
		skippedLostChanges = nil
		reportBinding = computer.Binding{}
		if err := storage.AcquireSessionRuntimeMutationLock(ctx, tx, string(id.Workspace), report.SessionID); err != nil {
			return err
		}

		granted, err := Authorize(ctx, tx, id, false, report.Status == "closed", "")
		if err != nil {
			return err
		}

		connection, err := instance.LockLiveConnection(ctx, tx, id.Workspace, id.InstanceID, report.ConnectionID, granted.Now, true)
		if err != nil {
			return err
		}
		if entry, found, err := ReplayOf(ctx, tx, connection, instance.RouteSessionStatus, report.MessageID, fingerprint); found || err != nil {
			answer = ClientAnswer{Status: entry.Status, Body: entry.Body}
			return err
		}
		var binding computer.Binding
		var reported bool
		switch report.Status {
		case "prepared", "failed":
			binding, err = computer.LockPreparation(ctx, tx, id.Workspace, connection.ID, report.SessionID, report.BindingID, report.RequestMessageID)
		case "closed":
			binding, err = computer.LockClose(ctx, tx, id.Workspace, connection.ID, report.SessionID, report.BindingID, report.RequestMessageID)
		default:
			binding, reported, err = computer.LockDrivesReport(ctx, tx, id.Workspace, connection.ID, report.SessionID, report.BindingID, report.RequestMessageID)
		}
		var unknown *computer.UnknownPreparationError
		if errors.As(err, &unknown) {
			return Refuse(protocol.ErrorUnknownInstruction, unknown.Message)
		}
		if err != nil {
			return err
		}
		if err := instance.MarkReported(ctx, tx, id.Workspace, connection.ID, report.RequestMessageID); err != nil {
			return err
		}
		if err := instance.MarkFirstSessionReport(ctx, tx, id.Workspace, connection.ID); err != nil {
			return err
		}
		var changed bool
		switch {
		case report.Status == "closed":
			skippedLostChanges, err = computer.StoreClosed(ctx, tx, id.Workspace, binding, report, granted.Now)
		case report.Status == "applied" && !reported:
			skippedLostChanges, err = computer.StoreApplied(ctx, tx, id.Workspace, binding, report, granted.Now)
		case report.Status != "applied":
			changed, err = computer.StoreReport(ctx, tx, id.Workspace, connection, binding, ReportOf(report), granted.Now)
		}
		if err != nil {
			return err
		}
		if changed {
			read, err := computer.PreparationColdStart(ctx, tx, id.Workspace, binding, granted.Now)
			if err != nil {
				return err
			}
			coldStart = &read
			reportBinding = binding
		}
		answer = acknowledge(connection.ID, report.MessageID)
		return instance.SaveUpstreamMessage(ctx, tx, id.Workspace, connection.ID, report.MessageID, instance.LedgerEntry{
			Route: instance.RouteSessionStatus, Fingerprint: fingerprint, Status: answer.Status, Body: answer.Body,
		})
	})
	return
}

func (s *Store) ReportDriveSync(ctx context.Context, id ClientIdentity, report protocol.DriveSyncReport, fingerprint [32]byte) (answer ClientAnswer, err error) {
	err = s.clientTx(ctx, id.Workspace, "computer_hub.client_drive_sync", func(tx *dbconnect.Tx) error {
		if err := storage.AcquireSessionRuntimeMutationLock(ctx, tx, string(id.Workspace), report.SessionID); err != nil {
			return err
		}
		granted, err := Authorize(ctx, tx, id, false, false, "")
		if err != nil {
			return err
		}
		connection, err := instance.LockLiveConnection(ctx, tx, id.Workspace, id.InstanceID, report.ConnectionID, granted.Now, true)
		if err != nil {
			return err
		}
		if entry, found, err := ReplayOf(ctx, tx, connection, instance.RouteDriveSync, report.MessageID, fingerprint); found || err != nil {
			answer = ClientAnswer{Status: entry.Status, Body: entry.Body}
			return err
		}
		computerID, found, err := computer.IssuedBindingComputer(ctx, tx, id.Workspace, connection.ID, report.SessionID, report.BindingID)
		if err != nil {
			return err
		}
		if !found {
			return Refuse(protocol.ErrorUnknownInstruction, "the binding_id names no binding issued on this connection for the Session")
		}
		threadID, found, err := runtimecontrol.DriveSyncThreadTx(ctx, tx, id.Workspace, report.SessionID, report.TaskID.Value)
		if err != nil {
			return err
		}
		if !found {
			return Refuse(protocol.ErrorUnknownInstruction, "the task_id names no task issued for the Session")
		}
		if err := runtimecontrol.StoreDriveSyncReportTx(ctx, tx, id.Workspace, runtimecontrol.DriveSyncReport{
			SessionID: report.SessionID, ConnectionID: connection.ID, MessageID: report.MessageID, BindingID: report.BindingID,
			ComputerID: computerID, TaskID: report.TaskID.Value, DriveSyncJSON: string(protocol.Encode(report.DriveSync)),
		}, threadID, granted.Now); err != nil {
			return err
		}
		answer = acknowledge(connection.ID, report.MessageID)
		return instance.SaveUpstreamMessage(ctx, tx, id.Workspace, connection.ID, report.MessageID, instance.LedgerEntry{
			Route: instance.RouteDriveSync, Fingerprint: fingerprint, Status: answer.Status, Body: answer.Body,
		})
	})
	return
}

func (s *Store) CheckTransfer(ctx context.Context, id ClientIdentity, request TransferRequest) (binding computer.Binding, err error) {
	err = s.clientTx(ctx, id.Workspace, "computer_hub.drive_transfer_check", func(tx *dbconnect.Tx) error {
		granted, err := Authorize(ctx, tx, id, false, false, "")
		if err != nil {
			return err
		}
		if request.Refusal != nil {
			return request.Refusal
		}
		connection, err := instance.LockLiveConnection(ctx, tx, id.Workspace, id.InstanceID, request.ConnectionID, granted.Now, false)
		if err != nil {
			return err
		}
		var found bool
		if binding, found, err = computer.TransferBinding(ctx, tx, id.Workspace, connection.ID, request.BindingID); err != nil {
			return err
		}
		if !found {
			return Refuse(protocol.ErrorStaleBinding, "binding_id names no prepared or closing binding of this connection")
		}
		drives, err := drive.BindingDriveSet(ctx, tx, id.Workspace, binding.BindingID)
		if err != nil {
			return err
		}
		for _, bound := range drives {
			if bound.DriveID == request.DriveID && (!request.Write || bound.Access == drive.AccessReadWrite) {
				return nil
			}
		}
		if request.Write {
			return Refuse(protocol.ErrorDriveAccessDenied, "the binding's drive set does not give read_write access to this drive")
		}
		return Refuse(protocol.ErrorDriveAccessDenied, "the binding's drive set does not include this drive")
	})
	return
}

func (s *Store) ReplayedToolStatus(ctx context.Context, id ClientIdentity, address protocol.ReportAddress, fingerprint [32]byte) (answer ClientAnswer, replayed bool, err error) {
	err = s.clientTx(ctx, id.Workspace, "computer_hub.client_tool_status_replay", func(tx *dbconnect.Tx) error {
		granted, err := Authorize(ctx, tx, id, false, false, "")
		if err != nil {
			return err
		}
		connection, err := instance.LockLiveConnection(ctx, tx, id.Workspace, id.InstanceID, address.ConnectionID, granted.Now, false)
		if err != nil {
			return err
		}
		entry, found, err := ReplayOf(ctx, tx, connection, instance.RouteToolStatus, address.MessageID, fingerprint)
		answer, replayed = ClientAnswer{Status: entry.Status, Body: entry.Body}, found
		return err
	})
	return
}

func (s *Store) ReportToolStatus(ctx context.Context, id ClientIdentity, address protocol.ReportAddress, fingerprint [32]byte, report protocol.ReceivedToolStatus, imageErr error, upload *imagestore.Uploaded, mcpImages []*imagestore.Uploaded) (answer ClientAnswer, stored runtimecontrol.StoredReport, stores bool, err error) {
	err = s.clientTx(ctx, id.Workspace, "computer_hub.client_tool_status", func(tx *dbconnect.Tx) error {
		stored, stores = runtimecontrol.StoredReport{}, false
		if err := storage.AcquireSessionRuntimeMutationLock(ctx, tx, string(id.Workspace), address.SessionID); err != nil {
			return err
		}
		granted, err := Authorize(ctx, tx, id, false, false, "")
		if err != nil {
			return err
		}
		connection, err := instance.LockLiveConnection(ctx, tx, id.Workspace, id.InstanceID, address.ConnectionID, granted.Now, true)
		if err != nil {
			return err
		}
		if entry, found, err := ReplayOf(ctx, tx, connection, instance.RouteToolStatus, address.MessageID, fingerprint); found || err != nil {
			answer = ClientAnswer{Status: entry.Status, Body: entry.Body}
			return err
		}
		record, found, err := runtimecontrol.ReportedDispatchTx(ctx, tx, id.Workspace, report.Status)
		if err != nil {
			return err
		}
		if !found {
			return Refuse(protocol.ErrorUnknownInstruction, "the report answers no instruction issued on this connection")
		}
		tool, err := record.InstructionTool()
		if err != nil {
			return err
		}
		limit := protocol.OrdinaryToolStatusJSONBytes
		if tool == protocol.ToolViewImage || tool == protocol.ToolMCP {
			limit = protocol.MediaToolStatusJSONBytes
		}
		if report.Size > limit {
			return Refuse(protocol.ErrorRequestTooLarge, "the report exceeds the limit of its instruction's tool")
		}
		if helper := report.Helper(); helper.Set && helper.Value.Tool != tool {
			return Refuse(protocol.ErrorInvalidMessage, "the result is of tool "+helper.Value.Tool+", the instruction of "+tool)
		}
		if imageErr != nil {
			return imageErr
		}
		saved := report
		if upload != nil {
			reference, err := imagestore.Store(ctx, tx, id.Workspace, *upload, record.SessionID, record.SessionThreadID)
			if err != nil {
				return err
			}
			encoded, err := json.Marshal(reference)
			if err != nil {
				return err
			}
			if saved, err = report.WithAttachment(encoded); err != nil {
				return err
			}
		}
		if tool == protocol.ToolMCP {
			if saved, err = storeMCPImages(ctx, tx, id.Workspace, report, mcpImages, record); err != nil {
				return err
			}
		}
		stored, err = runtimecontrol.StoreToolReportTx(ctx, tx, runtimecontrol.ToolReport{
			Status: report.Status, Body: string(saved.Body()), Result: string(saved.ResultJSON()),
		}, record, granted.Now)
		if err != nil {
			return err
		}
		if err := computer.WriteSessionErrors(ctx, tx, id.Workspace, address.SessionID, granted.Now, computer.ToolReportErrors(stored)); err != nil {
			return err
		}
		answer, stores = acknowledge(connection.ID, address.MessageID), true
		return instance.SaveUpstreamMessage(ctx, tx, id.Workspace, connection.ID, address.MessageID, instance.LedgerEntry{
			Route: instance.RouteToolStatus, Fingerprint: fingerprint, Status: answer.Status, Body: answer.Body,
		})
	})
	return
}
