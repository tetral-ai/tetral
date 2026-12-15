package hubstore

import (
	"context"
	"net/http"
	"time"

	"github.com/tetral-ai/tetral/internal/computer"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/drive"
	"github.com/tetral-ai/tetral/internal/httpapi"
	"github.com/tetral-ai/tetral/internal/hubflow"
	"github.com/tetral-ai/tetral/internal/instance"
	"github.com/tetral-ai/tetral/internal/protocol"
	"github.com/tetral-ai/tetral/internal/quota"
	"github.com/tetral-ai/tetral/internal/workspace"
)

func (s *Store) CreateInstance(ctx context.Context, ws workspace.ID, scope instance.IdempotencyScope, fingerprint [32]byte, canonical bool, body []byte) (issued Issuance, err error) {
	err = s.idempotentTx(ctx, ws, "computer_hub.instances_create", func(tx *dbconnect.Tx) error {
		issued = Issuance{}
		if replayed, found, err := s.replay(ctx, tx, ws, scope, fingerprint, canonical); found || err != nil {
			issued = replayed
			return err
		}
		if !canonical {
			return invalidBody()
		}
		fields, err := DecodeObject(body, "name", "isolation", "credential")
		if err != nil {
			return err
		}
		name, err := instanceName(fields["name"])
		if err != nil {
			return err
		}
		isolation, err := instanceIsolation(fields["isolation"])
		if err != nil {
			return err
		}
		credentialRaw, ok := fields["credential"]
		if !ok {
			return &httpapi.ValidationError{Message: "credential must be an object"}
		}
		credentialFields, err := decodeObjectField(credentialRaw, "credential", "expires_at")
		if err != nil {
			return err
		}
		requested, err := requestedExpiry(credentialFields)
		if err != nil {
			return err
		}
		now, err := instance.Now(ctx, tx)
		if err != nil {
			return err
		}
		expiresAt, ok := instance.ResolveExpiry(now, requested, s.MaxCredentialLifetime)
		if !ok {
			return s.expiryError()
		}
		if err := quota.Admit(ctx, tx.Exec, ws, quota.Instances); err != nil {
			return err
		}
		created, err := instance.CreatePersistentInstance(ctx, tx, ws, name, isolation)
		if err != nil {
			return err
		}
		credential, connectionKey, err := instance.IssueCredential(ctx, tx, ws, created.ID, instance.CredentialActive, now, expiresAt)
		if err != nil {
			return err
		}
		issued = Issuance{Instance: created, Credential: credential, Key: &connectionKey, Now: now, Created: true, Status: http.StatusCreated}
		if issued.Object, err = instance.ReadObject(ctx, tx, ws, created, s.RecommendedCLIVersion, now); err != nil {
			return err
		}
		return instance.SaveIdempotencyRecord(ctx, tx, ws, scope, instance.IdempotencyRecord{Fingerprint: fingerprint, InstanceID: created.ID, CredentialID: credential.ID, Status: http.StatusCreated})
	})
	return
}

func (s *Store) IssueCredential(ctx context.Context, ws workspace.ID, instanceID string, scope instance.IdempotencyScope, fingerprint [32]byte, canonical bool, body []byte) (issued Issuance, err error) {
	err = s.idempotentTx(ctx, ws, "computer_hub.instance_credentials_create", func(tx *dbconnect.Tx) error {
		issued = Issuance{}
		current, err := instance.LockInstance(ctx, tx, ws, instanceID)
		if err != nil {
			return err
		}
		if replayed, found, err := s.replay(ctx, tx, ws, scope, fingerprint, canonical); found || err != nil {
			issued = replayed
			return err
		}
		if current.RegistrationState == instance.RegistrationDeregistered {
			return &instance.UnavailableError{}
		}
		if !canonical {
			return invalidBody()
		}
		fields, err := DecodeObject(body, "delivery", "expires_at")
		if err != nil {
			return err
		}
		delivery, err := credentialDelivery(fields)
		if err != nil {
			return err
		}
		requested, err := requestedExpiry(fields)
		if err != nil {
			return err
		}
		now, err := instance.Now(ctx, tx)
		if err != nil {
			return err
		}
		expiresAt, ok := instance.ResolveExpiry(now, requested, s.MaxCredentialLifetime)
		if !ok {
			return s.expiryError()
		}
		if delivery == instance.DeliveryStream {
			connection, online, err := instance.ShareOnlineConnection(ctx, tx, ws, instanceID, now)
			if err != nil {
				return err
			}
			if !online {
				if err := instance.CheckCredentialLimit(ctx, tx, ws, instanceID, now); err != nil {
					return err
				}
				return &instance.OfflineError{}
			}
			credential, err := instance.IssueRenewal(ctx, tx, ws, connection, now, expiresAt)
			if err != nil {
				return err
			}
			issued = Issuance{Instance: current, Credential: credential, Live: connection.CredentialID, Now: now, Created: true, Status: http.StatusAccepted}
			return instance.SaveIdempotencyRecord(ctx, tx, ws, scope, instance.IdempotencyRecord{Fingerprint: fingerprint, InstanceID: instanceID, CredentialID: credential.ID, Status: http.StatusAccepted})
		}
		credential, connectionKey, err := instance.IssueCredential(ctx, tx, ws, instanceID, instance.CredentialActive, now, expiresAt)
		if err != nil {
			return err
		}
		issued = Issuance{Instance: current, Credential: credential, Key: &connectionKey, Now: now, Created: true, Status: http.StatusCreated}
		return instance.SaveIdempotencyRecord(ctx, tx, ws, scope, instance.IdempotencyRecord{Fingerprint: fingerprint, InstanceID: instanceID, CredentialID: credential.ID, Status: http.StatusCreated})
	})
	return
}

func (s *Store) ReadInstanceObject(ctx context.Context, ws workspace.ID, instanceID string) (object instance.InstanceObject, err error) {
	err = s.Database.WithWorkspaceReadOnlyTx(ctx, string(ws), "computer_hub.instances_read", func(tx *dbconnect.Tx) error {
		row, err := instance.ReadInstance(ctx, tx, ws, instanceID)
		if err != nil {
			return err
		}
		now, err := instance.Now(ctx, tx)
		if err != nil {
			return err
		}
		object, err = instance.ReadObject(ctx, tx, ws, row, s.RecommendedCLIVersion, now)
		return err
	})
	return
}

func (s *Store) Deregister(ctx context.Context, ws workspace.ID, instanceID string) (deregistration hubflow.Deregistration, err error) {
	err = hubflow.RetryLockSetChange(func() error {
		return s.Database.WithWorkspaceTx(ctx, string(ws), "computer_hub.instances_delete", func(tx *dbconnect.Tx) error {
			var err error
			deregistration, err = hubflow.Deregister(ctx, tx, ws, instanceID)
			return err
		})
	})
	return
}

func (s *Store) RevokeCredential(ctx context.Context, ws workspace.ID, instanceID string, credentialID string) (revoked bool, err error) {
	err = hubflow.RetryLockSetChange(func() error {
		return s.Database.WithWorkspaceTx(ctx, string(ws), "computer_hub.instance_credentials_delete", func(tx *dbconnect.Tx) error {
			var err error
			revoked, err = hubflow.RevokeCredential(ctx, tx, ws, instanceID, credentialID)
			return err
		})
	})
	return
}

func (s *Store) ClaimRequest(ctx context.Context, ws workspace.ID, requestID string, workerID string) (claim computer.Claim, err error) {
	err = s.Database.WithWorkspaceTx(ctx, string(ws), "computer_hub.instance_requests_claim", func(tx *dbconnect.Tx) error {
		var err error
		claim, err = computer.ClaimRequest(ctx, tx, ws, requestID, workerID, s.MaxCredentialLifetime)
		return err
	})
	return
}

func (s *Store) ReadConnection(ctx context.Context, ws workspace.ID, connectionID string) (connection instance.Connection, err error) {
	err = s.Database.WithWorkspaceReadOnlyTx(ctx, string(ws), "computer_hub.stream_watch", func(tx *dbconnect.Tx) error {
		var err error
		connection, err = instance.ReadConnection(ctx, tx, ws, connectionID)
		return err
	})
	return
}

func (s *Store) DriveListeners(routeCtx context.Context, ws workspace.ID, notice drive.Notice, connections []string) (listeners []string, err error) {
	err = s.Database.WithWorkspaceReadOnlyTx(routeCtx, string(ws), "computer_hub.drive_notice_route", func(tx *dbconnect.Tx) error {
		var err error
		listeners, err = computer.DriveListeners(routeCtx, tx, ws, notice.DriveID, connections)
		return err
	})
	return
}

func (s *Store) ReadNoticedInstance(ctx context.Context, ws workspace.ID, notice instance.EventNotice) (object instance.InstanceObject, err error) {
	err = s.Database.WithWorkspaceReadOnlyTx(ctx, string(ws), "computer_hub.instance_events_read", func(tx *dbconnect.Tx) error {
		row, err := instance.ReadInstance(ctx, tx, ws, notice.InstanceID)
		if err != nil {
			return err
		}
		now, err := instance.Now(ctx, tx)
		if err != nil {
			return err
		}
		object, err = instance.ReadObject(ctx, tx, ws, row, s.RecommendedCLIVersion, now)
		return err
	})
	return
}

func (s *Store) ReadRequest(ctx context.Context, ws workspace.ID, notice computer.RequestNotice) (request computer.Request, err error) {
	err = s.Database.WithWorkspaceReadOnlyTx(ctx, string(ws), "computer_hub.request_events_read", func(tx *dbconnect.Tx) error {
		var err error
		request, err = computer.ReadRequest(ctx, tx, ws, notice.RequestID)
		return err
	})
	return
}

func (s *Store) RequestPressure(ctx context.Context) (pressure computer.RequestPressure, err error) {
	err = s.Database.WithTx(ctx, "computer_hub.request_pressure", nil, func(tx *dbconnect.Tx) error {
		var err error
		pressure, err = computer.ReadRequestPressure(ctx, tx)
		return err
	})
	return
}

func (s *Store) InstructionPressure(ctx context.Context) (pressure instance.InstructionPressure, err error) {
	err = s.Database.WithTx(ctx, "computer_hub.instruction_pressure", nil, func(tx *dbconnect.Tx) error {
		var err error
		pressure, err = instance.ReadInstructionPressure(ctx, tx)
		return err
	})
	return
}

func (s *Store) InstanceExists(ctx context.Context, ws workspace.ID, instanceID string) error {
	return s.Database.WithWorkspaceReadOnlyTx(ctx, string(ws), "computer_hub.instance_credentials_create", func(tx *dbconnect.Tx) error {
		_, err := instance.ReadInstance(ctx, tx, ws, instanceID)
		return err
	})
}

func (s *Store) ListInstances(ctx context.Context, ws workspace.ID, after int64, limit int) (objects []instance.InstanceObject, last int64, more bool, err error) {
	err = s.Database.WithWorkspaceReadOnlyTx(ctx, string(ws), "computer_hub.instances_list", func(tx *dbconnect.Tx) error {
		objects, last, more = nil, 0, false
		rows, err := instance.ListInstances(ctx, tx, ws, after, limit+1)
		if err != nil {
			return err
		}
		now, err := instance.Now(ctx, tx)
		if err != nil {
			return err
		}
		more = len(rows) > limit
		rows = rows[:min(len(rows), limit)]
		if objects, err = instance.ReadObjects(ctx, tx, ws, rows, s.RecommendedCLIVersion, now); err != nil {
			return err
		}
		if len(rows) > 0 {
			last = rows[len(rows)-1].StorageSequence
		}
		return nil
	})
	return
}

func (s *Store) ListCredentials(ctx context.Context, ws workspace.ID, instanceID string, after int64, limit int) (objects []instance.CredentialObject, last int64, more bool, err error) {
	err = s.Database.WithWorkspaceReadOnlyTx(ctx, string(ws), "computer_hub.instance_credentials_list", func(tx *dbconnect.Tx) error {
		objects, last, more = nil, 0, false
		if _, err := instance.ReadInstance(ctx, tx, ws, instanceID); err != nil {
			return err
		}
		rows, err := instance.ListCredentials(ctx, tx, ws, instanceID, after, limit+1)
		if err != nil {
			return err
		}
		now, err := instance.Now(ctx, tx)
		if err != nil {
			return err
		}
		live, err := instance.LiveCredentialID(ctx, tx, ws, instanceID, now)
		if err != nil {
			return err
		}
		more = len(rows) > limit
		rows = rows[:min(len(rows), limit)]
		for _, row := range rows {
			objects = append(objects, instance.CredentialObjectOf(row, live, now))
		}
		if len(rows) > 0 {
			last = rows[len(rows)-1].StorageSequence
		}
		return nil
	})
	return
}

func (s *Store) ListPendingRequests(ctx context.Context, ws workspace.ID, after int64, limit int) (objects []computer.RequestObject, last int64, more bool, err error) {
	err = s.Database.WithWorkspaceReadOnlyTx(ctx, string(ws), "computer_hub.instance_requests_list", func(tx *dbconnect.Tx) error {
		objects, last, more = nil, 0, false
		rows, err := computer.ListPendingRequests(ctx, tx, ws, after, limit+1)
		if err != nil {
			return err
		}
		more = len(rows) > limit
		rows = rows[:min(len(rows), limit)]
		for _, row := range rows {
			objects = append(objects, row.Object())
		}
		if len(rows) > 0 {
			last = rows[len(rows)-1].StorageSequence
		}
		return nil
	})
	return
}

type ClaimEnd struct {
	Request computer.Request
	Revoked string
	Ended   bool
	Failed  computer.Ended
}

func (s *Store) ReleaseRequest(ctx context.Context, ws workspace.ID, requestID string) (ClaimEnd, error) {
	return s.endClaim(ctx, ws, "computer_hub.instance_requests_release", requestID, computer.RequestPending, func(tx *dbconnect.Tx, locks hubflow.SessionLocks, _ *ClaimEnd) (string, error) {
		return hubflow.ReturnRequestToPending(ctx, tx, ws, requestID, locks)
	})
}

func (s *Store) FailRequest(ctx context.Context, ws workspace.ID, requestID string) (ClaimEnd, error) {
	return s.endClaim(ctx, ws, "computer_hub.instance_requests_fail", requestID, computer.RequestFailed, func(tx *dbconnect.Tx, locks hubflow.SessionLocks, result *ClaimEnd) (string, error) {
		var err error
		result.Failed, err = hubflow.FailRequest(ctx, tx, ws, requestID, false, locks)
		return result.Failed.Revoked, err
	})
}

func (s *Store) endClaim(ctx context.Context, ws workspace.ID, operation, requestID, unchanged string, end func(*dbconnect.Tx, hubflow.SessionLocks, *ClaimEnd) (string, error)) (ClaimEnd, error) {
	var result ClaimEnd
	err := hubflow.RetryLockSetChange(func() error {
		return s.Database.WithWorkspaceTx(ctx, string(ws), operation, func(tx *dbconnect.Tx) error {
			result = ClaimEnd{}
			current, locks, err := hubflow.LockRequest(ctx, tx, ws, requestID)
			if err != nil {
				return err
			}
			switch current.State {
			case unchanged:
				result.Request = current
				return nil
			case computer.RequestClaimed:
			default:
				return &computer.RequestNotClaimedError{}
			}
			if result.Revoked, err = end(tx, locks, &result); err != nil {
				return err
			}
			result.Ended = true
			result.Request, err = computer.ReadRequest(ctx, tx, ws, requestID)
			return err
		})
	})
	return result, err
}

type InstructionPass struct {
	Ended        bool
	Disconnect   protocol.ErrorCode
	Moved        bool
	Accepted     bool
	Raised       bool
	Bound        int64
	Writable     bool
	UpTo         int64
	Renewals     []string
	Instructions []instance.Instruction
	Resent       []protocol.DriveChangedPayload
	Marked       []MarkedInstruction
}

type MarkedInstruction struct {
	MessageID string
	First     bool
	Queued    time.Duration
}

func (s *Store) InstructionPass(ctx context.Context, ws workspace.ID, connectionID string, streamCount, bound int64, all, resend bool, unmarked []string) (pass InstructionPass, err error) {
	err = s.Database.WithWorkspaceTx(ctx, string(ws), "computer_hub.instruction_write", func(tx *dbconnect.Tx) error {
		pass = InstructionPass{Bound: bound}
		connection, current, credential, err := shareRows(ctx, tx, ws, connectionID)
		if err != nil {
			return err
		}
		if connection.EndedAt != nil {
			pass.Ended = true
			pass.Disconnect, _ = disconnectCode(connection)
			return nil
		}
		if connection.HubReplica != s.Replica || connection.StreamCount != streamCount {
			pass.Moved = true
			return nil
		}
		if connection.CredentialID != credential.ID {
			return errCredentialMoved
		}
		if all {
			pass.Bound = max(bound, connection.LastIssueSeq)
			pass.Raised = true
		}
		pass.Accepted = connection.ReadyAcceptedAt != nil
		now, err := instance.Now(ctx, tx)
		if err != nil || !writable(connection, current, credential, now) {
			return err
		}
		pass.Writable = true
		if pass.Renewals, err = instance.PendingRenewals(ctx, tx, ws, connection.InstanceID, connectionID, now); err != nil {
			return err
		}
		pass.UpTo = pass.Bound
		if connection.FirstSessionReportAt == nil {
			pass.UpTo = min(pass.UpTo, instance.SessionInstructionCap)
		}
		if pass.Instructions, err = instance.UnreportedInstructions(ctx, tx, ws, connectionID, pass.UpTo); err != nil {
			return err
		}
		if resend {
			if pass.Resent, err = ResentDrives(ctx, tx, ws, connection); err != nil {
				return err
			}
		}
		for _, messageID := range unmarked {
			first, queued, err := instance.MarkWritten(ctx, tx, ws, connectionID, messageID)
			if err != nil {
				return err
			}
			pass.Marked = append(pass.Marked, MarkedInstruction{MessageID: messageID, First: first, Queued: queued})
		}
		return nil
	})
	return
}
