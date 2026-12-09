package hubstore

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/tetral-ai/tetral/internal/computer"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/drive"
	"github.com/tetral-ai/tetral/internal/httpapi"
	"github.com/tetral-ai/tetral/internal/hubflow"
	"github.com/tetral-ai/tetral/internal/instance"
	"github.com/tetral-ai/tetral/internal/protocol"
	"github.com/tetral-ai/tetral/internal/workspace"
)

func RetryAfterMS(leaseExpiresAt, now time.Time) int64 {
	return int64((leaseExpiresAt.Sub(now) + time.Millisecond - 1) / time.Millisecond)
}

// ReadyOutcome is what a ready did: accepted or refused for the first time,
// or nothing new (a replay).
type ReadyOutcome int

const (
	ReadyReplayed ReadyOutcome = iota
	readyAccepted
	ReadyRefused
)

// ReadyAnswer is the answer the connection's recorded ready got.
func ReadyAnswer(connection instance.Connection) ClientAnswer {
	if connection.ReadyValidForMS != nil {
		return grantAcknowledge(connection.ID, *connection.ReadyMessageID, *connection.ReadyValidForMS)
	}
	return ErrorAnswer(protocol.ErrorCode(*connection.RefusedCode), *connection.RefusedMessage)
}

// ResentDrives is drive.changed with the last_seq of every live drive with a
// commit in the drive sets of connection's prepared or closing bindings, when
// its ready declared drives.mount.
func ResentDrives(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, connection instance.Connection) ([]protocol.DriveChangedPayload, error) {
	capabilities, err := protocol.DecodeCapabilities(connection.Capabilities)
	if err != nil || !capabilities.Drives.Mount {
		return nil, nil
	}
	drives, err := computer.ConnectionDrives(ctx, tx, ws, connection.ID)
	if err != nil {
		return nil, err
	}
	return drive.LastSeqs(ctx, tx, ws, drives)
}

func disconnectCode(connection instance.Connection) (protocol.ErrorCode, bool) {
	switch *connection.EndCause {
	case instance.EndRevoked:
		return protocol.ErrorCredentialRevoked, true
	case instance.EndDeregistered:
		return protocol.ErrorInstanceUnavailable, true
	default:
		return "", false
	}
}

var errCredentialMoved = errors.New("computer-hub: the connection's credential changed during the transaction")

func shareRows(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, connectionID string) (instance.Connection, instance.Instance, instance.Credential, error) {
	unlocked, err := instance.ReadConnection(ctx, tx, ws, connectionID)
	if err != nil {
		return instance.Connection{}, instance.Instance{}, instance.Credential{}, err
	}
	current, err := instance.ShareInstance(ctx, tx, ws, unlocked.InstanceID)
	if err != nil {
		return instance.Connection{}, instance.Instance{}, instance.Credential{}, err
	}
	credential, err := instance.ShareCredential(ctx, tx, ws, unlocked.InstanceID, unlocked.CredentialID)
	if err != nil {
		return instance.Connection{}, instance.Instance{}, instance.Credential{}, err
	}
	connection, err := instance.ShareConnection(ctx, tx, ws, connectionID)
	return connection, current, credential, err
}

func writable(connection instance.Connection, current instance.Instance, credential instance.Credential, now time.Time) bool {
	if !connection.Live(now) || connection.ReadyAcceptedAt == nil || current.RegistrationState == instance.RegistrationDeregistered {
		return false
	}
	switch instance.CredentialState(credential, now) {
	case instance.CredentialRevoked, instance.CredentialExpired:
		return false
	}
	return true
}

const maxInstanceNameLength = 256

// Issuance is the result of an issuing request: created unless it is a
// replay, answered with status. key is nil on a replay and for a stream
// delivery; object is the instance object of an instance creation, and live
// the credential of the instance's live connection.
type Issuance struct {
	Instance   instance.Instance
	Object     instance.InstanceObject
	Credential instance.Credential
	Key        *instance.ConnectionKey
	Live       string
	Now        time.Time
	Created    bool
	Status     int
}

func (i Issuance) CredentialObject() instance.IssuedCredentialObject {
	object := instance.IssuedCredentialObject{CredentialObject: instance.CredentialObjectOf(i.Credential, i.Live, i.Now)}
	if i.Key != nil {
		plaintext := i.Key.Reveal()
		object.ConnectionKey = &plaintext
	}
	return object
}

// replay answers a request whose idempotency record exists: an equal
// fingerprint returns the current objects of the recorded identities without
// a key, any other request IdempotencyConflictError.
func (s *Store) replay(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, scope instance.IdempotencyScope, fingerprint [32]byte, canonical bool) (Issuance, bool, error) {
	record, found, err := instance.FindIdempotencyRecord(ctx, tx, ws, scope)
	if err != nil || !found {
		return Issuance{}, false, err
	}
	if !canonical || record.Fingerprint != fingerprint {
		return Issuance{}, true, &instance.IdempotencyConflictError{}
	}
	current, err := instance.ReadInstance(ctx, tx, ws, record.InstanceID)
	if err != nil {
		return Issuance{}, true, err
	}
	credential, err := instance.ReadCredential(ctx, tx, ws, record.CredentialID)
	if err != nil {
		return Issuance{}, true, err
	}
	now, err := instance.Now(ctx, tx)
	if err != nil {
		return Issuance{}, true, err
	}
	object, err := instance.ReadObject(ctx, tx, ws, current, s.RecommendedCLIVersion, now)
	if err != nil {
		return Issuance{}, true, err
	}
	live, err := instance.LiveCredentialID(ctx, tx, ws, current.ID, now)
	return Issuance{Instance: current, Object: object, Credential: credential, Live: live, Now: now, Status: record.Status}, true, err
}

// idempotentTx runs fn in one transaction and runs it once more when a
// concurrent identical request committed the same idempotency record first;
// the second run finds that record.
func (s *Store) idempotentTx(ctx context.Context, ws workspace.ID, operation string, fn func(*dbconnect.Tx) error) error {
	err := s.Database.WithWorkspaceTx(ctx, string(ws), operation, fn)
	if instance.IsIdempotencyRace(err) {
		err = s.Database.WithWorkspaceTx(ctx, string(ws), operation, fn)
	}
	return err
}

func (s *Store) expiryError() error {
	return &httpapi.ValidationError{Message: "expires_at must be an RFC 3339 UTC time after Issuance and at most " + s.MaxCredentialLifetime.String() + " after it"}
}

func invalidBody() error {
	return &httpapi.ValidationError{Message: "request body must be one JSON object without repeated keys"}
}

// DecodeObject decodes a request body that Fingerprint accepted into its
// members and refuses any member outside allowed.
func DecodeObject(body []byte, allowed ...string) (map[string]json.RawMessage, error) {
	return decodeObjectField(body, "request body", allowed...)
}

func decodeObjectField(raw json.RawMessage, name string, allowed ...string) (map[string]json.RawMessage, error) {
	if trimmed := bytes.TrimSpace(raw); len(trimmed) == 0 || trimmed[0] != '{' {
		return nil, &httpapi.ValidationError{Message: name + " must be an object"}
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return nil, &httpapi.ValidationError{Message: name + " must be an object"}
	}
	for field := range fields {
		known := false
		for _, candidate := range allowed {
			known = known || field == candidate
		}
		if !known {
			return nil, &httpapi.ValidationError{Message: name + " has an unknown field " + strconv.Quote(field)}
		}
	}
	return fields, nil
}

func instanceName(raw json.RawMessage) (string, error) {
	var name string
	if len(raw) == 0 || raw[0] != '"' || json.Unmarshal(raw, &name) != nil {
		return "", &httpapi.ValidationError{Message: "name must be a string of 1 to 256 characters"}
	}
	if count := utf8.RuneCountInString(name); count < 1 || count > maxInstanceNameLength {
		return "", &httpapi.ValidationError{Message: "name must be a string of 1 to 256 characters"}
	}
	return name, nil
}

func instanceIsolation(raw json.RawMessage) (string, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return instance.IsolationSandboxed, nil
	}
	var isolation string
	if raw[0] != '"' || json.Unmarshal(raw, &isolation) != nil ||
		(isolation != instance.IsolationSandboxed && isolation != instance.IsolationPermissive) {
		return "", &httpapi.ValidationError{Message: `isolation must be "sandboxed" or "permissive"`}
	}
	return isolation, nil
}

// requestedExpiry reads expires_at: absent is nil; present must be an
// RFC 3339 time in UTC (ending in Z).
func requestedExpiry(fields map[string]json.RawMessage) (*time.Time, error) {
	raw, present := fields["expires_at"]
	if !present {
		return nil, nil
	}
	var text string
	// time.Parse also takes a comma before the fraction, which RFC 3339 does
	// not allow.
	if len(raw) == 0 || raw[0] != '"' || json.Unmarshal(raw, &text) != nil || !strings.HasSuffix(text, "Z") || strings.Contains(text, ",") {
		return nil, &httpapi.ValidationError{Message: "expires_at must be an RFC 3339 UTC time"}
	}
	at, err := time.Parse(time.RFC3339Nano, text)
	if err != nil {
		return nil, &httpapi.ValidationError{Message: "expires_at must be an RFC 3339 UTC time"}
	}
	return &at, nil
}

func credentialDelivery(fields map[string]json.RawMessage) (string, error) {
	raw, present := fields["delivery"]
	if !present {
		return instance.DeliveryStream, nil
	}
	var delivery string
	if len(raw) == 0 || raw[0] != '"' || json.Unmarshal(raw, &delivery) != nil || (delivery != instance.DeliveryStream && delivery != instance.DeliveryResponse) {
		return "", &httpapi.ValidationError{Message: "delivery must be stream or response"}
	}
	return delivery, nil
}

// ClientFailure is a refusal with its code of the client error table and,
// for previous_connection_active, its retry_after_ms. commit marks a refusal
// whose transaction keeps what it wrote (clientTx).
type ClientFailure struct {
	Code         protocol.ErrorCode
	Message      string
	RetryAfterMS protocol.Optional[int64]
	Commit       bool
}

func (f *ClientFailure) Error() string { return string(f.Code) + ": " + f.Message }

func Refuse(code protocol.ErrorCode, message string) error {
	return &ClientFailure{Code: code, Message: message}
}

func refuseRetryAfter(code protocol.ErrorCode, message string, RetryAfterMS int64) error {
	return &ClientFailure{Code: code, Message: message, RetryAfterMS: protocol.Some(RetryAfterMS)}
}

// clientTx runs fn in one transaction of the request's Workspace. A refusal
// fn returns rolls back what it wrote, except a refusal marked commit, which
// commits it before the refusal is answered. A transaction that Authorize
// ends with errReuseRaced runs once more, and one that ends with
// hubflow.LockSetChangedError again up to three times
// (hubflow.RetryLockSetChange).
func (s *Store) clientTx(ctx context.Context, ws workspace.ID, operation string, fn func(*dbconnect.Tx) error) error {
	return hubflow.RetryLockSetChange(func() error {
		err := s.clientTxOnce(ctx, ws, operation, fn)
		if errors.Is(err, errReuseRaced) {
			err = s.clientTxOnce(ctx, ws, operation, fn)
		}
		return err
	})
}

func (s *Store) clientTxOnce(ctx context.Context, ws workspace.ID, operation string, fn func(*dbconnect.Tx) error) error {
	var kept error
	err := s.Database.WithWorkspaceTx(ctx, string(ws), operation, func(tx *dbconnect.Tx) error {
		kept = nil
		err := fn(tx)
		var failure *ClientFailure
		if errors.As(err, &failure) && failure.Commit {
			kept = err
			return nil
		}
		return err
	})
	if err != nil {
		return err
	}
	return kept
}

// ClientAnswer is the status and exact body of a client route's answer, as
// sent and as a replay sends it again.
type ClientAnswer struct {
	Status int
	Body   []byte
}

func acknowledge(connectionID, messageID string) ClientAnswer {
	return ClientAnswer{Status: http.StatusOK, Body: protocol.Encode(protocol.Acknowledgement{ConnectionID: connectionID, MessageID: messageID})}
}

func grantAcknowledge(connectionID, messageID string, validForMS int64) ClientAnswer {
	return ClientAnswer{Status: http.StatusOK, Body: protocol.Encode(protocol.GrantAcknowledgement{ConnectionID: connectionID, MessageID: messageID, ValidForMS: validForMS})}
}

func ErrorAnswer(code protocol.ErrorCode, message string) ClientAnswer {
	return ClientAnswer{Status: protocol.ClientErrors[code], Body: protocol.Encode(protocol.ErrorBody{Code: code, Message: message})}
}

// ClientIdentity is the instance and credential a connection key principal
// names.
type ClientIdentity struct {
	Workspace    workspace.ID
	InstanceID   string
	CredentialID string
}

// Authority is what the Authority check read: the principal's credential and
// the database clock of the request's transaction.
type Authority struct {
	Credential instance.Credential
	Now        time.Time
}

// errReuseRaced is an activation that revoked the principal's credential
// after Authorize's unlocked read: the instance row it locked FOR SHARE
// cannot take the reuse record, and the transaction runs again, whose read
// sees the revocation.
var errReuseRaced = errors.New("computer-hub: an activation revoked the credential during the Authority check")

// Authorize locks the principal's instance and credential and refuses a
// deregistered instance (403 instance_unavailable), then a revoked
// (401 credential_revoked), expired (401 credential_expired) or pending
// (401 credential_invalid) credential. An unlocked read of the credential
// first chooses the lock modes. The instance row is locked FOR NO KEY
// UPDATE when updatesInstance is set (a ready, which sets its cli_version,
// and a disconnect, a closed session-status report or an events request
// that ends an expired connection, which refresh its unused) or the
// credential was revoked by an activation, whose use the request's
// transaction records as the instance's credential reuse and whose refusal
// commits it; otherwise FOR SHARE. With activating, the events request that
// may activate it, a pending credential passes, locked FOR UPDATE for its
// activation. With fetching, the credential a fetch names, an unlocked read
// of it decides: a pending one is locked FOR UPDATE before an active
// principal's, the order of its activation. Any other is left unlocked,
// since it never becomes pending again and the fetch writes only a pending
// one; so is any credential a fetch by a principal that is not active
// names, which is refused, so that no transaction locks two pending
// credentials, as an expired renewal and a later one are.
func Authorize(ctx context.Context, tx *dbconnect.Tx, id ClientIdentity, activating, updatesInstance bool, fetching string) (Authority, error) {
	unknown := Refuse(protocol.ErrorCredentialInvalid, "the connection key does not authenticate this request")
	peek, err := instance.ReadInstanceCredential(ctx, tx, id.Workspace, id.InstanceID, id.CredentialID)
	if err != nil && !errors.Is(err, instance.ErrNotFound) {
		return Authority{}, err
	}
	reused := err == nil && revokedByActivation(peek)
	lockInstance := instance.ShareInstance
	if updatesInstance || reused {
		lockInstance = instance.LockInstanceNoKeyUpdate
	}
	current, err := lockInstance(ctx, tx, id.Workspace, id.InstanceID)
	if errors.Is(err, instance.ErrNotFound) {
		return Authority{}, unknown
	}
	if err != nil {
		return Authority{}, err
	}
	if fetching != "" && fetching != id.CredentialID {
		named, err := instance.ReadInstanceCredential(ctx, tx, id.Workspace, id.InstanceID, fetching)
		if err != nil && !errors.Is(err, instance.ErrNotFound) {
			return Authority{}, err
		}
		if err == nil && named.State == instance.CredentialPending && peek.State == instance.CredentialActive {
			if _, err := instance.LockCredential(ctx, tx, id.Workspace, id.InstanceID, fetching); err != nil && !errors.Is(err, instance.ErrNotFound) {
				return Authority{}, err
			}
		}
	}
	lockCredential := instance.ShareCredential
	if activating && peek.State == instance.CredentialPending {
		lockCredential = instance.LockCredential
	}
	credential, err := lockCredential(ctx, tx, id.Workspace, id.InstanceID, id.CredentialID)
	if errors.Is(err, instance.ErrNotFound) {
		return Authority{}, unknown
	}
	if err != nil {
		return Authority{}, err
	}
	now, err := instance.Now(ctx, tx)
	if err != nil {
		return Authority{}, err
	}
	if current.RegistrationState == instance.RegistrationDeregistered {
		return Authority{}, Refuse(protocol.ErrorInstanceUnavailable, "the instance is deregistered")
	}
	switch instance.CredentialState(credential, now) {
	case instance.CredentialRevoked:
		failure := &ClientFailure{Code: protocol.ErrorCredentialRevoked, Message: "the credential has been revoked"}
		if revokedByActivation(credential) {
			if !updatesInstance && !reused {
				return Authority{}, errReuseRaced
			}
			if err := instance.RecordCredentialReuse(ctx, tx, id.Workspace, id.InstanceID, credential.ID); err != nil {
				return Authority{}, err
			}
			failure.Commit = true
		}
		return Authority{}, failure
	case instance.CredentialExpired:
		return Authority{}, Refuse(protocol.ErrorCredentialExpired, "the credential has expired")
	case instance.CredentialPending:
		if !activating {
			return Authority{}, Refuse(protocol.ErrorCredentialInvalid, "the credential is not active")
		}
	}
	return Authority{Credential: credential, Now: now}, nil
}

func revokedByActivation(credential instance.Credential) bool {
	return credential.RevokedAt != nil && credential.RevocationCause != nil && *credential.RevocationCause == instance.CausePendingActivation
}

// LockGrantedConnection locks the instance's live connection connectionID
// FOR UPDATE for a ready or heartbeat, whose grant is capped by the
// connection's credential, and returns that credential. The connection is
// read without a lock first; when its credential is not the principal's,
// which Authorize locked, that credential is locked FOR SHARE before the
// connection. A credential_id changed in between fails the request
// (errCredentialMoved): only an activation changes it, and the credential
// limit leaves no room for a renewal beside a principal that is not the
// connection's credential.
func LockGrantedConnection(ctx context.Context, tx *dbconnect.Tx, id ClientIdentity, granted Authority, connectionID string) (instance.Connection, instance.Credential, error) {
	credential := granted.Credential
	unlocked, err := instance.ReadConnection(ctx, tx, id.Workspace, connectionID)
	if err != nil && !errors.Is(err, instance.ErrNotFound) {
		return instance.Connection{}, instance.Credential{}, err
	}
	if err == nil && unlocked.InstanceID == id.InstanceID && unlocked.CredentialID != credential.ID {
		if credential, err = instance.ShareCredential(ctx, tx, id.Workspace, id.InstanceID, unlocked.CredentialID); err != nil {
			return instance.Connection{}, instance.Credential{}, err
		}
	}
	connection, err := instance.LockLiveConnection(ctx, tx, id.Workspace, id.InstanceID, connectionID, granted.Now, true)
	if err != nil {
		return instance.Connection{}, instance.Credential{}, err
	}
	if connection.CredentialID != credential.ID {
		return instance.Connection{}, instance.Credential{}, errCredentialMoved
	}
	return connection, credential, nil
}

// grantFor returns the lease a grant at now gives under credential's expiry,
// refusing 401 credential_expired when no positive grant remains.
func grantFor(credential instance.Credential, now time.Time) (time.Time, int64, error) {
	leaseExpiresAt, validForMS, ok := instance.Grant(now, credential.ExpiresAt)
	if !ok {
		return time.Time{}, 0, Refuse(protocol.ErrorCredentialExpired, "no lease grant remains before the credential expires")
	}
	return leaseExpiresAt, validForMS, nil
}

// ReplayOf checks messageID against the connection's replay records: found
// with an equal fingerprint on route is a replay, the same message_id with
// another fingerprint or on another route answers 409 message_conflict.
func ReplayOf(ctx context.Context, tx *dbconnect.Tx, connection instance.Connection, route, messageID string, fingerprint [sha256.Size]byte) (instance.LedgerEntry, bool, error) {
	entry, found, err := instance.FindUpstreamMessage(ctx, tx, connection.WorkspaceID, connection, messageID)
	if err != nil || !found {
		return instance.LedgerEntry{}, false, err
	}
	if entry.Route != route || entry.Fingerprint != fingerprint {
		return instance.LedgerEntry{}, false, Refuse(protocol.ErrorMessageConflict, "the message_id was used on this connection with different content")
	}
	return entry, true, nil
}

type Store struct {
	Database              *dbconnect.Client
	Replica               string
	MinCLIVersion         string
	MaxCredentialLifetime time.Duration
	RecommendedCLIVersion string
}

// TransferRequest is what checkTransfer checks: the request's drive,
// connection and binding, whether it writes, and its shape failure, or the
// 413 of a commit body past its bound, which it answers once Authorize
// passes.
type TransferRequest struct {
	DriveID      string
	ConnectionID string
	BindingID    string
	Write        bool
	Refusal      error
}

func ReportOf(status protocol.SessionStatus) computer.Report {
	if status.Status == "failed" {
		return computer.Report{Error: status.Error.Value}
	}
	return computer.Report{Prepared: true, CWD: status.Cwd.Value, DriveMountFailures: status.DriveMountFailures.Value}
}
