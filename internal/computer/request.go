package computer

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/id"
	"github.com/tetral-ai/tetral/internal/instance"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/workspace"
)

const (
	RequestNew  = "new"
	RequestWake = "wake"
)

const (
	RequestPending   = "pending"
	RequestClaimed   = "claimed"
	RequestFulfilled = "fulfilled"
	RequestFailed    = "failed"
	RequestExpired   = "expired"
)

const RequestEventChannel = "tetral_hub_instance_requests"

const (
	RequestEventCreated = "created"
	RequestEventClaimed = "claimed"
	RequestEventPending = "pending"
	RequestEventExpired = "expired"
)

type RequestNotice struct {
	WorkspaceID string `json:"workspace_id"`
	RequestID   string `json:"request_id"`
	Event       string `json:"event"`
}

type RequestAlreadyClaimedError struct{}

func (*RequestAlreadyClaimedError) Error() string { return "the request is claimed by another worker" }

type RequestNotPendingError struct{}

func (*RequestNotPendingError) Error() string { return "the request is not pending" }

type RequestNotClaimedError struct{}

func (*RequestNotClaimedError) Error() string { return "the request is not claimed" }

type Request struct {
	ID                string
	SessionID         string
	ComputerID        string
	Kind              string
	InstanceID        *string
	State             string
	WorkerID          *string
	ClaimCredentialID *string
	CreatedAt         time.Time
	ClaimedAt         *time.Time
	FirstClaimedAt    *time.Time
	PendingSince      time.Time
	StorageSequence   int64
}

type RequestObject struct {
	ID         string  `json:"id"`
	SessionID  string  `json:"session_id"`
	ComputerID string  `json:"computer_id"`
	Kind       string  `json:"kind"`
	InstanceID *string `json:"instance_id"`
	State      string  `json:"state"`
	WorkerID   *string `json:"worker_id"`
	CreatedAt  string  `json:"created_at"`
	ClaimedAt  *string `json:"claimed_at"`
}

func (r Request) Object() RequestObject {
	object := RequestObject{ID: r.ID, SessionID: r.SessionID, ComputerID: r.ComputerID, Kind: r.Kind, InstanceID: r.InstanceID, State: r.State, WorkerID: r.WorkerID,
		CreatedAt: instance.FormatTime(r.CreatedAt)}
	if r.ClaimedAt != nil {
		claimedAt := instance.FormatTime(*r.ClaimedAt)
		object.ClaimedAt = &claimedAt
	}
	return object
}

const requestColumns = `id,session_id,computer_id,kind,instance_id,state,worker_id,claim_credential_id,created_at,claimed_at,first_claimed_at,pending_since,storage_sequence`

func EnsureRequest(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, sessionID, computerID string) (Request, bool, error) {
	var kind, association string
	var currentInstanceID sql.NullString
	err := tx.QueryRow(ctx, `SELECT kind,current_instance_id,association_state FROM computers WHERE workspace_id=$1 AND session_id=$2 AND id=$3`,
		string(ws), sessionID, computerID).Scan(&kind, &currentInstanceID, &association)
	if errors.Is(err, sql.ErrNoRows) {
		return Request{}, false, ErrNotFound
	}
	if err != nil {
		return Request{}, false, err
	}
	if kind != KindEphemeral || association != Attached {
		return Request{}, false, &InvalidError{Message: "only an attached ephemeral computer gets a request"}
	}
	requestKind := RequestNew
	if currentInstanceID.Valid {
		requestKind = RequestWake
	}
	var requestID string
	err = tx.QueryRow(ctx, `INSERT INTO computer_requests (workspace_id,id,session_id,computer_id,kind,instance_id,state,pending_since)
		VALUES ($1,$2,$3,$4,$5,$6,'pending',clock_timestamp())
		ON CONFLICT (workspace_id,computer_id) WHERE state IN ('pending','claimed') DO NOTHING RETURNING id`,
		string(ws), id.New("ireq_"), sessionID, computerID, requestKind, currentInstanceID).Scan(&requestID)
	if errors.Is(err, sql.ErrNoRows) {
		request, err := scanRequest(tx.QueryRow(ctx, `SELECT `+requestColumns+` FROM computer_requests
			WHERE workspace_id=$1 AND computer_id=$2 AND state IN ('pending','claimed')`, string(ws), computerID))
		return request, false, err
	}
	if err != nil {
		return Request{}, false, err
	}
	if err := notifyRequest(ctx, tx, ws, requestID, RequestEventCreated); err != nil {
		return Request{}, false, err
	}
	request, err := ReadRequest(ctx, tx, ws, requestID)
	return request, err == nil, err
}

func ReadRequest(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, requestID string) (Request, error) {
	return scanRequest(tx.QueryRow(ctx, `SELECT `+requestColumns+` FROM computer_requests WHERE workspace_id=$1 AND id=$2`, string(ws), requestID))
}

func ListPendingRequests(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, after int64, limit int) ([]Request, error) {
	rows, err := tx.Query(ctx, `SELECT `+requestColumns+` FROM computer_requests
		WHERE workspace_id=$1 AND state='pending' AND storage_sequence>$2 ORDER BY storage_sequence LIMIT $3`,
		string(ws), after, limit)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var requests []Request
	for rows.Next() {
		request, err := scanRequest(rows)
		if err != nil {
			return nil, err
		}
		requests = append(requests, request)
	}
	return requests, rows.Err()
}

func OpenWakeRequests(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, instanceID string) ([]Request, error) {
	rows, err := tx.Query(ctx, `SELECT `+requestColumns+` FROM computer_requests
		WHERE workspace_id=$1 AND instance_id=$2 AND kind='wake' AND state IN ('pending','claimed') ORDER BY storage_sequence`, string(ws), instanceID)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var requests []Request
	for rows.Next() {
		request, err := scanRequest(rows)
		if err != nil {
			return nil, err
		}
		requests = append(requests, request)
	}
	return requests, rows.Err()
}

type Claim struct {
	Request          Request
	Credential       instance.Credential
	Key              *instance.ConnectionKey
	WorkingDirectory string
	Networking       json.RawMessage
	Revoked          []string
	First            bool
}

func ClaimRequest(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, requestID, workerID string, maxLifetime time.Duration) (Claim, error) {
	read, err := ReadRequest(ctx, tx, ws, requestID)
	if err != nil {
		return Claim{}, err
	}
	if read.Kind == RequestWake {
		if _, err := instance.LockInstance(ctx, tx, ws, *read.InstanceID); err != nil {
			return Claim{}, err
		}
	}
	request, err := lockRequest(ctx, tx, ws, requestID)
	if err != nil {
		return Claim{}, err
	}
	switch request.State {
	case RequestClaimed:
		if *request.WorkerID != workerID {
			return Claim{}, &RequestAlreadyClaimedError{}
		}
		credential, err := instance.ReadCredential(ctx, tx, ws, *request.ClaimCredentialID)
		if err != nil {
			return Claim{}, err
		}
		claim := Claim{Request: request, Credential: credential}
		claim.WorkingDirectory, claim.Networking, err = machineSettings(ctx, tx, ws, request)
		return claim, err
	case RequestPending:
	default:
		return Claim{}, &RequestNotPendingError{}
	}
	now, err := instance.Now(ctx, tx)
	if err != nil {
		return Claim{}, err
	}
	expiresAt := now.Add(maxLifetime)
	var claim Claim
	if claim.WorkingDirectory, claim.Networking, err = machineSettings(ctx, tx, ws, request); err != nil {
		return Claim{}, err
	}
	var instanceID string
	if request.Kind == RequestNew {
		created, err := instance.CreateEphemeralInstance(ctx, tx, ws, request.ComputerID, request.SessionID)
		if err != nil {
			return Claim{}, err
		}
		instanceID = created.ID
		credential, key, err := instance.IssueClaimCredential(ctx, tx, ws, instanceID, instance.CredentialActive, now, expiresAt)
		if err != nil {
			return Claim{}, err
		}
		claim.Credential, claim.Key = credential, &key
	} else {
		instanceID = *request.InstanceID
		if _, err := instance.LockInstance(ctx, tx, ws, instanceID); err != nil {
			return Claim{}, err
		}
		if claim.Revoked, err = instance.RevokePendingCredentials(ctx, tx, ws, instanceID, instance.CauseRequestEnded, now); err != nil {
			return Claim{}, err
		}
		credential, key, err := instance.IssueClaimCredential(ctx, tx, ws, instanceID, instance.CredentialPending, now, expiresAt)
		if err != nil {
			return Claim{}, err
		}
		claim.Credential, claim.Key = credential, &key
	}
	if _, err := tx.Exec(ctx, `UPDATE computer_requests SET state='claimed',worker_id=$3,claimed_at=$4,first_claimed_at=COALESCE(first_claimed_at,$4),
		instance_id=$5,claim_credential_id=$6 WHERE workspace_id=$1 AND id=$2`, string(ws), requestID, workerID, now, instanceID, claim.Credential.ID); err != nil {
		return Claim{}, err
	}
	claim.First = request.FirstClaimedAt == nil
	if err := RefreshUnused(ctx, tx, ws, instanceID); err != nil {
		return Claim{}, err
	}
	if err := notifyRequest(ctx, tx, ws, requestID, RequestEventClaimed); err != nil {
		return Claim{}, err
	}
	claim.Request, err = ReadRequest(ctx, tx, ws, requestID)
	return claim, err
}

func ReturnToPending(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, requestID string) (string, error) {
	request, err := lockRequest(ctx, tx, ws, requestID)
	if err != nil || request.State != RequestClaimed {
		return "", err
	}
	return returnToPending(ctx, tx, ws, request)
}

func ReturnTimedOutClaim(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, requestID string, claimedBefore time.Time) (string, bool, error) {
	request, err := lockRequest(ctx, tx, ws, requestID)
	if err != nil || request.State != RequestClaimed || !request.ClaimedAt.Before(claimedBefore) {
		return "", false, err
	}
	revoked, err := returnToPending(ctx, tx, ws, request)
	return revoked, err == nil, err
}

func returnToPending(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, request Request) (string, error) {
	requestID := request.ID
	now, err := instance.Now(ctx, tx)
	if err != nil {
		return "", err
	}
	if _, err := tx.Exec(ctx, `UPDATE computer_requests SET state='pending',pending_since=$3 WHERE workspace_id=$1 AND id=$2`, string(ws), requestID, now); err != nil {
		return "", err
	}
	revoked := ""
	if request.Kind == RequestNew {
		if revoked, err = retireClaim(ctx, tx, ws, request, instance.CauseNewClaimReturned, now); err != nil {
			return "", err
		}
	} else if err := RefreshUnused(ctx, tx, ws, *request.InstanceID); err != nil {
		return "", err
	}
	return revoked, notifyRequest(ctx, tx, ws, requestID, RequestEventPending)
}

type Ended struct {
	Request   Request
	At        time.Time
	StartKind string
	Revoked   string
}

func Fail(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, requestID string, fromPending bool) (Ended, error) {
	request, err := lockRequest(ctx, tx, ws, requestID)
	if err != nil {
		return Ended{}, err
	}
	if request.State != RequestClaimed && (!fromPending || request.State != RequestPending || request.Kind != RequestWake) {
		return Ended{}, nil
	}
	ended, err := endRequest(ctx, tx, ws, request, RequestFailed)
	if err != nil {
		return Ended{}, err
	}
	if request.Kind == RequestNew {
		ended.Revoked, err = retireClaim(ctx, tx, ws, request, instance.CauseRequestEnded, ended.At)
		return ended, err
	}
	if err := RefreshUnused(ctx, tx, ws, *request.InstanceID); err != nil {
		return Ended{}, err
	}
	ended.Revoked, err = revokeUnusedWakeCredential(ctx, tx, ws, request, ended.At)
	return ended, err
}

func endRequest(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, request Request, state string) (Ended, error) {
	now, err := instance.Now(ctx, tx)
	if err != nil {
		return Ended{}, err
	}
	if _, err := tx.Exec(ctx, `UPDATE computer_requests SET state=$3 WHERE workspace_id=$1 AND id=$2`, string(ws), request.ID, state); err != nil {
		return Ended{}, err
	}
	var preparations int
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM computer_bindings WHERE workspace_id=$1 AND computer_id=$2 AND kind='prepare'`,
		string(ws), request.ComputerID).Scan(&preparations); err != nil {
		return Ended{}, err
	}
	if err := runtimecontrol.EndRequestWaitersTx(ctx, tx, ws, request.SessionID, request.ComputerID, request.ID, request.Kind); err != nil {
		return Ended{}, err
	}
	ended := Ended{Request: request, At: now, StartKind: "new"}
	ended.Request.State = state
	if preparations > 0 {
		ended.StartKind = "reloaded"
	}
	return ended, nil
}

func Expire(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, requestID string, pendingBefore time.Time) (Ended, error) {
	request, err := lockRequest(ctx, tx, ws, requestID)
	if err != nil || request.State != RequestPending || !request.PendingSince.Before(pendingBefore) {
		return Ended{}, err
	}
	ended, err := endRequest(ctx, tx, ws, request, RequestExpired)
	if err != nil {
		return Ended{}, err
	}
	if request.Kind == RequestWake {
		if ended.Revoked, err = revokeUnusedWakeCredential(ctx, tx, ws, request, ended.At); err != nil {
			return Ended{}, err
		}
	}
	return ended, notifyRequest(ctx, tx, ws, request.ID, RequestEventExpired)
}

func FulfilRequests(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, connection instance.Connection) ([]Request, error) {
	instanceID := connection.InstanceID
	rows, err := tx.Query(ctx, `UPDATE computer_requests SET state='fulfilled'
		WHERE workspace_id=$1 AND instance_id=$2 AND ((kind='new' AND state='claimed') OR (kind='wake' AND state IN ('pending','claimed')))
		RETURNING `+requestColumns, string(ws), instanceID)
	if err != nil {
		return nil, err
	}
	var requests []Request
	for rows.Next() {
		request, err := scanRequest(rows)
		if err != nil {
			_ = rows.Close()
			return nil, err
		}
		requests = append(requests, request)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, err
	}
	_ = rows.Close()
	if len(requests) == 0 {
		return nil, nil
	}
	for _, request := range requests {
		if request.Kind == RequestNew {
			if _, err := tx.Exec(ctx, `UPDATE computers SET current_instance_id=$4 WHERE workspace_id=$1 AND session_id=$2 AND id=$3`,
				string(ws), request.SessionID, request.ComputerID, instanceID); err != nil {
				return nil, err
			}
		}
		if err := runtimecontrol.AwaitPreparationTx(ctx, tx, ws, request.SessionID, request.ComputerID, request.ID, connection); err != nil {
			return nil, err
		}
	}
	if err := RefreshUnused(ctx, tx, ws, instanceID); err != nil {
		return nil, err
	}
	return requests, nil
}

func retireClaim(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, request Request, cause string, now time.Time) (string, error) {
	revoked, err := instance.RevokeClaimCredential(ctx, tx, ws, *request.InstanceID, *request.ClaimCredentialID, cause, false, now)
	if err != nil {
		return "", err
	}
	if err := RefreshUnused(ctx, tx, ws, *request.InstanceID); err != nil {
		return "", err
	}
	if !revoked {
		return "", nil
	}
	return *request.ClaimCredentialID, nil
}

func revokeUnusedWakeCredential(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, request Request, now time.Time) (string, error) {
	if request.ClaimCredentialID == nil {
		return "", nil
	}
	revoked, err := instance.RevokeClaimCredential(ctx, tx, ws, *request.InstanceID, *request.ClaimCredentialID, instance.CauseRequestEnded, true, now)
	if err != nil || !revoked {
		return "", err
	}
	return *request.ClaimCredentialID, nil
}

func machineSettings(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, request Request) (string, json.RawMessage, error) {
	var directory string
	var networking []byte
	if err := tx.QueryRow(ctx, `SELECT working_directory,networking FROM computers WHERE workspace_id=$1 AND session_id=$2 AND id=$3`,
		string(ws), request.SessionID, request.ComputerID).Scan(&directory, &networking); err != nil {
		return "", nil, err
	}
	return directory, json.RawMessage(networking), nil
}

func lockRequest(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, requestID string) (Request, error) {
	return scanRequest(tx.QueryRow(ctx, `SELECT `+requestColumns+` FROM computer_requests WHERE workspace_id=$1 AND id=$2 FOR UPDATE`, string(ws), requestID))
}

func notifyRequest(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, requestID, event string) error {
	payload, err := json.Marshal(RequestNotice{WorkspaceID: string(ws), RequestID: requestID, Event: event})
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `SELECT pg_notify($1,$2)`, RequestEventChannel, string(payload))
	return err
}

type rowScanner interface{ Scan(dest ...any) error }

func scanRequest(row rowScanner) (Request, error) {
	var request Request
	var instanceID, workerID, credentialID sql.NullString
	var claimedAt, firstClaimedAt sql.NullTime
	err := row.Scan(&request.ID, &request.SessionID, &request.ComputerID, &request.Kind, &instanceID, &request.State,
		&workerID, &credentialID, &request.CreatedAt, &claimedAt, &firstClaimedAt, &request.PendingSince, &request.StorageSequence)
	if errors.Is(err, sql.ErrNoRows) {
		return Request{}, ErrNotFound
	}
	if err != nil {
		return Request{}, err
	}
	if instanceID.Valid {
		request.InstanceID = &instanceID.String
	}
	if workerID.Valid {
		request.WorkerID = &workerID.String
	}
	if credentialID.Valid {
		request.ClaimCredentialID = &credentialID.String
	}
	if claimedAt.Valid {
		at := claimedAt.Time.UTC()
		request.ClaimedAt = &at
	}
	if firstClaimedAt.Valid {
		at := firstClaimedAt.Time.UTC()
		request.FirstClaimedAt = &at
	}
	request.CreatedAt, request.PendingSince = request.CreatedAt.UTC(), request.PendingSince.UTC()
	return request, nil
}

type RequestPressure struct {
	Queued              int64
	InProgress          int64
	OldestQueuedSeconds float64
}

func ReadRequestPressure(ctx context.Context, tx *dbconnect.Tx) (RequestPressure, error) {
	var value RequestPressure
	err := tx.QueryRow(ctx, `SELECT queued,in_progress,oldest_queued_seconds FROM public.tetral_computer_hub_request_pressure()`).
		Scan(&value.Queued, &value.InProgress, &value.OldestQueuedSeconds)
	return value, err
}

func LockRequest(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, requestID string) (Request, error) {
	return lockRequest(ctx, tx, ws, requestID)
}
