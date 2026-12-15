package instance

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/id"
	"github.com/tetral-ai/tetral/internal/workspace"
)

const CredentialLimit = 2

const (
	DeliveryStream   = "stream"
	DeliveryResponse = "response"
	DeliveryClaim    = "claim"
)

const CausePendingActivation = "pending_activation"

const (
	CauseNewClaimReturned = "new_claim_returned"
	CauseRequestEnded     = "request_ended"
)

type CredentialLimitError struct{}

func (*CredentialLimitError) Error() string {
	return "the instance already holds 2 credentials that are neither revoked nor expired"
}

type OfflineError struct{}

func (*OfflineError) Error() string { return "the instance has no online connection" }

func ResolveExpiry(issuedAt time.Time, requested *time.Time, maxLifetime time.Duration) (expiresAt time.Time, ok bool) {
	latest := issuedAt.Add(maxLifetime)
	if requested == nil {
		return latest, true
	}
	expiresAt = requested.UTC().Truncate(time.Microsecond)
	return expiresAt, expiresAt.After(issuedAt) && !expiresAt.After(latest)
}

func CheckCredentialLimit(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, instanceID string, now time.Time) error {
	if _, err := LockInstance(ctx, tx, ws, instanceID); err != nil {
		return err
	}
	var usable int
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM instance_credentials
		WHERE workspace_id=$1 AND instance_id=$2 AND state IN ('pending','active') AND expires_at>$3`, string(ws), instanceID, now).Scan(&usable); err != nil {
		return err
	}
	if usable >= CredentialLimit {
		return &CredentialLimitError{}
	}
	return nil
}

func IssueCredential(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, instanceID, state string, issuedAt, expiresAt time.Time) (Credential, ConnectionKey, error) {
	return issueKeyedCredential(ctx, tx, ws, instanceID, state, DeliveryResponse, issuedAt, expiresAt)
}

func IssueClaimCredential(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, instanceID, state string, issuedAt, expiresAt time.Time) (Credential, ConnectionKey, error) {
	return issueKeyedCredential(ctx, tx, ws, instanceID, state, DeliveryClaim, issuedAt, expiresAt)
}

func issueKeyedCredential(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, instanceID, state, delivery string, issuedAt, expiresAt time.Time) (Credential, ConnectionKey, error) {
	if err := CheckCredentialLimit(ctx, tx, ws, instanceID, issuedAt); err != nil {
		return Credential{}, ConnectionKey{}, err
	}
	key := GenerateKey()
	credential, err := scanCredential(tx.QueryRow(ctx, `INSERT INTO instance_credentials (workspace_id,instance_id,id,state,key_digest,issued_at,expires_at,delivery)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8) RETURNING `+credentialColumns, string(ws), instanceID, id.New("ccred_"), state, key.Digest(), issuedAt, expiresAt, delivery))
	if err != nil {
		return Credential{}, ConnectionKey{}, err
	}
	return credential, key, nil
}

func RevokePendingCredentials(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, instanceID, cause string, now time.Time) ([]string, error) {
	return credentialIDs(tx.Query(ctx, `UPDATE instance_credentials SET state='revoked',revoked_at=$3,revocation_cause=$4
		WHERE workspace_id=$1 AND instance_id=$2 AND state='pending' AND revoked_at IS NULL AND expires_at>$3 RETURNING id`, string(ws), instanceID, now, cause))
}

func RevokeClaimCredential(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, instanceID, credentialID, cause string, pendingOnly bool, now time.Time) (bool, error) {
	ids, err := credentialIDs(tx.Query(ctx, `UPDATE instance_credentials SET state='revoked',revoked_at=$4,revocation_cause=$5
		WHERE workspace_id=$1 AND instance_id=$2 AND id=$3 AND revoked_at IS NULL AND expires_at>$4 AND (NOT $6 OR state='pending') RETURNING id`,
		string(ws), instanceID, credentialID, now, cause, pendingOnly))
	return len(ids) > 0, err
}

func credentialIDs(rows *dbconnect.Rows, err error) ([]string, error) {
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var ids []string
	for rows.Next() {
		var credentialID string
		if err := rows.Scan(&credentialID); err != nil {
			return nil, err
		}
		ids = append(ids, credentialID)
	}
	return ids, rows.Err()
}

func IssueRenewal(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, connection Connection, issuedAt, expiresAt time.Time) (Credential, error) {
	if err := CheckCredentialLimit(ctx, tx, ws, connection.InstanceID, issuedAt); err != nil {
		return Credential{}, err
	}
	credential, err := scanCredential(tx.QueryRow(ctx, `INSERT INTO instance_credentials
		(workspace_id,instance_id,id,state,issued_at,expires_at,delivery,renewal_connection_id,replaces_credential_id)
		VALUES ($1,$2,$3,'pending',$4,$5,'stream',$6,$7) RETURNING `+credentialColumns,
		string(ws), connection.InstanceID, id.New("ccred_"), issuedAt, expiresAt, connection.ID, connection.CredentialID))
	if err != nil {
		return Credential{}, err
	}
	return credential, NotifyConnection(ctx, tx, ws, connection.ID)
}

func PendingRenewals(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, instanceID, connectionID string, now time.Time) ([]string, error) {
	rows, err := tx.Query(ctx, `SELECT id FROM instance_credentials WHERE workspace_id=$1 AND instance_id=$2 AND renewal_connection_id=$3
		AND state='pending' AND revoked_at IS NULL AND expires_at>$4 ORDER BY storage_sequence`, string(ws), instanceID, connectionID, now)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var ids []string
	for rows.Next() {
		var credentialID string
		if err := rows.Scan(&credentialID); err != nil {
			return nil, err
		}
		ids = append(ids, credentialID)
	}
	return ids, rows.Err()
}

func FetchCredential(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, instanceID, credentialID, connectionID string, now time.Time) (Credential, ConnectionKey, error) {
	key := GenerateKey()
	credential, err := scanCredential(tx.QueryRow(ctx, `UPDATE instance_credentials SET key_digest=$4,fetched_at=$5
		WHERE workspace_id=$1 AND instance_id=$2 AND id=$3 AND delivery='stream' AND renewal_connection_id=$6 AND state='pending'
		AND revoked_at IS NULL AND expires_at>$5 AND fetched_at IS NULL RETURNING `+credentialColumns,
		string(ws), instanceID, credentialID, key.Digest(), now, connectionID))
	if err != nil {
		return Credential{}, ConnectionKey{}, err
	}
	return credential, key, nil
}

func ActivateCredential(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, credential Credential, now time.Time) ([]string, error) {
	if _, err := tx.Exec(ctx, `UPDATE instance_credentials SET state='active',used_at=$3 WHERE workspace_id=$1 AND id=$2 AND state='pending'`,
		string(ws), credential.ID, now); err != nil {
		return nil, err
	}
	switch {
	case credential.Delivery == DeliveryClaim:
		return credentialIDs(tx.Query(ctx, `UPDATE instance_credentials SET state='revoked',revoked_at=$4,revocation_cause='pending_activation'
			WHERE workspace_id=$1 AND instance_id=$2 AND id<>$3 AND revoked_at IS NULL AND expires_at>$4 RETURNING id`, string(ws), credential.InstanceID, credential.ID, now))
	case credential.ReplacesCredentialID != nil:
		return credentialIDs(tx.Query(ctx, `UPDATE instance_credentials SET state='revoked',revoked_at=$3,revocation_cause='pending_activation'
			WHERE workspace_id=$1 AND id=$2 AND revoked_at IS NULL AND expires_at>$3 RETURNING id`, string(ws), *credential.ReplacesCredentialID, now))
	}
	return nil, nil
}

func LockOtherCredentials(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, instanceID, credentialID string) error {
	_, err := credentialIDs(tx.Query(ctx, `SELECT id FROM instance_credentials WHERE workspace_id=$1 AND instance_id=$2 AND id<>$3 AND revoked_at IS NULL
		ORDER BY id FOR UPDATE`, string(ws), instanceID, credentialID))
	return err
}

func RecordCredentialReuse(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, instanceID, credentialID string) error {
	if _, err := tx.Exec(ctx, `UPDATE instances SET last_credential_reuse_credential_id=$3,last_credential_reuse_at=clock_timestamp()
		WHERE workspace_id=$1 AND id=$2`, string(ws), instanceID, credentialID); err != nil {
		return err
	}
	return NotifyInstanceEvent(ctx, tx, ws, instanceID, EventCredentialReused)
}

func RevokeCredential(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, instanceID, credentialID string) (bool, error) {
	var revoked string
	err := tx.QueryRow(ctx, `UPDATE instance_credentials SET state='revoked',revoked_at=clock_timestamp(),revocation_cause='delete'
		WHERE workspace_id=$1 AND instance_id=$2 AND id=$3 AND revoked_at IS NULL AND expires_at>clock_timestamp() RETURNING id`,
		string(ws), instanceID, credentialID).Scan(&revoked)
	if err == nil {
		return true, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return false, err
	}
	if _, err := ReadInstanceCredential(ctx, tx, ws, instanceID, credentialID); err != nil {
		return false, err
	}
	return false, nil
}

func ReadInstanceCredential(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, instanceID, credentialID string) (Credential, error) {
	return scanCredential(tx.QueryRow(ctx, `SELECT `+credentialColumns+` FROM instance_credentials WHERE workspace_id=$1 AND instance_id=$2 AND id=$3`, string(ws), instanceID, credentialID))
}

func ShareCredential(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, instanceID, credentialID string) (Credential, error) {
	return scanCredential(tx.QueryRow(ctx, `SELECT `+credentialColumns+` FROM instance_credentials WHERE workspace_id=$1 AND instance_id=$2 AND id=$3 FOR SHARE`, string(ws), instanceID, credentialID))
}

func LockCredential(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, instanceID, credentialID string) (Credential, error) {
	return scanCredential(tx.QueryRow(ctx, `SELECT `+credentialColumns+` FROM instance_credentials WHERE workspace_id=$1 AND instance_id=$2 AND id=$3 FOR UPDATE`, string(ws), instanceID, credentialID))
}

func ListCredentials(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, instanceID string, after int64, limit int) ([]Credential, error) {
	rows, err := tx.Query(ctx, `SELECT `+credentialColumns+` FROM instance_credentials WHERE workspace_id=$1 AND instance_id=$2 AND storage_sequence>$3 ORDER BY storage_sequence LIMIT $4`, string(ws), instanceID, after, limit)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var credentials []Credential
	for rows.Next() {
		value, err := scanCredential(rows)
		if err != nil {
			return nil, err
		}
		credentials = append(credentials, value)
	}
	return credentials, rows.Err()
}

func LiveCredentialID(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, instanceID string, now time.Time) (string, error) {
	var credentialID string
	err := tx.QueryRow(ctx, `SELECT credential_id FROM instance_connections
		WHERE workspace_id=$1 AND instance_id=$2 AND ended_at IS NULL AND lease_expires_at>$3`, string(ws), instanceID, now).Scan(&credentialID)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	return credentialID, err
}

func CredentialState(value Credential, now time.Time) string {
	switch {
	case value.RevokedAt != nil:
		return CredentialRevoked
	case !value.ExpiresAt.After(now):
		return CredentialExpired
	default:
		return value.State
	}
}

type CredentialObject struct {
	ID         string  `json:"id"`
	InstanceID string  `json:"instance_id"`
	State      string  `json:"state"`
	InUse      bool    `json:"in_use"`
	IssuedAt   string  `json:"issued_at"`
	ExpiresAt  string  `json:"expires_at"`
	RevokedAt  *string `json:"revoked_at"`
}

type IssuedCredentialObject struct {
	CredentialObject
	ConnectionKey *string `json:"connection_key"`
}

func CredentialObjectOf(value Credential, liveCredentialID string, now time.Time) CredentialObject {
	object := CredentialObject{
		ID:         value.ID,
		InstanceID: value.InstanceID,
		State:      CredentialState(value, now),
		InUse:      value.ID == liveCredentialID,
		IssuedAt:   FormatTime(value.IssuedAt),
		ExpiresAt:  FormatTime(value.ExpiresAt),
	}
	if value.RevokedAt != nil {
		revokedAt := FormatTime(*value.RevokedAt)
		object.RevokedAt = &revokedAt
	}
	return object
}
