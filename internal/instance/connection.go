package instance

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"golang.org/x/mod/semver"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/workspace"
)

const (
	EndLeaseExpired = "lease_expired"
	EndRevoked      = "revoked"
	EndDeregistered = "deregistered"
	EndDisconnected = "disconnected"
)

const (
	ConnectionRegistering = "registering"
	ConnectionOnline      = "online"
	ConnectionOffline     = "offline"
)

const RefusedCLIUpgradeRequired = "cli_upgrade_required"

const LeaseGrant = 45 * time.Second

const HeartbeatSeqStride = 1 << 20

type StaleConnectionError struct{}

func (*StaleConnectionError) Error() string {
	return "the connection is not the instance's live connection"
}

type Connection struct {
	WorkspaceID          workspace.ID
	InstanceID           string
	ID                   string
	CredentialID         string
	HubReplica           string
	ConnectedAt          time.Time
	LeaseExpiresAt       time.Time
	StreamCount          int64
	ReadyMessageID       *string
	ReadyFingerprint     *[sha256.Size]byte
	ReadyAcceptedAt      *time.Time
	ReadyValidForMS      *int64
	OS                   *string
	Arch                 *string
	CLIVersion           *string
	Capabilities         json.RawMessage
	RefusedCode          *string
	RefusedMessage       *string
	Heartbeat            *HeartbeatRecord
	EndedAt              *time.Time
	EndCause             *string
	StorageSequence      int64
	LastIssueSeq         int64
	FirstSessionReportAt *time.Time
}

type HeartbeatRecord struct {
	MessageID   string
	Fingerprint [sha256.Size]byte
	Seq         int64
	At          time.Time
	ValidForMS  int64
}

func HeartbeatMessageID(connectionID string, seq int64) string {
	return "hb_" + connectionID + "_" + strconv.FormatInt(seq, 10)
}

func (c Connection) Live(now time.Time) bool {
	return c.EndedAt == nil && c.LeaseExpiresAt.After(now)
}

func (c Connection) ReadyAnswered() bool { return c.ReadyMessageID != nil }

func NewConnectionID() string {
	var random [16]byte
	_, _ = rand.Read(random[:])
	return "conn_" + hex.EncodeToString(random[:])
}

func Grant(now, expiresAt time.Time) (leaseExpiresAt time.Time, validForMS int64, ok bool) {
	leaseExpiresAt = now.Add(LeaseGrant)
	if expiresAt.Before(leaseExpiresAt) {
		leaseExpiresAt = expiresAt
	}
	validForMS = leaseExpiresAt.Sub(now).Milliseconds()
	return leaseExpiresAt, validForMS, validForMS >= 1
}

func VersionBelow(version, floor string) bool {
	return semver.Compare("v"+version, "v"+floor) < 0
}

type NewConnection struct {
	ID             string
	InstanceID     string
	CredentialID   string
	HubReplica     string
	ConnectedAt    time.Time
	LeaseExpiresAt time.Time
}

const connectionColumns = `workspace_id,instance_id,id,credential_id,hub_replica,connected_at,lease_expires_at,stream_count,
 ready_message_id,ready_fingerprint,ready_accepted_at,ready_valid_for_ms,os,arch,cli_version,capabilities,ready_refused_code,ready_refused_message,
 last_heartbeat_message_id,last_heartbeat_fingerprint,last_heartbeat_seq,last_heartbeat_at,last_heartbeat_valid_for_ms,ended_at,end_cause,storage_sequence,
 last_issue_seq,first_session_report_at`

func CreateConnection(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, row NewConnection) (Connection, error) {
	return scanConnection(tx.QueryRow(ctx, `INSERT INTO instance_connections (workspace_id,instance_id,id,credential_id,hub_replica,connected_at,lease_expires_at,stream_count)
		VALUES ($1,$2,$3,$4,$5,$6,$7,1) RETURNING `+connectionColumns,
		string(ws), row.InstanceID, row.ID, row.CredentialID, row.HubReplica, row.ConnectedAt, row.LeaseExpiresAt))
}

func IsConnectionRace(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "23505" && pgErr.ConstraintName == "idx_instance_connections_unended"
}

func LockUnendedConnection(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, instanceID string) (Connection, bool, error) {
	return optionalConnection(scanConnection(tx.QueryRow(ctx, `SELECT `+connectionColumns+` FROM instance_connections
		WHERE workspace_id=$1 AND instance_id=$2 AND ended_at IS NULL FOR UPDATE`, string(ws), instanceID)))
}

func ReadUnendedConnection(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, instanceID string) (Connection, bool, error) {
	return optionalConnection(scanConnection(tx.QueryRow(ctx, `SELECT `+connectionColumns+` FROM instance_connections
		WHERE workspace_id=$1 AND instance_id=$2 AND ended_at IS NULL`, string(ws), instanceID)))
}

func LockLiveConnection(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, instanceID, connectionID string, now time.Time, update bool) (Connection, error) {
	lock := ` FOR SHARE`
	if update {
		lock = ` FOR UPDATE`
	}
	value, found, err := optionalConnection(scanConnection(tx.QueryRow(ctx, `SELECT `+connectionColumns+` FROM instance_connections
		WHERE workspace_id=$1 AND instance_id=$2 AND id=$3 AND ended_at IS NULL AND lease_expires_at>$4`+lock, string(ws), instanceID, connectionID, now)))
	if err != nil {
		return Connection{}, err
	}
	if !found {
		return Connection{}, &StaleConnectionError{}
	}
	return value, nil
}

func LockExpiredConnection(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, connectionID string, now time.Time) (Connection, bool, error) {
	return optionalConnection(scanConnection(tx.QueryRow(ctx, `SELECT `+connectionColumns+` FROM instance_connections
		WHERE workspace_id=$1 AND id=$2 AND ended_at IS NULL AND lease_expires_at<$3 FOR UPDATE`, string(ws), connectionID, now)))
}

func LockLiveConnectionOf(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, instanceID, credentialID string, now time.Time) (Connection, bool, error) {
	return optionalConnection(scanConnection(tx.QueryRow(ctx, `SELECT `+connectionColumns+` FROM instance_connections
		WHERE workspace_id=$1 AND instance_id=$2 AND ended_at IS NULL AND lease_expires_at>$3 AND ($4='' OR credential_id=$4) FOR UPDATE`,
		string(ws), instanceID, now, credentialID)))
}

func ShareOnlineConnection(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, instanceID string, now time.Time) (Connection, bool, error) {
	return optionalConnection(scanConnection(tx.QueryRow(ctx, `SELECT `+connectionColumns+` FROM instance_connections
		WHERE workspace_id=$1 AND instance_id=$2 AND ended_at IS NULL AND lease_expires_at>$3 AND ready_accepted_at IS NOT NULL FOR SHARE`,
		string(ws), instanceID, now)))
}

func ReadOnlineConnection(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, instanceID string, now time.Time) (Connection, bool, error) {
	return optionalConnection(scanConnection(tx.QueryRow(ctx, `SELECT `+connectionColumns+` FROM instance_connections
		WHERE workspace_id=$1 AND instance_id=$2 AND ended_at IS NULL AND lease_expires_at>$3 AND ready_accepted_at IS NOT NULL`,
		string(ws), instanceID, now)))
}

func ReadLiveConnection(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, instanceID, connectionID string, now time.Time) (Connection, bool, error) {
	return optionalConnection(scanConnection(tx.QueryRow(ctx, `SELECT `+connectionColumns+` FROM instance_connections
		WHERE workspace_id=$1 AND instance_id=$2 AND id=$3 AND ended_at IS NULL AND lease_expires_at>$4`,
		string(ws), instanceID, connectionID, now)))
}

func ShareConnection(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, connectionID string) (Connection, error) {
	return scanConnection(tx.QueryRow(ctx, `SELECT `+connectionColumns+` FROM instance_connections WHERE workspace_id=$1 AND id=$2 FOR SHARE`, string(ws), connectionID))
}

func ReadConnection(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, connectionID string) (Connection, error) {
	return scanConnection(tx.QueryRow(ctx, `SELECT `+connectionColumns+` FROM instance_connections WHERE workspace_id=$1 AND id=$2`, string(ws), connectionID))
}

type ReadyAcceptance struct {
	MessageID      string
	Fingerprint    [sha256.Size]byte
	AcceptedAt     time.Time
	LeaseExpiresAt time.Time
	ValidForMS     int64
	OS             string
	Arch           string
	CLIVersion     string
	Capabilities   json.RawMessage
}

func AcceptReady(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, connection Connection, ready ReadyAcceptance) error {
	if _, err := tx.Exec(ctx, `UPDATE instance_connections SET ready_message_id=$3,ready_fingerprint=$4,ready_accepted_at=$5,lease_expires_at=$6,
		ready_valid_for_ms=$7,os=$8,arch=$9,cli_version=$10,capabilities=$11 WHERE workspace_id=$1 AND id=$2`,
		string(ws), connection.ID, ready.MessageID, ready.Fingerprint[:], ready.AcceptedAt, ready.LeaseExpiresAt, ready.ValidForMS,
		ready.OS, ready.Arch, ready.CLIVersion, []byte(ready.Capabilities)); err != nil {
		return err
	}
	if err := pruneMCPToolLists(ctx, tx, ws, connection.InstanceID, ready.Capabilities); err != nil {
		return err
	}
	return setInstanceCLIVersion(ctx, tx, ws, connection.InstanceID, ready.CLIVersion)
}

type ReadyRefusal struct {
	MessageID   string
	Fingerprint [sha256.Size]byte
	Code        string
	Message     string
	CLIVersion  string
}

func RefuseReady(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, connection Connection, refusal ReadyRefusal) error {
	if _, err := tx.Exec(ctx, `UPDATE instance_connections SET ready_message_id=$3,ready_fingerprint=$4,ready_refused_code=$5,ready_refused_message=$6
		WHERE workspace_id=$1 AND id=$2`, string(ws), connection.ID, refusal.MessageID, refusal.Fingerprint[:], refusal.Code, refusal.Message); err != nil {
		return err
	}
	return setInstanceCLIVersion(ctx, tx, ws, connection.InstanceID, refusal.CLIVersion)
}

func setInstanceCLIVersion(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, instanceID, version string) error {
	_, err := tx.Exec(ctx, `UPDATE instances SET cli_version=$3 WHERE workspace_id=$1 AND id=$2`, string(ws), instanceID, version)
	return err
}

func AcceptHeartbeat(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, connection Connection, heartbeat HeartbeatRecord, leaseExpiresAt time.Time) error {
	_, err := tx.Exec(ctx, `UPDATE instance_connections SET last_heartbeat_message_id=$3,last_heartbeat_fingerprint=$4,last_heartbeat_seq=$5,
		last_heartbeat_at=$6,last_heartbeat_valid_for_ms=$7,lease_expires_at=$8 WHERE workspace_id=$1 AND id=$2`,
		string(ws), connection.ID, heartbeat.MessageID, heartbeat.Fingerprint[:], heartbeat.Seq, heartbeat.At, heartbeat.ValidForMS, leaseExpiresAt)
	return err
}

func EndConnection(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, connection Connection, cause string) error {
	if _, err := tx.Exec(ctx, `UPDATE instance_connections SET ended_at=clock_timestamp(),end_cause=$3 WHERE workspace_id=$1 AND id=$2 AND ended_at IS NULL`,
		string(ws), connection.ID, cause); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `DELETE FROM connection_upstream_messages WHERE workspace_id=$1 AND connection_id=$2`, string(ws), connection.ID); err != nil {
		return err
	}
	return NotifyConnection(ctx, tx, ws, connection.ID)
}

func ResumeConnection(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, connection Connection, replica, credentialID string) (Connection, error) {
	moved, err := scanConnection(tx.QueryRow(ctx, `UPDATE instance_connections SET hub_replica=$3,stream_count=stream_count+1,credential_id=$4
		WHERE workspace_id=$1 AND id=$2 RETURNING `+connectionColumns, string(ws), connection.ID, replica, credentialID))
	if err != nil {
		return Connection{}, err
	}
	return moved, notifyReplica(ctx, tx, connection.HubReplica, ConnectionNotice{WorkspaceID: string(ws), ConnectionID: connection.ID, IssueSeq: moved.LastIssueSeq})
}

type ConnectionNotice struct {
	WorkspaceID  string `json:"workspace_id"`
	ConnectionID string `json:"connection_id"`
	IssueSeq     int64  `json:"issue_seq"`
}

func ConnectionNoticeChannel(replica string) string {
	digest := sha256.Sum256([]byte(replica))
	return "tetral_hub_" + hex.EncodeToString(digest[:])[:16]
}

func NotifyConnection(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, connectionID string) error {
	var (
		replica  string
		issueSeq int64
	)
	if err := tx.QueryRow(ctx, `SELECT hub_replica,last_issue_seq FROM instance_connections WHERE workspace_id=$1 AND id=$2`, string(ws), connectionID).Scan(&replica, &issueSeq); err != nil {
		return err
	}
	return notifyReplica(ctx, tx, replica, ConnectionNotice{WorkspaceID: string(ws), ConnectionID: connectionID, IssueSeq: issueSeq})
}

func notifyReplica(ctx context.Context, tx *dbconnect.Tx, replica string, notice ConnectionNotice) error {
	payload, err := json.Marshal(notice)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `SELECT pg_notify($1,$2)`, ConnectionNoticeChannel(replica), string(payload))
	return err
}

type ConnectionObject struct {
	ID              string           `json:"id"`
	CredentialID    string           `json:"credential_id"`
	State           string           `json:"state"`
	ReadyAt         *string          `json:"ready_at"`
	LastHeartbeatAt *string          `json:"last_heartbeat_at"`
	LeaseExpiresAt  string           `json:"lease_expires_at"`
	Capabilities    json.RawMessage  `json:"capabilities"`
	Error           *ConnectionError `json:"error"`
}

type ConnectionError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

func ConnectionState(connection Connection, now time.Time) string {
	switch {
	case connection.ReadyAcceptedAt != nil && connection.Live(now):
		return ConnectionOnline
	case !connection.ReadyAnswered() && connection.EndedAt == nil:
		return ConnectionRegistering
	default:
		return ConnectionOffline
	}
}

func connectionObjectOf(connection Connection, capabilities json.RawMessage, now time.Time) *ConnectionObject {
	object := &ConnectionObject{
		ID:             connection.ID,
		CredentialID:   connection.CredentialID,
		State:          ConnectionState(connection, now),
		LeaseExpiresAt: FormatTime(connection.LeaseExpiresAt),
		Capabilities:   capabilities,
	}
	if object.Capabilities == nil {
		object.Capabilities = json.RawMessage(`null`)
	}
	if connection.ReadyAcceptedAt != nil {
		readyAt := FormatTime(*connection.ReadyAcceptedAt)
		object.ReadyAt = &readyAt
	}
	if connection.Heartbeat != nil {
		heartbeatAt := FormatTime(connection.Heartbeat.At)
		object.LastHeartbeatAt = &heartbeatAt
	}
	if connection.RefusedCode != nil {
		object.Error = &ConnectionError{Code: *connection.RefusedCode, Message: *connection.RefusedMessage}
	}
	return object
}

func connectionFacts(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, instanceIDs []string) (map[string]Connection, map[string]json.RawMessage, error) {
	latest := map[string]Connection{}
	rows, err := tx.Query(ctx, `SELECT DISTINCT ON (instance_id) `+connectionColumns+` FROM instance_connections
		WHERE workspace_id=$1 AND instance_id=ANY($2) ORDER BY instance_id,storage_sequence DESC`, string(ws), instanceIDs)
	if err != nil {
		return nil, nil, err
	}
	for rows.Next() {
		value, err := scanConnection(rows)
		if err != nil {
			_ = rows.Close()
			return nil, nil, err
		}
		latest[value.InstanceID] = value
	}
	if err := rows.Close(); err != nil {
		return nil, nil, err
	}
	capabilities := map[string]json.RawMessage{}
	rows, err = tx.Query(ctx, `SELECT DISTINCT ON (instance_id) instance_id,capabilities FROM instance_connections
		WHERE workspace_id=$1 AND instance_id=ANY($2) AND ready_accepted_at IS NOT NULL ORDER BY instance_id,storage_sequence DESC`, string(ws), instanceIDs)
	if err != nil {
		return nil, nil, err
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var instanceID string
		var value []byte
		if err := rows.Scan(&instanceID, &value); err != nil {
			return nil, nil, err
		}
		capabilities[instanceID] = value
	}
	return latest, capabilities, rows.Err()
}

func optionalConnection(value Connection, err error) (Connection, bool, error) {
	if errors.Is(err, ErrNotFound) {
		return Connection{}, false, nil
	}
	return value, err == nil, err
}

func scanConnection(row scanner) (Connection, error) {
	var (
		value                                                    Connection
		readyMessage, osName, arch, cliVersion, refused, message sql.NullString
		heartbeatMessage, endCause                               sql.NullString
		readyFingerprint, heartbeatFingerprint, capabilities     []byte
		readyAccepted, heartbeatAt, ended, firstReport           sql.NullTime
		readyValidFor, heartbeatSeq, heartbeatValidFor           sql.NullInt64
	)
	err := row.Scan(&value.WorkspaceID, &value.InstanceID, &value.ID, &value.CredentialID, &value.HubReplica, &value.ConnectedAt, &value.LeaseExpiresAt, &value.StreamCount,
		&readyMessage, &readyFingerprint, &readyAccepted, &readyValidFor, &osName, &arch, &cliVersion, &capabilities, &refused, &message,
		&heartbeatMessage, &heartbeatFingerprint, &heartbeatSeq, &heartbeatAt, &heartbeatValidFor, &ended, &endCause, &value.StorageSequence,
		&value.LastIssueSeq, &firstReport)
	if errors.Is(err, sql.ErrNoRows) {
		return Connection{}, ErrNotFound
	}
	if err != nil {
		return Connection{}, err
	}
	value.ConnectedAt, value.LeaseExpiresAt = value.ConnectedAt.UTC(), value.LeaseExpiresAt.UTC()
	value.ReadyMessageID, value.OS, value.Arch, value.CLIVersion = stringOrNil(readyMessage), stringOrNil(osName), stringOrNil(arch), stringOrNil(cliVersion)
	value.RefusedCode, value.RefusedMessage, value.EndCause = stringOrNil(refused), stringOrNil(message), stringOrNil(endCause)
	value.ReadyAcceptedAt, value.EndedAt, value.FirstSessionReportAt = timeOrNil(readyAccepted), timeOrNil(ended), timeOrNil(firstReport)
	if len(readyFingerprint) == sha256.Size {
		value.ReadyFingerprint = new([sha256.Size]byte)
		copy(value.ReadyFingerprint[:], readyFingerprint)
	}
	if readyValidFor.Valid {
		value.ReadyValidForMS = &readyValidFor.Int64
	}
	if capabilities != nil {
		value.Capabilities = append(json.RawMessage(nil), capabilities...)
	}
	if heartbeatMessage.Valid {
		value.Heartbeat = &HeartbeatRecord{MessageID: heartbeatMessage.String, Seq: heartbeatSeq.Int64, At: heartbeatAt.Time.UTC(), ValidForMS: heartbeatValidFor.Int64}
		copy(value.Heartbeat.Fingerprint[:], heartbeatFingerprint)
	}
	return value, nil
}

func stringOrNil(value sql.NullString) *string {
	if !value.Valid {
		return nil
	}
	return &value.String
}

func timeOrNil(value sql.NullTime) *time.Time {
	if !value.Valid {
		return nil
	}
	at := value.Time.UTC()
	return &at
}
