package computer

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"time"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/drive"
	"github.com/tetral-ai/tetral/internal/id"
	"github.com/tetral-ai/tetral/internal/instance"
	"github.com/tetral-ai/tetral/internal/protocol"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/workload"
	"github.com/tetral-ai/tetral/internal/workspace"
)

const (
	BindingPrepare   = "prepare"
	BindingLateClose = "late_close"

	BindingPreparing = "preparing"
	BindingPrepared  = "prepared"
	BindingFailed    = "failed"
	BindingInvalid   = "invalid"
	BindingClosing   = "closing"
	BindingClosed    = "closed"
)

const PrepareEnvelopeLimit = 65536

const prepareTooLargeMessage = "computer session.prepare would exceed the 65536-byte limit"

type Binding struct {
	SessionID        string
	ComputerID       string
	BindingID        string
	InstanceID       string
	ConnectionID     string
	Kind             string
	State            string
	PrepareMessageID *string
	CWD              *string
	ErrorCode        *string
	CreatedAt        time.Time
	ReportedAt       *time.Time
}

const bindingColumns = `session_id,computer_id,binding_id,instance_id,connection_id,kind,state,prepare_message_id,cwd,error_code,created_at,reported_at`

func IssuePreparation(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, sessionID, computerID string) (*Binding, error) {
	var currentInstanceID sql.NullString
	err := tx.QueryRow(ctx, `SELECT current_instance_id FROM computers WHERE workspace_id=$1 AND session_id=$2 AND id=$3 AND association_state='attached'`,
		string(ws), sessionID, computerID).Scan(&currentInstanceID)
	if errors.Is(err, sql.ErrNoRows) || err == nil && !currentInstanceID.Valid {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	now, err := instance.Now(ctx, tx)
	if err != nil {
		return nil, err
	}
	connection, found, err := instance.LockLiveConnectionOf(ctx, tx, ws, currentInstanceID.String, "", now)
	if err != nil || !found || connection.ReadyAcceptedAt == nil {
		return nil, err
	}
	objects, err := scanObjects(tx.Query(ctx, `SELECT `+objectColumns+` FROM computers
		WHERE workspace_id=$1 AND session_id=$2 AND id=$3 AND association_state='attached' AND current_instance_id=$4 FOR UPDATE`,
		string(ws), sessionID, computerID, connection.InstanceID))
	if err != nil || len(objects) == 0 {
		return nil, err
	}
	var active int
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM computer_bindings WHERE workspace_id=$1 AND computer_id=$2 AND connection_id=$3
		AND state IN ('preparing','prepared','failed')`, string(ws), computerID, connection.ID).Scan(&active); err != nil || active > 0 {
		return nil, err
	}
	return issue(ctx, tx, ws, connection, objects[0])
}

func IssuePreparationsOn(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, instanceID string) ([]Binding, error) {
	rows, err := tx.Query(ctx, `SELECT session_id,id FROM computers WHERE workspace_id=$1 AND current_instance_id=$2 AND association_state='attached'
		ORDER BY storage_sequence`, string(ws), instanceID)
	if err != nil {
		return nil, err
	}
	var computers [][2]string
	for rows.Next() {
		var computer [2]string
		if err := rows.Scan(&computer[0], &computer[1]); err != nil {
			_ = rows.Close()
			return nil, err
		}
		computers = append(computers, computer)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, err
	}
	_ = rows.Close()
	var issued []Binding
	for _, computer := range computers {
		binding, err := IssuePreparation(ctx, tx, ws, computer[0], computer[1])
		if err != nil {
			return nil, err
		}
		if binding != nil {
			issued = append(issued, *binding)
		}
	}
	return issued, nil
}

func PrepareAgain(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, sessionID, computerID string) (bool, error) {
	binding, err := prepareAgain(ctx, tx, ws, sessionID, computerID)
	return binding != nil, err
}

func InvalidateConnection(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, connectionID string) error {
	if _, err := tx.Exec(ctx, `SELECT 1 FROM computers c
		WHERE c.workspace_id=$1 AND c.id IN (SELECT computer_id FROM computer_bindings
		 WHERE workspace_id=$1 AND connection_id=$2 AND state IN ('preparing','prepared','failed','closing'))
		ORDER BY c.id FOR NO KEY UPDATE`, string(ws), connectionID); err != nil {
		return err
	}
	_, err := tx.Exec(ctx, `WITH invalid AS (
		UPDATE computer_bindings SET state='invalid'
		 WHERE workspace_id=$1 AND connection_id=$2 AND state IN ('preparing','prepared','failed','closing')
		RETURNING computer_id, binding_id)
	UPDATE computers c SET execution_state=CASE WHEN c.association_state='attached' THEN 'waiting' ELSE 'unknown' END,
	  connection_id=NULL, binding_id=NULL
	  FROM invalid WHERE c.workspace_id=$1 AND c.id=invalid.computer_id AND c.binding_id=invalid.binding_id`,
		string(ws), connectionID)
	return err
}

func prepareAgain(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, sessionID, computerID string) (*Binding, error) {
	if _, err := tx.Exec(ctx, `UPDATE computer_bindings b SET state='invalid'
		FROM computers c WHERE b.workspace_id=$1 AND b.computer_id=$2 AND b.state='failed'
		AND c.workspace_id=b.workspace_id AND c.session_id=$3 AND c.id=b.computer_id AND b.instance_id=c.current_instance_id`,
		string(ws), computerID, sessionID); err != nil {
		return nil, err
	}
	return IssuePreparation(ctx, tx, ws, sessionID, computerID)
}

func issue(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, connection instance.Connection, object Object) (*Binding, error) {
	drives, err := preparationDrives(ctx, tx, ws, object.sessionID, object.ID, connection.InstanceID)
	if err != nil {
		return nil, err
	}
	bindingID := id.New("bind_")
	payload := preparePayload(object.sessionID, bindingID, object.Kind, preparationCWD(object), object.DriveExclude, drives)
	messageID, err := instance.IssueInstruction(ctx, tx, ws, connection, payload, "")
	if err != nil {
		return nil, err
	}
	var created time.Time
	if err := tx.QueryRow(ctx, `INSERT INTO computer_bindings (workspace_id,session_id,computer_id,binding_id,instance_id,connection_id,kind,state,prepare_message_id)
		VALUES ($1,$2,$3,$4,$5,$6,'prepare','preparing',$7) RETURNING created_at`, string(ws), object.sessionID, object.ID, bindingID, connection.InstanceID, connection.ID, messageID).Scan(&created); err != nil {
		return nil, err
	}
	if err := drive.RecordBindingDrives(ctx, tx, ws, bindingID, messageID, drives); err != nil {
		return nil, err
	}
	_, err = tx.Exec(ctx, `UPDATE computers SET execution_state='preparing',connection_id=$4,binding_id=$5,error_code=NULL,error_message=NULL
		WHERE workspace_id=$1 AND session_id=$2 AND id=$3`, string(ws), object.sessionID, object.ID, connection.ID, bindingID)
	if err != nil {
		return nil, err
	}
	return &Binding{SessionID: object.sessionID, ComputerID: object.ID, BindingID: bindingID, InstanceID: connection.InstanceID,
		ConnectionID: connection.ID, Kind: BindingPrepare, State: BindingPreparing, PrepareMessageID: &messageID, CreatedAt: created}, nil
}

func preparationCWD(object Object) string {
	if object.CWD != nil {
		return *object.CWD
	}
	return object.WorkingDirectory
}

func preparePayload(sessionID, bindingID, kind, cwd string, exclude []DriveExclude, drives []protocol.DriveBinding) protocol.SessionPreparePayload {
	payload := protocol.SessionPreparePayload{SessionID: sessionID, BindingID: bindingID, Cwd: cwd,
		Drives: append([]protocol.DriveBinding{}, drives...), DriveExclude: []protocol.DriveExclude{}}
	for _, entry := range exclude {
		payload.DriveExclude = append(payload.DriveExclude, protocol.DriveExclude(entry))
	}
	if kind != KindEphemeral {
		return payload
	}
	payload.CreateCwd = protocol.Some(true)
	return payload
}

func PrepareEnvelopeSize(sessionID, kind, workingDirectory string, exclude []DriveExclude, drives []protocol.DriveBinding) int {
	payload := preparePayload(sessionID, "bind_"+strings.Repeat("0", 16), kind, workingDirectory, exclude, drives)
	envelope := protocol.Downstream{ConnectionID: "conn_" + strings.Repeat("0", 32), MessageID: "msg_" + strings.Repeat("0", 16),
		Traceparent: protocol.Some("00-" + strings.Repeat("0", 32) + "-" + strings.Repeat("0", 16) + "-00"), Payload: payload}
	return len(protocol.Encode(envelope))
}

func CheckPrepareSize(sessionID string, checked Checked, drives []protocol.DriveBinding) error {
	if PrepareEnvelopeSize(sessionID, checked.Kind, checked.WorkingDirectory, checked.DriveExclude, drives) > PrepareEnvelopeLimit {
		return &InvalidError{Message: prepareTooLargeMessage}
	}
	return nil
}

type UnknownPreparationError struct{ Message string }

func (e *UnknownPreparationError) Error() string { return e.Message }

func LockPreparation(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, connectionID, sessionID, bindingID, prepareMessageID string) (Binding, error) {
	binding, err := scanBinding(tx.QueryRow(ctx, `SELECT `+bindingColumns+` FROM computer_bindings
		WHERE workspace_id=$1 AND binding_id=$2 AND kind='prepare' AND connection_id=$3 AND session_id=$4 AND prepare_message_id=$5 FOR UPDATE`,
		string(ws), bindingID, connectionID, sessionID, prepareMessageID))
	if errors.Is(err, sql.ErrNoRows) {
		return Binding{}, &UnknownPreparationError{Message: "request_message_id names no session.prepare of this session and binding on this connection"}
	}
	return binding, err
}

type Report struct {
	Prepared           bool
	CWD                string
	DriveMountFailures []protocol.DriveMountFailure
	Error              protocol.PreparationError
}

func StoreReport(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, connection instance.Connection, binding Binding, report Report, now time.Time) (bool, error) {
	if binding.State != BindingPreparing {
		return false, nil
	}
	var kind string
	var lastFailed sql.NullString
	if err := tx.QueryRow(ctx, `SELECT kind,last_failed_code FROM computers WHERE workspace_id=$1 AND session_id=$2 AND id=$3 FOR UPDATE`,
		string(ws), binding.SessionID, binding.ComputerID).Scan(&kind, &lastFailed); err != nil {
		return false, err
	}
	if !report.Prepared {
		if _, err := tx.Exec(ctx, `UPDATE computer_bindings SET state='failed',error_code=$3,error_message=$4,reported_at=$5 WHERE workspace_id=$1 AND binding_id=$2`,
			string(ws), binding.BindingID, report.Error.Code, report.Error.Message, now); err != nil {
			return false, err
		}
		if _, err := tx.Exec(ctx, `UPDATE computers SET execution_state='failed',error_code=$4,error_message=$5,last_failed_code=$4
			WHERE workspace_id=$1 AND session_id=$2 AND id=$3 AND binding_id=$6`,
			string(ws), binding.SessionID, binding.ComputerID, report.Error.Code, report.Error.Message, binding.BindingID); err != nil {
			return false, err
		}
		if err := runtimecontrol.EndPreparationWaitersTx(ctx, tx, ws, binding.SessionID, binding.ComputerID, connection.ID, report.Error.Code, report.Error.Message); err != nil {
			return false, err
		}
		if lastFailed.Valid && lastFailed.String == report.Error.Code {
			return true, nil
		}
		return true, WriteSessionErrors(ctx, tx, ws, binding.SessionID, now, []SessionError{preparationError(binding.ComputerID, report.Error)})
	}
	if _, err := tx.Exec(ctx, `UPDATE computer_bindings SET state='prepared',cwd=$3,reported_at=$4 WHERE workspace_id=$1 AND binding_id=$2`,
		string(ws), binding.BindingID, report.CWD, now); err != nil {
		return false, err
	}
	if _, err := tx.Exec(ctx, `UPDATE computers SET execution_state='ready',cwd=$4,error_code=NULL,error_message=NULL,last_failed_code=NULL
		WHERE workspace_id=$1 AND session_id=$2 AND id=$3 AND binding_id=$5`,
		string(ws), binding.SessionID, binding.ComputerID, report.CWD, binding.BindingID); err != nil {
		return false, err
	}
	if err := sendChangedDrives(ctx, tx, ws, connection, binding); err != nil {
		return false, err
	}
	if err := runtimecontrol.ReleasePreparedTx(ctx, tx, ws, binding.SessionID, binding.ComputerID, binding.BindingID, connection); err != nil {
		return false, err
	}
	return true, WriteSessionErrors(ctx, tx, ws, binding.SessionID, now, DriveMountErrors(binding.ComputerID, report.DriveMountFailures))
}

type ColdStart struct {
	StartKind string
	Phases    []workload.StoredPhase
}

func PreparationColdStart(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, binding Binding, reportedAt time.Time) (ColdStart, error) {
	var earlier, earlierOnConnection int
	if err := tx.QueryRow(ctx, `SELECT count(*),count(*) FILTER (WHERE connection_id=$3) FROM computer_bindings
		WHERE workspace_id=$1 AND computer_id=$2 AND kind='prepare' AND created_at<$4`,
		string(ws), binding.ComputerID, binding.ConnectionID, binding.CreatedAt).Scan(&earlier, &earlierOnConnection); err != nil {
		return ColdStart{}, err
	}
	coldStart := ColdStart{StartKind: "new"}
	if earlier > 0 {
		coldStart.StartKind = "reloaded"
	}
	if earlierOnConnection == 0 {
		var created, ready time.Time
		var claimed sql.NullTime
		err := tx.QueryRow(ctx, `SELECT r.created_at,r.first_claimed_at,c.ready_accepted_at FROM computer_requests r
			JOIN instance_connections c ON c.workspace_id=r.workspace_id AND c.id=$3 AND c.instance_id=r.instance_id
			WHERE r.workspace_id=$1 AND r.computer_id=$2 AND r.state='fulfilled' AND COALESCE(r.first_claimed_at,r.created_at)<=c.ready_accepted_at
			AND NOT EXISTS (SELECT 1 FROM instance_connections p WHERE p.workspace_id=c.workspace_id AND p.instance_id=c.instance_id
				AND p.storage_sequence<c.storage_sequence AND p.ready_accepted_at>=COALESCE(r.first_claimed_at,r.created_at))
			ORDER BY r.storage_sequence DESC LIMIT 1`, string(ws), binding.ComputerID, binding.ConnectionID).Scan(&created, &claimed, &ready)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return ColdStart{}, err
		}
		switch {
		case err != nil:
		case claimed.Valid:
			coldStart.Phases = append(coldStart.Phases, workload.StoredPhase{Name: "request", Start: created, End: claimed.Time},
				workload.StoredPhase{Name: "instance", Start: claimed.Time, End: ready})
		default:
			coldStart.Phases = append(coldStart.Phases, workload.StoredPhase{Name: "request", Start: created, End: ready})
		}
	}
	coldStart.Phases = append(coldStart.Phases, workload.StoredPhase{Name: "prepare", Start: binding.CreatedAt, End: reportedAt})
	return coldStart, nil
}

func scanBinding(row rowScanner) (Binding, error) {
	var binding Binding
	var prepareMessageID, cwd, errorCode sql.NullString
	var reportedAt sql.NullTime
	if err := row.Scan(&binding.SessionID, &binding.ComputerID, &binding.BindingID, &binding.InstanceID, &binding.ConnectionID, &binding.Kind, &binding.State,
		&prepareMessageID, &cwd, &errorCode, &binding.CreatedAt, &reportedAt); err != nil {
		return Binding{}, err
	}
	binding.PrepareMessageID, binding.CWD, binding.ErrorCode = nullable(prepareMessageID), nullable(cwd), nullable(errorCode)
	if reportedAt.Valid {
		at := reportedAt.Time.UTC()
		binding.ReportedAt = &at
	}
	binding.CreatedAt = binding.CreatedAt.UTC()
	return binding, nil
}
