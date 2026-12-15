package computer

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/workspace"
)

const (
	KindEphemeral  = "ephemeral"
	KindPersistent = "persistent"
)

const (
	NetworkingBlocked      = "blocked"
	NetworkingUnrestricted = "unrestricted"
)

const (
	Attached = "attached"
	Detached = "detached"
)

const (
	Waiting   = "waiting"
	Preparing = "preparing"
	Ready     = "ready"
	Failed    = "failed"
	Closing   = "closing"
	Closed    = "closed"
	Unknown   = "unknown"
)

var ErrNotFound = errors.New("computer: not found")

type InvalidError struct{ Message string }

func (e *InvalidError) Error() string { return e.Message }

type NotFoundError struct{ Message string }

func (e *NotFoundError) Error() string { return e.Message }

type NotAttachableError struct{}

func (*NotAttachableError) Error() string {
	return "an ephemeral or deregistered instance cannot be attached to a Session"
}

type AlreadyAttachedError struct{}

func (*AlreadyAttachedError) Error() string {
	return "the Session already has a computer on this instance"
}

type DriveExclude struct {
	DriveID string   `json:"drive_id"`
	Paths   []string `json:"paths"`
}

type Object struct {
	ID                string          `json:"id"`
	Kind              string          `json:"kind"`
	Isolation         string          `json:"isolation"`
	InstanceID        *string         `json:"instance_id"`
	CurrentInstanceID *string         `json:"current_instance_id"`
	WorkingDirectory  string          `json:"working_directory"`
	CWD               *string         `json:"cwd"`
	Networking        json.RawMessage `json:"networking"`
	DriveExclude      []DriveExclude  `json:"drive_exclude"`
	AssociationState  string          `json:"association_state"`
	ExecutionState    string          `json:"execution_state"`
	ConnectionID      *string         `json:"connection_id"`
	BindingID         *string         `json:"binding_id"`
	Error             *Error          `json:"error"`

	sessionID string
}

type Error struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

const objectColumns = `session_id,id,kind,isolation,instance_id,current_instance_id,working_directory,cwd,networking,drive_exclude,
 association_state,execution_state,connection_id,binding_id,error_code,error_message`

func ListAttached(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, sessionIDs []string) (map[string][]Object, error) {
	listed := map[string][]Object{}
	if len(sessionIDs) == 0 {
		return listed, nil
	}
	objects, err := scanObjects(tx.Query(ctx, `SELECT `+objectColumns+` FROM computers
		WHERE workspace_id=$1 AND session_id=ANY($2) AND association_state='attached' ORDER BY storage_sequence`, string(ws), sessionIDs))
	if err != nil {
		return nil, err
	}
	for _, object := range objects {
		listed[object.sessionID] = append(listed[object.sessionID], object)
	}
	return listed, nil
}

func Get(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, sessionID, computerID string) (Object, error) {
	return get(ctx, tx, ws, sessionID, computerID, ` AND (association_state='attached' OR execution_state IN ('closing','unknown'))`)
}

func GetRecorded(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, sessionID, computerID string) (Object, error) {
	return get(ctx, tx, ws, sessionID, computerID, "")
}

func get(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, sessionID, computerID, shown string) (Object, error) {
	objects, err := scanObjects(tx.Query(ctx, `SELECT `+objectColumns+` FROM computers
		WHERE workspace_id=$1 AND session_id=$2 AND id=$3`+shown,
		string(ws), sessionID, computerID))
	if err != nil {
		return Object{}, err
	}
	if len(objects) == 0 {
		return Object{}, ErrNotFound
	}
	return objects[0], nil
}

func scanObjects(rows *dbconnect.Rows, err error) ([]Object, error) {
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var objects []Object
	for rows.Next() {
		var object Object
		var instanceID, currentInstanceID, cwd, connectionID, bindingID, errorCode, errorMessage sql.NullString
		var networking, driveExclude []byte
		if err := rows.Scan(&object.sessionID, &object.ID, &object.Kind, &object.Isolation, &instanceID, &currentInstanceID, &object.WorkingDirectory, &cwd,
			&networking, &driveExclude, &object.AssociationState, &object.ExecutionState, &connectionID, &bindingID, &errorCode, &errorMessage); err != nil {
			return nil, err
		}
		object.InstanceID, object.CurrentInstanceID = nullable(instanceID), nullable(currentInstanceID)
		object.CWD, object.ConnectionID, object.BindingID = nullable(cwd), nullable(connectionID), nullable(bindingID)
		object.Networking = json.RawMessage(networking)
		if err := json.Unmarshal(driveExclude, &object.DriveExclude); err != nil {
			return nil, err
		}
		if errorCode.Valid {
			object.Error = &Error{Code: errorCode.String, Message: errorMessage.String}
		}
		objects = append(objects, object)
	}
	return objects, rows.Err()
}

func nullable(value sql.NullString) *string {
	if !value.Valid {
		return nil
	}
	return &value.String
}
