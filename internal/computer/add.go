package computer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/drive"
	"github.com/tetral-ai/tetral/internal/id"
	"github.com/tetral-ai/tetral/internal/instance"
	"github.com/tetral-ai/tetral/internal/workspace"
)

const DefaultEphemeralWorkingDirectory = "/workspace"

type Entry struct {
	InstanceID       *string
	WorkingDirectory *string
	Networking       *string
	DriveExclude     []DriveExclude
}

type Checked struct {
	Kind             string
	Isolation        string
	InstanceID       string
	WorkingDirectory string
	Networking       json.RawMessage
	DriveExclude     []DriveExclude
}

func CheckEntries(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, sessionID string, entries []Entry) ([]Checked, error) {
	checked := make([]Checked, 0, len(entries))
	named := map[string]bool{}
	for _, entry := range entries {
		result := Checked{Kind: KindEphemeral, Isolation: instance.IsolationPermissive}
		if entry.InstanceID != nil {
			isolation, err := checkInstance(ctx, tx, ws, sessionID, *entry.InstanceID, named)
			if err != nil {
				return nil, err
			}
			named[*entry.InstanceID] = true
			result.Kind, result.Isolation, result.InstanceID = KindPersistent, isolation, *entry.InstanceID
		}
		switch {
		case entry.WorkingDirectory != nil:
			if !strings.HasPrefix(*entry.WorkingDirectory, "/") || strings.ContainsRune(*entry.WorkingDirectory, 0) {
				return nil, &InvalidError{Message: "working_directory must be an absolute path without U+0000"}
			}
			result.WorkingDirectory = *entry.WorkingDirectory
		case result.Kind == KindEphemeral:
			result.WorkingDirectory = DefaultEphemeralWorkingDirectory
		default:
			return nil, &InvalidError{Message: "working_directory is required on a computer of a registered instance"}
		}
		networking := NetworkingUnrestricted
		switch {
		case result.Kind == KindPersistent && result.Isolation == instance.IsolationPermissive:
			if entry.Networking != nil {
				return nil, &InvalidError{Message: "networking is not allowed on a computer of a permissive instance, which enforces none"}
			}
			networking = ""
		case result.Kind == KindPersistent:
			networking = NetworkingBlocked
		}
		if entry.Networking != nil {
			networking = *entry.Networking
			if networking != NetworkingBlocked && networking != NetworkingUnrestricted {
				return nil, &InvalidError{Message: `networking type must be "blocked" or "unrestricted"`}
			}
		}
		if networking != "" {
			result.Networking = json.RawMessage(`{"type":"` + networking + `"}`)
		}
		exclude, err := checkDriveExclude(entry.DriveExclude)
		if err != nil {
			return nil, err
		}
		result.DriveExclude = exclude
		checked = append(checked, result)
	}
	return checked, nil
}

func checkInstance(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, sessionID, instanceID string, named map[string]bool) (string, error) {
	value, err := instance.KeyShareInstance(ctx, tx, ws, instanceID)
	if errors.Is(err, instance.ErrNotFound) {
		return "", &NotFoundError{Message: "instance not found"}
	}
	if err != nil {
		return "", err
	}
	if value.Kind == instance.KindEphemeral || value.RegistrationState == instance.RegistrationDeregistered {
		return "", &NotAttachableError{}
	}
	if named[instanceID] {
		return "", &AlreadyAttachedError{}
	}
	var attached bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM computers WHERE workspace_id=$1 AND session_id=$2 AND instance_id=$3
		AND (association_state='attached' OR execution_state IN ('closing','unknown')))`, string(ws), sessionID, instanceID).Scan(&attached); err != nil {
		return "", err
	}
	if attached {
		return "", &AlreadyAttachedError{}
	}
	return value.Isolation, nil
}

func checkDriveExclude(entries []DriveExclude) ([]DriveExclude, error) {
	checked := make([]DriveExclude, 0, len(entries))
	for _, entry := range entries {
		if entry.DriveID == "" {
			return nil, &InvalidError{Message: "drive_exclude drive_id must not be empty"}
		}
		paths := make([]string, 0, len(entry.Paths))
		for _, path := range entry.Paths {
			if len(path) > 1024 {
				return nil, &InvalidError{Message: fmt.Sprintf("drive_exclude path %q is invalid: path must be at most 1024 bytes", path)}
			}
			if rule := drive.CheckPath(strings.TrimSuffix(path, "/")); rule != "" {
				return nil, &InvalidError{Message: fmt.Sprintf("drive_exclude path %q is invalid: %s", path, rule)}
			}
			paths = append(paths, path)
		}
		checked = append(checked, DriveExclude{DriveID: entry.DriveID, Paths: paths})
	}
	return checked, nil
}

func AddComputers(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, sessionID string, checked []Checked) ([]string, []Binding, error) {
	ids := make([]string, 0, len(checked))
	for _, computer := range checked {
		computerID := id.New("comp_")
		exclude, err := json.Marshal(computer.DriveExclude)
		if err != nil {
			return nil, nil, err
		}
		var instanceID, networking any
		if computer.Kind == KindPersistent {
			instanceID = computer.InstanceID
		}
		if computer.Networking != nil {
			networking = string(computer.Networking)
		}
		if _, err := tx.Exec(ctx, `INSERT INTO computers (workspace_id,session_id,id,kind,isolation,instance_id,current_instance_id,
			working_directory,networking,drive_exclude,association_state,execution_state)
			VALUES ($1,$2,$3,$4,$5,$6,$6,$7,$8,$9,'attached','waiting')`,
			string(ws), sessionID, computerID, computer.Kind, computer.Isolation, instanceID, computer.WorkingDirectory,
			networking, string(exclude)); err != nil {
			return nil, nil, err
		}
		ids = append(ids, computerID)
	}

	var preparations []Binding
	for _, computerID := range ids {
		binding, err := IssuePreparation(ctx, tx, ws, sessionID, computerID)
		if err != nil {
			return nil, nil, err
		}
		if binding != nil {
			preparations = append(preparations, *binding)
		}
	}
	return ids, preparations, nil
}
