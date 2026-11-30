package computer

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/drive"
	"github.com/tetral-ai/tetral/internal/environment"
	"github.com/tetral-ai/tetral/internal/id"
	"github.com/tetral-ai/tetral/internal/instance"
	"github.com/tetral-ai/tetral/internal/workspace"
)

const DefaultCloudWorkingDirectory = "/workspace"

type Entry struct {
	EnvironmentID    *string
	InstanceID       *string
	WorkingDirectory *string
	Networking       *string
	DriveExclude     []DriveExclude
}

type Checked struct {
	Kind             string
	EnvironmentID    string
	InstanceID       string
	WorkingDirectory string
	Networking       json.RawMessage
	DriveExclude     []DriveExclude
}

func CheckEntries(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, sessionID string, entries []Entry) ([]Checked, error) {
	checked := make([]Checked, 0, len(entries))
	named := map[string]bool{}
	for _, entry := range entries {
		var result Checked
		if (entry.EnvironmentID == nil) == (entry.InstanceID == nil) {
			return nil, &InvalidError{Message: "a computer names exactly one of environment_id and instance_id"}
		}
		if entry.EnvironmentID != nil {
			networking, err := environmentNetworking(ctx, tx, ws, *entry.EnvironmentID)
			if err != nil {
				return nil, err
			}
			result.Kind, result.EnvironmentID, result.Networking = KindCloud, *entry.EnvironmentID, networking
		} else {
			if err := checkInstance(ctx, tx, ws, sessionID, *entry.InstanceID, named); err != nil {
				return nil, err
			}
			named[*entry.InstanceID] = true
			result.Kind, result.InstanceID = KindUser, *entry.InstanceID
		}
		switch {
		case entry.WorkingDirectory != nil:
			if !strings.HasPrefix(*entry.WorkingDirectory, "/") || strings.ContainsRune(*entry.WorkingDirectory, 0) {
				return nil, &InvalidError{Message: "working_directory must be an absolute path without U+0000"}
			}
			result.WorkingDirectory = *entry.WorkingDirectory
		case result.Kind == KindCloud:
			result.WorkingDirectory = DefaultCloudWorkingDirectory
		default:
			return nil, &InvalidError{Message: "working_directory is required on a user computer"}
		}
		if result.Kind == KindCloud {
			if entry.Networking != nil {
				return nil, &InvalidError{Message: "networking is not allowed on a cloud computer; it takes its Environment's networking"}
			}
		} else {
			networking := "blocked"
			if entry.Networking != nil {
				networking = *entry.Networking
			}
			if networking != "blocked" && networking != "unrestricted" {
				return nil, &InvalidError{Message: `networking type must be "blocked" or "unrestricted"`}
			}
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

func environmentNetworking(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, environmentID string) (json.RawMessage, error) {
	var archived bool
	var configJSON string
	err := tx.QueryRow(ctx, `SELECT archived_at IS NOT NULL,config_json FROM environments WHERE workspace_id=$1 AND id=$2`, string(ws), environmentID).Scan(&archived, &configJSON)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, &NotFoundError{Message: "environment not found"}
	}
	if err != nil {
		return nil, err
	}
	if archived {
		return nil, &InvalidError{Message: "environment is archived"}
	}
	var config environment.EnvironmentConfig
	if err := json.Unmarshal([]byte(configJSON), &config); err != nil {
		return nil, err
	}
	normalized, err := environment.NormalizeEnvironmentConfig(config)
	if err != nil {
		return nil, err
	}
	return json.Marshal(normalized.Networking)
}

func checkInstance(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, sessionID, instanceID string, named map[string]bool) error {
	value, err := instance.KeyShareInstance(ctx, tx, ws, instanceID)
	if errors.Is(err, instance.ErrNotFound) {
		return &NotFoundError{Message: "instance not found"}
	}
	if err != nil {
		return err
	}
	if value.Kind == instance.KindCloud || value.RegistrationState == instance.RegistrationDeregistered {
		return &NotAttachableError{}
	}
	if named[instanceID] {
		return &AlreadyAttachedError{}
	}
	var attached bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM computers WHERE workspace_id=$1 AND session_id=$2 AND instance_id=$3
		AND (association_state='attached' OR execution_state IN ('closing','unknown')))`, string(ws), sessionID, instanceID).Scan(&attached); err != nil {
		return err
	}
	if attached {
		return &AlreadyAttachedError{}
	}
	return nil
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
		var environmentID, instanceID any
		if computer.Kind == KindCloud {
			environmentID = computer.EnvironmentID
		} else {
			instanceID = computer.InstanceID
		}
		if _, err := tx.Exec(ctx, `INSERT INTO computers (workspace_id,session_id,id,kind,environment_id,instance_id,current_instance_id,
			working_directory,networking,drive_exclude,association_state,execution_state)
			VALUES ($1,$2,$3,$4,$5,$6,$6,$7,$8,$9,'attached','waiting')`,
			string(ws), sessionID, computerID, computer.Kind, environmentID, instanceID, computer.WorkingDirectory,
			string(computer.Networking), string(exclude)); err != nil {
			var pgErr *pgconn.PgError
			if errors.As(err, &pgErr) && pgErr.Code == "23503" && pgErr.ConstraintName == "computers_environment_fk" {
				return nil, nil, &NotFoundError{Message: "environment not found"}
			}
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
