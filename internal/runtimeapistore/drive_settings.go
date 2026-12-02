package runtimeapistore

import (
	"context"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

func (s *PostgreSQLStore) ReadDriveSettings(ctx context.Context, request *agentcontrollerv1.ReadDriveSettingsRequest) (*agentcontrollerv1.ReadDriveSettingsResponse, error) {
	scope := request.GetScope()
	read := &agentcontrollerv1.DriveSettingsRead{}
	err := s.withScopeTx(ctx, scope, "runtimeapi.read_drive_settings", func(tx *dbconnect.Tx) error {
		if err := verifyRuntimeScopeTx(ctx, tx, scope); err != nil {
			return err
		}
		rows, err := tx.Query(ctx,
			`SELECT drive.drive_id, drive.skills_path, drive.memory_path, drive.memory_instructions
			   FROM unnest($3::text[]) WITH ORDINALITY AS asked(drive_id, position)
			   JOIN session_drive_bindings binding
			     ON binding.workspace_id = $1 AND binding.session_id = $2 AND binding.drive_id = asked.drive_id
			   JOIN drives drive
			     ON drive.workspace_id = binding.workspace_id AND drive.drive_id = binding.drive_id
			  ORDER BY asked.position`,
			scope.GetWorkspaceId(), scope.GetSessionId(), request.GetDriveIds(),
		)
		if err != nil {
			return err
		}
		defer func() { _ = rows.Close() }()
		for rows.Next() {
			settings := &agentcontrollerv1.DriveSettings{}
			if err := rows.Scan(&settings.DriveId, &settings.SkillsPath, &settings.MemoryPath, &settings.MemoryInstructions); err != nil {
				return err
			}
			read.Drives = append(read.Drives, settings)
		}
		return rows.Err()
	})
	if err != nil {
		return nil, err
	}
	return &agentcontrollerv1.ReadDriveSettingsResponse{Outcome: &agentcontrollerv1.ReadDriveSettingsResponse_Read{Read: read}}, nil
}
