package integration

import (
	"context"
	"time"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	jobrunner "github.com/tetral-ai/tetral/services/job-runner"
)

func repairLostBindingThroughProduction(ctx context.Context, store *jobrunner.PostgreSQLRuntimeDeliveryStore, workspaceID, sessionID string, binding runtimecontrol.Binding, now time.Time) error {
	err := store.Client.WithWorkspaceTx(ctx, workspaceID, "test.loss_residency", func(tx *dbconnect.Tx) error {
		if binding.RuntimeProcessID == "" {
			if err := tx.QueryRow(ctx, `SELECT runtime_process_id FROM session_runtime_bindings WHERE workspace_id=$1 AND session_id=$2 AND binding_id=$3`, workspaceID, sessionID, binding.BindingID).Scan(&binding.RuntimeProcessID); err != nil {
				return err
			}
		}
		_, err := tx.Exec(ctx, `INSERT INTO session_runtime_status(workspace_id,session_id,status,running_since,active_seconds_total,binding_id,binding_generation,created_at,updated_at) SELECT workspace_id,session_id,'running',$3,0,binding_id,binding_generation,$3,$3 FROM session_runtime_bindings WHERE workspace_id=$1 AND session_id=$2 ON CONFLICT(workspace_id,session_id) DO NOTHING`, workspaceID, sessionID, now)
		return err
	})
	if err != nil {
		return err
	}
	authority := runtimecontrol.DefaultAuthority()
	authority.Freshness = time.Nanosecond
	_, _, err = runtimecontrol.RetireOverdueProcess(ctx, store.Client, binding.Process(), authority)
	return err
}
