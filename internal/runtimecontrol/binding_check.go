package runtimecontrol

import (
	"context"
	"crypto/subtle"
	"database/sql"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/tetral-ai/tetral/internal/dbconnect"
)

type BindingAddress struct {
	WorkspaceID       string
	SessionID         string
	BindingID         string
	BindingGeneration int64
}

func ReadProcessInTimeTx(ctx context.Context, tx *dbconnect.Tx, identity ProcessIdentity, receipt string, freshness time.Duration) error {
	var held string
	var writing bool
	var reportedAt sql.NullTime
	var now time.Time
	err := tx.QueryRow(ctx, `SELECT process.registration_receipt,
	        process.is_current AND process.retired_at IS NULL AND process.phase <> 'starting',
	        live.reported_at, clock_timestamp()
	   FROM runtime_processes process JOIN runtime_process_liveness live USING (runtime_id, runtime_process_id)
	  WHERE process.runtime_id=$1 AND process.runtime_process_id=$2`, identity.RuntimeID, identity.ID).Scan(&held, &writing, &reportedAt, &now)
	if dbconnect.IsNoRows(err) {
		return processStale()
	}
	if err != nil {
		return err
	}
	if subtle.ConstantTimeCompare([]byte(receipt), []byte(held)) != 1 {
		return status.Error(codes.PermissionDenied, "runtime registration receipt does not match")
	}
	if !writing || overdue(freshness, reportedAt, now) {
		return processStale()
	}
	return nil
}

func ReadBindingHeldByProcessTx(ctx context.Context, tx *dbconnect.Tx, binding BindingAddress, identity ProcessIdentity) (bool, error) {
	var held bool
	err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM session_runtime_bindings
	  WHERE workspace_id=$1 AND session_id=$2 AND binding_id=$3 AND binding_generation=$4
	    AND runtime_id=$5 AND runtime_process_id=$6)`,
		binding.WorkspaceID, binding.SessionID, binding.BindingID, binding.BindingGeneration, identity.RuntimeID, identity.ID).Scan(&held)
	return held, err
}
