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

func ReadBindingsHeldByProcessTx(ctx context.Context, tx *dbconnect.Tx, workspaceID string, bindings []BindingAddress, identity ProcessIdentity) ([]bool, error) {
	sessions := make([]string, len(bindings))
	ids := make([]string, len(bindings))
	generations := make([]int64, len(bindings))
	for index, binding := range bindings {
		sessions[index], ids[index], generations[index] = binding.SessionID, binding.BindingID, binding.BindingGeneration
	}
	rows, err := tx.Query(ctx, `SELECT asked.position
	   FROM unnest($2::text[], $3::text[], $4::bigint[]) WITH ORDINALITY AS asked(session_id, binding_id, binding_generation, position)
	   JOIN session_runtime_bindings binding
	     ON binding.workspace_id=$1 AND binding.session_id=asked.session_id
	    AND binding.binding_id=asked.binding_id AND binding.binding_generation=asked.binding_generation
	  WHERE binding.runtime_id=$5 AND binding.runtime_process_id=$6`,
		workspaceID, sessions, ids, generations, identity.RuntimeID, identity.ID)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	held := make([]bool, len(bindings))
	for rows.Next() {
		var position int
		if err := rows.Scan(&position); err != nil {
			return nil, err
		}
		held[position-1] = true
	}
	return held, rows.Err()
}
