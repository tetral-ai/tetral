package runtimecontrol

import (
	"context"

	"github.com/tetral-ai/tetral/internal/dbconnect"
)

type Binding struct {
	BindingID         string
	BindingGeneration int64
	RuntimeID         string
	RuntimeProcessID  string
	Address           string
}

func (b Binding) Process() ProcessIdentity {
	return ProcessIdentity{RuntimeID: b.RuntimeID, ID: b.RuntimeProcessID}
}

func ReadRuntimeBindingForDeliveryTx(ctx context.Context, tx *dbconnect.Tx, workspaceID string, sessionID string) (Binding, error) {
	binding, found, err := ReadOptionalRuntimeBindingForDeliveryTx(ctx, tx, workspaceID, sessionID)
	if err != nil {
		return Binding{}, err
	}
	if !found {
		return Binding{}, PreparationError{Kind: "runtime_binding_unavailable", Message: "runtime binding is unavailable", Retryable: true}
	}
	return binding, nil
}

func ReadOptionalRuntimeBindingForDeliveryTx(ctx context.Context, tx *dbconnect.Tx, workspaceID string, sessionID string) (Binding, bool, error) {
	row := tx.QueryRow(ctx,
		`SELECT binding.binding_id, binding.binding_generation, binding.runtime_id, binding.runtime_process_id, process.address
		   FROM session_runtime_bindings binding
		   JOIN runtime_processes process USING (runtime_id, runtime_process_id)
		  WHERE binding.workspace_id = $1 AND binding.session_id = $2
		  FOR UPDATE OF binding`,
		workspaceID,
		sessionID,
	)
	var binding Binding
	if err := row.Scan(&binding.BindingID, &binding.BindingGeneration, &binding.RuntimeID, &binding.RuntimeProcessID, &binding.Address); dbconnect.IsNoRows(err) {
		return Binding{}, false, nil
	} else if err != nil {
		return Binding{}, false, err
	}
	if binding.BindingID == "" || binding.BindingGeneration <= 0 || binding.RuntimeID == "" || binding.RuntimeProcessID == "" || binding.Address == "" {
		return Binding{}, false, PreparationError{Kind: "runtime_binding_invalid", Message: "runtime binding is invalid", Retryable: true}
	}
	return binding, true, nil
}

func RemoveBindingRowTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID, bindingID string, bindingGeneration int64) error {
	result, err := tx.Exec(ctx,
		`DELETE FROM session_runtime_bindings
		  WHERE workspace_id = $1 AND session_id = $2 AND binding_id = $3 AND binding_generation = $4`,
		workspaceID, sessionID, bindingID, bindingGeneration,
	)
	if err != nil || !RowsAffected(result) {
		return err
	}
	return ResetConfigAfterAcceptOrderTx(ctx, tx, workspaceID, sessionID)
}

func ResetConfigAfterAcceptOrderTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID string) error {
	_, err := tx.Exec(ctx,
		`UPDATE sessions SET config_after_accept_order = 0
		  WHERE workspace_id = $1 AND id = $2 AND config_after_accept_order <> 0`,
		workspaceID, sessionID,
	)
	return err
}
