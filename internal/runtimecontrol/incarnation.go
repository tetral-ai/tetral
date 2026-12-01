package runtimecontrol

import (
	"context"
	"errors"

	"github.com/tetral-ai/tetral/internal/dbconnect"
)

var ErrControllerReplaced = errors.New("a later Agent Controller has registered")

func RegisterControllerIncarnation(ctx context.Context, client *dbconnect.Client) (int64, error) {
	var incarnation int64
	err := client.QueryRow(ctx, "controller.register_incarnation",
		`UPDATE agent_controller_incarnation SET incarnation = incarnation + 1 WHERE singleton RETURNING incarnation`,
	).Scan(&incarnation)
	return incarnation, err
}

func RequireControllerIncarnation(ctx context.Context, client *dbconnect.Client, incarnation int64) error {
	var current int64
	if err := client.QueryRow(ctx, "controller.read_incarnation",
		`SELECT incarnation FROM agent_controller_incarnation WHERE singleton`,
	).Scan(&current); err != nil {
		return err
	}
	if current != incarnation {
		return ErrControllerReplaced
	}
	return nil
}

func RequireControllerIncarnationTx(ctx context.Context, tx *dbconnect.Tx, incarnation int64) error {
	var current int64
	if err := tx.QueryRow(ctx, `SELECT incarnation FROM agent_controller_incarnation WHERE singleton FOR SHARE`).Scan(&current); err != nil {
		return err
	}
	if current != incarnation {
		return ErrControllerReplaced
	}
	return nil
}
