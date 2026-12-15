package incharge

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/tetral-ai/tetral/internal/dbconnect"
)

var ErrReplaced = errors.New("a later Agent Controller has registered")

type Controller struct{ incarnation int64 }

func Register(ctx context.Context, client *dbconnect.Client) (Controller, error) {
	var controller Controller
	err := client.QueryRow(ctx, "controller.register_incarnation",
		`UPDATE agent_controller_incarnation SET incarnation = incarnation + 1 WHERE singleton RETURNING incarnation`,
	).Scan(&controller.incarnation)
	return controller, err
}

func (c Controller) Incarnation() int64 { return c.incarnation }

func (c Controller) StillTx(ctx context.Context, tx *dbconnect.Tx) error {
	var current int64
	if err := tx.QueryRow(ctx, `SELECT incarnation FROM agent_controller_incarnation WHERE singleton FOR SHARE`).Scan(&current); err != nil {
		return err
	}
	if current != c.incarnation {
		return ErrReplaced
	}
	return nil
}

type Limit struct {
	controller Controller
	value      time.Duration
}

func (c Controller) Limit(value time.Duration) Limit {
	return Limit{controller: c, value: value}
}

func (l Limit) Tx(ctx context.Context, tx *dbconnect.Tx) (time.Duration, error) {
	if err := l.controller.StillTx(ctx, tx); err != nil {
		return 0, err
	}
	return l.value, nil
}

type Database struct {
	controller Controller
	client     *dbconnect.Client
}

func (c Controller) Database(client *dbconnect.Client) Database {
	return Database{controller: c, client: client}
}

func (d Database) Controller() Controller { return d.controller }

func (d Database) WithWorkspaceTx(ctx context.Context, workspaceID, operation string, body func(*dbconnect.Tx) error) error {
	return d.client.WithWorkspaceTx(ctx, workspaceID, operation, d.checked(ctx, body))
}

func (d Database) WithTx(ctx context.Context, operation string, body func(*dbconnect.Tx) error) error {
	return d.client.WithTx(ctx, operation, nil, d.checked(ctx, body))
}

func (d Database) WithWorkspaceReadOnlyTx(ctx context.Context, workspaceID, operation string, body func(*dbconnect.Tx) error) error {
	return d.client.WithWorkspaceReadOnlyTx(ctx, workspaceID, operation, body)
}

func (d Database) WithReadOnlyTx(ctx context.Context, operation string, body func(*dbconnect.Tx) error) error {
	return d.client.WithTx(ctx, operation, &sql.TxOptions{ReadOnly: true}, body)
}

func (d Database) checked(ctx context.Context, body func(*dbconnect.Tx) error) func(*dbconnect.Tx) error {
	return func(tx *dbconnect.Tx) error {
		if err := d.controller.StillTx(ctx, tx); err != nil {
			return err
		}
		return body(tx)
	}
}

type Check interface {
	HeldTx(ctx context.Context, tx *dbconnect.Tx) (bool, error)
}

type CheckedDatabase struct{ database Database }

func (d Database) Checked() CheckedDatabase { return CheckedDatabase{database: d} }

func (d CheckedDatabase) Write(ctx context.Context, workspaceID, operation string, check Check, body func(*dbconnect.Tx) error) (bool, error) {
	held := false
	err := d.database.WithWorkspaceTx(ctx, workspaceID, operation, func(tx *dbconnect.Tx) error {
		var err error
		if held, err = check.HeldTx(ctx, tx); err != nil || !held {
			return err
		}
		return body(tx)
	})
	return held && err == nil, err
}

func (d CheckedDatabase) WithWorkspaceReadOnlyTx(ctx context.Context, workspaceID, operation string, body func(*dbconnect.Tx) error) error {
	return d.database.WithWorkspaceReadOnlyTx(ctx, workspaceID, operation, body)
}

func (d CheckedDatabase) WithReadOnlyTx(ctx context.Context, operation string, body func(*dbconnect.Tx) error) error {
	return d.database.WithReadOnlyTx(ctx, operation, body)
}
