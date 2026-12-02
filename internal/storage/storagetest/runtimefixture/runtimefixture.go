package runtimefixture

import (
	"context"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/incharge"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
)

func RegisterController(ctx context.Context, t testing.TB, client *dbconnect.Client) (context.Context, incharge.Controller) {
	t.Helper()
	controller, err := incharge.Register(ctx, client)
	if err != nil {
		t.Fatalf("register the Agent Controller: %v", err)
	}
	authority := runtimecontrol.DefaultAuthority()
	authority.Freshness = controller.Limit(runtimecontrol.DefaultProcessPolicy().Freshness)
	return runtimecontrol.ContextWithAuthority(ctx, authority), controller
}

func AcceptingProcess(ctx context.Context, t testing.TB, client *dbconnect.Client, identity runtimecontrol.ProcessIdentity, capacity int) runtimecontrol.Process {
	t.Helper()
	process, err := runtimecontrol.RegisterProcess(ctx, client, identity, runtimecontrol.Registration{Address: "127.0.0.1:7", Capacity: capacity})
	if err != nil {
		t.Fatalf("register the Runtime process: %v", err)
	}
	if _, _, err := runtimecontrol.ReportProcess(ctx, client, identity, process.RegistrationReceipt, runtimecontrol.ProcessAccepting, runtimecontrol.AuthorityFrom(ctx)); err != nil {
		t.Fatalf("report the Runtime process accepting: %v", err)
	}
	return process
}

func Bind(ctx context.Context, t testing.TB, client *dbconnect.Client, workspaceID, sessionID string) runtimecontrol.Binding {
	t.Helper()
	var binding runtimecontrol.Binding
	if err := client.WithWorkspaceTx(ctx, workspaceID, "test.bind_session", func(tx *dbconnect.Tx) error {
		if err := runtimecontrol.LockRuntimeMutationSessionTx(ctx, tx, workspaceID, sessionID); err != nil {
			return err
		}
		var err error
		binding, err = runtimecontrol.ResolveRuntimeTargetTx(ctx, tx, workspaceID, sessionID)
		return err
	}); err != nil {
		t.Fatalf("bind Session %s: %v", sessionID, err)
	}
	return binding
}

func Unbind(ctx context.Context, t testing.TB, client *dbconnect.Client, workspaceID, sessionID string, binding runtimecontrol.Binding) {
	t.Helper()
	if err := client.WithWorkspaceTx(ctx, workspaceID, "test.unbind_session", func(tx *dbconnect.Tx) error {
		if err := runtimecontrol.LockRuntimeMutationSessionTx(ctx, tx, workspaceID, sessionID); err != nil {
			return err
		}
		var now time.Time
		if err := tx.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&now); err != nil {
			return err
		}
		return runtimecontrol.ClearBindingTx(ctx, tx, workspaceID, sessionID, binding, now)
	}); err != nil {
		t.Fatalf("unbind Session %s: %v", sessionID, err)
	}
}
