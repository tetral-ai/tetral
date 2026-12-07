package runtimecontrol_test

import (
	"context"
	"testing"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/runtimefixture"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/sessionfixture"
)

func TestASessionBoundAgainToItsOnlyRuntimeKeepsTheProcessAndTakesALaterGeneration(t *testing.T) {
	t.Parallel()
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	client := dbconnect.NewClientForTesting(runtime)
	ctx, _ := runtimefixture.RegisterController(context.Background(), t, client)
	const sessionID, threadID = "sesn_bound_again", "sthr_bound_again"
	sessionfixture.SeedRuntimeAPISession(t, admin, "default", sessionID, threadID)
	process := runtimefixture.AcceptingProcess(ctx, t, client, runtimecontrol.ProcessIdentity{RuntimeID: "runtime-1", ID: "process-1"}, 1)

	first := runtimefixture.Bind(ctx, t, client, "default", sessionID)
	if _, err := admin.ExecContext(ctx, `UPDATE sessions SET config_after_accept_order = 7 WHERE workspace_id = 'default' AND id = $1`, sessionID); err != nil {
		t.Fatal(err)
	}
	runtimefixture.Unbind(ctx, t, client, "default", sessionID, first)
	var bound int
	var configAfterAcceptOrder int64
	if err := admin.QueryRowContext(ctx,
		`SELECT (SELECT count(*) FROM session_runtime_bindings WHERE workspace_id = 'default' AND session_id = $1), config_after_accept_order
		   FROM sessions WHERE workspace_id = 'default' AND id = $1`, sessionID).Scan(&bound, &configAfterAcceptOrder); err != nil {
		t.Fatal(err)
	}
	if bound != 0 || configAfterAcceptOrder != 0 {
		t.Fatalf("after the unbind: %d binding rows, config_after_accept_order %d; want 0 and 0", bound, configAfterAcceptOrder)
	}
	second := runtimefixture.Bind(ctx, t, client, "default", sessionID)

	if first.RuntimeProcessID != process.ID || second.RuntimeProcessID != process.ID {
		t.Fatalf("bound to processes %q then %q; want %q both times", first.RuntimeProcessID, second.RuntimeProcessID, process.ID)
	}
	if second.BindingGeneration <= first.BindingGeneration || second.BindingID == first.BindingID {
		t.Fatalf("bound again as %s generation %d after %s generation %d; want another binding of a later generation",
			second.BindingID, second.BindingGeneration, first.BindingID, first.BindingGeneration)
	}
}
