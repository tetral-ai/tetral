package deliverystore_test

import (
	"context"
	"testing"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/deliverystore"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/runtimefixture"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/sessionfixture"
)

func TestAnInterruptCommittedSinceItWasReadIsNotTakenAsSettledWhileTheRunItStoppedIsOpen(t *testing.T) {
	t.Parallel()
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	client := dbconnect.NewClientForTesting(runtime)
	ctx, controller := runtimefixture.RegisterController(context.Background(), t, client)
	const sessionID, threadID, inputID = "sesn_interrupted", "sthr_interrupted", "rin_interrupt"
	sessionfixture.SeedRuntimeAPISession(t, admin, "default", sessionID, threadID)
	if _, err := admin.ExecContext(ctx,
		`UPDATE session_threads SET status = 'running', run_id = 'run_stopped', run_interrupted = TRUE, run_interrupted_by = $3
		  WHERE workspace_id = 'default' AND session_id = $1 AND id = $2`, sessionID, threadID, inputID); err != nil {
		t.Fatalf("mark the run stopped by the interrupt: %v", err)
	}
	if _, err := admin.ExecContext(ctx,
		`INSERT INTO session_runtime_inbox (workspace_id, session_id, session_thread_id, runtime_input_id, input_kind, status, created_at, updated_at)
		 VALUES ('default', $1, $2, $3, 'interrupt_control', 'committed', clock_timestamp(), clock_timestamp())`,
		sessionID, threadID, inputID); err != nil {
		t.Fatalf("store the committed interrupt: %v", err)
	}
	readWhileAccepted := deliverystore.OwedWork{
		Kind: deliverystore.KindRuntimeInput, WorkspaceID: "default", SessionID: sessionID, SessionThreadID: threadID,
		RuntimeInputID: inputID, InputKind: "interrupt_control", CallID: "call_of_the_interrupt", MaxTries: 10,
	}
	plan, err := deliverystore.NewPostgreSQLStore(controller.Database(client)).PrepareRuntimeCommand(ctx, readWhileAccepted)
	if err != nil {
		t.Fatalf("decide the delivery of the interrupt: %v", err)
	}
	if !plan.StaleAccepted || !plan.DeliveryAuthorityLost || plan.Settled {
		t.Fatalf("the delivery of an interrupt read before its commit, with the run it stopped open, is decided %+v; want it stale with its authority lost and not settled", plan)
	}
}
