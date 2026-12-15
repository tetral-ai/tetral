package deliverystore_test

import (
	"context"
	"reflect"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/deliverystore"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/runtimefixture"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/sessionfixture"
	"github.com/tetral-ai/tetral/internal/workload"
)

func TestAnInputOwedToTheRuntimeCarriesTheTraceOfTheRequestThatWroteIt(t *testing.T) {
	t.Parallel()
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	client := dbconnect.NewClientForTesting(runtime)
	ctx, controller := runtimefixture.RegisterController(context.Background(), t, client)
	database := controller.Database(client)
	written := map[string]string{
		"sesn_traced":   "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
		"sesn_untraced": "",
	}
	for sessionID, traceparent := range written {
		sessionfixture.SeedRuntimeAPISession(t, admin, "default", sessionID, "sthr_of_"+sessionID)
		request := workload.ContextWithTraceparent(ctx, traceparent)
		if err := database.WithWorkspaceTx(request, "default", "test.accept_input", func(tx *dbconnect.Tx) error {
			return runtimecontrol.InsertAcceptedClientInputTx(request, tx, runtimecontrol.AcceptedClientInput{
				WorkspaceID: "default", SessionID: sessionID, SessionThreadID: "sthr_of_" + sessionID,
				RuntimeInputID: "rin_of_" + sessionID, InputKind: "messages", EventIDsJSON: "[]", Now: time.Now(),
			})
		}); err != nil {
			t.Fatalf("accept the input of %s: %v", sessionID, err)
		}
	}
	carried := map[string]string{}
	for sessionID := range written {
		if err := database.WithWorkspaceReadOnlyTx(ctx, "default", "test.read_owed", func(tx *dbconnect.Tx) error {
			work, err := deliverystore.ReadOwedWorkTx(ctx, tx, "default", sessionID)
			for _, owed := range work {
				if owed.RuntimeInputID == "rin_of_"+sessionID {
					carried[sessionID] = owed.TraceContext
				}
			}
			return err
		}); err != nil {
			t.Fatalf("read the work owed to %s: %v", sessionID, err)
		}
	}
	if !reflect.DeepEqual(carried, written) {
		t.Fatalf("the owed inputs carry the traces %v; want %v", carried, written)
	}
}

func TestDiscoveryMarksAsUrgentOnlyASessionThatOwesAnInterruptStillToBeDelivered(t *testing.T) {
	t.Parallel()
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	client := dbconnect.NewClientForTesting(runtime)
	ctx, controller := runtimefixture.RegisterController(context.Background(), t, client)
	owe := func(sessionID, inputKind, status string) {
		t.Helper()
		if _, err := admin.ExecContext(ctx,
			`INSERT INTO session_runtime_inbox (workspace_id, session_id, session_thread_id, runtime_input_id, input_kind, status, created_at, updated_at)
			 VALUES ('default', $1, $2, $3, $4, $5, clock_timestamp(), clock_timestamp())`,
			sessionID, "sthr_of_"+sessionID, "rin_"+inputKind+"_"+status+"_of_"+sessionID, inputKind, status); err != nil {
			t.Fatalf("store the %s %s of %s: %v", status, inputKind, sessionID, err)
		}
	}
	for _, sessionID := range []string{"sesn_1_message", "sesn_2_interrupt", "sesn_3_interrupt_done", "sesn_4_nothing"} {
		sessionfixture.SeedRuntimeAPISession(t, admin, "default", sessionID, "sthr_of_"+sessionID)
	}
	owe("sesn_1_message", "messages", "queued")
	owe("sesn_2_interrupt", "messages", "queued")
	owe("sesn_2_interrupt", "interrupt_control", "queued")
	owe("sesn_3_interrupt_done", "interrupt_control", "committed")
	owe("sesn_3_interrupt_done", "messages", "queued")
	owe("sesn_4_nothing", "interrupt_control", "committed")

	owed, err := deliverystore.NewPostgreSQLStore(controller.Database(client)).DiscoverOwedSessions(ctx, "", "", 256)
	want := []deliverystore.OwedSession{
		{WorkspaceID: "default", SessionID: "sesn_1_message"},
		{WorkspaceID: "default", SessionID: "sesn_2_interrupt", Urgent: true},
		{WorkspaceID: "default", SessionID: "sesn_3_interrupt_done"},
	}
	if err != nil || !reflect.DeepEqual(owed, want) {
		t.Fatalf("the Sessions that owe work are %+v, %v; want %+v", owed, err, want)
	}
}

func TestAnOwedInputIsReadAsQueuedWhileItWaitsInTheQueueAndAsNotQueuedOnceADeliveryHoldsIt(t *testing.T) {
	t.Parallel()
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	client := dbconnect.NewClientForTesting(runtime)
	ctx, controller := runtimefixture.RegisterController(context.Background(), t, client)
	database := controller.Database(client)
	sessionfixture.SeedRuntimeAPISession(t, admin, "default", "sesn_queued", "sthr_queued")
	if err := database.WithWorkspaceTx(ctx, "default", "test.accept_input", func(tx *dbconnect.Tx) error {
		return runtimecontrol.InsertAcceptedClientInputTx(ctx, tx, runtimecontrol.AcceptedClientInput{
			WorkspaceID: "default", SessionID: "sesn_queued", SessionThreadID: "sthr_queued",
			RuntimeInputID: "rin_queued", InputKind: "messages", EventIDsJSON: "[]", Now: time.Now(),
		})
	}); err != nil {
		t.Fatalf("accept the input: %v", err)
	}
	queued := func() []bool {
		t.Helper()
		var read []bool
		if err := database.WithWorkspaceReadOnlyTx(ctx, "default", "test.read_owed", func(tx *dbconnect.Tx) error {
			work, err := deliverystore.ReadOwedWorkTx(ctx, tx, "default", "sesn_queued")
			for _, owed := range work {
				if owed.RuntimeInputID == "rin_queued" {
					read = append(read, owed.Queued)
				}
			}
			return err
		}); err != nil {
			t.Fatalf("read the owed work: %v", err)
		}
		return read
	}
	if read := queued(); !reflect.DeepEqual(read, []bool{true}) {
		t.Fatalf("the input waiting in the queue is read as queued %v; want once and queued", read)
	}
	if _, err := admin.ExecContext(ctx, `UPDATE session_runtime_inbox SET status = 'delivering', delivery_call_id = 'call_held', delivery_tries = 1,
		binding_id = 'bind_held', binding_generation = 1, target_runtime_id = 'runtime-held' WHERE workspace_id = 'default' AND runtime_input_id = 'rin_queued'`); err != nil {
		t.Fatal(err)
	}
	if read := queued(); !reflect.DeepEqual(read, []bool{false}) {
		t.Fatalf("the input a delivery holds is read as queued %v; want once and not queued", read)
	}
}
