package deliverystore_test

import (
	"context"
	"reflect"
	"testing"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/deliverystore"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/runtimefixture"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/sessionfixture"
)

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
