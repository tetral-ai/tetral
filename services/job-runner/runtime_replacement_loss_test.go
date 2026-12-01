package jobrunner

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/queue"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/sessionfixture"
)

func TestPostgreSQLRuntimePromotedReplacementHandsBackTheOldProcessSessions(t *testing.T) {
	for _, scenario := range []struct {
		name                                                                    string
		promote, drainReplacement, laterCandidate, drainOwner, abandonCandidate bool
	}{
		{name: "promoted accepting", promote: true},
		{name: "promoted then draining", promote: true, drainReplacement: true},
		{name: "promoted then draining with later candidate", promote: true, drainReplacement: true, laterCandidate: true},
		{name: "unpromoted candidate retains old owner"},
		{name: "abandoned candidate retains old owner", abandonCandidate: true},
		{name: "current draining owner retains custody", drainOwner: true},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			_, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
			sessionfixture.SeedBridgeAPISession(t, admin, "default", "replacement-session", "replacement-thread")
			seedBridgeAPIRuntimeBinding(t, admin, "default", "replacement-session", "replacement-binding", 1, "replacement-runtime")
			sessionfixture.SeedLostRuntimeStatusFence(t, admin, "replacement-session", "replacement-binding", 1)
			seedBridgeAPIEvent(t, admin, "default", "replacement-session", "replacement-thread", "replacement-event", 1, "user.message", `{"type":"user.message"}`)
			sessionfixture.SeedBridgeAPIRuntimeInbox(t, admin, "default", "replacement-session", "replacement-thread", "replacement-input", "messages", `["replacement-event"]`, "accepted", "replacement-binding", "replacement-runtime", 1, 1)
			request, err := runtimecontrol.RuntimeInputEnqueueRequest("default", "replacement-session", runtimecontrol.AcceptedRuntimeInput{
				SessionThreadID: "replacement-thread", RuntimeInputID: "replacement-input", InputKind: "messages", EventIDsJSON: `["replacement-event"]`, SequenceFrom: sql.NullInt64{Int64: 1, Valid: true}, SequenceTo: sql.NullInt64{Int64: 1, Valid: true},
			}, time.Now())
			if err != nil {
				t.Fatal(err)
			}
			request.ID = "replacement-job"
			if _, err := queue.NewPostgreSQLStore(dbconnect.NewClientForTesting(admin)).Enqueue(context.Background(), request); err != nil {
				t.Fatal(err)
			}
			installed := storagetest.OpenRuntimeRoleDBWithTracer(t, admin, nil)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			registry := dbconnect.NewClientForTesting(admin)
			replacement := runtimecontrol.ProcessIdentity{RuntimeID: "replacement-runtime", ID: "replacement-p2"}
			candidate, err := runtimecontrol.RegisterProcess(ctx, registry, replacement, runtimecontrol.Registration{Address: "127.0.0.1:1", Capacity: 64})
			if err != nil {
				t.Fatal(err)
			}
			report := func(identity runtimecontrol.ProcessIdentity, receipt, phase string) {
				t.Helper()
				if _, _, err := runtimecontrol.ReportProcess(ctx, registry, identity, receipt, phase, runtimecontrol.DefaultAuthority()); err != nil {
					t.Fatal(err)
				}
			}
			if scenario.promote {
				report(replacement, candidate.RegistrationReceipt, runtimecontrol.ProcessAccepting)
			}
			if scenario.drainReplacement || scenario.abandonCandidate {
				report(replacement, candidate.RegistrationReceipt, runtimecontrol.ProcessDraining)
			}
			if scenario.laterCandidate {
				later := replacement
				later.ID = "replacement-p3"
				if _, err := runtimecontrol.RegisterProcess(ctx, registry, later, runtimecontrol.Registration{Address: "127.0.0.1:1", Capacity: 64}); err != nil {
					t.Fatal(err)
				}
			}
			binding := runtimecontrol.Binding{BindingID: "replacement-binding", BindingGeneration: 1, RuntimeID: replacement.RuntimeID, RuntimeProcessID: "process_replacement-runtime"}
			if scenario.drainOwner {
				var receipt string
				if err := admin.QueryRowContext(ctx, `SELECT registration_receipt FROM runtime_processes WHERE runtime_process_id=$1`, binding.RuntimeProcessID).Scan(&receipt); err != nil {
					t.Fatal(err)
				}
				report(runtimecontrol.ProcessIdentity{RuntimeID: binding.RuntimeID, ID: binding.RuntimeProcessID}, receipt, runtimecontrol.ProcessDraining)
			}
			observer := &RuntimeObserver{Client: dbconnect.NewClientForTesting(storagetest.OpenRuntimeRoleDBWithTracer(t, installed, nil))}
			type effects struct {
				bindings, statusBindings, events, jobs int
				inbox, job                             string
			}
			read := func() effects {
				t.Helper()
				var state effects
				if err := admin.QueryRowContext(ctx, `SELECT (SELECT count(*) FROM session_runtime_bindings WHERE session_id='replacement-session'),(SELECT count(*) FROM session_runtime_status WHERE session_id='replacement-session' AND binding_id IS NOT NULL),(SELECT count(*) FROM session_events WHERE session_id='replacement-session'),(SELECT count(*) FROM queue_jobs)`).Scan(&state.bindings, &state.statusBindings, &state.events, &state.jobs); err != nil {
					t.Fatal(err)
				}
				if err := admin.QueryRowContext(ctx, `SELECT (SELECT status FROM session_runtime_inbox WHERE runtime_input_id='replacement-input'),(SELECT status FROM queue_jobs WHERE id='replacement-job')`).Scan(&state.inbox, &state.job); err != nil {
					t.Fatal(err)
				}
				return state
			}
			after := read()
			wantInbox := "accepted"
			if scenario.promote {
				wantInbox = "queued"
			}
			if after.inbox != wantInbox || after.job != queue.StatusPending || after.jobs != 1 {
				t.Fatalf("input/Queue custody=%+v want %s/pending with original one job", after, wantInbox)
			}
			wantBindings := 1
			if scenario.promote {
				wantBindings = 0
			}
			if after.bindings != wantBindings || after.statusBindings != wantBindings {
				t.Fatalf("durable custody=%+v want bindings=%d", after, wantBindings)
			}
			if retired := observer.Observe(ctx); retired != 0 {
				t.Fatalf("an observer pass retired %d Runtimes; want none, every process reports in time", retired)
			}
			if got := read(); got != after {
				t.Fatalf("a later pass changed the effects: before=%+v after=%+v", after, got)
			}
		})
	}
}
