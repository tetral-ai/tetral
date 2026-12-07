package runtimeapistore

import (
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/runtimefixture"
	"github.com/tetral-ai/tetral/internal/workspace"
)

func (h *heldThread) isArchived() {
	h.t.Helper()
	if _, err := h.sessions.Archive(h.ctx, workspace.DefaultID, h.session); err != nil {
		h.t.Fatalf("the archive of the Session: %v", err)
	}
}

func (h *heldThread) passesItsIdleTime() {
	h.t.Helper()
	if _, err := h.admin.ExecContext(h.ctx, `UPDATE session_runtime_status SET cleanup_after = clock_timestamp() - interval '1 second' WHERE session_id = $1`, h.session); err != nil {
		h.t.Fatal(err)
	}
}

func (h *heldThread) isReleasedAsIdle() runtimecontrol.IdleRelease {
	h.t.Helper()
	var release runtimecontrol.IdleRelease
	if err := h.client.WithWorkspaceTx(h.ctx, "default", "test.release_idle_session", func(tx *dbconnect.Tx) error {
		var err error
		release, err = runtimecontrol.ReleaseIdleSessionTx(h.ctx, tx, "default", h.session, time.Hour)
		return err
	}); err != nil {
		h.t.Fatalf("the release of the idle Session: %v", err)
	}
	return release
}

func (h *heldThread) bound() bool {
	h.t.Helper()
	var bound bool
	if err := h.admin.QueryRowContext(h.ctx, `SELECT EXISTS (SELECT 1 FROM session_runtime_bindings WHERE session_id = $1)`, h.session).Scan(&bound); err != nil {
		h.t.Fatal(err)
	}
	return bound
}

func TestASessionThatGivesUpItsRuntimeWhileIdleLeavesNothingOfAReviewerThreadUnsettledAndSettlesItOnce(t *testing.T) {
	t.Parallel()
	routes := []struct {
		name     string
		gives    func(h *heldThread)
		again    func(h *heldThread)
		releases bool
	}{
		{name: "passes its idle time and is released", releases: true,
			gives: func(h *heldThread) { h.passesItsIdleTime() },
			again: func(h *heldThread) { h.passesItsIdleTime() }},
		{name: "is archived and is released", releases: true,
			gives: func(h *heldThread) { h.isArchived() },
			again: func(h *heldThread) { h.passesItsIdleTime() }},
		{name: "is archived and loses its Runtime",
			gives: func(h *heldThread) { h.isArchived(); h.losesItsRuntime() },
			again: func(h *heldThread) { h.passesItsIdleTime() }},
	}
	for r, route := range routes {
		for i, state := range whatAReviewLeavesOnItsThread(t) {
			t.Run(route.name+" while its reviewer thread "+state.name, func(t *testing.T) {
				h := newEngineBench(t).threadOf(fmt.Sprintf("reviewer_release_%d_%d", r, i))
				h.startRun(h.say("build it"))
				review := h.review("review_1")
				placed := state.place(review)
				h.rest("end_turn")
				events := review.holds().Events
				left := review.unsettled()

				route.gives(h)
				released := route.releases
				if route.releases {
					released = h.isReleasedAsIdle().Released
				}

				want := state.settled()
				held := review.holds()
				written := held.Events - events
				held.Events = 0
				if released != route.releases || h.bound() || !reflect.DeepEqual(held, want) {
					t.Fatalf("the Session was released: %t, is bound: %t, and its reviewer thread, which held %+v unsettled, is left with %+v; want it released: %t, not bound, and the thread with %+v",
						released, h.bound(), left, held, route.releases, want)
				}
				if after := review.unsettled(); after != (unsettled{}) {
					t.Fatalf("the Session gave up its Runtime with %+v of its reviewer thread not settled; want nothing", after)
				}
				if placed.use != "" {
					closed, cancels := review.closedCall(placed)
					if !reflect.DeepEqual(closed.Results, []string{state.result}) || closed.Parts != 1 || cancels != state.cancels {
						t.Fatalf("the reviewer's call is left as %+v with %d cancel instructions; want the one result %q and %d", closed, cancels, state.result, state.cancels)
					}
				}
				if served := review.servedToADeveloper(); len(served) != 0 {
					t.Fatalf("a developer is served %q of the reviewer thread; want nothing", served)
				}

				second := runtimecontrol.ProcessIdentity{RuntimeID: benchRuntime, ID: "process-2"}
				runtimefixture.AcceptingProcess(h.ctx, t, h.client, second, 256)
				if again := runtimefixture.Bind(h.ctx, t, h.client, "default", h.session); again.BindingGeneration == h.binding.BindingGeneration {
					t.Fatalf("the Session is bound again as %+v; want a later generation", again)
				}
				route.again(h)
				if again := h.isReleasedAsIdle(); !again.Released {
					t.Fatalf("the Session bound again was released as %+v; want it released", again)
				}
				if placed.late != nil {
					placed.late()
				}
				after := review.holds()
				if after.Events != events+written {
					t.Fatalf("the second release and the machine's late report wrote %d more events in the reviewer thread; want none", after.Events-events-written)
				}
				after.Events = 0
				if !reflect.DeepEqual(after, want) {
					t.Fatalf("the second release and the machine's late report left the reviewer thread with %+v; want %+v", after, want)
				}
			})
		}
	}
}
