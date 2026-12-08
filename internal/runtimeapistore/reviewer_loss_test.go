package runtimeapistore

import (
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/runtimefixture"
)

type heldByAThread struct {
	Requests string
	Calls    string
	Machine  string
	Sent     string
	Inputs   string
	Retries  string
	Recovery bool
	Events   int
}

func (h *heldThread) holds() heldByAThread {
	h.t.Helper()
	var held heldByAThread
	if err := h.admin.QueryRowContext(h.ctx, `SELECT
		COALESCE((SELECT string_agg(request_kind || ':' || state || ':' || COALESCE(error_kind, ''), ' ' ORDER BY start_sequence) FROM session_model_requests WHERE session_id = $1 AND session_thread_id = $2), ''),
		COALESCE((SELECT string_agg(status || ':' || COALESCE(decision, '') || ':' || (result_event_id IS NOT NULL), ' ' ORDER BY tool_use_event_id) FROM session_tool_calls WHERE session_id = $1 AND session_thread_id = $2), ''),
		COALESCE((SELECT string_agg(execution_state || ':' || (consumed_by_terminal_event_id IS NOT NULL), ' ' ORDER BY tool_use_event_id) FROM session_runtime_tool_results WHERE session_id = $1 AND session_thread_id = $2), ''),
		COALESCE((SELECT string_agg(type, ' ' ORDER BY created_at, message_id) FROM session_tool_dispatches WHERE session_id = $1 AND session_thread_id = $2), ''),
		COALESCE((SELECT string_agg(input_kind || ':' || status, ' ' ORDER BY accept_order) FROM session_runtime_inbox WHERE session_id = $1 AND session_thread_id = $2), ''),
		(SELECT concat_ws(':', status, provider_attempts, compaction_attempts, CASE WHEN retry_at IS NULL THEN 'no retry' ELSE 'retry' END) FROM session_threads WHERE session_id = $1 AND id = $2),
		(SELECT recovery_id IS NOT NULL FROM session_threads WHERE session_id = $1 AND id = $2),
		(SELECT count(*) FROM session_events WHERE session_id = $1 AND session_thread_id = $2)`,
		h.session, h.thread).Scan(&held.Requests, &held.Calls, &held.Machine, &held.Sent, &held.Inputs, &held.Retries, &held.Recovery, &held.Events); err != nil {
		h.t.Fatal(err)
	}
	return held
}

func (h *heldThread) isBoundAgainAndLosesThatRuntimeToo() {
	h.t.Helper()
	second := runtimecontrol.ProcessIdentity{RuntimeID: benchRuntime, ID: "process-2"}
	runtimefixture.AcceptingProcess(h.ctx, h.t, h.client, second, 256)
	held := runtimefixture.Bind(h.ctx, h.t, h.client, "default", h.session)
	if held.BindingGeneration == h.binding.BindingGeneration || held.RuntimeProcessID != second.ID {
		h.t.Fatalf("the Session is bound again as %+v; want a later generation on the second process", held)
	}
	if err := h.client.WithTx(h.ctx, "test.runtime_lost_again", nil, func(tx *dbconnect.Tx) error {
		var now time.Time
		if err := tx.QueryRow(h.ctx, `SELECT clock_timestamp()`).Scan(&now); err != nil {
			return err
		}
		retired, err := runtimecontrol.RetireProcessTx(h.ctx, tx, second, runtimecontrol.AuthorityFrom(h.ctx), now)
		if err == nil && retired.Sessions != 1 {
			return fmt.Errorf("the second retired process held %d Sessions", retired.Sessions)
		}
		return err
	}); err != nil {
		h.t.Fatalf("the second loss of the Runtime: %v", err)
	}
}

type leftOnAReviewerThread struct {
	name     string
	place    func(review *heldReview) placedCall
	requests string
	calls    string
	machine  string
	sent     string
	inputs   string
	result   string
	cancels  int
}

func (state leftOnAReviewerThread) settled() heldByAThread {
	return heldByAThread{Requests: state.requests, Calls: state.calls, Machine: state.machine, Sent: state.sent, Inputs: state.inputs, Retries: "idle:0:0:no retry"}
}

func whatAReviewLeavesOnItsThread(t *testing.T) []leftOnAReviewerThread {
	t.Helper()
	const ended, opening = "approval_reviewer:completed:", "approval_review:committed"
	states := []leftOnAReviewerThread{
		{name: "has a request that is open", requests: "approval_reviewer:failed:runtime_lost", inputs: opening, place: func(review *heldReview) placedCall {
			review.opens().asks()
			return placedCall{}
		}},
		{name: "has a summary request that is open", requests: "compaction_summary:failed:runtime_lost", inputs: opening, place: func(review *heldReview) placedCall {
			review.opens().asksForASummary("sync")
			return placedCall{}
		}},
		{name: "has an input that is not committed", inputs: "approval_review:cancelled", place: func(review *heldReview) placedCall { return placedCall{} }},
		{name: "has a call that was declared on its open request", requests: "approval_reviewer:failed:runtime_lost", calls: "cancelled:allow:true", inputs: opening, result: noEffect,
			place: func(review *heldReview) placedCall {
				review.opens().asks()
				return placedCall{use: review.declare(readOnlyCommand("toolu_read", "git status"))}
			}},
	}
	for _, cut := range reviewerCuts {
		state := leftOnAReviewerThread{name: "has a call that " + cut.name, requests: ended, calls: map[string]string{"cancelled allow": "cancelled:allow:true", "resolved allow": "resolved:allow:true"}[cut.call],
			inputs: opening, result: cut.result, cancels: cut.cancels}
		state.place = func(review *heldReview) placedCall { return cut.place(review.opens()) }
		switch cut.name {
		case "was declared and not admitted":
		case "was admitted and waits for its computer's preparation":
			state.machine, state.sent = "consumed:true", "tool.execute"
		case "had its instruction sent":
			state.machine, state.sent = "consumed:true", "tool.execute tool.cancel"
		case "reported its end and its result was not read":
			state.machine, state.sent = "consumed:true", "tool.execute"
		default:
			t.Fatalf("the cut %q has no expectation", cut.name)
		}
		states = append(states, state)
	}
	return states
}

func TestTheLossOfARuntimeSettlesEverythingOfAReviewerThreadOnceAndOwesItNoRetryAndNoRecovery(t *testing.T) {
	t.Parallel()
	for i, state := range whatAReviewLeavesOnItsThread(t) {
		t.Run(state.name, func(t *testing.T) {
			h := newEngineBench(t).threadOf(fmt.Sprintf("reviewer_loss_%d", i))
			h.startRun(h.say("build it"))
			review := h.review("review_1")
			placed := state.place(review)
			events := review.holds().Events

			h.losesItsRuntime()

			want := state.settled()
			held := review.holds()
			written := held.Events - events
			held.Events = 0
			if !reflect.DeepEqual(held, want) {
				t.Fatalf("the loss of the Runtime left the reviewer thread with %+v; want %+v", held, want)
			}
			if left := review.unsettled(); left != (unsettled{}) {
				t.Fatalf("the loss of the Runtime left %+v of the reviewer thread not settled; want nothing", left)
			}
			if placed.use != "" {
				closed, cancels := review.closedCall(placed)
				if !reflect.DeepEqual(closed.Results, []string{state.result}) || closed.Parts != 1 || cancels != state.cancels {
					t.Fatalf("the loss of the Runtime left the reviewer's call as %+v with %d cancel instructions; want the one result %q and %d", closed, cancels, state.result, state.cancels)
				}
			}
			if reviewed := h.holds(); !reviewed.Recovery {
				t.Fatalf("the loss of the Runtime left the reviewed thread as %+v; want it owed a recovery, as a thread that goes on is", reviewed)
			}
			if served := review.servedToADeveloper(); len(served) != 0 {
				t.Fatalf("a developer is served %q of the reviewer thread; want nothing", served)
			}

			h.isBoundAgainAndLosesThatRuntimeToo()

			again := review.holds()
			if again.Events != events+written {
				t.Fatalf("the second loss wrote %d more events in the reviewer thread; want none", again.Events-events-written)
			}
			again.Events = 0
			if !reflect.DeepEqual(again, want) {
				t.Fatalf("the second loss left the reviewer thread with %+v; want it as the first left it: %+v", again, want)
			}
			if placed.late != nil {
				placed.late()
			}
			after := review.holds()
			if after.Events != events+written {
				t.Fatalf("the machine's late report wrote %d more events in the reviewer thread; want none", after.Events-events-written)
			}
			after.Events = 0
			if !reflect.DeepEqual(after, want) {
				t.Fatalf("the machine's late report left the reviewer thread with %+v; want %+v", after, want)
			}
		})
	}
}
