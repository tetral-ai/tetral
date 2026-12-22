package integration

import (
	"fmt"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

func (v *conversation) runStarts(session string) []string {
	v.c.t.Helper()
	var starts []string
	for _, call := range v.controller.callsOf("WriteEvent") {
		if !writes(session, "session.status_running")(call.request) || len(call.answers) != 1 {
			continue
		}
		if decoded(v.c.t, call.answers[0], &agentcontrollerv1.WriteEventResponse{}).GetCommitted() == nil {
			continue
		}
		start := decoded(v.c.t, call.request, &agentcontrollerv1.WriteEventRequest{})
		starts = append(starts, fmt.Sprintf("%s takes %s", start.GetRuntimeWriteId(), strings.Join(start.GetRunInputIds(), ",")))
	}
	return starts
}

func (c *engineChain) runsOfMessages(session string) []string {
	c.t.Helper()
	rows, err := c.admin.Query(`SELECT status || ' in ' || coalesce(run_id, 'no run') FROM session_runtime_inbox WHERE session_id=$1 AND input_kind='messages' ORDER BY accept_order`, session)
	if err != nil {
		c.t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	var runs []string
	for rows.Next() {
		var run string
		if err := rows.Scan(&run); err != nil {
			c.t.Fatal(err)
		}
		runs = append(runs, run)
	}
	if err := rows.Err(); err != nil {
		c.t.Fatal(err)
	}
	return runs
}

func (v *conversation) eachMessageInItsOwnRun(session string) {
	v.c.t.Helper()
	inbox := v.c.inbox(session)
	if len(inbox) != 2 {
		v.c.t.Fatalf("the Session's stored inputs are %+v; want its two messages", inbox)
	}
	starts := []string{"run:" + inbox[0].id + " takes " + inbox[0].id, "run:" + inbox[1].id + " takes " + inbox[1].id}
	if got := v.runStarts(session); !reflect.DeepEqual(got, starts) {
		v.c.t.Fatalf("the runs were started as %q; want %q, each named after the one message it takes", got, starts)
	}
	runs := v.c.runsOfMessages(session)
	if len(runs) != 2 || !strings.HasPrefix(runs[0], "committed in ") || !strings.HasPrefix(runs[1], "committed in ") || strings.HasSuffix(runs[0], "no run") || strings.HasSuffix(runs[1], "no run") || runs[0] == runs[1] {
		v.c.t.Fatalf("the two messages are stored as %q; want each committed in a run of its own", runs)
	}
}

func TestAMessageThatReachesARunBeforeTheRunCommittedItsOwnMessageIsLeftOutOfItsFirstRequestAndReadByTheNextOfTheSameRun(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	session := c.createSession(v.key, v.agent)
	ownCommit := v.controller.hold("CommitInputs", beforeTheCall, commitsNoInterrupt)
	v.provider.answers("first", "the first message", "the first reply")
	v.provider.answers("second", "the second message", "the second reply")
	c.sendMessage(v.key, session, "the first message")
	ownCommit.await(30 * time.Second)
	c.sendMessage(v.key, session, "the second message")
	c.awaitDelivered(session, 2, "runtime-1")
	if got, want := statuses(c.inbox(session)), []string{"messages accepted", "messages accepted"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("with the run's own commit held the stored inputs are %q; want %q, both held by the Runtime", got, want)
	}
	ownCommit.release()

	first := v.provider.reached("first", "finished", 30*time.Second).asked(t)
	if history := []string{"user: the first message"}; !reflect.DeepEqual(first.history, history) {
		t.Fatalf("the first request asked the model %q; want %q, without the message that came once the request was prepared", first.history, history)
	}
	second := v.provider.reached("second", "finished", 30*time.Second).asked(t)
	if history := []string{"user: the first message", "assistant: the first reply", "user: the second message"}; !reflect.DeepEqual(second.history, history) {
		t.Fatalf("the second request asked the model %q; want %q", second.history, history)
	}
	c.awaitTranscript(v.key, session, 30*time.Second,
		"session.thread_created", "user.message the first message", "session.status_running", "user.message the second message",
		"span.model_request_start", "agent.message the first reply", "span.model_request_end is_error=false",
		"span.model_request_start", "agent.message the second reply", "span.model_request_end is_error=false", "session.status_idle end_turn")
	c.inOneRun(session, 2)
	if arrivals, loads, starts := len(v.provider.arrivals()), len(v.loadsOf(session)), len(v.runStarts(session)); arrivals != 2 || loads != 1 || starts != 1 {
		t.Fatalf("the model was asked %d times, the thread read %d times and a run started %d times; want 2, 1 and 1", arrivals, loads, starts)
	}
}

func TestATurnEndedWithAnErrorBeforeItCommittedItsMessageIsReadAgainAndTheNextMessageStartsARunOfItsOwn(t *testing.T) {
	t.Parallel()
	for _, comes := range []string{"once the failed run closes", "before the run fails"} {
		t.Run(comes, func(t *testing.T) {
			besideOtherTests(t)
			v := newRelayedConversation(t)
			c := v.c
			made := c.call(http.MethodPost, "/v1/drives", apiKey(v.key), map[string]any{})
			if made.status != http.StatusCreated {
				t.Fatalf("create the drive: %d %s", made.status, made.body)
			}
			drive, _ := made.json(t)["id"].(string)
			created := c.call(http.MethodPost, "/v1/sessions", apiKey(v.key), map[string]any{
				"agent": v.agent, "vault_ids": []any{}, "drives": []any{map[string]any{"drive_id": drive, "access": "read_write"}},
			})
			if created.status != http.StatusOK {
				t.Fatalf("create the Session: %d %s", created.status, created.body)
			}
			session, _ := created.json(t)["id"].(string)
			var reads []*heldCall
			for range 4 {
				reads = append(reads, v.controller.hold("ReadDriveSettings", beforeTheCall, of(session)))
			}
			closing := v.controller.hold("FinishIdle", beforeItsAnswer, of(session))
			c.sendMessage(v.key, session, "the first message")
			v.provider.answers("second", "the second message", "the second reply")
			second := func() {
				c.sendMessage(v.key, session, "the second message")
				c.awaitDelivered(session, 2, "runtime-1")
			}
			early := comes == "before the run fails"
			for index, read := range reads {
				read.await(30 * time.Second)
				if early && index == len(reads)-1 {
					second()
				}
				read.lose()
			}
			closing.await(30 * time.Second)
			stored := []string{"messages committed"}
			if early {
				stored = append(stored, "messages accepted")
			}
			if got := statuses(c.inbox(session)); !reflect.DeepEqual(got, stored) {
				t.Fatalf("with the answer of the turn's closing held the stored inputs are %q; want %q, only the run's own message stored by the closing", got, stored)
			}
			if !early {
				second()
			}
			closing.release()

			asked := v.provider.reached("second", "finished", 30*time.Second).asked(t)
			if history := []string{"user: the first message", "user: the second message"}; !reflect.DeepEqual(asked.history, history) {
				t.Fatalf("the run of the second message asked the model %q; want %q", asked.history, history)
			}
			shown := []string{"session.thread_created", "user.message the first message", "session.status_running"}
			for range 3 {
				shown = append(append(shown, failedRequest()...), "session.status_rescheduled")
			}
			if early {
				shown = append(shown, "user.message the second message")
			}
			shown = append(append(shown, failedRequest()...), "session.error unknown_error: internal error", "session.status_idle retries_exhausted")
			if !early {
				shown = append(shown, "user.message the second message")
			}
			shown = append(shown, "session.status_running", "span.model_request_start", "agent.message the second reply", "span.model_request_end is_error=false", "session.status_idle end_turn")
			c.awaitTranscript(v.key, session, 30*time.Second, shown...)
			v.eachMessageInItsOwnRun(session)
			var waits []string
			for _, call := range v.controller.callsOf("WriteRequestEnd") {
				if again := decoded(t, call.request, &agentcontrollerv1.WriteRequestEndRequest{}).GetReschedule(); again != nil {
					waits = append(waits, fmt.Sprintf("attempt %d after %d ms", again.GetAttempt(), again.GetBackoffMs()))
				}
			}
			if want := []string{"attempt 1 after 1000 ms", "attempt 2 after 2000 ms", "attempt 3 after 4000 ms"}; !slices.Equal(waits, want) {
				t.Fatalf("the failed request was asked again as %q; want each wait twice the one before, %q", waits, want)
			}
			loads := v.loadsOf(session)
			if arrivals := len(v.provider.arrivals()); arrivals != 1 || len(loads) != 2 || loads[1].GetRecoveryRef() != nil {
				t.Fatalf("the model was asked %d times and the thread read %d times; want one request, of the second run, and a second read, of no recovery, after the closing stored the first message", arrivals, len(loads))
			}
		})
	}
}
