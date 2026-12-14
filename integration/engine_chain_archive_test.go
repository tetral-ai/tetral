package integration

import (
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"

	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

func (c *engineChain) sessionShows(key, session string) (string, bool) {
	c.t.Helper()
	answer := c.call(http.MethodGet, "/v1/sessions/"+session+"", apiKey(key), nil)
	if answer.status != http.StatusOK {
		c.t.Fatalf("read of %s = %d %s", session, answer.status, answer.body)
	}
	body := answer.json(c.t)
	shown, _ := body["status"].(string)
	return shown, body["archived_at"] != nil
}

func (c *engineChain) archive(key, session string) {
	c.t.Helper()
	if shown, archived := c.sessionShows(key, session); shown != "idle" || archived {
		c.t.Fatalf("before the archive %s shows status %q, archived %v; want idle and not archived", session, shown, archived)
	}
	answer := c.call(http.MethodPost, "/v1/sessions/"+session+"/archive", apiKey(key), nil)
	if answer.status != http.StatusOK {
		c.t.Fatalf("archive of %s = %d %s; want 200", session, answer.status, answer.body)
	}
	if shown, archived := c.sessionShows(key, session); shown != "idle" || !archived {
		c.t.Fatalf("after the archive %s shows status %q, archived %v; want idle and archived", session, shown, archived)
	}
}

func TestEngineChainAnIdleSessionIsArchivedWhileItsMessageWaitsAndTheMessageIsVoided(t *testing.T) {
	besideOtherTests(t)
	c := newEngineChain(t)
	c.init()
	provider := c.withModel()
	key := c.createWorkspace("first")
	c.removeRuntime("runtime-1")
	c.start()
	agent := c.createAgent(key, "agent")
	archived := c.createSession(key, agent)
	c.sendMessage(key, archived, "a message no Runtime has taken")
	if state := c.inputs(archived); state != "inbox=queued owed=1 errors=0 messages=1" {
		t.Fatalf("before the archive: %s", state)
	}

	c.archive(key, archived)

	if state := c.inputs(archived); state != "inbox=cancelled owed=0 errors=0 messages=1" {
		t.Fatalf("after the archive: %s", state)
	}
	if answer := c.call(http.MethodPost, "/v1/sessions/"+archived+"/archive", apiKey(key), nil); answer.status != http.StatusOK {
		t.Fatalf("a second archive = %d %s; want 200", answer.status, answer.body)
	}

	c.startRuntime("runtime-1", 40, 41, 4)
	other := c.createSession(key, agent)
	provider.answers("other", "a message for the Runtime", "a reply to the other Session")
	c.sendMessage(key, other, "a message for the Runtime")
	c.awaitDelivered(other, 1, "runtime-1")
	c.awaitAnswered(key, other, "a message for the Runtime", "a reply to the other Session")
	if _, bound := c.binding(archived); bound {
		t.Fatal("the archived Session was placed on the Runtime")
	}
	if state := c.inputs(archived); state != "inbox=cancelled owed=0 errors=0 messages=1" {
		t.Fatalf("after a Runtime took another Session's message: %s", state)
	}
}

func TestEngineChainAnIdleThreadIsArchivedWhileItsMessageWaitsAndTheMessageIsVoided(t *testing.T) {
	besideOtherTests(t)
	c := newEngineChain(t)
	c.init()
	key := c.createWorkspace("first")
	c.removeRuntime("runtime-1")
	c.start()
	session := c.createSession(key, c.createAgent(key, "agent"))
	c.sendMessage(key, session, "a message no Runtime has taken")
	thread := c.mainThread(session)
	path := "/v1/sessions/" + session + "/threads/" + thread
	shown := func() (string, bool) {
		answer := c.call(http.MethodGet, path+"", apiKey(key), nil)
		if answer.status != http.StatusOK {
			t.Fatalf("read of the thread = %d %s", answer.status, answer.body)
		}
		body := answer.json(t)
		status, _ := body["status"].(string)
		return status, body["archived_at"] != nil
	}
	if status, archived := shown(); status != "idle" || archived {
		t.Fatalf("before the archive the thread shows status %q, archived %v; want idle and not archived", status, archived)
	}

	if answer := c.call(http.MethodPost, path+"/archive", apiKey(key), nil); answer.status != http.StatusOK {
		t.Fatalf("archive of the thread = %d %s; want 200", answer.status, answer.body)
	}

	if status, archived := shown(); status != "idle" || !archived {
		t.Fatalf("after the archive the thread shows status %q, archived %v; want idle and archived", status, archived)
	}
	if state := c.inputs(session); state != "inbox=cancelled owed=0 errors=0 messages=1" {
		t.Fatalf("after the archive: %s", state)
	}
}

func TestEngineChainAnIdleSessionIsArchivedWhileARuntimeHoldsItsMessageAndTheRuntimeLetsTheVoidedMessageGo(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t, upkeepRunsEverySecond)
	c := v.c
	c.expectsErrors("agent-controller", "runtime_declaration_rejected")
	session := c.createSession(v.key, v.agent)
	runStart := v.controller.hold("WriteEvent", beforeTheCall, nil)
	c.sendMessage(v.key, session, "a message the Runtime holds")
	runStart.await(30 * time.Second)
	c.awaitDelivered(session, 1, "runtime-1")
	if state := c.inputs(session); state != "inbox=accepted owed=0 errors=0 messages=1" {
		t.Fatalf("with the Runtime's first write held: %s", state)
	}

	c.archive(v.key, session)

	if state := c.inputs(session); state != "inbox=cancelled owed=0 errors=0 messages=1" {
		t.Fatalf("after the archive: %s", state)
	}
	runStart.release()
	c.eventually("the archived Session's Runtime released", time.Minute, func() (bool, string) {
		b, bound := c.binding(session)
		return !bound, b.runtimeID
	})
	var writes []relayedCall
	c.eventually("the Runtime's held start of a run has its answer", 30*time.Second, func() (bool, string) {
		writes = v.controller.callsOf("WriteEvent")
		return len(writes) != 0 && writes[0].ended, fmt.Sprint(len(writes), " writes")
	})
	if len(writes) != 1 || !writes[0].ended || writes[0].code != codes.OK || len(writes[0].answers) != 1 ||
		decoded(t, writes[0].answers[0], &agentcontrollerv1.WriteEventResponse{}).GetStale() == nil {
		t.Fatalf("the Runtime's writes of the voided message were %+v; want its one start of a run answered stale", writes)
	}
	for _, method := range []string{"CommitInputs", "StoreThreadPrompt", "CommitRuntimeTermination"} {
		if calls := v.controller.callsOf(method); len(calls) != 0 {
			t.Fatalf("after its start of a run was answered stale the Runtime called %s %d times; want no further write", method, len(calls))
		}
	}
	if state := c.inputs(session); state != "inbox=cancelled owed=0 errors=0 messages=1" {
		t.Fatalf("after the Runtime's write: %s", state)
	}
	if shown, archived := c.sessionShows(v.key, session); shown != "idle" || !archived {
		t.Fatalf("after the Runtime's write the Session shows status %q, archived %v", shown, archived)
	}
	v.awaitTranscript(session, 10*time.Second, "session.thread_created", "user.message a message the Runtime holds")
}

type lockWaiter struct {
	backend   int
	Statement string
	Read      string
}

func (c *engineChain) waitingForALockOf(holder int) []lockWaiter {
	c.t.Helper()
	rows, err := c.admin.Query(`SELECT waiter.pid, regexp_replace(btrim(waiter.query), '\s+', ' ', 'g'),
		coalesce((SELECT string_agg(DISTINCT read.relname, ' ' ORDER BY read.relname) FROM pg_locks held JOIN pg_class read ON read.oid=held.relation
			WHERE held.pid=waiter.pid AND held.granted AND held.locktype='relation' AND read.relkind='r'), '')
		FROM pg_stat_activity waiter
		WHERE waiter.datname=current_database() AND waiter.wait_event_type='Lock' AND $1 = ANY(pg_blocking_pids(waiter.pid)) ORDER BY waiter.pid`, holder)
	if err != nil {
		c.t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	var waiting []lockWaiter
	for rows.Next() {
		var waiter lockWaiter
		if err := rows.Scan(&waiter.backend, &waiter.Statement, &waiter.Read); err != nil {
			c.t.Fatal(err)
		}
		waiting = append(waiting, waiter)
	}
	if err := rows.Err(); err != nil {
		c.t.Fatal(err)
	}
	return waiting
}

func TestEngineChainAThreadArchiveAndARuntimesStartOfARunAtTheSameTimeBothEndWithNoInternalError(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	session := c.createSession(v.key, v.agent)
	thread := c.mainThread(session)
	v.provider.answers("first", "a message the Runtime holds", "a reply after the archive was refused")
	holder, err := c.admin.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = holder.Rollback() }()
	var holding int
	if err := holder.QueryRow(`SELECT pg_backend_pid()`).Scan(&holding); err != nil {
		t.Fatal(err)
	}
	startsTheRun := writes(session, "session.status_running")
	startsOfTheRun := func() []string {
		var starts []string
		for _, call := range v.controller.callsOf("WriteEvent") {
			if !startsTheRun(call.request) {
				continue
			}
			if !call.ended {
				starts = append(starts, "not yet answered")
				continue
			}
			starts = append(starts, call.code.String())
		}
		return starts
	}
	theOneWaitingFor := func(what string, ahead int, is func(lockWaiter) bool) int {
		t.Helper()
		var found []lockWaiter
		c.eventually(what+", with the Runtime's one start of the run not yet answered", 10*time.Second, func() (bool, string) {
			starts := startsOfTheRun()
			waiting := c.waitingForALockOf(ahead)
			found = nil
			for _, waiter := range waiting {
				if is(waiter) {
					found = append(found, waiter)
				}
			}
			return slices.Equal(starts, []string{"not yet answered"}) && len(found) == 1,
				fmt.Sprintf("starts of the run %q, statements waiting for a lock of backend %d: %+v", starts, ahead, waiting)
		})
		return found[0].backend
	}
	const (
		lockOfTheRuntimesBinding = "SELECT runtime_id, runtime_process_id FROM session_runtime_bindings WHERE workspace_id=$1 AND session_id=$2 AND binding_id=$3 AND binding_generation=$4 FOR UPDATE"
		lockOfTheSession         = "SELECT pg_advisory_xact_lock($1, $2)"
	)

	runStart := v.controller.hold("WriteEvent", beforeTheCall, startsTheRun)
	c.sendMessage(v.key, session, "a message the Runtime holds")
	runStart.await(30 * time.Second)
	c.awaitDelivered(session, 1, "runtime-1")
	if _, err := holder.Exec(`SELECT 1 FROM session_runtime_bindings WHERE session_id=$1 FOR UPDATE`, session); err != nil {
		t.Fatal(err)
	}
	runStart.release()
	starting := theOneWaitingFor("the start of the run waits for the binding the test holds", holding, func(waiter lockWaiter) bool {
		return waiter.Statement == lockOfTheRuntimesBinding
	})
	archived := make(chan publicAnswer, 1)
	go func() {
		archived <- c.call(http.MethodPost, "/v1/sessions/"+session+"/threads/"+thread+"/archive", apiKey(v.key), nil)
	}()
	theOneWaitingFor("the archive waits behind the start of the run", starting, func(waiter lockWaiter) bool {
		return waiter.Statement == lockOfTheSession && slices.Contains(strings.Fields(waiter.Read), "session_threads")
	})

	if err := holder.Rollback(); err != nil {
		t.Fatal(err)
	}

	if archive := <-archived; archive.status != http.StatusConflict {
		t.Fatalf("the thread's archive behind the Runtime's start of a run = %d %s; want 409", archive.status, archive.body)
	}
	c.awaitAnswered(v.key, session, "a message the Runtime holds", "a reply after the archive was refused")
	if state := c.inputs(session); state != "inbox=committed owed=0 errors=0 messages=1" {
		t.Fatalf("after the turn: %s", state)
	}
	if starts := startsOfTheRun(); !slices.Equal(starts, []string{"OK"}) {
		t.Fatalf("the Runtime's starts of the run ended %q; want the one the archive waited behind, answered OK", starts)
	}
	for _, record := range c.logRecords("entry") {
		if record["msg"] == "session.internal_error" {
			t.Fatalf("the entry recorded an internal error: %v", record)
		}
	}
}
