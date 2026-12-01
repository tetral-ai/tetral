package integration

import (
	"context"
	"fmt"
	"net/http"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

func (c *engineChain) sessionShows(key, session string) (string, bool) {
	c.t.Helper()
	answer := c.call(http.MethodGet, "/v1/sessions/"+session+"?beta=true", apiKey(key), nil)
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
	answer := c.call(http.MethodPost, "/v1/sessions/"+session+"/archive?beta=true", apiKey(key), nil)
	if answer.status != http.StatusOK {
		c.t.Fatalf("archive of %s = %d %s; want 200", session, answer.status, answer.body)
	}
	if shown, archived := c.sessionShows(key, session); shown != "idle" || !archived {
		c.t.Fatalf("after the archive %s shows status %q, archived %v; want idle and archived", session, shown, archived)
	}
}

func TestEngineChainAnIdleSessionIsArchivedWhileItsMessageWaitsAndTheMessageIsVoided(t *testing.T) {
	c := newEngineChain(t)
	c.init()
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
	if answer := c.call(http.MethodPost, "/v1/sessions/"+archived+"/archive?beta=true", apiKey(key), nil); answer.status != http.StatusOK {
		t.Fatalf("a second archive = %d %s; want 200", answer.status, answer.body)
	}

	c.startRuntime("runtime-1", 40, 41, 4)
	other := c.createSession(key, agent)
	c.sendMessage(key, other, "a message for the Runtime")
	c.awaitAccepted(other, 1, "runtime-1")
	if _, bound := c.binding(archived); bound {
		t.Fatal("the archived Session was placed on the Runtime")
	}
	if state := c.inputs(archived); state != "inbox=cancelled owed=0 errors=0 messages=1" {
		t.Fatalf("after a Runtime took another Session's message: %s", state)
	}
}

func TestEngineChainAnIdleThreadIsArchivedWhileItsMessageWaitsAndTheMessageIsVoided(t *testing.T) {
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
		answer := c.call(http.MethodGet, path+"?beta=true", apiKey(key), nil)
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

	if answer := c.call(http.MethodPost, path+"/archive?beta=true", apiKey(key), nil); answer.status != http.StatusOK {
		t.Fatalf("archive of the thread = %d %s; want 200", answer.status, answer.body)
	}

	if status, archived := shown(); status != "idle" || !archived {
		t.Fatalf("after the archive the thread shows status %q, archived %v; want idle and archived", status, archived)
	}
	if state := c.inputs(session); state != "inbox=cancelled owed=0 errors=0 messages=1" {
		t.Fatalf("after the archive: %s", state)
	}
}

func TestEngineChainAnIdleSessionIsArchivedWhileARuntimeHoldsItsMessageAndTheRuntimesCommitIsRefused(t *testing.T) {
	c := newEngineChain(t)
	c.init()
	key := c.createWorkspace("first")
	c.start()
	session := c.createSession(key, c.createAgent(key, "agent"))
	c.sendMessage(key, session, "a message the Runtime holds")
	held := c.awaitAccepted(session, 1, "runtime-1")
	var input string
	if err := c.admin.QueryRow(`SELECT runtime_input_id FROM session_runtime_inbox WHERE session_id=$1 AND input_kind='messages'`, session).Scan(&input); err != nil {
		t.Fatal(err)
	}

	c.archive(key, session)

	if state := c.inputs(session); state != "inbox=cancelled owed=0 errors=0 messages=1" {
		t.Fatalf("after the archive: %s", state)
	}
	runtimeAPI, asRuntime := c.runtimeAPIAs("runtime-1")
	_, err := runtimeAPI.CommitInputs(asRuntime, &agentcontrollerv1.CommitInputsRequest{Scope: c.scopeOf(session, held), RuntimeInputId: input})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("the Runtime's commit of the voided message = %v; want FailedPrecondition", err)
	}
	if state := c.inputs(session); state != "inbox=cancelled owed=0 errors=0 messages=1" {
		t.Fatalf("after the Runtime's commit: %s", state)
	}
	if shown, archived := c.sessionShows(key, session); shown != "idle" || !archived {
		t.Fatalf("after the Runtime's commit the Session shows status %q, archived %v", shown, archived)
	}
	c.eventually("the archived Session's Runtime released", 2*time.Minute, func() (bool, string) {
		b, bound := c.binding(session)
		return !bound, b.runtimeID
	})
}

func TestEngineChainAThreadArchiveAndARuntimesCommitAtTheSameTimeBothEndWithNoInternalError(t *testing.T) {
	c := newEngineChain(t)
	c.init()
	key := c.createWorkspace("first")
	c.start()
	session := c.createSession(key, c.createAgent(key, "agent"))
	c.sendMessage(key, session, "a message the Runtime holds")
	held := c.awaitAccepted(session, 1, "runtime-1")
	var input string
	if err := c.admin.QueryRow(`SELECT runtime_input_id FROM session_runtime_inbox WHERE session_id=$1 AND input_kind='messages'`, session).Scan(&input); err != nil {
		t.Fatal(err)
	}
	runtimeAPI, asRuntime := c.runtimeAPIAs("runtime-1")
	scope := c.scopeOf(session, held)
	holder, err := c.admin.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = holder.Rollback() }()
	if _, err := holder.Exec(`SELECT 1 FROM session_runtime_bindings WHERE session_id=$1 FOR UPDATE`, session); err != nil {
		t.Fatal(err)
	}
	waiting := func(want int) {
		t.Helper()
		c.eventually(fmt.Sprintf("%d statements waiting for a lock", want), 10*time.Second, func() (bool, string) {
			var count int
			err := c.admin.QueryRow(`SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND wait_event_type='Lock'`).Scan(&count)
			return err == nil && count == want, fmt.Sprint(count, err)
		})
	}
	committed := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(asRuntime, 30*time.Second)
		defer cancel()
		_, err := runtimeAPI.CommitInputs(ctx, &agentcontrollerv1.CommitInputsRequest{Scope: scope, RuntimeInputId: input})
		committed <- err
	}()
	waiting(1)
	archived := make(chan publicAnswer, 1)
	go func() {
		archived <- c.call(http.MethodPost, "/v1/sessions/"+session+"/threads/"+scope.GetSessionThreadId()+"/archive", apiKey(key), nil)
	}()
	waiting(2)

	if err := holder.Rollback(); err != nil {
		t.Fatal(err)
	}

	commit, archive := <-committed, <-archived
	if commit != nil || (archive.status != http.StatusOK && archive.status != http.StatusConflict) {
		t.Fatalf("the Runtime's commit = %v and the thread's archive = %d %s; want the commit stored and the archive answered 200 or 409", commit, archive.status, archive.body)
	}
	for _, record := range c.logRecords("entry") {
		if record["msg"] == "session.internal_error" {
			t.Fatalf("the entry recorded an internal error: %v", record)
		}
	}
}
