package agentruntimebridge

import (
	"context"
	"fmt"
	"testing"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/sessionfixture"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
)

func (c *authorityCase) bindAnother(workspaceID, suffix string) string {
	c.t.Helper()
	sessionID, threadID, bindingID := "sesn_"+suffix, "thr_"+suffix, "bind_"+suffix
	sessionfixture.SeedBridgeAPISession(c.t, c.admin, workspaceID, sessionID, threadID)
	if _, err := c.admin.Exec(`INSERT INTO session_runtime_bindings (workspace_id, session_id, binding_id, binding_generation, runtime_id, runtime_process_id, bound_at, updated_at)
		VALUES ($1, $2, $3, 1, $4, $5, now(), now())`, workspaceID, sessionID, bindingID, c.runtimeID, c.first); err != nil {
		c.t.Fatal(err)
	}
	seedBridgeAPIEvent(c.t, c.admin, workspaceID, sessionID, threadID, "evt_"+suffix, 1, "user.message", `{"content":[{"type":"text","text":"owed"}]}`)
	sessionfixture.SeedBridgeAPIRuntimeInbox(c.t, c.admin, workspaceID, sessionID, threadID, "rin_"+suffix, "messages", `["evt_`+suffix+`"]`, "accepted", bindingID, c.runtimeID, 1, 1)
	return sessionID
}

func (c *authorityCase) wholeSnapshot(sessions ...string) string {
	c.t.Helper()
	var state string
	if err := c.admin.QueryRow(`SELECT
		(SELECT CASE WHEN retired_at IS NULL THEN 'process current' ELSE 'process retired' END FROM runtime_processes WHERE runtime_process_id=$1)
		|| ' ' || (SELECT string_agg(s.id || ': bindings=' || (SELECT count(*) FROM session_runtime_bindings b WHERE b.session_id=s.id)
			|| ' inbox=' || (SELECT string_agg(i.status || ' ' || coalesce(i.binding_id, 'unbound'), ',') FROM session_runtime_inbox i WHERE i.session_id=s.id)
			|| ' pending jobs=' || (SELECT count(*) FROM queue_jobs q WHERE q.kind='runtime_input' AND q.status='pending' AND q.dedupe_key LIKE '%:' || s.id || ':%'),
			'; ' ORDER BY s.id) FROM sessions s WHERE s.id = ANY($2))`, c.first, sessions).Scan(&state); err != nil {
		c.t.Fatal(err)
	}
	return state
}

func (c *authorityCase) holdSession(sessionID string) (release func(), pid int) {
	c.t.Helper()
	ctx := context.Background()
	conn, err := c.admin.Conn(ctx)
	if err != nil {
		c.t.Fatal(err)
	}
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		c.t.Fatal(err)
	}
	if _, err := tx.Exec(`SELECT 1 FROM sessions WHERE id=$1 FOR UPDATE`, sessionID); err != nil {
		c.t.Fatal(err)
	}
	if err := tx.QueryRow(`SELECT pg_backend_pid()`).Scan(&pid); err != nil {
		c.t.Fatal(err)
	}
	released := false
	release = func() {
		if !released {
			released = true
			_ = tx.Rollback()
			_ = conn.Close()
		}
	}
	c.t.Cleanup(release)
	return release, pid
}

func TestPostgreSQLRuntimeARetirementWaitingOnOneOfItsSessionsShowsNothingUntilItCommitsEverything(t *testing.T) {
	c := newAuthorityCase(t, "atomic", true)
	second := c.bindAnother("ws_atomic_second", "atomic_second")
	sessions := []string{c.scope.SessionId, second}
	before := c.wholeSnapshot(sessions...)
	c.passTheLimit(c.first)
	release, holder := c.holdSession(second)
	reported := make(chan error, 1)
	go func() { reported <- c.report(c.first, c.receipt) }()
	waitForPostgreSQLLockWaiters(t, c.admin, holder, 1)
	waiting := c.wholeSnapshot(sessions...)
	release()
	if got := refusal(<-reported); got != staleRefusal {
		t.Fatalf("the late report: %s; want %s", got, staleRefusal)
	}
	after := c.wholeSnapshot(sessions...)
	want := fmt.Sprintf("process retired %s: bindings=0 inbox=queued unbound pending jobs=1; %s: bindings=0 inbox=queued unbound pending jobs=1", c.scope.SessionId, second)
	if waiting != before || after != want {
		t.Fatalf("one snapshot of the process, both bindings and all custody:\nbefore  %s\nwaiting %s\nafter   %s\nwant the waiting one equal to before and after %s", before, waiting, after, want)
	}
}

func TestPostgreSQLRuntimeAWriteBegunInTimeThatTakesItsLockPastTheLimitIsRefusedAndCommitsTheRetirement(t *testing.T) {
	c := newAuthorityCase(t, "lock_after", true)
	release, holder := c.holdSession(c.scope.SessionId)
	type answer struct {
		response *bridgev1.WriteEventResponse
		err      error
	}
	written := make(chan answer, 1)
	go func() {
		response, err := c.write("rwrite_lock_after")
		written <- answer{response, err}
	}()
	waitForPostgreSQLLockWaiters(t, c.admin, holder, 1)
	c.passTheLimit(c.first)
	release()
	got := <-written
	var events int
	if err := c.admin.QueryRow(`SELECT count(*) FROM session_events WHERE runtime_write_id='rwrite_lock_after'`).Scan(&events); err != nil {
		t.Fatal(err)
	}
	if got.err != nil || got.response.GetStale() == nil || events != 0 {
		t.Fatalf("a write that took its lock past the limit: %v, %v, %d events; want stale and none", got.response, got.err, events)
	}
	if s, custody := c.incarnation(c.first), c.custody(); !s.retired || s.current || custody != handedBack {
		t.Fatalf("seen from another connection after the refused write: %+v, %s; want retired and %s", s, custody, handedBack)
	}
}

func TestPostgreSQLRuntimeALateReportAndAWriteOfItsSessionTakeTheirLocksInOneOrder(t *testing.T) {
	c := newAuthorityCase(t, "lock_order", true)
	c.passTheLimit(c.first)
	ctx := context.Background()
	conn, err := c.admin.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	holder, err := conn.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = holder.Rollback() }()
	var holderPID int
	if err := holder.QueryRow(`SELECT pg_backend_pid()`).Scan(&holderPID); err != nil {
		t.Fatal(err)
	}
	if _, err := holder.Exec(`SELECT 1 FROM runtime_process_liveness WHERE runtime_id=$1 AND runtime_process_id=$2 FOR UPDATE`, c.runtimeID, c.first); err != nil {
		t.Fatal(err)
	}
	reported := make(chan error, 1)
	go func() { reported <- c.report(c.first, c.receipt) }()
	waitForPostgreSQLLockWaiters(t, c.admin, holderPID, 1)
	type answer struct {
		response *bridgev1.WriteEventResponse
		err      error
	}
	written := make(chan answer, 1)
	go func() {
		response, err := c.write("rwrite_lock_order")
		written <- answer{response, err}
	}()
	waitForPostgreSQLLockWaiters(t, c.admin, holderPID, 2)
	if err := holder.Rollback(); err != nil {
		t.Fatal(err)
	}
	report, write := <-reported, <-written
	if got := refusal(report); got != staleRefusal || write.err != nil || write.response.GetStale() == nil {
		t.Fatalf("the late report %s and the write %v, %v; want both refused as stale, neither ended by a deadlock", got, write.response, write.err)
	}
	if s, custody := c.incarnation(c.first), c.custody(); !s.retired || custody != handedBack {
		t.Fatalf("after both: %+v, %s; want retired and %s", s, custody, handedBack)
	}
}

func TestPostgreSQLRuntimeTwoWritesOnTwoSessionsOfAnOverdueRuntimeAreBothRefusedWithNoDeadlock(t *testing.T) {
	for round := range 5 {
		c := newAuthorityCase(t, fmt.Sprintf("two_writes_%d", round), true)
		second := c.bindAnother("ws_two_writes", fmt.Sprintf("two_writes_%d_second", round))
		var threadID, bindingID string
		if err := c.admin.QueryRow(`SELECT main_thread_id, (SELECT binding_id FROM session_runtime_bindings WHERE session_id=$1) FROM sessions WHERE id=$1`, second).Scan(&threadID, &bindingID); err != nil {
			t.Fatal(err)
		}
		other := &bridgev1.RuntimeScope{WorkspaceId: "ws_two_writes", SessionId: second, SessionThreadId: threadID,
			Binding: &bridgev1.RuntimeBindingRef{BindingId: bindingID, BindingGeneration: 1, TargetRuntimeId: c.runtimeID, RuntimeProcessId: c.first}}
		c.passTheLimit(c.first)
		type answer struct {
			response *bridgev1.WriteEventResponse
			err      error
		}
		answers := make(chan answer, 2)
		go func() {
			response, err := c.write("rwrite_first_session")
			answers <- answer{response, err}
		}()
		go func() {
			response, err := c.rpc.WriteEvent(c.ctx, &bridgev1.WriteEventRequest{Scope: other, RuntimeWriteId: "rwrite_second_session", EventType: "session.status_running", PayloadJson: `{"type":"session.status_running"}`})
			answers <- answer{response, err}
		}()
		for range 2 {
			if got := <-answers; got.err != nil || got.response.GetStale() == nil {
				t.Fatalf("round %d: a write of the overdue Runtime: %v, %v; want stale", round, got.response, got.err)
			}
		}
		if after := c.wholeSnapshot(c.scope.SessionId, second); after != fmt.Sprintf("process retired %s: bindings=0 inbox=queued unbound pending jobs=1; %s: bindings=0 inbox=queued unbound pending jobs=1", c.scope.SessionId, second) {
			t.Fatalf("round %d: after both writes: %s; want retired and both handed back", round, after)
		}
	}
}

func TestPostgreSQLRuntimeAWritePastTheLimitWhoseRetirementFailsIsStillRefusedAndLeavesTheRuntimeToTheObserver(t *testing.T) {
	c := newAuthorityCase(t, "retire_fails", true)
	for _, statement := range []string{
		`CREATE FUNCTION fail_retirement() RETURNS trigger LANGUAGE plpgsql AS $$BEGIN RAISE EXCEPTION 'injected retirement failure'; END$$`,
		`CREATE TRIGGER fail_retirement BEFORE UPDATE ON runtime_processes FOR EACH ROW WHEN (NEW.retired_at IS NOT NULL) EXECUTE FUNCTION fail_retirement()`,
	} {
		if _, err := c.admin.Exec(statement); err != nil {
			t.Fatal(err)
		}
	}
	before := c.custody()
	c.passTheLimit(c.first)
	response, err := c.write("rwrite_retire_fails")
	var events int
	if qerr := c.admin.QueryRow(`SELECT count(*) FROM session_events WHERE runtime_write_id='rwrite_retire_fails'`).Scan(&events); qerr != nil {
		t.Fatal(qerr)
	}
	if err != nil || response.GetStale() == nil || events != 0 {
		t.Fatalf("a write past the limit whose retirement fails: %v, %v, %d events; want stale, no error text and no event", response, err, events)
	}
	if s, custody := c.incarnation(c.first), c.custody(); s.retired || !s.current || custody != before {
		t.Fatalf("after the failed retirement: %+v, %s; want the incarnation and its Session untouched, %s", s, custody, before)
	}
	if _, err := c.admin.Exec(`DROP TRIGGER fail_retirement ON runtime_processes`); err != nil {
		t.Fatal(err)
	}
	observed, _, err := runtimecontrol.RetireOverdueProcess(c.ctx, dbconnect.NewClientForTesting(c.admin), runtimecontrol.ProcessIdentity{RuntimeID: c.runtimeID, ID: c.first}, runtimecontrol.DefaultAuthority())
	if err != nil || !observed || c.custody() != handedBack {
		t.Fatalf("the observer's retirement afterwards: %t, %v, %s; want retired and %s", observed, err, c.custody(), handedBack)
	}
}

func TestPostgreSQLRuntimeAReportInTimeKeepsItsSessionsWhenTheObserverLooksPastTheEarlierCutoff(t *testing.T) {
	c := newAuthorityCase(t, "timely", true)
	before := c.custody()
	elapse := func() {
		t.Helper()
		if _, err := c.admin.Exec(`UPDATE runtime_process_liveness SET reported_at = reported_at - interval '9 seconds' WHERE runtime_process_id=$1`, c.first); err != nil {
			t.Fatal(err)
		}
	}
	elapse()
	if err := c.report(c.first, c.receipt); err != nil {
		t.Fatalf("A's report 9 s after its last, inside the 10 s limit: %v", err)
	}
	elapse()
	client := dbconnect.NewClientForTesting(c.admin)
	overdue, err := runtimecontrol.OverdueProcesses(c.ctx, client, runtimecontrol.DefaultAuthority())
	if err != nil || len(overdue) != 0 {
		t.Fatalf("the observer 18 s after A's earlier report and 9 s after its renewed one: overdue %v, %v; want none", overdue, err)
	}
	retired, _, err := runtimecontrol.RetireOverdueProcess(c.ctx, client, runtimecontrol.ProcessIdentity{RuntimeID: c.runtimeID, ID: c.first}, runtimecontrol.DefaultAuthority())
	if err != nil || retired {
		t.Fatalf("a retirement of A between the two cutoffs: %t, %v; want none", retired, err)
	}
	response, err := c.write("rwrite_timely")
	var events int
	if qerr := c.admin.QueryRow(`SELECT count(*) FROM session_events WHERE runtime_write_id='rwrite_timely'`).Scan(&events); qerr != nil {
		t.Fatal(qerr)
	}
	if s := c.incarnation(c.first); err != nil || response.GetStale() != nil || events != 1 || !s.current || s.retired || c.custody() != before {
		t.Fatalf("A after the observer looked between the cutoffs: write %v, %v, %d events, %+v, %s; want the write, A current and its Session kept as %s", response, err, events, s, c.custody(), before)
	}
}
