package jobrunner

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"reflect"
	"testing"

	"github.com/tetral-ai/tetral/internal/agent"
	"github.com/tetral-ai/tetral/internal/computer"
	"github.com/tetral-ai/tetral/internal/queue"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/session"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/sessionfixture"
	"github.com/tetral-ai/tetral/internal/workspace"
)

func TestPostgreSQLRuntimeLossSweepPreservesActiveToolOwnerAndIsIdempotent(t *testing.T) {
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	fixture := seedRuntimeLostDeliveryFixture(t, admin, 80, "Write", "idle", false, false, false, false, true)
	store := runtimeRetirementStore(t, runtime, nil)

	repaired, err := retireBoundRuntimes(context.Background(), store)
	if err != nil || repaired != 1 {
		t.Fatalf("first runtime-loss sweep = %d/%v; want 1/nil", repaired, err)
	}
	if repaired, err = retireBoundRuntimes(context.Background(), store); err != nil || repaired != 0 {
		t.Fatalf("second runtime-loss sweep = %d/%v; want 0/nil", repaired, err)
	}

	var requestEnds, toolResults, sessionErrors, bindingRows int
	var sessionStatus string
	if err := admin.QueryRowContext(context.Background(), `SELECT count(*) FROM session_model_requests
		WHERE workspace_id='default' AND session_id=$1 AND state='failed' AND error_kind='runtime_lost'`, fixture.sessionID).Scan(&requestEnds); err != nil {
		t.Fatalf("count repaired request end: %v", err)
	}
	if err := admin.QueryRowContext(context.Background(), `SELECT count(*) FROM session_events
		WHERE workspace_id='default' AND session_id=$1 AND type='agent.tool_result'
		  AND tool_use_event_id=$2
		  AND payload_json::jsonb ->> 'reason'='runtime_lost'`, fixture.sessionID, fixture.toolUseEventID).Scan(&toolResults); err != nil {
		t.Fatalf("count repaired tool result: %v", err)
	}
	if err := admin.QueryRowContext(context.Background(), `SELECT count(*) FROM session_events
		WHERE workspace_id='default' AND session_id=$1 AND type='session.error'`, fixture.sessionID).Scan(&sessionErrors); err != nil {
		t.Fatalf("count repaired session error: %v", err)
	}
	if err := admin.QueryRowContext(context.Background(), `SELECT status FROM sessions WHERE workspace_id='default' AND id=$1`, fixture.sessionID).Scan(&sessionStatus); err != nil {
		t.Fatalf("read repaired session: %v", err)
	}
	if err := admin.QueryRowContext(context.Background(), `SELECT count(*) FROM session_runtime_bindings WHERE workspace_id='default' AND session_id=$1`, fixture.sessionID).Scan(&bindingRows); err != nil {
		t.Fatalf("count repaired binding: %v", err)
	}
	if requestEnds != 1 || toolResults != 0 || sessionErrors != 0 || sessionStatus != "rescheduling" || bindingRows != 0 {
		t.Fatalf("recovery facts end=%d result=%d errors=%d status=%s bindings=%d; want 1/0/0/rescheduling/0", requestEnds, toolResults, sessionErrors, sessionStatus, bindingRows)
	}
}

func TestPostgreSQLRuntimeLossPreservesRequestForExactInterruptOwner(t *testing.T) {
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	fixture := seedRuntimeLostDeliveryFixture(t, admin, 81, "Write", "idle", false, false, false, false, true)
	const interruptID = "rin_runtime_loss_interrupt_barrier"
	seedBridgeAPIEvent(t, admin, "default", fixture.sessionID, fixture.parentThreadID, "evt_runtime_loss_interrupt_barrier", 3, "user.interrupt", `{}`)
	if _, err := admin.ExecContext(context.Background(), `INSERT INTO session_runtime_inbox (
		workspace_id,session_id,session_thread_id,runtime_input_id,input_kind,event_ids_json,
		sequence_from,sequence_to,status,created_at,updated_at
	) VALUES ('default',$1,$2,$3,'interrupt_control','["evt_runtime_loss_interrupt_barrier"]',2,2,'queued',clock_timestamp(),clock_timestamp())`,
		fixture.sessionID, fixture.parentThreadID, interruptID); err != nil {
		t.Fatalf("seed interrupt barrier Inbox: %v", err)
	}
	seedActiveInterruptQueueCustody(t, runtime, fixture.sessionID, fixture.parentThreadID, interruptID, "evt_runtime_loss_interrupt_barrier", 2)
	store := runtimeRetirementStore(t, runtime, nil)

	repaired, err := retireBoundRuntimes(context.Background(), store)
	if err != nil || repaired != 1 {
		t.Fatalf("runtime-loss repair under interrupt = %d/%v; want 1/nil", repaired, err)
	}
	var requestEnds, bindingRows int
	var interruptStatus string
	if err := admin.QueryRowContext(context.Background(), `SELECT count(*) FROM session_model_requests
		WHERE workspace_id='default' AND session_id=$1 AND state='failed' AND error_kind='runtime_lost'`, fixture.sessionID).Scan(&requestEnds); err != nil {
		t.Fatalf("count interrupt-fenced request end: %v", err)
	}
	if err := admin.QueryRowContext(context.Background(), `SELECT count(*) FROM session_runtime_bindings
		WHERE workspace_id='default' AND session_id=$1`, fixture.sessionID).Scan(&bindingRows); err != nil {
		t.Fatalf("count interrupt-fenced old binding: %v", err)
	}
	if err := admin.QueryRowContext(context.Background(), `SELECT status FROM session_runtime_inbox
		WHERE workspace_id='default' AND runtime_input_id=$1`, interruptID).Scan(&interruptStatus); err != nil {
		t.Fatalf("read continuing interrupt custody: %v", err)
	}
	if requestEnds != 0 || bindingRows != 0 || interruptStatus != "queued" {
		t.Fatalf("interrupt-owned runtime-loss handoff = ends:%d bindings:%d interrupt:%s; want 0/0/queued", requestEnds, bindingRows, interruptStatus)
	}
	if retired, err := retireBindingRuntime(context.Background(), store.Client, fixture.binding, runtimecontrol.DefaultAuthority()); err != nil || retired {
		t.Fatalf("a second retirement of the old process = %t, %v; want nothing", retired, err)
	}
}

func TestPostgreSQLRuntimeLossSweepReleasesAnIdleBindingAndTheNextInputBindsAnotherRuntime(t *testing.T) {
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	candidate := seedRuntimeLossSweepSession(t, admin, 20, "idle")
	store := runtimeRetirementStore(t, runtime, nil)
	if repaired, err := retireBoundRuntimes(context.Background(), store); err != nil || repaired != 1 {
		t.Fatalf("idle proactive sweep = %d/%v; want 1/nil", repaired, err)
	}
	var bindingRows, recoveryJobs int
	var statusBound, cleanupDue bool
	if err := admin.QueryRowContext(context.Background(), `SELECT
		(SELECT count(*) FROM session_runtime_bindings WHERE workspace_id='default' AND session_id=$1),
		(SELECT count(*) FROM queue_jobs WHERE workspace_id='default' AND kind='runtime_recovery' AND payload_json::jsonb->>'session_id'=$1),
		(SELECT binding_id IS NOT NULL FROM session_runtime_status WHERE workspace_id='default' AND session_id=$1),
		(SELECT cleanup_after IS NOT NULL FROM session_runtime_status WHERE workspace_id='default' AND session_id=$1)`,
		candidate.sessionID).Scan(&bindingRows, &recoveryJobs, &statusBound, &cleanupDue); err != nil {
		t.Fatalf("read idle release: %v", err)
	}
	if bindingRows != 0 || recoveryJobs != 0 || statusBound || cleanupDue {
		t.Fatalf("idle release = bindings %d, recovery jobs %d, status bound %v, cleanup due %v; want 0, 0, false, false", bindingRows, recoveryJobs, statusBound, cleanupDue)
	}

	seedBridgeAPIEvent(t, admin, "default", candidate.sessionID, candidate.threadID, "evt_idle_rebind_input", 1, "user.message", `{"content":[{"type":"text","text":"continue"}]}`)
	replacement := "runtime-replacement-idle"
	registerRuntimeForTest(t, admin, replacement)
	store.TargetResolver = ProcessTargetResolver{}
	job := RuntimeJob{
		JobID:           "job_idle_rebind",
		LeaseToken:      "lease_idle_rebind",
		Kind:            queue.KindRuntimeInput,
		WorkspaceID:     "default",
		SessionID:       candidate.sessionID,
		SessionThreadID: candidate.threadID,
		RuntimeInputID:  "rin_idle_rebind",
		EventIDs:        []string{"evt_idle_rebind_input"},
		SequenceFrom:    1,
		SequenceTo:      1,
		InputKind:       "messages",
		PayloadJSON:     `{"workspace_id":"default","session_id":"` + candidate.sessionID + `","session_thread_id":"` + candidate.threadID + `","runtime_input_id":"rin_idle_rebind","event_ids":["evt_idle_rebind_input"],"sequence_from":1,"sequence_to":1,"input_kind":"messages"}`,
	}
	seedRuntimeInboxBirthForJob(t, admin, job)
	job = leasedRuntimeInputJob(t, admin, job)
	plan, err := store.PrepareRuntimeCommand(context.Background(), job)
	if err != nil {
		t.Fatalf("idle input-triggered rebind: %v", err)
	}
	if plan.AcceptInput == nil || plan.AcceptInput.GetTargetRuntimeId() != replacement || plan.AttemptedBinding.BindingID == candidate.binding.BindingID || plan.AttemptedBinding.Generation <= candidate.binding.BindingGeneration {
		t.Fatalf("idle rebind request = %#v; want a new replacement binding after generation %d", plan.AcceptInput, candidate.binding.BindingGeneration)
	}
	var errorEvents int
	if err := admin.QueryRowContext(context.Background(), `SELECT count(*) FROM session_events WHERE workspace_id='default' AND session_id=$1 AND type='session.error'`, candidate.sessionID).Scan(&errorEvents); err != nil {
		t.Fatalf("count idle rebind errors: %v", err)
	}
	if errorEvents != 0 {
		t.Fatalf("idle rebind session errors = %d; want 0", errorEvents)
	}
}

func TestPostgreSQLRuntimeLossSweepIncludesReschedulingSession(t *testing.T) {
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	candidate := seedRuntimeLossSweepSession(t, admin, 21, "idle")
	if _, err := admin.ExecContext(context.Background(), `UPDATE sessions SET status='rescheduling' WHERE workspace_id='default' AND id=$1`, candidate.sessionID); err != nil {
		t.Fatalf("mark session rescheduling: %v", err)
	}
	store := runtimeRetirementStore(t, runtime, nil)
	if repaired, err := retireBoundRuntimes(context.Background(), store); err != nil || repaired != 1 {
		t.Fatalf("rescheduling-session sweep = %d/%v; want 1/nil", repaired, err)
	}
}

func TestPostgreSQLRuntimeLossSweepIncludesAcceptedInputBeforeRunningStatus(t *testing.T) {
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	candidate := seedRuntimeLossSweepSession(t, admin, 23, "idle")
	const runtimeInputID = "rin_runtime_loss_pre_running_accept"
	sessionfixture.SeedBridgeAPIRuntimeInbox(
		t,
		admin,
		"default",
		candidate.sessionID,
		candidate.threadID,
		runtimeInputID,
		"messages",
		`["evt_runtime_loss_pre_running_accept"]`,
		"accepted",
		candidate.binding.BindingID,
		candidate.binding.RuntimeID,
		1,
		1,
	)
	if _, err := admin.ExecContext(context.Background(), `UPDATE session_runtime_inbox
		SET binding_generation = $2
		WHERE workspace_id = 'default' AND runtime_input_id = $1`, runtimeInputID, candidate.binding.BindingGeneration); err != nil {
		t.Fatalf("align accepted input binding generation: %v", err)
	}
	store := runtimeRetirementStore(t, runtime, nil)
	if repaired, err := retireBoundRuntimes(context.Background(), store); err != nil || repaired != 1 {
		t.Fatalf("pre-running accepted-input sweep = %d/%v; want 1/nil", repaired, err)
	}
	var inboxStatus, queueStatus string
	if err := admin.QueryRowContext(context.Background(), `SELECT inbox.status, job.status
		FROM session_runtime_inbox inbox
		JOIN queue_jobs job
		  ON job.workspace_id = inbox.workspace_id
		 AND job.dedupe_key = 'runtime_input:' || inbox.workspace_id || ':' || inbox.session_id || ':' || inbox.runtime_input_id
		WHERE inbox.workspace_id = 'default' AND inbox.runtime_input_id = $1`, runtimeInputID).Scan(&inboxStatus, &queueStatus); err != nil {
		t.Fatalf("read pre-running accepted-input handoff: %v", err)
	}
	if inboxStatus != "queued" || queueStatus != queue.StatusPending {
		t.Fatalf("pre-running accepted-input handoff = inbox %q / Queue %q; want queued / pending", inboxStatus, queueStatus)
	}
	if repaired, err := retireBoundRuntimes(context.Background(), store); err != nil || repaired != 0 {
		t.Fatalf("repeated pre-running accepted-input sweep = %d/%v; want 0/nil", repaired, err)
	}
}

func TestPostgreSQLRetirementUnbindsASessionWhoseStatusRowNamesAnotherBindingGeneration(t *testing.T) {
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	candidate := seedRuntimeLossSweepSession(t, admin, 22, "running")
	if _, err := admin.ExecContext(context.Background(), `UPDATE session_runtime_status SET binding_generation=binding_generation+1 WHERE workspace_id='default' AND session_id=$1`, candidate.sessionID); err != nil {
		t.Fatalf("make runtime status binding stale: %v", err)
	}
	store := runtimeRetirementStore(t, runtime, nil)
	if repaired, err := retireBoundRuntimes(context.Background(), store); err != nil || repaired != 1 {
		t.Fatalf("retirement over a mismatched status row = %d/%v; want 1/nil", repaired, err)
	}
	var bindingRows int
	if err := admin.QueryRowContext(context.Background(), `SELECT count(*) FROM session_runtime_bindings WHERE workspace_id='default' AND session_id=$1`, candidate.sessionID).Scan(&bindingRows); err != nil || bindingRows != 0 {
		t.Fatalf("binding rows to the retired incarnation = %d/%v; want 0/nil", bindingRows, err)
	}
}

func TestPostgreSQLRuntimeLossSweepRacingInputWritesOneCloseout(t *testing.T) {
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	fixture := seedRuntimeLostDeliveryFixture(t, admin, 212, "Write", "idle", false, false, false, false, true)
	inputEventID := "evt_runtime_loss_racing_input"
	seedBridgeAPIEvent(t, admin, "default", fixture.sessionID, fixture.parentThreadID, inputEventID, 3, "user.message", `{"content":[{"type":"text","text":"continue"}]}`)
	replacement := "runtime-race-replacement"
	registerRuntimeForTest(t, admin, replacement)
	store := runtimeRetirementStore(t, runtime, nil)
	type sweepResult struct {
		repaired int
		err      error
	}
	type inputResult struct {
		plan RuntimeCommandPlan
		err  error
	}
	sweepResults := make(chan sweepResult, 1)
	inputResults := make(chan inputResult, 1)
	job := RuntimeJob{
		JobID:           "job_runtime_loss_racing_input",
		LeaseToken:      "lease_runtime_loss_racing_input",
		Kind:            queue.KindRuntimeInput,
		WorkspaceID:     "default",
		SessionID:       fixture.sessionID,
		SessionThreadID: fixture.parentThreadID,
		RuntimeInputID:  "rin_runtime_loss_racing_input",
		EventIDs:        []string{inputEventID},
		SequenceFrom:    3,
		SequenceTo:      3,
		InputKind:       "messages",
		PayloadJSON:     `{"workspace_id":"default"}`,
	}
	seedRuntimeInboxBirthForJob(t, admin, job)
	job = leasedRuntimeInputJob(t, admin, job)
	go func() {
		repaired, err := retireBoundRuntimes(context.Background(), store)
		sweepResults <- sweepResult{repaired: repaired, err: err}
	}()
	go func() {
		plan, err := store.PrepareRuntimeCommand(context.Background(), job)
		inputResults <- inputResult{plan: plan, err: err}
	}()
	sweep := <-sweepResults
	input := <-inputResults
	if sweep.err != nil || (sweep.repaired != 0 && sweep.repaired != 1) {
		t.Fatalf("racing sweep = %+v; want converged no-op or one repair", sweep)
	}
	if input.err != nil {
		var refused runtimecontrol.PreparationError
		if !errors.As(input.err, &refused) || !refused.Retryable {
			t.Fatalf("racing input error = %v; want a delivery or a retryable refusal", input.err)
		}
	} else if target := input.plan.AcceptInput.GetTargetRuntimeId(); input.plan.AcceptInput == nil || target != replacement && target != fixture.binding.RuntimeID {
		t.Fatalf("racing input plan = %#v; want the replacement or the old Runtime before its retirement", input.plan)
	}
	var requestEnds, toolResults int
	if err := admin.QueryRowContext(context.Background(), `SELECT count(*) FROM session_model_requests
		WHERE workspace_id='default' AND session_id=$1 AND state='failed' AND error_kind='runtime_lost'`, fixture.sessionID).Scan(&requestEnds); err != nil {
		t.Fatalf("count racing request ends: %v", err)
	}
	if err := admin.QueryRowContext(context.Background(), `SELECT count(*) FROM session_events
		WHERE workspace_id='default' AND session_id=$1 AND type='agent.tool_result'
		  AND tool_use_event_id=$2
		  AND payload_json::jsonb ->> 'reason'='runtime_lost'`, fixture.sessionID, fixture.toolUseEventID).Scan(&toolResults); err != nil {
		t.Fatalf("count racing tool results: %v", err)
	}
	if requestEnds != 1 || toolResults != 0 {
		t.Fatalf("racing recovery facts end=%d result=%d; want exactly 1/0", requestEnds, toolResults)
	}
}

type runtimeLossSweepSeed struct {
	sessionID string
	threadID  string
	binding   runtimecontrol.Binding
}

func seedRuntimeLossSweepSession(t *testing.T, db *sql.DB, index int, runtimeStatus string) runtimeLossSweepSeed {
	t.Helper()
	sessionID := fmt.Sprintf("sesn_runtime_loss_sweep_%03d", index)
	threadID := fmt.Sprintf("thr_runtime_loss_sweep_%03d", index)
	bindingID := fmt.Sprintf("bind_runtime_loss_sweep_%03d", index)
	runtimeID := fmt.Sprintf("runtime-sweep-%03d", index)
	sessionfixture.SeedBridgeAPISession(t, db, "default", sessionID, threadID)
	var bindingGeneration int64
	if err := db.QueryRowContext(context.Background(), `SELECT nextval('session_runtime_binding_generation_seq')`).Scan(&bindingGeneration); err != nil {
		t.Fatalf("allocate sweep binding generation: %v", err)
	}
	seedBridgeAPIRuntimeBinding(t, db, "default", sessionID, bindingID, bindingGeneration, runtimeID)
	sessionfixture.SeedLostRuntimeStatusFence(t, db, sessionID, bindingID, bindingGeneration)
	if _, err := db.ExecContext(context.Background(), `UPDATE session_runtime_status SET status=$2 WHERE workspace_id='default' AND session_id=$1`, sessionID, runtimeStatus); err != nil {
		t.Fatalf("set sweep runtime status: %v", err)
	}
	return runtimeLossSweepSeed{
		sessionID: sessionID,
		threadID:  threadID,
		binding: runtimecontrol.Binding{
			BindingID: bindingID, BindingGeneration: bindingGeneration,
			RuntimeID: runtimeID, RuntimeProcessID: "process_" + runtimeID,
		},
	}
}

func TestTheRuntimeLossRepairHandsBackAnArchivedSessionsAcceptedInputAsTheActiveRepairDoes(t *testing.T) {
	repaired := map[string][]machineMessageState{}
	for _, archived := range []bool{false, true} {
		name := map[bool]string{false: "active", true: "archived"}[archived]
		t.Run(name, func(t *testing.T) {
			f := newMachineMessageFixture(t, "sesn_lost_"+name)
			f.bind("bind_lost_" + name)
			f.write(computer.ChangeAdded, true)
			if processed := f.deliverAll(); processed != 1 {
				t.Fatalf("processed %d jobs; want one", processed)
			}
			if got := f.messages()[0]; got.Status != "accepted" || !got.Bound {
				t.Fatalf("the machine message before the loss = %+v; want accepted under the binding", got)
			}
			if archived {
				sessions := session.NewService(agent.NewService(agent.NewPostgreSQLAgentStore(f.api)), nil, session.NewPostgreSQLSessionStore(f.api))
				if _, err := sessions.Archive(f.ctx, workspace.DefaultID, f.sessionID); err != nil {
					t.Fatalf("the archive: %v", err)
				}
			}
			f.loseRuntime()
			if _, err := retireBoundRuntimes(f.ctx, f.store); err != nil {
				t.Fatalf("the repair: %v", err)
			}
			_, bindings, _ := f.sessionFacts()
			var recoveries int
			if err := f.admin.QueryRowContext(f.ctx, `SELECT count(*) FROM queue_jobs WHERE kind='runtime_recovery' AND payload_json::jsonb->>'session_id'=$1`, f.sessionID).Scan(&recoveries); err != nil {
				t.Fatal(err)
			}
			messages := f.messages()
			if bindings != 0 || recoveries != 0 || len(messages) != 1 || messages[0].Status != "queued" || messages[0].Bound || messages[0].ActiveJobs != 1 {
				t.Fatalf("after the repair: %d bindings, %d recoveries, the message %+v; want no binding, no recovery and the message queued with its delivery job", bindings, recoveries, messages)
			}
			if _, err := retireBoundRuntimes(f.ctx, f.store); err != nil {
				t.Fatalf("the repair again: %v", err)
			}
			if again := f.messages(); !reflect.DeepEqual(again, messages) {
				t.Fatalf("the repair again changed the message from %+v to %+v", messages, again)
			}
			repaired[name] = messages
		})
	}
	if active, archived := repaired["active"], repaired["archived"]; len(active) == 1 && len(archived) == 1 &&
		(active[0].Status != archived[0].Status || active[0].Bound != archived[0].Bound || active[0].ActiveJobs != archived[0].ActiveJobs || active[0].AckedJobs != archived[0].AckedJobs) {
		t.Fatalf("the archived repair left the message %+v; the active repair %+v", archived[0], active[0])
	}
}
