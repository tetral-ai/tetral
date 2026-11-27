package agentruntimebridge

import (
	"context"
	"database/sql"
	"encoding/json"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/sessionfixture"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
)

func completionMailEnvelope(taskName string, sender string, payload string) string {
	return "Message Type: FINAL_ANSWER\nTask name: " + taskName + "\nSender: " + sender + "\nPayload:\n" + payload
}

func TestPostgreSQLCompletionMailPersistsDeclaredEnvelopeVerbatim(t *testing.T) {
	const suffix = "declared_verbatim"
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	seedBridgeAPIChildFinishIdleFailureFixture(t, admin, suffix)
	store := completionMailTestStore(t, runtime)
	request := bridgeAPIChildFinishIdleFailureRequest(suffix)
	// Model text is stored verbatim, U+0000 included.
	wantEnvelope := completionMailEnvelope(
		"main",
		"task_"+completionTestChildID(suffix),
		"the loop authored this body\x00\nverbatim",
	)
	request.CompletionMailText = bridgeString(wantEnvelope)

	response, err := store.FinishIdle(context.Background(), request)
	if err != nil {
		t.Fatalf("FinishIdle: %v", err)
	}
	replay, err := store.FinishIdle(context.Background(), request)
	if err != nil {
		t.Fatalf("FinishIdle replay: %v", err)
	}
	if response.GetCommitted() == nil || replay.GetDuplicate() == nil {
		t.Fatalf("FinishIdle results = %#v/%#v; want committed/duplicate", response, replay)
	}
	mailCount, jobCount, envelope := completionMailRows(t, admin, completionTestSessionID(suffix))
	if mailCount != 1 || jobCount != 1 || envelope != wantEnvelope {
		t.Fatalf("completion rows = mail %d job %d envelope %q; want 1/1/%q", mailCount, jobCount, envelope, wantEnvelope)
	}
	var inboxCount, queuedInboxCount int
	if err := admin.QueryRowContext(context.Background(), `SELECT count(*), count(*) FILTER (WHERE status='queued') FROM session_runtime_inbox
		WHERE workspace_id='default' AND session_id=$1 AND input_kind='agent_mail'`, completionTestSessionID(suffix)).Scan(&inboxCount, &queuedInboxCount); err != nil {
		t.Fatalf("read completion mail Inbox custody: %v", err)
	}
	if inboxCount != 1 || queuedInboxCount != 1 {
		t.Fatalf("completion mail Inbox rows = %d queued = %d; want exactly one queued row", inboxCount, queuedInboxCount)
	}
	// The parent reads, admits and cold-loads the same bytes.
	mainScope := sessionfixture.BridgeAPIScope(completionTestSessionID(suffix), "thr_bridge_child_finish_idle_main_"+suffix,
		"bind_bridge_child_finish_idle_"+suffix, 1, "pod_uid_child_finish_idle_"+suffix)
	read, err := store.ReadAgentMail(context.Background(), &bridgev1.ReadAgentMailRequest{Scope: mainScope, SourceThreadId: completionTestChildID(suffix)})
	if err != nil || read.GetFound().GetContent() != wantEnvelope {
		t.Fatalf("parent ReadAgentMail = %#v/%v; want the envelope verbatim", read, err)
	}
	deliveryID := read.GetFound().GetDeliveryId()
	for attempt := 1; attempt <= 2; attempt++ {
		if err := dbconnect.NewClientForTesting(runtime).WithWorkspaceTx(context.Background(), "default", "test.admit_completion_mail", func(tx *dbconnect.Tx) error {
			envelope, err := runtimecontrol.LoadStoredAgentMailEnvelopeByDeliveryTx(context.Background(), tx, "default", completionTestSessionID(suffix), deliveryID)
			if err != nil {
				return err
			}
			if envelope.Content != wantEnvelope {
				t.Errorf("stored envelope content = %q; want %q", envelope.Content, wantEnvelope)
			}
			binding, err := runtimecontrol.ReadRuntimeBindingForDeliveryTx(context.Background(), tx, "default", completionTestSessionID(suffix))
			if err != nil {
				return err
			}
			_, err = runtimecontrol.AdmitAgentMailDeliveryTx(context.Background(), tx, mainScope, envelope, binding, store.now())
			return err
		}); err != nil {
			t.Fatalf("admit completion mail to the parent, attempt %d: %v", attempt, err)
		}
	}
	var identities string
	if err := admin.QueryRowContext(context.Background(), `SELECT
		(SELECT string_agg(concat_ws(' ', type, session_thread_id), '|' ORDER BY type DESC)
		   FROM session_events WHERE workspace_id='default' AND session_id=$1
		    AND type IN ('agent.thread_message_sent', 'agent.thread_message_received'))
		|| '|' ||
		(SELECT string_agg(concat_ws(' ', session_thread_id, mail_delivery_id, mail_source_thread_id, mail_cause), '|')
		   FROM session_runtime_inbox WHERE workspace_id='default' AND session_id=$1 AND input_kind='agent_mail')`,
		completionTestSessionID(suffix)).Scan(&identities); err != nil {
		t.Fatalf("read agent mail identity: %v", err)
	}
	if want := "agent.thread_message_sent " + completionTestChildID(suffix) +
		"|agent.thread_message_received " + mainScope.GetSessionThreadId() +
		"|" + mainScope.GetSessionThreadId() + " " + deliveryID + " " + completionTestChildID(suffix) + " child_completion"; identities != want {
		t.Fatalf("agent mail identity = %q; want %q", identities, want)
	}
	sessionfixture.RequireEventsProcessedForTest(t, admin, completionTestSessionID(suffix), true, "agent.thread_message_sent", "session.thread_status_idle")
	sessionfixture.RequireEventsProcessedForTest(t, admin, completionTestSessionID(suffix), false, "agent.thread_message_received")
	store.RuntimeBindingTokenHMACKey = []byte("completion-mail-verbatim-test-key")
	loaded, err := store.LoadContext(context.Background(), &bridgev1.LoadContextRequest{Scope: mainScope})
	if err != nil {
		t.Fatal(err)
	}
	var mail []string
	for _, input := range loaded.GetInputs() {
		if input.GetInputKind() != "agent_mail" {
			continue
		}
		items, err := runtimecontrol.InputContentItems(input.GetContentJson())
		if err != nil || len(items) != 1 {
			t.Fatalf("parent mail content = %q/%v", input.GetContentJson(), err)
		}
		public, err := runtimecontrol.ValidatedPublicInterAgentMessageJSON(items[0])
		if err != nil {
			t.Fatal(err)
		}
		text, err := runtimecontrol.AgentMailContentFromPublicMessage(public)
		if err != nil {
			t.Fatal(err)
		}
		mail = append(mail, text)
	}
	if len(mail) != 1 || mail[0] != wantEnvelope {
		t.Fatalf("parent cold load pending mail = %q; want the envelope verbatim", mail)
	}
}

func TestPostgreSQLCompletionMailBirthRollsBackSourceInboxAndQueueTogether(t *testing.T) {
	const suffix = "birth_rollback"
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	seedBridgeAPIChildFinishIdleFailureFixture(t, admin, suffix)
	if _, err := admin.ExecContext(context.Background(), `CREATE FUNCTION fail_completion_mail_queue_birth() RETURNS trigger AS $$
		BEGIN RAISE EXCEPTION 'injected completion mail queue failure'; END; $$ LANGUAGE plpgsql;
		CREATE TRIGGER fail_completion_mail_queue_birth BEFORE INSERT ON queue_jobs
		FOR EACH ROW WHEN (NEW.kind = 'runtime_input') EXECUTE FUNCTION fail_completion_mail_queue_birth()`); err != nil {
		t.Fatalf("install completion mail queue failure: %v", err)
	}
	store := completionMailTestStore(t, runtime)
	request := bridgeAPIChildFinishIdleFailureRequest(suffix)
	request.CompletionMailText = bridgeString(completionMailEnvelope("main", "task_"+completionTestChildID(suffix), "rollback"))
	if _, err := store.FinishIdle(context.Background(), request); err == nil {
		t.Fatal("FinishIdle succeeded despite injected completion mail Queue failure")
	}
	var sent, inbox, jobs int
	if err := admin.QueryRowContext(context.Background(), `SELECT
		(SELECT count(*) FROM session_events WHERE workspace_id='default' AND session_id=$1 AND type='agent.thread_message_sent'),
		(SELECT count(*) FROM session_runtime_inbox WHERE workspace_id='default' AND session_id=$1 AND input_kind='agent_mail'),
		(SELECT count(*) FROM queue_jobs WHERE workspace_id='default' AND payload_json::jsonb ->> 'session_id'=$1 AND kind='runtime_input')`,
		completionTestSessionID(suffix),
	).Scan(&sent, &inbox, &jobs); err != nil {
		t.Fatalf("read rolled-back completion custody: %v", err)
	}
	if sent != 0 || inbox != 0 || jobs != 0 {
		t.Fatalf("rolled-back completion custody = sent %d Inbox %d Queue %d; want 0/0/0", sent, inbox, jobs)
	}
}

func TestPostgreSQLCompletionMailRequiresActionThenSameChildCompletesNextTurn(t *testing.T) {
	const suffix = "requires_action_then_complete"
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	seedBridgeAPIChildFinishIdleFailureFixture(t, admin, suffix)
	store := completionMailTestStore(t, runtime)

	first := bridgeAPIChildFinishIdleFailureRequest(suffix)
	first.StopReason = &bridgev1.IdleStopReason{Type: "requires_action", EventIds: []string{"evt_pending"}}
	first.CompletionMailText = nil
	if _, err := store.FinishIdle(context.Background(), first); err != nil {
		t.Fatalf("FinishIdle requires_action: %v", err)
	}
	mailCount, jobCount, _ := completionMailRows(t, admin, completionTestSessionID(suffix))
	if mailCount != 0 || jobCount != 0 {
		t.Fatalf("requires_action completion rows = mail %d job %d; want 0/0", mailCount, jobCount)
	}

	if _, err := admin.ExecContext(context.Background(),
		`UPDATE session_threads SET status='running', run_id=$3, stop_reason=NULL, stop_reason_event_ids='{}'
		  WHERE workspace_id='default' AND session_id=$1 AND id=$2`,
		completionTestSessionID(suffix),
		completionTestChildID(suffix),
		"evt_completion_running_second_"+suffix,
	); err != nil {
		t.Fatalf("start next child turn: %v", err)
	}
	seedBridgeAPIEvent(t, admin, "default", completionTestSessionID(suffix), completionTestChildID(suffix),
		"evt_completion_running_second_"+suffix, 4, "session.thread_status_running", `{"type":"session.thread_status_running"}`)

	second := bridgeAPIChildFinishIdleFailureRequest(suffix)
	second.RunId = "evt_completion_running_second_" + suffix
	second.CompletionMailText = bridgeString(completionMailEnvelope("main", "task_"+completionTestChildID(suffix), "completed after action"))
	if _, err := store.FinishIdle(context.Background(), second); err != nil {
		t.Fatalf("FinishIdle next clean turn: %v", err)
	}
	mailCount, jobCount, envelope := completionMailRows(t, admin, completionTestSessionID(suffix))
	wantEnvelope := completionMailEnvelope("main", "task_"+completionTestChildID(suffix), "completed after action")
	if mailCount != 1 || jobCount != 1 || envelope != wantEnvelope {
		t.Fatalf("next-turn completion rows = mail %d job %d envelope %q; want 1/1/%q", mailCount, jobCount, envelope, wantEnvelope)
	}
}

func TestPostgreSQLCompletionMailNeverLeavesApprovalReviewerThreads(t *testing.T) {
	t.Run("finish idle", func(t *testing.T) {
		runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
		const (
			sessionID  = "sesn_completion_reviewer_idle"
			mainID     = "thrd_completion_reviewer_idle_main"
			reviewerID = "thrd_completion_reviewer_idle"
		)
		sessionfixture.SeedBridgeAPISession(t, admin, "default", sessionID, mainID)
		sessionfixture.SeedBridgeAPIInternalReviewerThread(t, admin, "default", sessionID, mainID, reviewerID)
		seedBridgeAPIRuntimeBinding(t, admin, "default", sessionID, "bind_completion_reviewer_idle", 1, "pod_completion_reviewer_idle")
		if _, err := admin.ExecContext(context.Background(),
			`UPDATE sessions SET status='running' WHERE workspace_id='default' AND id=$1`,
			sessionID,
		); err != nil {
			t.Fatalf("mark reviewer session running: %v", err)
		}
		if _, err := admin.ExecContext(context.Background(),
			`UPDATE session_threads SET status='running'
			  WHERE workspace_id='default' AND session_id=$1 AND id=$2`,
			sessionID, reviewerID,
		); err != nil {
			t.Fatalf("mark reviewer thread running: %v", err)
		}
		store := completionMailTestStore(t, runtime)
		scope := sessionfixture.BridgeAPIScope(sessionID, reviewerID, "bind_completion_reviewer_idle", 1, "pod_completion_reviewer_idle")
		request := &bridgev1.FinishIdleRequest{
			Scope:      scope,
			RunId:      "evt_completion_reviewer_running",
			StopReason: &bridgev1.IdleStopReason{Type: "end_turn"},
		}
		seedBridgeAPIOpenDurableTurn(t, admin, scope, request.GetRunId())
		if _, err := store.FinishIdle(context.Background(), request); err != nil {
			t.Fatalf("FinishIdle reviewer: %v", err)
		}
		mailCount, jobCount, _ := completionMailRows(t, admin, sessionID)
		if mailCount != 0 || jobCount != 0 {
			t.Fatalf("reviewer FinishIdle completion rows = %d/%d; want zero", mailCount, jobCount)
		}
	})

	t.Run("runtime termination", func(t *testing.T) {
		runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
		const (
			sessionID  = "sesn_completion_reviewer_terminate"
			mainID     = "thrd_completion_reviewer_terminate_main"
			reviewerID = "thrd_completion_reviewer_terminate"
		)
		sessionfixture.SeedBridgeAPISession(t, admin, "default", sessionID, mainID)
		sessionfixture.SeedBridgeAPIInternalReviewerThread(t, admin, "default", sessionID, mainID, reviewerID)
		seedBridgeAPIRuntimeBinding(t, admin, "default", sessionID, "bind_completion_reviewer_terminate", 1, "pod_completion_reviewer_terminate")
		store := NewPostgreSQLBridgeAPIStore(dbconnect.NewClientForTesting(runtime))
		scope := sessionfixture.BridgeAPIScope(sessionID, reviewerID, "bind_completion_reviewer_terminate", 1, "pod_completion_reviewer_terminate")
		seedBridgeAPIOpenDurableTurn(t, admin, scope, "rwrite_completion_reviewer_terminate")
		const privateToolUseID = "evt_completion_reviewer_private_tool"
		seedBridgeAPIEvent(t, admin, "default", sessionID, reviewerID, privateToolUseID,
			sessionfixture.NextBridgeAPIEventSequenceForTest(t, admin, sessionID, reviewerID), "agent.tool_use",
			`{"type":"agent.tool_use","name":"Read","input":{"path":"review.txt"},"evaluated_permission":"allow"}`)
		if _, err := admin.ExecContext(context.Background(), `UPDATE session_events
			SET visibility='internal',session_visible=false
			WHERE workspace_id='default' AND session_id=$1 AND event_id=$2`, sessionID, privateToolUseID); err != nil {
			t.Fatalf("make reviewer Tool route private: %v", err)
		}
		sessionfixture.SeedBridgeAPIDurableToolMessage(t, admin, "default", sessionID, reviewerID,
			"mreq_completion_reviewer_private_tool", privateToolUseID, "call_completion_reviewer_private_tool", "Read")
		sessionfixture.SeedBridgeAPIAllowedToolRoute(t, admin, "default", sessionID, reviewerID, privateToolUseID)
		if _, err := store.CommitRuntimeTermination(context.Background(), &bridgev1.CommitRuntimeTerminationRequest{
			Scope:          scope,
			RuntimeWriteId: "rwrite_completion_reviewer_terminate",
			Failure:        &bridgev1.RuntimeFailure{Type: "provider", Code: "provider_invalid_request", Message: "Reviewer failed."},
		}); err != nil {
			t.Fatalf("CommitRuntimeTermination reviewer: %v", err)
		}
		mailCount, jobCount, _ := completionMailRows(t, admin, sessionID)
		if mailCount != 0 || jobCount != 0 {
			t.Fatalf("reviewer termination completion rows = %d/%d; want zero", mailCount, jobCount)
		}
		var privateResults int
		var routeStatus string
		if err := admin.QueryRowContext(context.Background(), `SELECT
			(SELECT count(*) FROM session_events WHERE workspace_id='default' AND session_id=$1 AND session_thread_id=$2
			 AND type='agent.tool_result' AND tool_use_event_id=$3 AND visibility='internal'),
			(SELECT status FROM session_tool_calls WHERE workspace_id='default' AND session_id=$1
			 AND session_thread_id=$2 AND tool_use_event_id=$3)`, sessionID, reviewerID, privateToolUseID).
			Scan(&privateResults, &routeStatus); err != nil {
			t.Fatalf("read terminated private reviewer route: %v", err)
		}
		if privateResults != 1 || routeStatus != "cancelled" {
			t.Fatalf("terminated private reviewer results/route = %d/%s; want 1/cancelled", privateResults, routeStatus)
		}
	})
}

func TestBridgeAPIServerLateFinishIdleOnFailedChildIsSupersededWithoutCompletionMail(t *testing.T) {
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	const suffix = "late_failed"
	seedBridgeAPIChildFinishIdleFailureFixture(t, admin, suffix)
	if _, err := admin.ExecContext(context.Background(),
		`UPDATE session_threads
		    SET status='failed', run_id=NULL
		  WHERE workspace_id='default' AND session_id=$1 AND id=$2`,
		completionTestSessionID(suffix),
		completionTestChildID(suffix),
	); err != nil {
		t.Fatalf("mark child failed: %v", err)
	}
	store := completionMailTestStore(t, runtime)
	response, err := (BridgeAPIServer{store: store}).FinishIdle(
		context.Background(),
		bridgeAPIChildFinishIdleFailureRequest(suffix),
	)
	if err != nil {
		t.Fatalf("late FinishIdle on failed child: %v", err)
	}
	if response.GetStale() == nil {
		t.Fatalf("late failed-child FinishIdle result = %+v; want stale", response)
	}
	var childStatus string
	if err := admin.QueryRowContext(context.Background(),
		`SELECT status FROM session_threads
		  WHERE workspace_id='default' AND session_id=$1 AND id=$2`,
		completionTestSessionID(suffix),
		completionTestChildID(suffix),
	).Scan(&childStatus); err != nil {
		t.Fatalf("read failed child status: %v", err)
	}
	if childStatus != "failed" {
		t.Fatalf("late FinishIdle child status = %q; want failed", childStatus)
	}
	mailCount, jobCount, _ := completionMailRows(t, admin, completionTestSessionID(suffix))
	if mailCount != 0 || jobCount != 0 {
		t.Fatalf("late failed-child completion rows = mail %d job %d; want 0/0", mailCount, jobCount)
	}
}

func completionMailTestStore(t *testing.T, runtime *sql.DB) *PostgreSQLBridgeAPIStore {
	t.Helper()
	store := NewPostgreSQLBridgeAPIStore(dbconnect.NewClientForTesting(runtime))
	store.Clock = func() time.Time { return time.Date(2026, 1, 1, 0, 0, 45, 0, time.UTC) }
	return store
}

func completionTestSessionID(suffix string) string {
	return "sesn_bridge_child_finish_idle_" + suffix
}

func completionTestChildID(suffix string) string {
	return "thr_bridge_child_finish_idle_" + suffix
}

func completionMailRows(t *testing.T, db *sql.DB, sessionID string) (int, int, string) {
	t.Helper()
	var mailCount, jobCount int
	if err := db.QueryRowContext(context.Background(),
		`SELECT count(*) FROM session_events
		  WHERE workspace_id='default' AND session_id=$1 AND type='agent.thread_message_sent'`,
		sessionID,
	).Scan(&mailCount); err != nil {
		t.Fatalf("count completion mail events: %v", err)
	}
	if err := db.QueryRowContext(context.Background(),
		`SELECT count(*) FROM queue_jobs
		  WHERE workspace_id='default' AND payload_json::jsonb ->> 'input_kind'='agent_mail'
		    AND payload_json::jsonb ->> 'session_id'=$1`,
		sessionID,
	).Scan(&jobCount); err != nil {
		t.Fatalf("count completion mail jobs: %v", err)
	}
	if mailCount == 0 {
		return mailCount, jobCount, ""
	}
	var raw string
	if err := db.QueryRowContext(context.Background(),
		`SELECT payload_json FROM session_events
		  WHERE workspace_id='default' AND session_id=$1 AND type='agent.thread_message_sent'`,
		sessionID,
	).Scan(&raw); err != nil {
		t.Fatalf("read completion mail event: %v", err)
	}
	var payload struct {
		Message struct {
			Content []struct {
				Text string `json:"text"`
			} `json:"content"`
		} `json:"message"`
	}
	if err := json.Unmarshal([]byte(raw), &payload); err != nil {
		t.Fatalf("decode completion mail event: %v", err)
	}
	if len(payload.Message.Content) != 1 {
		t.Fatalf("completion mail content members = %d; want 1", len(payload.Message.Content))
	}
	return mailCount, jobCount, payload.Message.Content[0].Text
}
