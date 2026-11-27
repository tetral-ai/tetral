package jobrunner

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	enginekubernetes "github.com/tetral-ai/tetral/internal/kubernetes"
	"github.com/tetral-ai/tetral/internal/queue"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/sessionfixture"
	"github.com/tetral-ai/tetral/internal/workspace"
)

func TestPostgreSQLRuntimePodLossInterruptFenceMatrix(t *testing.T) {
	for _, role := range []string{"main", "child"} {
		for _, state := range []string{"accepted_interrupt", "committed_interrupt"} {
			t.Run(role+"/"+state, func(t *testing.T) {
				runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
				suffix := role + "_" + state
				sessionID := "sesn_pod_loss_interrupt_" + suffix
				mainThreadID := "thrd_pod_loss_interrupt_main_" + suffix
				targetThreadID := mainThreadID
				sessionfixture.SeedBridgeAPISession(t, admin, "default", sessionID, mainThreadID)
				if role == "child" {
					targetThreadID = "thrd_pod_loss_interrupt_child_" + suffix
					sessionfixture.SeedBridgeAPIChildThread(t, admin, "default", sessionID, mainThreadID, targetThreadID)
				}
				bindingID := "bind_pod_loss_interrupt_" + suffix
				binding := sessionfixture.RuntimePodLostBinding(sessionID, bindingID, 1)
				seedBridgeAPIRuntimeBinding(t, admin, "default", sessionID, bindingID, 1, binding.PodUID)
				sessionfixture.SeedRuntimePodLostStatusFence(t, admin, sessionID, bindingID, 1)
				requestID := "mreq_pod_loss_interrupt_" + suffix
				startID := "sevt_start_" + suffix
				seedBridgeAPIEvent(t, admin, "default", sessionID, targetThreadID, startID, 1, "span.model_request_start",
					`{"type":"span.model_request_start","model_request_id":"`+requestID+`","request_kind":"agent_provider_request"}`)
				sessionfixture.SeedRunningRequestForTest(t, admin, "default", sessionID, targetThreadID, requestID, "agent_provider_request", startID, 1)
				interruptEventID := "sevt_interrupt_" + suffix
				seedBridgeAPIEvent(t, admin, "default", sessionID, targetThreadID, interruptEventID, 2, "user.interrupt", `{}`)
				interruptStatus := "accepted"
				if state == "committed_interrupt" {
					interruptStatus = "committed"
					if _, err := admin.ExecContext(context.Background(), `UPDATE session_threads SET run_interrupted = TRUE
						WHERE workspace_id='default' AND session_id=$1 AND id=$2`, sessionID, targetThreadID); err != nil {
						t.Fatal(err)
					}
					if _, err := admin.ExecContext(context.Background(), `UPDATE session_model_requests SET state='interrupted', ended_at=now()
						WHERE workspace_id='default' AND session_id=$1 AND model_request_id=$2`, sessionID, requestID); err != nil {
						t.Fatal(err)
					}
				}
				sessionfixture.SeedBridgeAPIRuntimeInbox(t, admin, "default", sessionID, targetThreadID, "rin_interrupt_"+suffix, "interrupt_control",
					`["`+interruptEventID+`"]`, interruptStatus, bindingID, binding.PodUID, 2, 2)

				now := time.Date(2026, 1, 1, 0, 0, 4, 0, time.UTC)
				for attempt := 0; attempt < 2; attempt++ {
					if _, err := runRuntimePodLostRepairTransaction(context.Background(), runtime, sessionID, binding, now); err != nil {
						t.Fatalf("repair attempt %d: %v", attempt+1, err)
					}
				}

				idleType := "session.status_idle"
				if role == "child" {
					idleType = "session.thread_status_idle"
				}
				var errorCount, endTurnCount, completionMailCount int
				var requestState, threadStatus, inboxStatus string
				var providerAttempts int64
				if err := admin.QueryRowContext(context.Background(),
					`SELECT
					   (SELECT count(*) FROM session_events WHERE workspace_id='default' AND session_id=$1 AND session_thread_id=$2 AND type='session.error'),
					   (SELECT count(*) FROM session_events WHERE workspace_id='default' AND session_id=$1 AND session_thread_id=$2 AND type=$3
					      AND payload_json::jsonb #>> '{stop_reason,type}' = 'end_turn'),
					   (SELECT count(*) FROM session_events WHERE workspace_id='default' AND session_id=$1 AND type='agent.thread_message_sent'),
					   (SELECT state FROM session_model_requests WHERE workspace_id='default' AND session_id=$1 AND model_request_id=$4),
					   (SELECT status FROM session_threads WHERE workspace_id='default' AND session_id=$1 AND id=$2),
					   (SELECT provider_attempts FROM session_threads WHERE workspace_id='default' AND session_id=$1 AND id=$2),
					   (SELECT status FROM session_runtime_inbox WHERE workspace_id='default' AND session_id=$1 AND runtime_input_id=$5)`,
					sessionID, targetThreadID, idleType, requestID, "rin_interrupt_"+suffix,
				).Scan(&errorCount, &endTurnCount, &completionMailCount, &requestState, &threadStatus, &providerAttempts, &inboxStatus); err != nil {
					t.Fatalf("read settlement facts: %v", err)
				}
				got := fmt.Sprintf("errors=%d end_turn=%d mail=%d request=%s thread=%s attempts=%d interrupt=%s",
					errorCount, endTurnCount, completionMailCount, requestState, threadStatus, providerAttempts, inboxStatus)
				want := "errors=0 end_turn=0 mail=0 request=open thread=running attempts=0 interrupt=queued"
				if state == "committed_interrupt" {
					want = "errors=0 end_turn=1 mail=0 request=interrupted thread=idle attempts=0 interrupt=committed"
				}
				if got != want {
					t.Fatalf("settlement = %s; want %s", got, want)
				}
			})
		}
	}
}

func TestPostgreSQLRuntimePodLossRepairsSiblingWithoutClosingInterruptedThread(t *testing.T) {
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	const (
		sessionID       = "sesn_pod_loss_mixed_interrupt"
		mainThreadID    = "thrd_pod_loss_mixed_main"
		interruptedID   = "thrd_pod_loss_mixed_interrupted"
		siblingID       = "thrd_pod_loss_mixed_sibling"
		bindingID       = "bind_pod_loss_mixed_interrupt"
		interruptInput  = "rin_pod_loss_mixed_interrupt"
		interruptEvent  = "evt_pod_loss_mixed_interrupt"
		interruptedReq  = "mreq_pod_loss_mixed_interrupted"
		interruptedTool = "evt_pod_loss_mixed_interrupted_tool"
		siblingReq      = "mreq_pod_loss_mixed_sibling"
		siblingTool     = "evt_pod_loss_mixed_sibling_tool"
	)
	sessionfixture.SeedBridgeAPISession(t, admin, "default", sessionID, mainThreadID)
	sessionfixture.SeedBridgeAPIChildThread(t, admin, "default", sessionID, mainThreadID, interruptedID)
	sessionfixture.SeedBridgeAPIChildThread(t, admin, "default", sessionID, mainThreadID, siblingID)
	binding := sessionfixture.RuntimePodLostBinding(sessionID, bindingID, 1)
	seedBridgeAPIRuntimeBinding(t, admin, "default", sessionID, bindingID, 1, binding.PodUID)
	sessionfixture.SeedRuntimePodLostStatusFence(t, admin, sessionID, bindingID, 1)
	if _, err := admin.ExecContext(context.Background(), `UPDATE session_threads
		SET status='running' WHERE workspace_id='default' AND session_id=$1 AND id IN ($2,$3)`,
		sessionID, interruptedID, siblingID); err != nil {
		t.Fatalf("seed mixed pod-loss Threads: %v", err)
	}
	for _, request := range []struct {
		threadID, requestID, startID, toolID, callID string
	}{
		{interruptedID, interruptedReq, "evt_pod_loss_mixed_interrupted_start", interruptedTool, "call_pod_loss_mixed_interrupted"},
		{siblingID, siblingReq, "evt_pod_loss_mixed_sibling_start", siblingTool, "call_pod_loss_mixed_sibling"},
	} {
		seedBridgeAPIEvent(t, admin, "default", sessionID, request.threadID, request.startID, 1,
			"span.model_request_start", `{"type":"span.model_request_start","model_request_id":"`+request.requestID+`","request_kind":"agent_provider_request"}`)
		if _, err := admin.ExecContext(context.Background(), `UPDATE session_events
			SET visibility='internal', session_visible=false, model_request_id=$3
			WHERE workspace_id='default' AND session_id=$1 AND event_id=$2`,
			sessionID, request.startID, request.requestID); err != nil {
			t.Fatalf("seed mixed pod-loss Request Start: %v", err)
		}
		sessionfixture.SeedRunningRequestForTest(t, admin, "default", sessionID, request.threadID, request.requestID, "agent_provider_request", request.startID, 1)
		seedBridgeAPIEvent(t, admin, "default", sessionID, request.threadID, request.toolID, 2,
			"agent.tool_use", `{"type":"agent.tool_use","name":"Read","input":{"file_path":"README.md"},"evaluated_permission":"allow"}`)
		if _, err := admin.ExecContext(context.Background(), `UPDATE session_events
			SET visibility='public', session_visible=true, model_request_id=$3
			WHERE workspace_id='default' AND session_id=$1 AND event_id=$2`,
			sessionID, request.toolID, request.requestID); err != nil {
			t.Fatalf("seed mixed pod-loss Tool Use: %v", err)
		}
		sessionfixture.SeedBridgeAPIDurableToolMessage(t, admin, "default", sessionID, request.threadID, request.requestID, request.toolID, request.callID, "Read")
	}
	seedBridgeAPIEvent(t, admin, "default", sessionID, interruptedID, interruptEvent, 3, "user.interrupt", `{"type":"user.interrupt"}`)
	seedRuntimeInboxBirthForJob(t, admin, RuntimeJob{
		WorkspaceID: "default", SessionID: sessionID, SessionThreadID: interruptedID,
		RuntimeInputID: interruptInput, InputKind: "interrupt_control", EventIDs: []string{interruptEvent}, SequenceFrom: 3, SequenceTo: 3,
	})
	queueStore := queue.NewPostgreSQLStore(dbconnect.NewClientForTesting(runtime))
	enqueueInterruptExhaustionJob(t, queueStore, sessionID, interruptedID, interruptInput, "interrupt_control", interruptEvent, 3, queue.DefaultMaxAttempts, time.Now().UTC())

	now := time.Date(2026, 8, 24, 21, 0, 0, 0, time.UTC)
	store := NewPostgreSQLRuntimeDeliveryStore(dbconnect.NewClientForTesting(runtime), 9090, KubernetesRuntimeTargetResolver{GetPod: fixtureAbsentRuntimePod, Snapshot: func() enginekubernetes.BindingVisibilitySnapshot {
		return enginekubernetes.NewBindingVisibilitySnapshotForTest(true, nil)
	}})
	if _, err := store.mutateLostRuntimeBinding(context.Background(), "default", sessionID, binding, now, false); err != nil {
		t.Fatalf("repair mixed pod-loss Threads: %v", err)
	}
	var interruptedEnds, interruptedResults, siblingEnds, siblingResults, bindings int
	var interruptedStatus, siblingStatus string
	if err := admin.QueryRowContext(context.Background(), `SELECT
		(SELECT count(*) FROM session_events WHERE workspace_id='default' AND session_id=$1 AND session_thread_id=$2 AND type='span.model_request_end' AND model_request_id=$4),
		(SELECT count(*) FROM session_events WHERE workspace_id='default' AND session_id=$1 AND session_thread_id=$2 AND type='agent.tool_result' AND tool_use_event_id=$5),
		(SELECT count(*) FROM session_events WHERE workspace_id='default' AND session_id=$1 AND session_thread_id=$3 AND type='span.model_request_end' AND model_request_id=$6),
		(SELECT count(*) FROM session_events WHERE workspace_id='default' AND session_id=$1 AND session_thread_id=$3 AND type='agent.tool_result' AND tool_use_event_id=$7),
		(SELECT count(*) FROM session_runtime_bindings WHERE workspace_id='default' AND session_id=$1),
		(SELECT status FROM session_threads WHERE workspace_id='default' AND session_id=$1 AND id=$2),
		(SELECT status FROM session_threads WHERE workspace_id='default' AND session_id=$1 AND id=$3)`,
		sessionID, interruptedID, siblingID, interruptedReq, interruptedTool, siblingReq, siblingTool,
	).Scan(&interruptedEnds, &interruptedResults, &siblingEnds, &siblingResults, &bindings, &interruptedStatus, &siblingStatus); err != nil {
		t.Fatalf("read mixed pod-loss settlement: %v", err)
	}
	if interruptedEnds != 0 || interruptedResults != 0 || siblingEnds != 1 || siblingResults != 0 || bindings != 0 ||
		interruptedStatus != "running" || siblingStatus != "rescheduling" {
		t.Fatalf("mixed pod-loss settlement = interrupted end/result/status %d/%d/%s, sibling %d/%d/%s, bindings %d",
			interruptedEnds, interruptedResults, interruptedStatus, siblingEnds, siblingResults, siblingStatus, bindings)
	}
	var interruptQueueStatus string
	if err := admin.QueryRowContext(context.Background(), `SELECT status FROM queue_jobs
		WHERE workspace_id='default' AND dedupe_key=$1`,
		queue.FormatRuntimeInputDedupeKey(workspace.DefaultID, sessionID, interruptInput),
	).Scan(&interruptQueueStatus); err != nil {
		t.Fatalf("read interrupted Thread Queue custody: %v", err)
	}
	if interruptQueueStatus != queue.StatusPending {
		t.Fatalf("interrupted Thread Queue custody = %s; want pending for interrupt owner", interruptQueueStatus)
	}
}
