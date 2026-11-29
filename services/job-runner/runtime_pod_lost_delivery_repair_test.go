package jobrunner

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	enginekubernetes "github.com/tetral-ai/tetral/internal/kubernetes"
	"github.com/tetral-ai/tetral/internal/queue"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/sessionfixture"
	"github.com/tetral-ai/tetral/internal/workspace"
)

func TestPostgreSQLRuntimePodLossDeliveryStaleBindingFencePreventsSettlement(t *testing.T) {
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	fixture := seedRuntimePodLostDeliveryFixture(t, admin, 22, "send_message", "idle", true, true, false, true, false)
	stale := fixture.binding
	stale.BindingGeneration--
	store := fixtureRuntimeDeliveryStore(dbconnect.NewClientForTesting(runtime), admin, 9090)
	err := store.repairLostRuntimeBinding(context.Background(), leasedLossRepairJob(t, admin, fixture.sessionID), stale, fixture.now)
	assertRuntimePodLostRetryableError(t, err, "runtime_pod_lost_claim_stale")
	var resultCount int
	if err := admin.QueryRowContext(context.Background(),
		`SELECT count(*) FROM session_events
		  WHERE workspace_id = 'default' AND session_id = $1 AND type = 'agent.tool_result'
		    AND tool_use_event_id = $2`, fixture.sessionID, fixture.toolUseEventID).Scan(&resultCount); err != nil {
		t.Fatalf("count stale-fenced result: %v", err)
	}
	if resultCount != 0 {
		t.Fatalf("stale-fenced results = %d; want 0", resultCount)
	}
}

type runtimePodLostDeliveryFixture struct {
	sessionID      string
	parentThreadID string
	childThreadID  string
	modelRequestID string
	toolUseEventID string
	deliveryID     string
	binding        runtimecontrol.Binding
	now            time.Time
}

func seedRuntimePodLostDeliveryFixture(
	t *testing.T,
	db *sql.DB,
	index int,
	toolName string,
	childStatus string,
	withSent bool,
	withReceived bool,
	withTerminal bool,
	withRequestEnd bool,
	withOpenRequest bool,
) runtimePodLostDeliveryFixture {
	t.Helper()
	fixture := runtimePodLostDeliveryFixture{
		sessionID:      fmt.Sprintf("sesn_pod_loss_delivery_%d", index),
		parentThreadID: fmt.Sprintf("thr_pod_loss_delivery_parent_%d", index),
		childThreadID:  fmt.Sprintf("thr_pod_loss_delivery_child_%d", index),
		modelRequestID: fmt.Sprintf("mrq_pod_loss_delivery_%d", index),
		toolUseEventID: fmt.Sprintf("evt_pod_loss_delivery_tool_%d", index),
		deliveryID:     fmt.Sprintf("delivery_pod_loss_%d", index),
		now:            time.Date(2026, 1, 1, 0, 5, 0, 0, time.UTC),
	}
	bindingID := fmt.Sprintf("bind_pod_loss_delivery_%d", index)
	fixture.binding = sessionfixture.RuntimePodLostBinding(fixture.sessionID, bindingID, int64(index+2))
	sessionfixture.SeedBridgeAPISession(t, db, "default", fixture.sessionID, fixture.parentThreadID)
	seedBridgeAPIRuntimeBinding(t, db, "default", fixture.sessionID, bindingID, fixture.binding.BindingGeneration, fixture.binding.PodUID)
	sessionfixture.SeedRuntimePodLostStatusFence(t, db, fixture.sessionID, bindingID, fixture.binding.BindingGeneration)
	if _, err := db.ExecContext(context.Background(),
		`INSERT INTO session_threads (
			workspace_id, id, session_id, parent_thread_id, role, visibility, status,
			agent_type, title, task_name, is_trunk, created_at, last_active_at, updated_at
		) VALUES ('default', $1, $2, $3, 'subagent', 'public', $4,
			'worker', 'worker', 'worker', false, '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')`,
		fixture.childThreadID, fixture.sessionID, fixture.parentThreadID, childStatus); err != nil {
		t.Fatalf("seed delivery child: %v", err)
	}

	sequence := int64(1)
	if withOpenRequest || withRequestEnd {
		seedRuntimePodLostDeliveryEvent(t, db, fixture, fixture.parentThreadID, "evt_start_"+fixture.toolUseEventID, sequence, "span.model_request_start",
			`{"type":"span.model_request_start","request_kind":"agent_provider_request"}`,
			"internal", false)
		sequence++
	}
	toolPayload := fmt.Sprintf(`{"type":"agent.tool_use","name":%q,"input":{"task_name":"worker"},"evaluated_permission":"allow"}`, toolName)
	seedRuntimePodLostDeliveryEvent(t, db, fixture, fixture.parentThreadID, fixture.toolUseEventID, sequence, "agent.tool_use", toolPayload, "public", true)
	sessionfixture.SeedBridgeAPIDurableToolMessage(
		t,
		db,
		"default",
		fixture.sessionID,
		fixture.parentThreadID,
		fixture.modelRequestID,
		fixture.toolUseEventID,
		"call_"+fixture.toolUseEventID,
		toolName,
	)
	sessionfixture.SeedBridgeAPIAllowedToolRoute(t, db, "default", fixture.sessionID, fixture.parentThreadID, fixture.toolUseEventID)
	sequence++
	if withSent {
		messageJSON := sessionfixture.BridgePublicMessageJSONForTest(t, "hello\x00worker")
		sentPayload := sessionfixture.BridgeInterAgentSentEventJSON(t, fixture.deliveryID, fixture.parentThreadID, fixture.childThreadID, "worker", fixture.toolUseEventID, messageJSON)
		seedRuntimePodLostDeliveryEvent(t, db, fixture, fixture.parentThreadID, "evt_sent_"+fixture.toolUseEventID, sequence, "agent.thread_message_sent", sentPayload, "public", true)
		sessionfixture.SeedAgentMailCustody(t, db, fixture.sessionID, fixture.childThreadID, fixture.deliveryID, fixture.now)
		sequence++
		if withReceived {
			receivedPayload := sessionfixture.BridgeInterAgentMessageJSON(t, fixture.deliveryID, fixture.parentThreadID, fixture.toolUseEventID, messageJSON)
			receivedEventID := runtimecontrol.StableRuntimeID("agent_mail_received_event", "default", fixture.sessionID, fixture.childThreadID, fixture.deliveryID)
			seedRuntimePodLostDeliveryEvent(t, db, fixture, fixture.childThreadID, receivedEventID, 1, "agent.thread_message_received", receivedPayload, "public", true)
			if _, err := db.ExecContext(context.Background(), `UPDATE session_runtime_inbox
				SET status='accepted', event_ids_json=jsonb_build_array($3::text)::text,
				    sequence_from=1, sequence_to=1, binding_id=$4, binding_generation=$5,
				    target_pod_uid=$6, updated_at=$7
				WHERE workspace_id='default' AND session_id=$1 AND runtime_input_id=$2`,
				fixture.sessionID, runtimecontrol.CompletionRuntimeInputID(fixture.deliveryID), receivedEventID,
				fixture.binding.BindingID, fixture.binding.BindingGeneration, fixture.binding.PodUID, fixture.now); err != nil {
				t.Fatalf("accept received agent-mail custody: %v", err)
			}
		}
	}
	if withTerminal {
		payload := fmt.Sprintf(`{"type":"agent.tool_result","tool_use_id":%q,"content":[{"type":"text","text":"existing terminal"}],"is_error":false}`, fixture.toolUseEventID)
		seedRuntimePodLostDeliveryEvent(t, db, fixture, fixture.parentThreadID, "evt_result_"+fixture.toolUseEventID, sequence, "agent.tool_result", payload, "public", true)
		if _, err := db.ExecContext(context.Background(), `UPDATE session_tool_calls
			SET status='resolved',result_event_id=$5,updated_at=$6
			WHERE workspace_id=$1 AND session_id=$2 AND session_thread_id=$3 AND tool_use_event_id=$4`,
			"default", fixture.sessionID, fixture.parentThreadID, fixture.toolUseEventID,
			"evt_result_"+fixture.toolUseEventID, fixture.now); err != nil {
			t.Fatalf("resolve existing delivery Tool route: %v", err)
		}
		sequence++
	}
	if withRequestEnd {
		payload := fmt.Sprintf(`{"type":"span.model_request_end","model_request_id":%q,"model_request_start_id":%q,"request_kind":"agent_provider_request","is_error":false,"finish_reason":"stop","usage":{}}`, fixture.modelRequestID, "evt_start_"+fixture.toolUseEventID)
		seedRuntimePodLostDeliveryEvent(t, db, fixture, fixture.parentThreadID, "evt_end_"+fixture.toolUseEventID, sequence, "span.model_request_end", payload, "internal", false)
	}
	return fixture
}

func seedRuntimePodLostDeliveryEvent(t *testing.T, db *sql.DB, fixture runtimePodLostDeliveryFixture, threadID string, eventID string, sequence int64, eventType string, payloadJSON string, visibility string, sessionVisible bool) {
	t.Helper()
	if eventType == "span.model_request_start" {
		sessionfixture.SeedRunningRequestForTest(t, db, "default", fixture.sessionID, threadID, fixture.modelRequestID, "agent_provider_request", eventID, sequence)
	}
	relation := sessionfixture.ToolEventRelationForTest(t, db, "default", eventID, eventType, payloadJSON)
	if _, err := db.ExecContext(context.Background(),
		`INSERT INTO session_events (
			workspace_id, session_id, session_thread_id, event_id, sequence, type, payload_json,
			visibility, session_visible, model_request_id, model_tool_call_id, tool_use_event_id,
			created_at, updated_at
		) VALUES ('default', $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11,
			'2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')`,
		fixture.sessionID, threadID, eventID, sequence, eventType, payloadJSON, visibility, sessionVisible, fixture.modelRequestID,
		relation.ModelToolCallID, relation.ToolUseEventID); err != nil {
		t.Fatalf("seed %s event %s: %v", eventType, eventID, err)
	}
}

func runRuntimePodLostRepairTransaction(ctx context.Context, runtime *sql.DB, sessionID string, binding runtimecontrol.Binding, now time.Time) (int, error) {
	client := dbconnect.NewClientForTesting(runtime)
	repaired := 0
	err := client.WithWorkspaceTx(ctx, "default", "test.runtime_pod_lost_delivery_repair", func(tx *dbconnect.Tx) error {
		var err error
		repaired, _, err = repairLostRuntimeBindingDetailedTx(ctx, tx, "default", sessionID, binding, (*PostgreSQLRuntimeDeliveryStore)(nil).retryBudgets(), time.Hour, now)
		return err
	})
	return repaired, err
}

func TestTheDeliverysOwnLossRepairWritesNothingAfterItsLeaseWasTakenAndRepairsUnderTheHoldersLease(t *testing.T) {
	_, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	serving := storagetest.OpenWorkloadDB(t, admin, "job_runner")
	fixture := seedRuntimePodLostDeliveryFixture(t, admin, 183, "Write", "idle", false, false, false, false, true)
	store := runtimePodLossSweepStore(t, serving.DB, nil, func() enginekubernetes.BindingVisibilitySnapshot {
		return enginekubernetes.NewBindingVisibilitySnapshotForTest(true, nil)
	})
	former := leasedLossRepairJob(t, admin, fixture.sessionID)
	if released, err := queue.NewPostgreSQLStore(dbconnect.NewClientForTesting(admin)).ReleaseUnstartedJob(context.Background(), queue.ReleaseUnstartedJobRequest{
		WorkspaceID: workspace.ID(former.WorkspaceID), JobID: former.JobID, LeaseToken: former.LeaseToken,
	}); err != nil || !released {
		t.Fatalf("release the former worker's lease = %t, %v", released, err)
	}
	holder := leasedQueueJob(t, admin, former.DedupeKey)
	bindings := func() int {
		t.Helper()
		var count int
		if err := admin.QueryRowContext(context.Background(), `SELECT count(*) FROM session_runtime_bindings WHERE workspace_id='default' AND session_id=$1`, fixture.sessionID).Scan(&count); err != nil {
			t.Fatal(err)
		}
		return count
	}
	before := bindings()
	formerErr := store.repairLostRuntimeBinding(context.Background(), former, fixture.binding, fixture.now)
	afterFormer := bindings()
	holderErr := store.repairLostRuntimeBinding(context.Background(), holder, fixture.binding, fixture.now)
	got := fmt.Sprintf("bindings=%d former=%t bindings=%d holder=%v bindings=%d", before, errors.Is(formerErr, errRuntimeDeliveryLeaseLost), afterFormer, holderErr, bindings())
	if want := "bindings=1 former=true bindings=1 holder=<nil> bindings=0"; got != want {
		t.Fatalf("the delivery's repair under a taken and a held lease = %s (former: %v); want %s", got, formerErr, want)
	}
}
