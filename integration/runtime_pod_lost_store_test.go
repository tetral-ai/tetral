package integration

import (
	"context"
	"database/sql"
	"strings"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/blob"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	enginekubernetes "github.com/tetral-ai/tetral/internal/kubernetes"
	"github.com/tetral-ai/tetral/internal/queue"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/sessionfixture"
	agentruntimebridge "github.com/tetral-ai/tetral/services/bridge"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
	jobrunner "github.com/tetral-ai/tetral/services/job-runner"
)

func TestPostgreSQLRuntimeDeliveryStoreRepairsLostRuntimePodBeforeBindingReplacement(t *testing.T) {
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	sessionfixture.SeedBridgeAPISession(t, admin, "default", "sesn_bridge_pod_loss", "thr_bridge_pod_loss")
	sessionfixture.SeedBridgeAPIChildThread(t, admin, "default", "sesn_bridge_pod_loss", "thr_bridge_pod_loss", "thr_bridge_pod_loss_closed")
	seedBridgeAPIRuntimeBinding(t, admin, "default", "sesn_bridge_pod_loss", "bind_bridge_pod_loss_old", 7, "pod_uid_pod_loss_old")
	sessionfixture.SeedRuntimePodLostStatusFence(t, admin, "sesn_bridge_pod_loss", "bind_bridge_pod_loss_old", 7)
	if _, err := admin.ExecContext(context.Background(),
		`INSERT INTO session_events (
			workspace_id, session_id, session_thread_id, event_id, sequence, type, payload_json,
			visibility, session_visible, model_request_id, model_tool_call_id, created_at, updated_at
		) VALUES
		('default', 'sesn_bridge_pod_loss', 'thr_bridge_pod_loss', 'evt_pod_loss_start', 5, 'span.model_request_start',
		 '{"type":"span.model_request_start","model_request_id":"mrq_pod_loss","request_kind":"agent_provider_request"}',
		 'internal', false, 'mrq_pod_loss', NULL,
		 '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z'),
		('default', 'sesn_bridge_pod_loss', 'thr_bridge_pod_loss', 'evt_pod_loss_tool', 6, 'agent.tool_use',
		 '{"type":"agent.tool_use","name":"Write","input":{"file_path":"src/a.ts"},"evaluated_permission":"ask"}',
		 'public', true, 'mrq_pod_loss', 'tool-call-pod-loss',
		'2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')`); err != nil {
		t.Fatalf("seed lost request events: %v", err)
	}
	sessionfixture.SeedRunningRequestForTest(t, admin, "default", "sesn_bridge_pod_loss", "thr_bridge_pod_loss", "mrq_pod_loss", "agent_provider_request", "evt_pod_loss_start", 5)
	sessionfixture.SeedBridgeAPIDurableToolMessage(
		t,
		admin,
		"default",
		"sesn_bridge_pod_loss",
		"thr_bridge_pod_loss",
		"mrq_pod_loss",
		"evt_pod_loss_tool",
		"tool-call-pod-loss",
		"Write",
	)
	sessionfixture.ReplaceAssistantMessagePartsForTest(t, admin, "default", "sesn_bridge_pod_loss", "thr_bridge_pod_loss", "mrq_pod_loss",
		`{"type":"text","text":"committed text survives Pod loss"}`,
		`{"type":"reasoning","text":"committed reasoning survives Pod loss","providerMetadata":{"anthropic":{"signature":"sig_pod_loss"}}}`,
		`{"type":"tool_call","modelToolCallId":"tool-call-settled-before-pod-loss","toolName":"Read","canonicalInput":{"file_path":"src/b.ts"}}`,
		`{"type":"tool_result","modelToolCallId":"tool-call-settled-before-pod-loss","result":{"type":"completed","output":{"text":"already durable"}}}`,
		`{"type":"tool_call","modelToolCallId":"tool-call-pod-loss","toolName":"Write","canonicalInput":{"file_path":"src/a.ts"}}`)
	attachmentStore := agentruntimebridge.NewPostgreSQLBridgeAPIStore(dbconnect.NewClientForTesting(runtime))
	attachmentStore.AttachmentBlobStore = blob.NewFakeBlobStore()
	attachmentStore.Clock = func() time.Time { return time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC) }
	attachment := createBridgeTransientAttachmentForTest(
		t, admin, attachmentStore,
		sessionfixture.BridgeAPIScope("sesn_bridge_pod_loss", "thr_bridge_pod_loss", "bind_bridge_pod_loss_old", 7, "pod_uid_pod_loss_old"),
		"attachment_pod_loss", "evt_pod_loss_tool", []byte("pod-loss-attachment"),
	)
	if _, err := admin.ExecContext(context.Background(), `UPDATE session_transient_attachments
		SET status='staged', expires_at='2026-01-01T00:01:00Z'
		WHERE workspace_id='default' AND attachment_ref=$1`, attachment.GetAttachmentRef()); err != nil {
		t.Fatalf("stage pod-loss attachment: %v", err)
	}
	if _, err := admin.ExecContext(context.Background(),
		`UPDATE session_tool_calls SET status = 'resolving', decision = 'allow'
		  WHERE workspace_id = 'default' AND session_id = 'sesn_bridge_pod_loss' AND tool_use_event_id = 'evt_pod_loss_tool'`); err != nil {
		t.Fatalf("seed lost pending approval: %v", err)
	}
	client := dbconnect.NewClientForTesting(runtime)
	seedBridgeAPIEvent(t, admin, "default", "sesn_bridge_pod_loss", "thr_bridge_pod_loss", "evt_pod_loss_later", 4, "user.message", `{"content":[{"type":"text","text":"after pod loss"}]}`)
	if _, err := admin.ExecContext(context.Background(),
		`INSERT INTO session_events (
			workspace_id, session_id, session_thread_id, event_id, sequence, type, payload_json,
			visibility, session_visible, model_request_id, model_tool_call_id, created_at, updated_at
		) VALUES
		('default', 'sesn_bridge_pod_loss', 'thr_bridge_pod_loss_closed', 'evt_pod_loss_closed_start', 1, 'span.model_request_start',
		 '{"type":"span.model_request_start","model_request_id":"mrq_pod_loss_closed","request_kind":"agent_provider_request"}',
		 'internal', false, 'mrq_pod_loss_closed', NULL,
		 '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z'),
		('default', 'sesn_bridge_pod_loss', 'thr_bridge_pod_loss_closed', 'evt_pod_loss_closed_tool', 2, 'agent.tool_use',
		 '{"type":"agent.tool_use","name":"Read","input":{"file_path":"src/b.ts"},"evaluated_permission":"allow"}',
		 'public', false, 'mrq_pod_loss_closed', 'call_evt_pod_loss_closed_tool',
		 '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z'),
		('default', 'sesn_bridge_pod_loss', 'thr_bridge_pod_loss_closed', 'evt_pod_loss_closed_end', 3, 'span.model_request_end',
		 '{"type":"span.model_request_end","model_request_id":"mrq_pod_loss_closed","model_request_start_id":"evt_pod_loss_closed_start","finish_reason":"tool_calls","is_error":false}',
		 'internal', false, 'mrq_pod_loss_closed', NULL,
		 '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')`); err != nil {
		t.Fatalf("seed closed request with running tool: %v", err)
	}
	sessionfixture.SeedBridgeAPIDurableToolMessage(
		t,
		admin,
		"default",
		"sesn_bridge_pod_loss",
		"thr_bridge_pod_loss_closed",
		"mrq_pod_loss_closed",
		"evt_pod_loss_closed_tool",
		"tool-call-pod-loss-closed",
		"Read",
	)
	if _, err := admin.ExecContext(context.Background(),
		`UPDATE session_model_requests SET state = 'completed', ended_at = '2026-01-01T00:00:01Z',
		        start_event_id = 'evt_pod_loss_closed_start', start_sequence = 1, context_through_message_sequence = 1
		  WHERE workspace_id = 'default' AND session_id = 'sesn_bridge_pod_loss' AND model_request_id = 'mrq_pod_loss_closed'`); err != nil {
		t.Fatalf("close the request with a running tool: %v", err)
	}

	oldBound := enginekubernetes.BoundRuntimePod{
		Namespace: "tetral-agent-runtime",
		PodName:   "runtime-pod-0",
		PodUID:    "pod_uid_pod_loss_old",
		PodIP:     "10.0.0.10",
	}
	newCandidate := enginekubernetes.BindingCandidate{
		Namespace: "tetral-agent-runtime",
		PodName:   "runtime-pod-1",
		PodUID:    "pod_uid_pod_loss_new",
		PodIP:     "10.0.0.11",
	}
	seedFixtureRuntimeProcess(t, dbconnect.NewClientForTesting(admin), newCandidate.Namespace, newCandidate.PodUID)
	snapshot := enginekubernetes.NewBindingVisibilitySnapshotStateWithCandidatesForTest(
		true,
		oldBound,
		enginekubernetes.BindingVisibilityDeleted,
		[]enginekubernetes.BindingCandidate{newCandidate},
	)
	clock := func() time.Time { return time.Date(2026, 1, 1, 0, 4, 4, 0, time.UTC) }
	store := jobrunner.NewPostgreSQLRuntimeDeliveryStore(client, 9090, jobrunner.KubernetesRuntimeTargetResolver{
		Snapshot:   func() enginekubernetes.BindingVisibilitySnapshot { return snapshot },
		GetPod:     fixtureConfirmedMissingRuntimePod,
		LoadClient: fixtureRuntimeLoadClient(t),
		Clock:      clock,
	})
	store.Clock = clock
	job := jobrunner.RuntimeJob{
		JobID:           "qjob_pod_loss_later",
		LeaseToken:      "lease_pod_loss_later",
		Kind:            queue.KindRuntimeInput,
		WorkspaceID:     "default",
		SessionID:       "sesn_bridge_pod_loss",
		SessionThreadID: "thr_bridge_pod_loss",
		RuntimeInputID:  "rin_pod_loss_later",
		EventIDs:        []string{"evt_pod_loss_later"},
		SequenceFrom:    4,
		SequenceTo:      4,
		InputKind:       "messages",
		PayloadJSON:     `{"workspace_id":"default","session_id":"sesn_bridge_pod_loss","session_thread_id":"thr_bridge_pod_loss","runtime_input_id":"rin_pod_loss_later","event_ids":["evt_pod_loss_later"],"sequence_from":4,"sequence_to":4,"input_kind":"messages"}`,
	}
	seedRuntimeInboxBirthForJob(t, admin, job)
	plan, err := store.PrepareRuntimeCommand(context.Background(), job)
	if err != nil {
		t.Fatalf("PrepareRuntimeCommand after pod loss: %v", err)
	}
	if plan.AcceptInput == nil || plan.AcceptInput.GetTargetPodUid() != "pod_uid_pod_loss_new" {
		t.Fatalf("plan target pod uid = %#v; want replacement pod", plan.AcceptInput)
	}
	if repaired, err := repairRuntimePodLoss(context.Background(), store); err != nil || repaired != 0 {
		t.Fatalf("duplicate pod-loss repair = %d, %v; want 0,nil", repaired, err)
	}

	var requestEndEventID, requestEndPayload string
	if err := admin.QueryRowContext(context.Background(),
		`SELECT event_id, payload_json
		   FROM session_events
		  WHERE workspace_id = 'default'
		    AND session_id = 'sesn_bridge_pod_loss'
		    AND type = 'span.model_request_end'
		    AND model_request_id = 'mrq_pod_loss'`).Scan(&requestEndEventID, &requestEndPayload); err != nil {
		t.Fatalf("read pod-loss request end: %v", err)
	}
	if strings.Contains(requestEndPayload, "error_kind") || !strings.Contains(requestEndPayload, `"is_error":true`) {
		t.Fatalf("pod-loss request end payload = %s; want a public error end", requestEndPayload)
	}
	var requestState, requestErrorKind string
	if err := admin.QueryRowContext(context.Background(),
		`SELECT state, error_kind FROM session_model_requests
		  WHERE workspace_id = 'default' AND session_id = 'sesn_bridge_pod_loss' AND model_request_id = 'mrq_pod_loss'`,
	).Scan(&requestState, &requestErrorKind); err != nil {
		t.Fatalf("read pod-loss request row: %v", err)
	}
	if requestState != "failed" || requestErrorKind != "runtime_pod_lost" {
		t.Fatalf("pod-loss request row = %s/%s; want failed/runtime_pod_lost", requestState, requestErrorKind)
	}
	var liveToolResultCount int
	if err := admin.QueryRowContext(context.Background(),
		`SELECT count(*)
		   FROM session_events
		  WHERE workspace_id = 'default'
		    AND session_id = 'sesn_bridge_pod_loss'
		    AND type = 'agent.tool_result'
		    AND tool_use_event_id = 'evt_pod_loss_tool'`).Scan(&liveToolResultCount); err != nil {
		t.Fatalf("count pod-loss tool results: %v", err)
	}
	if liveToolResultCount != 0 {
		t.Fatalf("pod-loss live Tool results = %d; want preserved nonterminal owner", liveToolResultCount)
	}
	var closedToolResultCount int
	if err := admin.QueryRowContext(context.Background(),
		`SELECT count(*)
		   FROM session_events
		  WHERE workspace_id = 'default'
		    AND session_id = 'sesn_bridge_pod_loss'
		    AND type = 'agent.tool_result'
		    AND tool_use_event_id = 'evt_pod_loss_closed_tool'`).Scan(&closedToolResultCount); err != nil {
		t.Fatalf("read closed-request pod-loss tool result: %v", err)
	}
	var closedToolStatus string
	if err := admin.QueryRowContext(context.Background(),
		`SELECT status FROM session_tool_calls
		  WHERE workspace_id = 'default' AND session_id = 'sesn_bridge_pod_loss' AND tool_use_event_id = 'evt_pod_loss_closed_tool'`,
	).Scan(&closedToolStatus); err != nil {
		t.Fatalf("read closed-request pod-loss tool call: %v", err)
	}
	if closedToolResultCount != 0 || closedToolStatus != "resolving" {
		t.Fatalf("closed-request pod-loss tool call = %s with %d results; want the direct call kept as seeded", closedToolStatus, closedToolResultCount)
	}
	var pendingStatus string
	var resultEventID sql.NullString
	if err := admin.QueryRowContext(context.Background(),
		`SELECT status, result_event_id
		   FROM session_tool_calls
		  WHERE workspace_id = 'default'
		    AND session_id = 'sesn_bridge_pod_loss'
		    AND tool_use_event_id = 'evt_pod_loss_tool'`).Scan(&pendingStatus, &resultEventID); err != nil {
		t.Fatalf("read pod-loss pending approval: %v", err)
	}
	if pendingStatus != "resolving" || resultEventID.Valid {
		t.Fatalf("pod-loss pending status/result = %q/%v; want unchanged resolving owner", pendingStatus, resultEventID)
	}
	var messageCount int
	var messageData string
	if err := admin.QueryRowContext(context.Background(),
		`SELECT count(*), COALESCE(max(`+sessionfixture.MessageContentSQL+`), '')
		   FROM session_messages m
		  WHERE workspace_id = 'default'
		    AND model_request_id = 'mrq_pod_loss'`).Scan(&messageCount, &messageData); err != nil {
		t.Fatalf("read pod-loss terminal tool message: %v", err)
	}
	if messageCount != 1 || strings.Contains(messageData, `"modelToolCallId":"tool-call-pod-loss","result"`) {
		t.Fatalf("pod-loss Tool message = %d/%s; want original call without synthetic Result", messageCount, messageData)
	}
	bridgeStore := agentruntimebridge.NewPostgreSQLBridgeAPIStore(client)
	bridgeStore.RuntimeBindingTokenHMACKey = []byte("pod-loss-cold-context-signing-key")
	var replacementBindingID, replacementPodUID string
	var replacementGeneration int64
	if err := admin.QueryRowContext(context.Background(), `SELECT binding_id,binding_generation,agent_runtime_pod_uid
		FROM session_runtime_bindings WHERE workspace_id='default' AND session_id='sesn_bridge_pod_loss'`).Scan(
		&replacementBindingID, &replacementGeneration, &replacementPodUID,
	); err != nil {
		t.Fatalf("read replacement binding scope: %v", err)
	}
	if _, err := bridgeStore.LoadContext(context.Background(), &bridgev1.LoadContextRequest{Scope: sessionfixture.BridgeAPIScope(
		"sesn_bridge_pod_loss", "thr_bridge_pod_loss", replacementBindingID, replacementGeneration, replacementPodUID,
	)}); err != nil {
		t.Fatalf("LoadContext after Pod-loss repair: %v", err)
	}
	var boundPodUID string
	if err := admin.QueryRowContext(context.Background(),
		`SELECT agent_runtime_pod_uid
		   FROM session_runtime_bindings
		  WHERE workspace_id = 'default'
		    AND session_id = 'sesn_bridge_pod_loss'`).Scan(&boundPodUID); err != nil {
		t.Fatalf("read replacement binding: %v", err)
	}
	if boundPodUID != "pod_uid_pod_loss_new" {
		t.Fatalf("replacement binding pod uid = %q; want new pod", boundPodUID)
	}
	if got := sessionfixture.BridgeTransientAttachmentStatus(t, admin, attachment.GetAttachmentRef()); got != "staged" {
		t.Fatalf("pod-loss attachment status = %q; want preserved staged attachment", got)
	}
	var inboxStatus string
	var inboxPodUID string
	if err := admin.QueryRowContext(context.Background(),
		`SELECT status, target_pod_uid
		   FROM session_runtime_inbox
		  WHERE workspace_id = 'default'
		    AND runtime_input_id = 'rin_pod_loss_later'`).Scan(&inboxStatus, &inboxPodUID); err != nil {
		t.Fatalf("read replacement inbox: %v", err)
	}
	if inboxStatus != "delivering" || inboxPodUID != "pod_uid_pod_loss_new" {
		t.Fatalf("replacement inbox status/pod = %q/%q; want delivering on new pod", inboxStatus, inboxPodUID)
	}
}

func runRuntimePodLostRepairTransaction(ctx context.Context, runtime *sql.DB, sessionID string, binding runtimecontrol.Binding, now time.Time) (int, error) {
	store := jobrunner.NewPostgreSQLRuntimeDeliveryStore(dbconnect.NewClientForTesting(runtime), 9090, nil)
	return 0, repairLostBindingThroughProduction(ctx, store, "default", sessionID, binding, now)
}
