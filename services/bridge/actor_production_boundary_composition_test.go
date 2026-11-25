package agentruntimebridge

import (
	"context"
	"database/sql"
	"net"
	"strings"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/sessionfixture"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
)

func startActorProductionBridge(t *testing.T, runtime *sql.DB) bridgev1.AgentRuntimeBridgeServiceClient {
	t.Helper()
	store := NewPostgreSQLBridgeAPIStore(dbconnect.NewClientForTesting(runtime))
	store.RuntimeBindingTokenHMACKey = []byte("actor-production-composition-key")
	listener := bufconn.Listen(2 * 1024 * 1024)
	server := grpc.NewServer()
	RegisterBridgeAPI(server, store)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	connection, err := grpc.NewClient("passthrough:///actor-production-composition",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }),
	)
	if err != nil {
		t.Fatalf("dial generated actor Bridge client: %v", err)
	}
	t.Cleanup(func() { _ = connection.Close() })
	return bridgev1.NewAgentRuntimeBridgeServiceClient(connection)
}

func TestSubagentMailColdLoadAcrossGeneratedGRPCAndPostgreSQL(t *testing.T) {
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	const (
		sessionID      = "sesn_actor_production"
		parentID       = "thr_actor_production_parent"
		bindingID      = "bind_actor_production"
		podUID         = "pod_actor_production"
		spawnSourceID  = "evt_actor_production_spawn"
		spawnRequestID = "mreq_actor_production_spawn"
		taskName       = "durable-child"
		mailSourceID   = "evt_actor_production_mail"
		mailContent    = "inspect the target-owned durable envelope"
	)
	sessionfixture.SeedBridgeAPISession(t, admin, "default", sessionID, parentID)
	seedBridgeAPIRuntimeBinding(t, admin, "default", sessionID, bindingID, 1, podUID)
	if _, err := admin.ExecContext(context.Background(), `INSERT INTO session_messages (
		workspace_id,session_id,session_thread_id,message_id,sequence,kind,data_json,created_at,updated_at
	) VALUES ('default',$1,$2,'msg_actor_production_user',1,'user',
		'{"parts":[{"type":"text","text":"safe parent prefix text"}]}',now(),now())`, sessionID, parentID); err != nil {
		t.Fatalf("seed stable parent prefix: %v", err)
	}
	seedBridgeAPIEvent(t, admin, "default", sessionID, parentID, spawnSourceID, 1, "agent.tool_use",
		`{"type":"agent.tool_use","name":"spawn_agent","input":{"task_name":"`+taskName+`","agent_type":"worker","fork_turns":"all"},"evaluated_permission":"ask"}`)
	if _, err := admin.ExecContext(context.Background(), `UPDATE session_events
		SET visibility='public',session_visible=true,model_request_id=$2
		WHERE workspace_id='default' AND session_id=$1 AND event_id=$3`, sessionID, spawnRequestID, spawnSourceID); err != nil {
		t.Fatalf("authorize durable spawn source: %v", err)
	}
	sessionfixture.SeedBridgeAPIDurableToolMessage(t, admin, "default", sessionID, parentID, spawnRequestID, spawnSourceID, "call_actor_production_spawn", "spawn_agent")
	sessionfixture.SeedBridgeAPIAllowedToolRoute(t, admin, "default", sessionID, parentID, spawnSourceID)

	client := startActorProductionBridge(t, runtime)
	parentScope := sessionfixture.BridgeAPIScope(sessionID, parentID, bindingID, 1, podUID)
	spawnRequest := &bridgev1.CreateSubagentThreadRequest{
		Scope: parentScope, SourceToolUseEventId: spawnSourceID, TaskName: taskName, AgentType: "worker", InitialPrompt: "inspect the target-owned durable envelope", ParentMessageSequences: []int64{1},
	}
	spawned, err := client.CreateSubagentThread(context.Background(), spawnRequest)
	if err != nil || spawned.GetCommitted().GetChildThreadId() == "" {
		t.Fatalf("create subagent through generated gRPC = %#v/%v", spawned, err)
	}
	childID := spawned.GetCommitted().GetChildThreadId()
	var prefixParent, prefixBoundary, prefixEntries string
	if err := admin.QueryRowContext(context.Background(), `SELECT parent_thread_id,parent_boundary_event_id,entries_json
		FROM session_thread_context_prefixes WHERE workspace_id='default' AND session_id=$1 AND child_thread_id=$2`, sessionID, childID).
		Scan(&prefixParent, &prefixBoundary, &prefixEntries); err != nil {
		t.Fatalf("read Bridge-selected subagent prefix: %v", err)
	}
	if prefixParent != parentID || prefixBoundary != spawnSourceID || prefixEntries == "[]" {
		t.Fatalf("subagent prefix parent/boundary/entries = %s/%s/%s", prefixParent, prefixBoundary, prefixEntries)
	}
	if strings.Contains(prefixEntries, "call_actor_production_spawn") {
		t.Fatalf("live spawn draft leaked into child prefix: %s", prefixEntries)
	}
	sessionfixture.AppendAssistantMessagePartsForTest(t, admin, "default", sessionID, parentID, spawnRequestID,
		`{"type":"text","text":"late parent growth"}`)
	const repeatedSourceID = "evt_actor_production_spawn_repeated"
	const repeatedRequestID = "mreq_actor_production_spawn_repeated"
	seedBridgeAPIEvent(t, admin, "default", sessionID, parentID, repeatedSourceID, 3, "agent.tool_use",
		`{"type":"agent.tool_use","name":"spawn_agent","input":{"task_name":"`+taskName+`","agent_type":"worker","fork_turns":"all"},"evaluated_permission":"ask"}`)
	if _, err := admin.ExecContext(context.Background(), `UPDATE session_events
		SET visibility='public',session_visible=true,model_request_id=$2
		WHERE workspace_id='default' AND session_id=$1 AND event_id=$3`, sessionID, repeatedRequestID, repeatedSourceID); err != nil {
		t.Fatalf("authorize repeated durable spawn source: %v", err)
	}
	sessionfixture.SeedBridgeAPIDurableToolMessage(t, admin, "default", sessionID, parentID, repeatedRequestID, repeatedSourceID, "call_actor_production_spawn_repeated", "spawn_agent")
	sessionfixture.SeedBridgeAPIAllowedToolRoute(t, admin, "default", sessionID, parentID, repeatedSourceID)
	if repeated, err := client.CreateSubagentThread(context.Background(), &bridgev1.CreateSubagentThreadRequest{
		Scope: parentScope, SourceToolUseEventId: repeatedSourceID, TaskName: taskName, AgentType: "worker", InitialPrompt: "inspect the target-owned durable envelope", ParentMessageSequences: []int64{1},
	}); status.Code(err) != codes.AlreadyExists || repeated != nil {
		t.Fatalf("new Tool identity with repeated task name = %#v/%v; want AlreadyExists", repeated, err)
	}
	seedBridgeAPIEvent(t, admin, "default", sessionID, parentID, "evt_actor_production_spawn_end", 4, "span.model_request_end",
		`{"type":"span.model_request_end","model_request_id":"`+spawnRequestID+`","is_error":false}`)
	if _, err := admin.ExecContext(context.Background(), `UPDATE session_events SET model_request_id=$2
		WHERE workspace_id='default' AND session_id=$1 AND event_id='evt_actor_production_spawn_end'`, sessionID, spawnRequestID); err != nil {
		t.Fatalf("seal durable spawn request after child creation: %v", err)
	}
	replayed, err := client.CreateSubagentThread(context.Background(), spawnRequest)
	if err != nil || replayed.GetDuplicate().GetChildThreadId() != childID {
		t.Fatalf("replay generated subagent creation = %#v/%v; want %s", replayed, err, childID)
	}
	var replayPrefixEntries string
	var children, operations, createdEvents, prefixes, runtimeInputs, queuedJobs int
	if err := admin.QueryRowContext(context.Background(), `SELECT
		(SELECT entries_json FROM session_thread_context_prefixes WHERE workspace_id='default' AND session_id=$1 AND child_thread_id=$2),
		(SELECT count(*) FROM session_threads WHERE workspace_id='default' AND session_id=$1 AND parent_thread_id=$3 AND role='subagent'),
		(SELECT count(*) FROM session_bridge_operations WHERE workspace_id='default' AND session_id=$1 AND operation='create_child_thread' AND source_kind='subagent_spawn'),
		(SELECT count(*) FROM session_events WHERE workspace_id='default' AND session_id=$1 AND type='session.thread_created' AND payload_json::jsonb->>'role'='subagent'),
		(SELECT count(*) FROM session_thread_context_prefixes WHERE workspace_id='default' AND session_id=$1),
		(SELECT count(*) FROM session_runtime_inbox WHERE workspace_id='default' AND session_id=$1),
		(SELECT count(*) FROM queue_jobs WHERE workspace_id='default' AND payload_json::jsonb->>'session_id'=$1)`,
		sessionID, childID, parentID).Scan(&replayPrefixEntries, &children, &operations, &createdEvents, &prefixes, &runtimeInputs, &queuedJobs); err != nil {
		t.Fatalf("read replayed child creation census: %v", err)
	}
	if replayPrefixEntries != prefixEntries || children != 1 || operations != 1 || createdEvents != 1 || prefixes != 1 || runtimeInputs != 1 || queuedJobs != 1 {
		t.Fatalf("replayed child prefix/census = %s children:%d operations:%d events:%d prefixes:%d inbox:%d queue:%d",
			replayPrefixEntries, children, operations, createdEvents, prefixes, runtimeInputs, queuedJobs)
	}
	childScope := sessionfixture.BridgeAPIScope(sessionID, childID, bindingID, 1, podUID)
	firstLoaded, err := client.LoadContext(context.Background(), &bridgev1.LoadContextRequest{Scope: childScope})
	if err != nil {
		t.Fatalf("cold-load child first provider context: %v", err)
	}
	pinBridgeContext(t, "subagent-first-request-with-parent-prefix", firstLoaded.GetContextJson())

	seedActorSourceEvent(t, admin, sessionID, parentID, mailSourceID, "agent.tool_use",
		`{"type":"agent.tool_use","name":"send_message","input":{"task_name":"provider-owned-different","message":"provider-owned-different"}}`)
	if _, err := admin.ExecContext(context.Background(), `UPDATE session_events SET visibility='public',session_visible=true
		WHERE workspace_id='default' AND session_id=$1 AND event_id=$2`, sessionID, mailSourceID); err != nil {
		t.Fatalf("authorize durable mail source: %v", err)
	}
	sessionfixture.SeedBridgeAPIAllowedToolRoute(t, admin, "default", sessionID, parentID, mailSourceID)
	deliveryID := runtimecontrol.AgentMailDeliveryID(mailSourceID, childID)
	delivered, err := client.DeliverInterAgentMail(context.Background(), &bridgev1.DeliverInterAgentMailRequest{
		Scope: parentScope, DeliveryId: deliveryID, TargetThreadId: childID, SourceToolUseEventId: mailSourceID, Content: mailContent,
	})
	if err != nil || delivered.GetCommitted() == nil {
		t.Fatalf("deliver inter-agent mail through generated gRPC = %#v/%v", delivered, err)
	}
	loaded, err := client.LoadContext(context.Background(), &bridgev1.LoadContextRequest{Scope: childScope})
	if err != nil {
		t.Fatalf("cold-load target-owned mail through generated gRPC = %#v/%v", loaded, err)
	}
	if !strings.Contains(loaded.GetContextJson(), deliveryID) || !strings.Contains(loaded.GetContextJson(), mailContent) {
		t.Fatalf("cold target context does not contain durable delivery/content: %s", loaded.GetContextJson())
	}
	pinBridgeContext(t, "subagent-mail-delivered", loaded.GetContextJson())
}

func seedActorSourceEvent(t *testing.T, db *sql.DB, sessionID, threadID, eventID, eventType, payload string) {
	t.Helper()
	var sequence int64
	if err := db.QueryRowContext(context.Background(), `SELECT COALESCE(MAX(sequence),0)+1 FROM session_events
		WHERE workspace_id='default' AND session_id=$1 AND session_thread_id=$2`, sessionID, threadID).Scan(&sequence); err != nil {
		t.Fatalf("allocate actor source event sequence: %v", err)
	}
	seedBridgeAPIEvent(t, db, "default", sessionID, threadID, eventID, sequence, eventType, payload)
}

func TestReviewerTrunkSuccessionAndSidecarReplayAcrossGeneratedGRPCAndPostgreSQL(t *testing.T) {
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	const (
		sessionID = "sesn_reviewer_production"
		parentID  = "thr_reviewer_production_parent"
		bindingID = "bind_reviewer_production"
		podUID    = "pod_reviewer_production"
	)
	sessionfixture.SeedBridgeAPISession(t, admin, "default", sessionID, parentID)
	seedBridgeAPIRuntimeBinding(t, admin, "default", sessionID, bindingID, 1, podUID)
	client := startActorProductionBridge(t, runtime)
	scope := sessionfixture.BridgeAPIScope(sessionID, parentID, bindingID, 1, podUID)

	firstRequest := &bridgev1.EnsureApprovalReviewerTrunkRequest{Scope: scope, EnsureOperationId: "ensure_reviewer_manager_1"}
	first, err := client.EnsureApprovalReviewerTrunk(context.Background(), firstRequest)
	if err != nil || first.GetCommitted().GetReviewerThreadId() == "" {
		t.Fatalf("ensure first reviewer trunk = %#v/%v", first, err)
	}
	firstID := first.GetCommitted().GetReviewerThreadId()
	firstReplay, err := client.EnsureApprovalReviewerTrunk(context.Background(), firstRequest)
	if err != nil || firstReplay.GetDuplicate().GetReviewerThreadId() != firstID {
		t.Fatalf("replay first reviewer trunk = %#v/%v", firstReplay, err)
	}
	second, err := client.EnsureApprovalReviewerTrunk(context.Background(), &bridgev1.EnsureApprovalReviewerTrunkRequest{
		Scope: scope, EnsureOperationId: "ensure_reviewer_manager_2",
	})
	if err != nil || second.GetCommitted().GetReviewerThreadId() == "" || second.GetCommitted().GetReviewerThreadId() == firstID {
		t.Fatalf("new-manager reviewer trunk succession = %#v/%v", second, err)
	}
	secondID := second.GetCommitted().GetReviewerThreadId()
	var firstTrunk, secondTrunk bool
	if err := admin.QueryRowContext(context.Background(), `SELECT
		(SELECT is_trunk FROM session_threads WHERE workspace_id='default' AND session_id=$1 AND id=$2),
		(SELECT is_trunk FROM session_threads WHERE workspace_id='default' AND session_id=$1 AND id=$3)`, sessionID, firstID, secondID).
		Scan(&firstTrunk, &secondTrunk); err != nil {
		t.Fatalf("read reviewer trunk succession: %v", err)
	}
	if firstTrunk || !secondTrunk {
		t.Fatalf("reviewer trunk flags old/new = %t/%t; want false/true", firstTrunk, secondTrunk)
	}

	sidecarRequest := &bridgev1.EnsureApprovalReviewerSidecarRequest{Scope: scope, ReviewId: "review_production_1"}
	sidecar, err := client.EnsureApprovalReviewerSidecar(context.Background(), sidecarRequest)
	if err != nil || sidecar.GetCommitted().GetReviewerThreadId() == "" {
		t.Fatalf("ensure review-keyed sidecar = %#v/%v", sidecar, err)
	}
	sidecarID := sidecar.GetCommitted().GetReviewerThreadId()
	sidecarReplay, err := client.EnsureApprovalReviewerSidecar(context.Background(), sidecarRequest)
	if err != nil || sidecarReplay.GetDuplicate().GetReviewerThreadId() != sidecarID {
		t.Fatalf("replay review-keyed sidecar = %#v/%v", sidecarReplay, err)
	}
	var prefixSource string
	if err := admin.QueryRowContext(context.Background(), `SELECT parent_thread_id FROM session_thread_context_prefixes
		WHERE workspace_id='default' AND session_id=$1 AND child_thread_id=$2`, sessionID, sidecarID).Scan(&prefixSource); err != nil {
		t.Fatalf("read sidecar durable prefix source: %v", err)
	}
	if prefixSource != secondID {
		t.Fatalf("sidecar prefix source = %s; want current trunk %s", prefixSource, secondID)
	}
	admitted, err := client.AdmitApprovalReviewInput(context.Background(), &bridgev1.AdmitApprovalReviewInputRequest{
		Scope: scope, ReviewerThreadId: sidecarID, ReviewId: sidecarRequest.GetReviewId(),
	})
	if err != nil || admitted.GetCommitted().GetRuntimeInputId() == "" {
		t.Fatalf("admit review-keyed sidecar input = %#v/%v", admitted, err)
	}
	reviewInputID := admitted.GetCommitted().GetRuntimeInputId()
	admissionReplay, err := client.AdmitApprovalReviewInput(context.Background(), &bridgev1.AdmitApprovalReviewInputRequest{
		Scope: scope, ReviewerThreadId: sidecarID, ReviewId: sidecarRequest.GetReviewId(),
	})
	if err != nil || admissionReplay.GetDuplicate().GetRuntimeInputId() != reviewInputID {
		t.Fatalf("replay review-keyed input admission = %#v/%v", admissionReplay, err)
	}
	reviewerScope := sessionfixture.BridgeAPIScope(sessionID, sidecarID, bindingID, 1, podUID)
	committedInput, err := client.CommitInputs(context.Background(), &bridgev1.CommitInputsRequest{
		Scope: reviewerScope, RuntimeInputId: reviewInputID,
		ApprovalReviewText: []string{"review the bounded approval evidence"},
	})
	if err != nil || committedInput.GetCommitted().GetContext() == nil {
		t.Fatalf("commit approval reviewer input through generated gRPC = %#v/%v", committedInput, err)
	}

	var operationCount int
	if err := admin.QueryRowContext(context.Background(), `SELECT count(*) FROM session_bridge_operations
		WHERE workspace_id='default' AND session_id=$1 AND operation='create_child_thread'`, sessionID).Scan(&operationCount); err != nil {
		t.Fatalf("count reviewer ensure operations: %v", err)
	}
	if operationCount != 3 {
		t.Fatalf("durable reviewer ensure operation count = %d; want two trunks plus one sidecar", operationCount)
	}
}
