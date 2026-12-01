package agentruntimebridge

import (
	"context"
	"database/sql"
	"reflect"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/internalgrpc/auth"
	"github.com/tetral-ai/tetral/internal/roletoken"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/sessionfixture"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
)

func receiptTenantSnapshot(t *testing.T, db *sql.DB) map[string]string {
	t.Helper()
	rows, err := db.Query(`SELECT table_name FROM information_schema.columns WHERE table_schema='public' AND column_name='workspace_id' ORDER BY table_name`)
	if err != nil {
		t.Fatal(err)
	}
	var tables []string
	for rows.Next() {
		var table string
		if err := rows.Scan(&table); err != nil {
			t.Fatal(err)
		}
		tables = append(tables, table)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	_ = rows.Close()
	result := map[string]string{}
	for _, table := range tables {
		quoted := `"` + strings.ReplaceAll(table, `"`, `""`) + `"`
		var data string
		if err := db.QueryRow(`SELECT COALESCE(jsonb_agg(data ORDER BY data::text),'[]'::jsonb)::text FROM (SELECT to_jsonb(row) AS data FROM public.` + quoted + ` row WHERE workspace_id='default') snapshot`).Scan(&data); err != nil {
			t.Fatal(err)
		}
		result[table] = data
	}
	if len(result) < 20 {
		t.Fatal("tenant snapshot omitted schema owners")
	}
	return result
}

func TestPostgreSQLARetiredRuntimesExecutorReplaysAreStaleAndChangeNoRow(t *testing.T) {
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	store := NewPostgreSQLBridgeAPIStore(dbconnect.NewClientForTesting(runtime))
	scope, _ := seedAwaitExecutionNotificationFixture(t, store, admin, "retiredreceipts")
	runtimeID := scope.GetBinding().GetTargetRuntimeId()
	mcpScope := sessionfixture.BridgeAPIScope("session_retired_mcp", "thread_retired_mcp", "binding_retired_mcp", 1, runtimeID)
	sessionfixture.SeedBridgeAPISession(t, admin, "default", mcpScope.SessionId, mcpScope.SessionThreadId)
	seedBridgeAPIRuntimeBinding(t, admin, "default", mcpScope.SessionId, mcpScope.Binding.BindingId, 1, runtimeID)
	mcpTool := writeDurableMCPToolUseForTest(t, store, mcpScope)
	mcp := processRegistryRPCWithIdentity(t, store, auth.Identity{Role: roletoken.RoleMCPConnector}, nil)
	claimRequest := &bridgev1.ClaimMcpToolResultRequest{Scope: mcpScope, ToolUseEventId: mcpTool, ClaimId: "claim_retired_mcp"}
	claimed, err := mcp.ClaimMcpToolResult(context.Background(), claimRequest)
	if err != nil || claimed.GetAcquired() == nil {
		t.Fatalf("MCP claim=%v/%v", claimed, err)
	}
	const mcpBytes = `{"response":{"status":1,"result_text":"original","attachments":[]},"content_items":1,"refresh_triggered":false}`
	mcpCommit := &bridgev1.CommitMcpToolResultRequest{Scope: mcpScope, ToolUseEventId: mcpTool, ClaimId: claimRequest.ClaimId, ResultJson: mcpBytes}
	committedMCP, err := mcp.CommitMcpToolResult(context.Background(), mcpCommit)
	if err != nil || committedMCP.GetCommitted() == nil {
		t.Fatalf("MCP commit=%v/%v", committedMCP, err)
	}
	mcpInflightScope := sessionfixture.BridgeAPIScope("session_retired_mcp_inflight", "thread_retired_mcp_inflight", "binding_retired_mcp_inflight", 1, runtimeID)
	sessionfixture.SeedBridgeAPISession(t, admin, "default", mcpInflightScope.SessionId, mcpInflightScope.SessionThreadId)
	seedBridgeAPIRuntimeBinding(t, admin, "default", mcpInflightScope.SessionId, mcpInflightScope.Binding.BindingId, 1, runtimeID)
	inflightTool := writeDurableMCPToolUseForTest(t, store, mcpInflightScope)
	inflightClaim := &bridgev1.ClaimMcpToolResultRequest{Scope: mcpInflightScope, ToolUseEventId: inflightTool, ClaimId: "claim_inflight_retired"}
	inflightFirst, err := mcp.ClaimMcpToolResult(context.Background(), inflightClaim)
	if err != nil || inflightFirst.GetAcquired() == nil {
		t.Fatalf("MCP inflight admission=%v/%v", inflightFirst, err)
	}

	replacement := processRegistryRPC(t, dbconnect.NewClientForTesting(runtime), runtimeID)
	registered, err := replacement.RegisterRuntimeProcess(context.Background(), &bridgev1.RegisterRuntimeProcessRequest{RuntimeProcessId: "replacement_retired_receipts", Address: "127.0.0.1:19090", Capacity: 4})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := replacement.ReportRuntimeProcess(context.Background(), &bridgev1.ReportRuntimeProcessRequest{RuntimeProcessId: registered.RuntimeProcessId, RegistrationReceipt: registered.RegistrationReceipt, Phase: bridgev1.RuntimeProcessPhase_RUNTIME_PROCESS_PHASE_ACCEPTING}); err != nil {
		t.Fatal(err)
	}
	var bound int
	if err := admin.QueryRow(`SELECT count(*) FROM session_runtime_bindings WHERE workspace_id='default' AND runtime_process_id<>$1`, registered.RuntimeProcessId).Scan(&bound); err != nil || bound != 0 {
		t.Fatalf("the retired process keeps %d bindings, %v; want all handed back at the promotion", bound, err)
	}
	before := receiptTenantSnapshot(t, admin)
	changedMCP := proto.Clone(mcpCommit).(*bridgev1.CommitMcpToolResultRequest)
	changedMCP.ResultJson = `{"response":{"status":1,"result_text":"changed","attachments":[]},"content_items":1,"refresh_triggered":false}`
	for batch := 0; batch < 3; batch++ {
		mcpReplay, err := mcp.CommitMcpToolResult(context.Background(), mcpCommit)
		if err != nil || mcpReplay.GetStale() == nil {
			t.Fatalf("the committed MCP result replayed after retirement=%v/%v; want stale", mcpReplay, err)
		}
		mcpStored, err := mcp.ClaimMcpToolResult(context.Background(), claimRequest)
		if err != nil || mcpStored.GetStale() == nil {
			t.Fatalf("the completed MCP claim replayed after retirement=%v/%v; want stale, the result undisclosed", mcpStored, err)
		}
		mcpRenew, err := mcp.ClaimMcpToolResult(context.Background(), inflightClaim)
		if err != nil || mcpRenew.GetStale() == nil {
			t.Fatalf("the in-flight MCP claim renewed after retirement=%v/%v; want stale", mcpRenew, err)
		}
		changed, err := mcp.CommitMcpToolResult(context.Background(), changedMCP)
		if err != nil || changed.GetStale() == nil {
			t.Fatalf("a changed MCP payload after retirement=%v/%v; want stale", changed, err)
		}
	}
	if after := receiptTenantSnapshot(t, admin); !reflect.DeepEqual(before, after) {
		for table, rows := range before {
			if after[table] != rows {
				t.Errorf("a replay after retirement changed %s", table)
			}
		}
	}
}
