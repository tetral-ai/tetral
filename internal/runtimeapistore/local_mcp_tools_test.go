package runtimeapistore

import (
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/tetral-ai/tetral/internal/storage/storagetest/runtimefixture"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

func (b *localMCPBench) reportedAt(instanceID, server string) string {
	b.t.Helper()
	var reported time.Time
	if err := b.admin.QueryRowContext(b.ctx, `SELECT reported_at FROM instance_mcp_tool_lists WHERE instance_id = $1 AND server = $2`, instanceID, server).Scan(&reported); err != nil {
		b.t.Fatalf("the list of %s on %s: %v", server, instanceID, err)
	}
	return reported.UTC().Format(time.RFC3339Nano)
}

func TestListLocalMcpToolsReturnsTheNamedServersThatTheCurrentInstanceOfEachAttachedComputerReported(t *testing.T) {
	t.Parallel()
	b := localMCPBenchOf(newEngineBench(t), "local_lists").declaresLocalMCP()
	ephemeral := b.ephemeralComputerThatIsOffline()
	gone := "inst_gone_" + b.session
	if _, err := b.admin.ExecContext(b.ctx, `INSERT INTO instances (workspace_id, id, kind, isolation, name, registration_state) VALUES ('default', $1, 'persistent', 'sandboxed', 'gone', 'active')`, gone); err != nil {
		t.Fatal(err)
	}
	if _, err := b.admin.ExecContext(b.ctx, `INSERT INTO instance_mcp_tool_lists (workspace_id, instance_id, server, connection_id, seq, server_info_json, tools_json, error_json, reported_at)
		VALUES ('default', $1, 'cua', 'conn_gone', 1, '{"name":"cua","title":null,"version":"0.9.0"}', '[{"name":"old","inputSchema":{"type":"object"}}]', 'null', clock_timestamp())`, gone); err != nil {
		t.Fatal(err)
	}
	var current *string
	if err := b.admin.QueryRowContext(b.ctx, `SELECT current_instance_id FROM computers WHERE id = $1 AND association_state = 'attached'`, ephemeral).Scan(&current); err != nil || current != nil {
		t.Fatalf("the attached ephemeral computer has the current instance %v: %v; want none", current, err)
	}
	b.reportsTools("cua", "click", "get_desktop_state")
	b.reportsList("files", nil, []map[string]any{}, map[string]any{"code": "mcp_list_failed", "message": "listing failed"})
	b.reportsTools("notes", "write")

	listed, err := b.store.ListLocalMcpTools(b.caller, &agentcontrollerv1.ListLocalMcpToolsRequest{Scope: b.scope, Servers: []string{"cua", "files", "absent"}})
	if err != nil {
		t.Fatalf("the lists: %v", err)
	}
	cuaInfo := `{"name":"cua","title":null,"version":"1.0.0"}`
	cuaTools := `[{"name":"click","inputSchema":{"type":"object"}},{"name":"get_desktop_state","inputSchema":{"type":"object"}}]`
	filesTools, filesError := `[]`, `{"code":"mcp_list_failed","message":"listing failed"}`
	want := &agentcontrollerv1.ListLocalMcpToolsResponse{Outcome: &agentcontrollerv1.ListLocalMcpToolsResponse_Listed{Listed: &agentcontrollerv1.LocalMcpToolsListed{Lists: []*agentcontrollerv1.LocalMcpToolList{
		{ComputerId: b.laptop.ComputerID, Server: "cua", ServerInfoJson: &cuaInfo, ToolsJson: &cuaTools, ReportedAt: b.reportedAt(b.laptop.InstanceID, "cua")},
		{ComputerId: b.laptop.ComputerID, Server: "files", ToolsJson: &filesTools, ErrorJson: &filesError, ReportedAt: b.reportedAt(b.laptop.InstanceID, "files")},
	}}}}
	if !proto.Equal(listed, want) {
		t.Fatalf("the lists are %v; want %v", listed, want)
	}
	none, err := b.store.ListLocalMcpTools(b.caller, &agentcontrollerv1.ListLocalMcpToolsRequest{Scope: b.scope, Servers: []string{"absent"}})
	empty := &agentcontrollerv1.ListLocalMcpToolsResponse{Outcome: &agentcontrollerv1.ListLocalMcpToolsResponse_Listed{Listed: &agentcontrollerv1.LocalMcpToolsListed{}}}
	if err != nil || !proto.Equal(none, empty) {
		t.Fatalf("the lists of a server no instance reported are %v, %v; want none", none, err)
	}
	if requests := b.instanceRequests(); requests != 0 {
		t.Fatalf("the lists asked for %d instances; want none", requests)
	}
}

func TestListLocalMcpToolsAnswersStaleToARuntimeThatLostTheSession(t *testing.T) {
	t.Parallel()
	b := localMCPBenchOf(newEngineBench(t), "local_lists_stale").declaresLocalMCP()
	b.reportsTools("cua", "click")
	runtimefixture.Unbind(b.ctx, t, b.client, "default", b.session, b.binding)
	runtimefixture.Bind(b.ctx, t, b.client, "default", b.session)
	listed, err := b.store.ListLocalMcpTools(b.caller, &agentcontrollerv1.ListLocalMcpToolsRequest{Scope: b.scope, Servers: []string{"cua"}})
	want := &agentcontrollerv1.ListLocalMcpToolsResponse{Outcome: &agentcontrollerv1.ListLocalMcpToolsResponse_Stale{Stale: &agentcontrollerv1.LocalMcpToolsStale{}}}
	if err != nil || !proto.Equal(listed, want) {
		t.Fatalf("the lists asked by the Runtime that lost the Session are %v, %v; want stale", listed, err)
	}
}
