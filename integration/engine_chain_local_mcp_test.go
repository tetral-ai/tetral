package integration

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"

	"github.com/tetral-ai/tetral/integration/enginetest"
	"github.com/tetral-ai/tetral/internal/protocol"
)

type localMCPMachine struct {
	c          *engineChain
	instance   string
	credential string
	key        string
	current    *enginetest.Machine
	stop       context.CancelFunc
	reports    int
}

func (l *localMCPMachine) connectsDeclaring(local protocol.Optional[protocol.LocalMcpCapability]) {
	l.c.t.Helper()
	l.leaves()
	cli := enginetest.NewCLI(l.c.t)
	cli.BaseURL = l.c.entry
	cli.InstanceID = l.instance
	cli.CredentialID = l.credential
	cli.Key = l.key
	ctx, cancel := context.WithCancel(context.Background())
	machine := enginetest.NewMachine(cli, protocol.Capabilities{Drives: protocol.DriveCapability{Mount: true}, LocalMcp: local,
		ToolExecution: protocol.Some(protocol.ToolExecutionCapability{Tools: []string{"exec_command", "edit", "view_image"}, Controls: []string{"stdin", "cancel"},
			SandboxPolicyVersions: []int64{1}, NetworkModes: []string{"disabled", "direct"}})})
	if err := machine.Connect(ctx); err != nil {
		cancel()
		l.c.t.Fatalf("connect declaring %+v: %v", local, err)
	}
	l.current, l.stop = machine, cancel
}

func (l *localMCPMachine) leaves() {
	if l.current == nil {
		return
	}
	l.reports++
	answer, err := l.current.CLI.Disconnect(context.Background(), protocol.DisconnectRequest{ConnectionID: l.current.ConnectionID, MessageID: "disconnect_" + string(rune('a'+l.reports))})
	if err != nil {
		l.c.t.Errorf("the disconnect of %s: %v", l.instance, err)
	} else if _, err := answer.Acknowledgement(); err != nil {
		l.c.t.Errorf("the disconnect of %s = %d %s: %v", l.instance, answer.Status, answer.Body, err)
	}
	l.stop()
	l.current.Close()
	l.current = nil
}

func (l *localMCPMachine) reportsTheToolsOf(servers ...string) {
	l.c.t.Helper()
	for _, server := range servers {
		l.reports++
		body, err := json.Marshal(map[string]any{"protocol_version": 1, "connection_id": l.current.ConnectionID, "message_id": "tools_" + server + "_" + string(rune('a'+l.reports)),
			"server": server, "seq": l.reports, "server_info": map[string]any{"name": server, "title": nil, "version": "1.0.0"},
			"tools": []any{map[string]any{"name": "read", "inputSchema": map[string]any{"type": "object"}}}, "error": nil})
		if err != nil {
			l.c.t.Fatal(err)
		}
		if answer, err := l.current.CLI.Post(context.Background(), "/v1/client/mcp-tools", body); err != nil || answer.Status != http.StatusOK {
			l.c.t.Fatalf("the tool list of %s = %d %s, %v; want 200", server, answer.Status, answer.Body, err)
		}
	}
}

func (l *localMCPMachine) failsToList(server string) {
	l.c.t.Helper()
	l.reports++
	body, err := json.Marshal(map[string]any{"protocol_version": 1, "connection_id": l.current.ConnectionID, "message_id": "failed_" + server + "_" + string(rune('a'+l.reports)),
		"server": server, "seq": l.reports, "server_info": nil, "tools": []any{}, "error": map[string]any{"code": "mcp_list_failed", "message": "listing failed"}})
	if err != nil {
		l.c.t.Fatal(err)
	}
	if answer, err := l.current.CLI.Post(context.Background(), "/v1/client/mcp-tools", body); err != nil || answer.Status != http.StatusOK {
		l.c.t.Fatalf("the failed listing of %s = %d %s, %v; want 200", server, answer.Status, answer.Body, err)
	}
}

func (l *localMCPMachine) storedServers() string {
	l.c.t.Helper()
	var servers string
	if err := l.c.admin.QueryRow(`SELECT COALESCE(string_agg(server || CASE WHEN error_json = 'null' THEN '' ELSE ' failed' END, ', ' ORDER BY server), '')
		FROM instance_mcp_tool_lists WHERE instance_id = $1`, l.instance).Scan(&servers); err != nil {
		l.c.t.Fatalf("read the stored tool lists: %v", err)
	}
	return servers
}

func namingTheServers(servers ...string) protocol.Optional[protocol.LocalMcpCapability] {
	return protocol.Some(protocol.LocalMcpCapability{Servers: protocol.Some(servers)})
}

func TestAnAcceptedReadyOfANewConnectionKeepsOnlyTheToolListsOfTheLocalMCPServersItNames(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t)
	c := v.c
	instance, credential, key := c.registerInstance(v.key, "laptop", "sandboxed")
	laptop := &localMCPMachine{c: c, instance: instance, credential: credential, key: key}
	t.Cleanup(laptop.leaves)
	otherInstance, otherCredential, otherKey := c.registerInstance(v.key, "desktop", "sandboxed")
	desktop := &localMCPMachine{c: c, instance: otherInstance, credential: otherCredential, key: otherKey}
	t.Cleanup(desktop.leaves)
	desktop.connectsDeclaring(namingTheServers("files"))
	desktop.reportsTheToolsOf("files")

	steps := []struct {
		name    string
		local   protocol.Optional[protocol.LocalMcpCapability]
		kept    string
		reports []string
		fails   string
		after   string
	}{
		{name: "names three servers", local: namingTheServers("files", "git", "notes"), kept: "", reports: []string{"files", "git"}, fails: "notes", after: "files, git, notes failed"},
		{name: "names two of them, the one that failed to list among them", local: namingTheServers("files", "notes"), kept: "files, notes failed", after: "files, notes failed"},
		{name: "declares local MCP without the member, as an older CLI does", local: protocol.Some(protocol.LocalMcpCapability{}), kept: "files, notes failed", reports: []string{"git"}, after: "files, git, notes failed"},
		{name: "names no server", local: namingTheServers(), kept: "", reports: []string{"files"}, after: "files"},
		{name: "declares no local MCP", local: protocol.Optional[protocol.LocalMcpCapability]{}, kept: "", after: ""},
	}
	for _, step := range steps {
		laptop.connectsDeclaring(step.local)
		if got := laptop.storedServers(); got != step.kept {
			t.Fatalf("after the ready that %s the instance holds the tool lists of %q; want %q", step.name, got, step.kept)
		}
		laptop.reportsTheToolsOf(step.reports...)
		if step.fails != "" {
			laptop.failsToList(step.fails)
		}
		if got := laptop.storedServers(); got != step.after {
			t.Fatalf("after the reports that follow the ready that %s the instance holds the tool lists of %q; want %q", step.name, got, step.after)
		}
		if got := desktop.storedServers(); got != "files" {
			t.Fatalf("after the ready of another instance that %s the desktop holds the tool lists of %q; want its own, files", step.name, got)
		}
	}
}
