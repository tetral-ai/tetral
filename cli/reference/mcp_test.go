package reference

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/tetral-ai/tetral/cli/reference/wire"
)

func toolListReport(connectionID, messageID string, seq int, names ...string) map[string]any {
	tools := []any{}
	for _, name := range names {
		tools = append(tools, map[string]any{"name": name, "inputSchema": map[string]any{"type": "object"}})
	}
	return map[string]any{
		"protocol_version": 1, "connection_id": connectionID, "message_id": messageID, "server": "files", "seq": seq,
		"server_info": map[string]any{"name": "test", "title": nil, "version": "1"}, "tools": tools, "error": nil,
	}
}

func (ts *testServer) rowTools() (string, int64, []string) {
	ts.t.Helper()
	for _, row := range ts.state().ToolLists {
		if row.InstanceID == "inst_a" && row.Server == "files" {
			var report struct {
				Tools []struct {
					Name string `json:"name"`
				} `json:"tools"`
			}
			if err := json.Unmarshal(row.Report, &report); err != nil {
				ts.t.Fatal(err)
			}
			var names []string
			for _, tool := range report.Tools {
				names = append(names, tool.Name)
			}
			return row.ConnectionID, row.Seq, names
		}
	}
	return "", 0, nil
}

func TestAToolListReportReplacesItsRowByConnectionAndSeq(t *testing.T) {
	ts := startServer(t)
	_, old := ts.online()
	accept := func(report map[string]any) {
		t.Helper()
		if answer := ts.post("mcp-tools", "tetral_ck_a", report); answer.status != http.StatusOK || answer.member("accepted") != true {
			t.Fatalf("got %d %s; want an ACK", answer.status, answer.body)
		}
	}
	expect := func(connectionID string, seq int64, names string) {
		t.Helper()
		gotConnection, gotSeq, gotNames := ts.rowTools()
		if gotConnection != connectionID || gotSeq != seq || strings.Join(gotNames, ",") != names {
			t.Fatalf("row %s %d %v; want %s %d %s", gotConnection, gotSeq, gotNames, connectionID, seq, names)
		}
	}

	accept(toolListReport(old, "tools_1", 1, "a"))
	expect(old, 1, "a")
	accept(toolListReport(old, "tools_2", 1, "b"))
	expect(old, 1, "a")
	accept(toolListReport(old, "tools_3", 2, "b"))
	expect(old, 2, "b")

	refusals := []struct {
		name   string
		report func() any
		status int
		code   string
	}{
		{"a tool named twice", func() any { return toolListReport(old, "tools_4", 3, "c", "c") }, http.StatusBadRequest, "invalid_message"},
		{"a report over 524,288 JSON values", func() any {
			report := toolListReport(old, "tools_7", 3, "c")
			report["x"] = make([]any, wire.MaxReportValues)
			return report
		}, http.StatusBadRequest, "invalid_message"},
		{"a body over 4,194,304 bytes", func() any {
			report := toolListReport(old, "tools_5", 3, "c")
			report["tools"].([]any)[0].(map[string]any)["description"] = strings.Repeat("x", 4_194_304)
			return report
		}, http.StatusRequestEntityTooLarge, "request_too_large"},
	}
	for _, refused := range refusals {
		if answer := ts.post("mcp-tools", "tetral_ck_a", refused.report()); answer.status != refused.status || answer.code() != refused.code {
			t.Errorf("%s: got %d %s; want %d %s", refused.name, answer.status, answer.body, refused.status, refused.code)
		}
	}
	expect(old, 2, "b")
	requests := ts.state().Requests
	if last := requests[len(requests)-1]; last.BodyBytes != 4_194_305 {
		t.Errorf("the oversized body is logged as %d bytes; want the limit and one", last.BodyBytes)
	}

	ts.call("break_stream", map[string]any{"instance_id": "inst_a"}, nil)
	ts.advance(GrantMax)
	fresh := ts.mustOpen("tetral_ck_a", "inst_a", "cred_a", nil)
	current := fresh.expect("connected")["connection_id"].(string)
	if answer := ts.post("ready", "tetral_ck_a", toolReadyBody(current, "ready_2", map[string]any{"schema_version": 1})); answer.status != http.StatusOK {
		t.Fatalf("ready: %d %s", answer.status, answer.body)
	}
	if answer := ts.post("mcp-tools", "tetral_ck_a", toolListReport(old, "tools_6", 9, "z")); answer.status != http.StatusConflict || answer.code() != "stale_connection" {
		t.Fatalf("a report of the old connection: got %d %s; want 409 stale_connection", answer.status, answer.body)
	}
	expect(old, 2, "b")
	accept(toolListReport(current, "tools_1", 1, "d"))
	expect(current, 1, "d")
}

func toolReadyBody(connectionID, messageID string, localMCP map[string]any) map[string]any {
	body := readyBody(connectionID, messageID)
	if localMCP == nil {
		return body
	}
	capabilities := body["capabilities"].(map[string]any)
	capabilities["tool_execution"] = map[string]any{
		"schema_version": 1, "tools": []string{}, "controls": []string{"cancel"},
		"sandbox_policy_versions": []int{1}, "network_modes": []string{"disabled"},
		"limits": map[string]any{
			"metadata_json_bytes": 65536, "tool_input_json_bytes": 4194304, "execute_sse_json_bytes": 4259840,
			"stdin_utf8_bytes": 32768, "stdin_sse_json_bytes": 262144, "default_message_json_bytes": 65536,
			"helper_result_json_bytes": 262144, "drive_sync_json_bytes": 65536,
			"ordinary_tool_status_json_bytes": 327680, "drive_sync_report_json_bytes": 131072,
			"view_image_decoded_bytes": 10485760, "media_tool_status_json_bytes": 14680064,
		},
	}
	capabilities["local_mcp"] = localMCP
	return body
}

func TestAReadyKeepsOnlyTheToolListsOfTheServersItNames(t *testing.T) {
	t.Parallel()
	ts := startServer(t)
	_, connectionID := ts.online()
	report := func(server, messageID string) {
		t.Helper()
		body := toolListReport(connectionID, messageID, 1, "t")
		body["server"] = server
		if answer := ts.post("mcp-tools", "tetral_ck_a", body); answer.status != http.StatusOK || answer.member("accepted") != true {
			t.Fatalf("%s: got %d %s; want an ACK", server, answer.status, answer.body)
		}
	}
	rows := func() string {
		t.Helper()
		var servers []string
		for _, row := range ts.state().ToolLists {
			if row.InstanceID == "inst_a" {
				servers = append(servers, row.Server)
			}
		}
		return strings.Join(servers, ",")
	}
	reconnect := func(messageID string, localMCP map[string]any) {
		t.Helper()
		ts.call("break_stream", map[string]any{"instance_id": "inst_a"}, nil)
		ts.advance(GrantMax)
		stream := ts.mustOpen("tetral_ck_a", "inst_a", "cred_a", nil)
		connectionID = stream.expect("connected")["connection_id"].(string)
		for _, refused := range []map[string]any{
			{"schema_version": 1, "servers": []string{"files", "files"}},
			{"schema_version": 1, "servers": []string{""}},
			{"schema_version": 1, "servers": "files"},
		} {
			if answer := ts.post("ready", "tetral_ck_a", toolReadyBody(connectionID, messageID+"_refused", refused)); answer.status != http.StatusBadRequest || answer.code() != "invalid_message" {
				t.Fatalf("a ready with local_mcp %v: got %d %s; want 400 invalid_message", refused, answer.status, answer.body)
			}
		}
		if answer := ts.post("ready", "tetral_ck_a", toolReadyBody(connectionID, messageID, localMCP)); answer.status != http.StatusOK {
			t.Fatalf("ready %s: %d %s", messageID, answer.status, answer.body)
		}
	}

	report("files", "tools_1")
	report("notes", "tools_2")
	report("tools", "tools_3")
	reconnect("ready_2", map[string]any{"schema_version": 1, "servers": []string{"files", "tools"}})
	if got := rows(); got != "files,tools" {
		t.Fatalf("after a ready naming files and tools: rows %q", got)
	}
	reconnect("ready_3", map[string]any{"schema_version": 1})
	if got := rows(); got != "files,tools" {
		t.Fatalf("after a ready without servers: rows %q", got)
	}
	reconnect("ready_4", map[string]any{"schema_version": 1, "servers": []string{}})
	if got := rows(); got != "" {
		t.Fatalf("after a ready naming no server: rows %q", got)
	}
	report("files", "tools_4")
	reconnect("ready_5", nil)
	if got := rows(); got != "" {
		t.Fatalf("after a ready without local_mcp: rows %q", got)
	}
}
