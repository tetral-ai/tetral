package runtimeconfig

import (
	"encoding/json"
	"reflect"
	"testing"
)

func TestInstalledSessionSettingsLiteralVectors(t *testing.T) {
	for _, test := range []struct {
		name      string
		agent     string
		installed string
		system    *string
		policy    string
	}{
		{
			name:      "installed policy replaces original agent tools",
			agent:     `{"system":"Operate as the session specialist.","tools":[{"type":"tetral_agent_toolset"}],"mcp_servers":[]}`,
			installed: `{"tools":[{"type":"tetral_agent_toolset"},{"type":"mcp_toolset","mcp_server_name":"github","default_config":{"enabled":false,"approval_mode":"always_ask"},"configs":[{"name":"github_search","enabled":true,"approval_mode":"always_allow"}]}],"mcp_servers":[{"type":"url","name":"github","url":"https://github.example/mcp"}]}`,
			system:    stringPointer("Operate as the session specialist."),
			policy:    `{"mcpServers":[{"type":"url","name":"github","url":"https://github.example/mcp"}],"mcpToolsets":[{"mcpServerName":"github","defaultConfig":{"enabled":false,"approval_mode":"always_ask"},"configs":[{"name":"github_search","enabled":true,"approval_mode":"always_allow"}]}]}`,
		},
		{
			name:      "empty MCP policy and nullable system",
			agent:     `{"system":null,"tools":[{"type":"mcp_toolset","mcp_server_name":"obsolete"}]}`,
			installed: `{"tools":[{"type":"tetral_agent_toolset"}]}`,
			policy:    `{"mcpServers":[],"mcpToolsets":[]}`,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			settings, err := InterpretSessionSettings(test.agent, test.installed)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(settings.System, test.system) {
				t.Fatalf("system = %#v; want %#v", settings.System, test.system)
			}
			actual, err := json.Marshal(settings.ToolPolicy)
			if err != nil {
				t.Fatal(err)
			}
			var got, want any
			if err := json.Unmarshal(actual, &got); err != nil {
				t.Fatal(err)
			}
			if err := json.Unmarshal([]byte(test.policy), &want); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("tool policy = %s; want %s", actual, test.policy)
			}
		})
	}
}

func TestInstalledSnapshotIsTheSessionsCopyWithoutFallback(t *testing.T) {
	settings, err := InterpretSessionSettings(`{"tools":[{"type":"mcp_toolset","mcp_server_name":"github"}],"mcp_servers":[{"type":"url","name":"github","url":"https://github.example/mcp"}]}`, `{"tools":[]}`)
	if err != nil {
		t.Fatal(err)
	}
	if len(settings.Config.Tools) != 0 || len(settings.Config.MCPServers) != 0 {
		t.Fatalf("config = %+v; want the Session's empty copy", settings.Config)
	}
	if _, err := InterpretSessionSettings(`{"tools":[]}`, `[]`); err == nil {
		t.Fatal("an installed snapshot that is not an object was accepted")
	}
}

func stringPointer(value string) *string { return &value }
