package runtimeconfig_test

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/runtimeconfig"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/sessionfixture"
)

type builderSession struct {
	name      string
	mainAgent string
	installed string
	reviewer  string
	efforts   string
	drives    [][2]string
	listed    []listedVersion
}

type listedVersion struct {
	agentID string
	version int
	config  string
}

func TestBuildSessionConfigMatchesItsGoldenTextOnEveryBuild(t *testing.T) {
	ctx := context.Background()
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	sessions := []builderSession{
		{
			name:      "empty",
			mainAgent: `{"name":"reviewer","model":"anthropic/claude-opus-5-5","system":"You review pull requests.","tools":[],"mcp_servers":[]}`,
			installed: `{"tools":[],"mcp_servers":[]}`,
		},
		{
			name:      "two_drives",
			mainAgent: `{"name":"writer","model":"openai/gpt-6.2-astra","system":"Write <docs> & notes.","tools":[{"type":"tetral_agent_toolset"}]}`,
			installed: `{"tools":[{"type":"tetral_agent_toolset"}]}`,
			drives:    [][2]string{{"drive_xw", "read_write"}, {"drive_ar", "read_only"}},
		},
		{
			name:      "toolsets",
			mainAgent: `{"name":"operator","model":"anthropic/claude-sonnet-5-5","system":"Operate.","tools":[{"type":"tetral_agent_toolset"}],"mcp_servers":[]}`,
			installed: `{"tools":[{"type":"tetral_agent_toolset","default_config":{"enabled":true,"permission_policy":{"type":"always_ask"}},"configs":[{"name":"edit","enabled":false},{"name":"bash","permission_policy":{"type":"always_allow"}}]},` +
				`{"type":"mcp_toolset", "mcp_server_name":"github","default_config":{"enabled":false}},{"type":"mcp_toolset","mcp_server_name":"cua","configs":[{"name":"click","enabled":true}]},` +
				`{"type":"custom","name":"lookup_ticket","description":"Find a ticket.","input_schema":{"type":"object","properties":{"id":{"type":"string"}}}},{"type":"custom","name":"page_oncall","input_schema":{"type":"object"}}],` +
				`"mcp_servers":[{"type":"url","name":"github","url":"https://mcp.github.example/sse","authorization_token":"secret"},{"type":"local","name":"cua","command":"cua-driver"}]}`,
			reviewer: "Approve reads of <docs> & nothing else.",
		},
		{
			name:      "stored_escapes",
			mainAgent: `{"name":"escaper","model":"anthropic/claude-opus-5-5","system":"Keep \u003cb\u003e & go.","tools":[]}`,
			installed: `{"tools":[{"type":"custom","name":"lookup","description":"a \u0026 b \u003c c, a backslash-u \\u0026 stays","input_schema":{"type":"object","properties":{"n":{"type":"number","maximum":10.50}}}}],"mcp_servers":[]}`,
		},
		{
			name: "large_number",
			mainAgent: `{"name":"bounded","model":"anthropic/claude-opus-5-5","system":"Bound it.","tools":[],"mcp_servers":[],` +
				`"multiagent":{"type":"multiagent_20261001","subagents":{"type":"enabled","inline_agents":{"type":"disabled"},"predefined_agents":[{"type":"agent","id":"agent_large_number","version":1}]}}}`,
			installed: `{"tools":[{"type":"custom","name":"measure","input_schema":{"type":"object","properties":{"n":{"type":"number","maximum":1e400}}}}],"mcp_servers":[]}`,
			listed: []listedVersion{
				{agentID: "agent_large_number", version: 1, config: `{"name":"gauge","model":"anthropic/claude-haiku-5-5","system":"Gauge.","tools":[{"type":"custom","name":"weigh","input_schema":{"type":"object","properties":{"kg":{"type":"number","minimum":-1E+400}}}}],"mcp_servers":[]}`},
			},
		},
		{
			name:      "system_null",
			mainAgent: `{"name":"plain","model":"anthropic/claude-haiku-5-5","system":null,"tools":[]}`,
			installed: `{"tools":[]}`,
		},
		{
			name: "listed_agents",
			mainAgent: `{"name":"lead","description":"Leads the team.","model":"anthropic/claude-opus-5-5@low","context_window_tokens":200000,"system":"Lead the team.","tools":[],"mcp_servers":[],` +
				`"multiagent":{"type":"multiagent_20261001","subagents":{"type":"enabled","inline_agents":{"type":"enabled"},"predefined_agents":[{"type":"agent","id":"agent_listed_scout","version":2},{"type":"self"},{"type":"agent","id":"agent_listed_fixer","version":1}]}}}`,
			installed: `{"tools":[],"mcp_servers":[]}`,
			efforts:   `{"main":{"level":"max","source":"explicit"},"listed":[{"agent_id":"agent_listed_scout","version":2,"level":"high","source":"explicit"},{"agent_id":"agent_listed_fixer","version":1,"source":"provider"}]}`,
			listed: []listedVersion{
				{agentID: "agent_listed_scout", version: 1, config: `{"name":"old-scout","model":"anthropic/claude-haiku-5-5","system":"Outdated.","tools":[]}`},
				{agentID: "agent_listed_scout", version: 2, config: `{"name":"scout","description":"Finds the code.","model":"anthropic/claude-haiku-5-5@high","context_window_tokens":64000,"system":"Search.","tools":[{"type":"tetral_agent_toolset"}],"mcp_servers":[{"type":"url","name":"docs","url":"https://docs.example/mcp"}]}`},
				{agentID: "agent_listed_fixer", version: 1, config: `{"name":"fixer","model":"openai/gpt-6.2-astra","system":null,"description":null,"tools":[],"mcp_servers":[]}`},
			},
		},
	}
	for _, s := range sessions {
		seedBuilderSession(t, admin, s)
	}
	client := dbconnect.NewClientForTesting(runtime)
	for _, s := range sessions {
		t.Run(s.name, func(t *testing.T) {
			golden, err := os.ReadFile(filepath.Join("testdata", s.name+".json"))
			if err != nil {
				t.Fatal(err)
			}
			want := strings.TrimSuffix(string(golden), "\n")
			var builds []runtimeconfig.SessionConfig
			for range 2 {
				if err := client.WithWorkspaceTx(ctx, "default", "test.build_session_config", func(tx *dbconnect.Tx) error {
					built, err := runtimeconfig.BuildSessionConfigTx(ctx, tx, "default", "sesn_builder_"+s.name)
					builds = append(builds, built)
					return err
				}); err != nil {
					t.Fatal(err)
				}
			}
			for i, built := range builds {
				if built.Text != want || built.Generation != 1 {
					t.Fatalf("build %d = generation %d\n%s\nwant generation 1\n%s", i+1, built.Generation, built.Text, want)
				}
			}
		})
	}
}

func seedBuilderSession(t *testing.T, admin *sql.DB, s builderSession) {
	t.Helper()
	ctx := context.Background()
	sessionID := "sesn_builder_" + s.name
	sessionfixture.SeedRuntimeAPISession(t, admin, "default", sessionID, "sthr_builder_"+s.name)
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := admin.ExecContext(ctx, query, args...); err != nil {
			t.Fatalf("%s: %v", query, err)
		}
	}
	exec(`UPDATE agent_versions SET config_json=$2 WHERE workspace_id='default' AND id=$1`, "agv_"+sessionID, s.mainAgent)
	exec(`UPDATE sessions SET installed_tools_json=$2, reviewer_instructions=NULLIF($3,''), model_efforts_json=NULLIF($4,'') WHERE workspace_id='default' AND id=$1`, sessionID, s.installed, s.reviewer, s.efforts)
	for _, drive := range s.drives {
		exec(`INSERT INTO drives (workspace_id, drive_id) VALUES ('default', $1) ON CONFLICT DO NOTHING`, drive[0])
		exec(`INSERT INTO session_drive_bindings (workspace_id, session_id, drive_id, access) VALUES ('default', $1, $2, $3)`, sessionID, drive[0], drive[1])
	}
	for _, listed := range s.listed {
		exec(`INSERT INTO agents (workspace_id, id, name, version, created_at, updated_at) VALUES ('default', $1, 'renamed-since', $2, clock_timestamp(), clock_timestamp())
			ON CONFLICT (id) DO UPDATE SET version=EXCLUDED.version`, listed.agentID, listed.version)
		exec(`INSERT INTO agent_versions (workspace_id, id, agent_id, version, config_json, config_hash, created_at) VALUES ('default', $1, $2, $3, $4, 'hash', clock_timestamp())`,
			"agv_"+listed.agentID+"_"+string(rune('0'+listed.version)), listed.agentID, listed.version, listed.config)
	}
}
