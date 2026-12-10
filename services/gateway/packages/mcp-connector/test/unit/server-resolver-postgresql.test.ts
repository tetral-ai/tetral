import { expect, test } from "bun:test";
import { randomBytes } from "node:crypto";
import { McpAgentNotListedError } from "../../src/errors.js";
import { SQLMcpServerResolver } from "../../src/server-resolver.js";
import type { McpCredentialSQL } from "../../src/credential.js";

const databaseURL = process.env.TETRAL_TEST_DATABASE_URL;

test("resolves the session copy, a listed agent and the session agent by name, and refuses an unlisted name", async () => {
  if (databaseURL === undefined) throw new Error("TETRAL_TEST_DATABASE_URL is required");
  const schema = `mcp_agents_${randomBytes(6).toString("hex")}`;
  const sql = new Bun.SQL({ url: databaseURL, max: 1 });
  try {
    await sql.unsafe(`CREATE SCHEMA ${schema}`);
    await sql.unsafe(`SET search_path TO ${schema}`);
    await sql.unsafe(`CREATE TABLE sessions (workspace_id text NOT NULL, id text NOT NULL, agent_version_id text NOT NULL, installed_tools_json text NOT NULL)`);
    await sql.unsafe(`CREATE TABLE agent_versions (workspace_id text NOT NULL, id text NOT NULL, agent_id text NOT NULL, version integer NOT NULL, config_json text NOT NULL)`);
    const github = { name: "github", type: "url", url: "https://api.githubcopilot.com/mcp/" };
    const slack = { name: "github", type: "url", url: "https://mcp.slack.com/mcp" };
    const main = { name: "lead", mcp_servers: [github], multiagent: { type: "multiagent", subagents: { type: "enabled", inline_agents: { type: "disabled" }, predefined_agents: [{ type: "self" }, { type: "agent", id: "agent_reviewer", version: 3 }] } } };
    await sql`INSERT INTO agent_versions VALUES ('wksp_a', 'agver_lead', 'agent_lead', 1, ${JSON.stringify(main)})`;
    await sql`INSERT INTO agent_versions VALUES ('wksp_a', 'agver_reviewer_2', 'agent_reviewer', 2, ${JSON.stringify({ name: "reviewer", mcp_servers: [github] })})`;
    await sql`INSERT INTO agent_versions VALUES ('wksp_a', 'agver_reviewer_3', 'agent_reviewer', 3, ${JSON.stringify({ name: "reviewer", mcp_servers: [slack] })})`;
    await sql`INSERT INTO agent_versions VALUES ('wksp_a', 'agver_other', 'agent_other', 1, ${JSON.stringify({ name: "other", mcp_servers: [github] })})`;
    await sql`INSERT INTO sessions VALUES ('wksp_a', 'sesn_a', 'agver_lead', ${JSON.stringify({ mcp_servers: [github] })})`;
    const resolver = new SQLMcpServerResolver(sql as unknown as McpCredentialSQL);
    const identity = { workspaceId: "wksp_a", sessionId: "sesn_a", mcpServerName: "github" };

    const resolved = await Promise.all(["", "lead", "reviewer"].map(async (agentName) => {
      const server = await resolver.resolve({ ...identity, agentName });
      return { agentKey: server.agentKey, endpoint: server.endpoint };
    }));

    expect(resolved).toEqual([
      { agentKey: "", endpoint: "https://api.githubcopilot.com/mcp/" },
      { agentKey: "", endpoint: "https://api.githubcopilot.com/mcp/" },
      { agentKey: "agent_reviewer@3", endpoint: "https://mcp.slack.com/mcp" },
    ]);
    await expect(resolver.resolve({ ...identity, agentName: "other" })).rejects.toBeInstanceOf(McpAgentNotListedError);
  } finally {
    await sql.unsafe("SET search_path TO public");
    await sql.unsafe(`DROP SCHEMA IF EXISTS ${schema} CASCADE`);
    await sql.close();
  }
});
