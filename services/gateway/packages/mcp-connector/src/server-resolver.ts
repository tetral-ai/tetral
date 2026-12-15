import { asSQLSource } from '@tetral/ts-dbconnect';
import type { SQLSource } from '@tetral/ts-dbconnect';
import type { McpCredentialSQL } from './credential.js';
import type { McpServerAdapter } from './adapters/types.js';
import { adapterByEndpoint } from './adapters/registry.js';
import { McpAgentNotListedError, McpConnectorError, fromEngineDependency } from './errors.js';
export interface McpServerIdentity { readonly workspaceId: string; readonly sessionId: string; readonly mcpServerName: string; readonly agentName: string; }
export interface ResolvedMcpServer { readonly configuredName: string; readonly endpoint: string; readonly adapter: McpServerAdapter; readonly agentKey: string; }
export interface McpServerResolver { resolve(input: McpServerIdentity & { readonly signal?: AbortSignal }): Promise<ResolvedMcpServer>; }
type ResolvedAgent = { readonly agentKey: string; readonly servers: unknown };
export class SQLMcpServerResolver implements McpServerResolver {
  private readonly source: SQLSource<McpCredentialSQL>;
  constructor(sql: McpCredentialSQL | SQLSource<McpCredentialSQL>) { this.source = asSQLSource(sql); }
  async resolve(input: McpServerIdentity & { readonly signal?: AbortSignal }): Promise<ResolvedMcpServer> {
    input.signal?.throwIfAborted();
    const agent = await fromEngineDependency(() => this.source.withSQL(async sql => {
      if (sql.begin === undefined) throw new McpConnectorError('mcp_invalid_input', 'MCP server configuration is unavailable.');
      return sql.begin(async tx => {
        await tx`SELECT set_config('tetral.workspace_id', ${input.workspaceId}, true)`;
        const rows = await tx<readonly { installed_tools_json: unknown; config_json: unknown }[]>`SELECT s.installed_tools_json, av.config_json FROM sessions s JOIN agent_versions av ON av.workspace_id = s.workspace_id AND av.id = s.agent_version_id WHERE s.workspace_id = ${input.workspaceId} AND s.id = ${input.sessionId}`;
        const row = rows[0];
        if (row === undefined) return undefined;
        const sessionCopy: ResolvedAgent = { agentKey: '', servers: jsonObject(row.installed_tools_json)?.mcp_servers };
        if (input.agentName === '') return sessionCopy;
        const main = jsonObject(row.config_json);
        for (const listed of predefinedAgents(main)) {
          if (listed.self) {
            if (main?.name === input.agentName) return sessionCopy;
            continue;
          }
          const versions = await tx<readonly { config_json: unknown }[]>`SELECT config_json FROM agent_versions WHERE workspace_id = ${input.workspaceId} AND agent_id = ${listed.id} AND version = ${listed.version}`;
          const version = jsonObject(versions[0]?.config_json);
          if (version?.name === input.agentName) return { agentKey: `${listed.id}@${listed.version}`, servers: version.mcp_servers };
        }
        throw new McpAgentNotListedError();
      });
    }));
    input.signal?.throwIfAborted();
    const servers = agent?.servers;
    const matches = Array.isArray(servers) ? servers.filter((server: unknown) => typeof server === 'object' && server !== null && (server as { name?: unknown }).name === input.mcpServerName) : [];
    const server = matches.length === 1 ? matches[0] as { type?: unknown; url?: unknown } : undefined;
    const adapter = server?.type === 'url' && typeof server.url === 'string' ? adapterByEndpoint(server.url) : undefined;
    if (agent === undefined || adapter === undefined) throw new McpConnectorError('mcp_invalid_input', 'Configured MCP server is unavailable or unsupported.');
    return Object.freeze({ configuredName: input.mcpServerName, endpoint: adapter.endpoint, adapter, agentKey: agent.agentKey });
  }
}
function jsonObject(value: unknown): Record<string, unknown> | undefined {
  let parsed = value;
  if (typeof value === 'string') {
    try { parsed = JSON.parse(value); } catch { return undefined; }
  }
  return typeof parsed === 'object' && parsed !== null && !Array.isArray(parsed) ? parsed as Record<string, unknown> : undefined;
}
function predefinedAgents(config: Record<string, unknown> | undefined): readonly ({ readonly self: true } | { readonly self: false; readonly id: string; readonly version: number })[] {
  const multiagent = config?.multiagent as { subagents?: { type?: unknown; predefined_agents?: unknown } } | undefined;
  const subagents = multiagent?.subagents;
  if (subagents?.type !== 'enabled' || !Array.isArray(subagents.predefined_agents)) return [];
  const listed: ({ readonly self: true } | { readonly self: false; readonly id: string; readonly version: number })[] = [];
  for (const entry of subagents.predefined_agents as unknown[]) {
    const candidate = entry as { type?: unknown; id?: unknown; version?: unknown } | null;
    if (candidate?.type === 'self') listed.push({ self: true });
    else if (candidate?.type === 'agent' && typeof candidate.id === 'string' && typeof candidate.version === 'number') listed.push({ self: false, id: candidate.id, version: candidate.version });
  }
  return listed;
}
