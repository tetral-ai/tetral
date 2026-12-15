import { adapterById } from '../../src/adapters/registry.js';
import { McpAgentNotListedError, McpConnectorError } from '../../src/errors.js';
import type { McpServerResolver } from '../../src/server-resolver.js';
export const fixtureListedAgents: ReadonlyMap<string, string> = new Map([['reviewer', 'agent_reviewer@3']]);
export function registeredServer(id = 'github', configuredName = id, agentKey = '') {
  const adapter = adapterById(id);
  if (adapter === undefined) throw new Error('Unregistered fixture adapter.');
  return { configuredName, endpoint: adapter.endpoint, adapter, agentKey };
}
export const fixtureServerResolver: McpServerResolver = {
  async resolve(input) {
    input.signal?.throwIfAborted();
    const agentKey = input.agentName === '' ? '' : fixtureListedAgents.get(input.agentName);
    if (agentKey === undefined) throw new McpAgentNotListedError();
    if (adapterById(input.mcpServerName) === undefined) throw new McpConnectorError('mcp_invalid_input', 'Unsupported configured fixture server.');
    return registeredServer(input.mcpServerName, input.mcpServerName, agentKey);
  },
};
