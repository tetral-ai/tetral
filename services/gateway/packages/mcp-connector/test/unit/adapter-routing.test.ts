import { expect, test } from 'bun:test';
import { StreamableHTTPClientTransport } from '@modelcontextprotocol/sdk/client/streamableHttp.js';
import { McpSDKClient, streamableHTTPTransportOptions } from '../../src/client.js';
import { MCP_ADAPTERS, adapterByEndpoint, validateAdapter } from '../../src/adapters/registry.js';
import { McpHTTPProtocolFixture, fixtureTools, loopback, until } from '../fixtures/mcp-http-protocol.js';
import type { FixtureAdapter } from '../fixtures/mcp-http-protocol.js';
import type { McpServerAdapter } from '../../src/adapters/types.js';
import { registeredServer } from '../fixtures/registered-server.js';
import { createHash } from 'node:crypto';

function offeredTo(adapter: McpServerAdapter): string { return adapter.offeredTools?.[0] ?? 'read_echo'; }
function peerFor(adapter: McpServerAdapter): McpHTTPProtocolFixture {
  const peer = new McpHTTPProtocolFixture(adapter.id as FixtureAdapter);
  peer.tools = fixtureTools().map(tool => ({...tool, name: offeredTo(adapter)}));
  peer.credentials.set('Bearer fixture-secret', 'selected-vault');
  return peer;
}
function clientOf(adapter: McpServerAdapter, peer: McpHTTPProtocolFixture): McpSDKClient {
  return new McpSDKClient({fetch:loopback,
    serverResolver: {async resolve(input) { return registeredServer(adapter.id, input.mcpServerName); }},
    credentialResolver: {async resolve() {return {ok: true, mode: 'bearer', token: 'fixture-secret', tokenHash: createHash('sha256').update('fixture-secret').digest('hex'), vaultId: 'v', credentialId: 'c'};}, async refresh() {throw new Error('Unexpected refresh');}},
    createTransport: input => {expect(input.url.href).toBe(adapter.endpoint); return new StreamableHTTPClientTransport(peer.url, streamableHTTPTransportOptions(input));},
  });
}

for (const adapter of MCP_ADAPTERS) test(`${adapter.id} configured identity routes actual SDK headers and JSON-only peer`, async () => {
  const peer = peerFor(adapter);
  peer.notificationsEnabled = false;
  const client = clientOf(adapter, peer);
  try {
    const input = {workspaceId: 'w',sessionId: 's',mcpServerName: 'work-'+adapter.id,sessionThreadId: 't',toolName: offeredTo(adapter),input: {nonce: 'adapter-control'}};
    await expect(client.callTool(input)).resolves.toMatchObject({structuredContent: {ok: true,nonce: 'adapter-control'}});
    await client.callTool(input);
    expect(peer.counts).toMatchObject({initialize: 1,list: 1,call: 2,effects: 2});
    expect(peer.requests.every(request => request.credentialLabel === 'selected-vault')).toBe(true);
    expect(peer.requests.every(request=>request.accept.includes('application/json')&&request.accept.includes('text/event-stream')&&request.contentType.includes('application/json'))).toBe(true);
    expect(peer.requests.filter(request=>request.method!=='initialize').every(request=>request.protocolVersion==='2025-11-25'&&request.session===peer.requests[0]!.session)).toBe(true);
    expect(peer.requests.map(request => request.toolset)).toEqual(peer.requests.map(() => adapter.id === 'github' ? 'default,actions' : undefined));
    expect(peer.trace()).toEqual(['initialize', 'tools/list', 'tools/call', 'tools/call'].map(method => `direct-sdk ${method} ${adapter.id}-session-1 selected-vault`));
  } finally {await client.closeAll(); await peer.close();}
}, 10_000);

test('a tool that an adapter does not offer is neither listed nor called, whatever its server lists before and after a change', async () => {
  const adapter = adapterByEndpoint('https://mcp.exa.ai/mcp')!;
  const peer = peerFor(adapter);
  const [echo] = fixtureTools();
  peer.tools = ['web_search_exa', 'agent_run', 'web_fetch_exa'].map(name => ({...echo!, name}));
  const client = clientOf(adapter, peer);
  try {
    const input = {workspaceId: 'w',sessionId: 's',mcpServerName: 'web',sessionThreadId: 't',toolName: 'agent_run',input: {nonce: 'paid'}};
    const refused = {code: 'mcp_invalid_input', message: 'tool not available'};
    await expect(client.callTool(input)).rejects.toMatchObject(refused);
    await peer.waitForNotificationStream();
    const listed = peer.counts.list;
    peer.tools = ['agent_run', 'deep_research', 'web_fetch_exa'].map(name => ({...echo!, name}));
    await peer.notify();
    await until(() => peer.counts.list > listed);
    for (const toolName of ['agent_run', 'deep_research', 'web_search_exa']) await expect(client.callTool({...input, toolName})).rejects.toMatchObject(refused);
    expect(peer.counts.call).toBe(0);
    await client.callTool({...input, toolName: 'web_fetch_exa'});
    expect(peer.requests.filter(request => request.method === 'tools/call').map(request => request.tool)).toEqual(['web_fetch_exa']);
  } finally {await client.closeAll(); await peer.close();}
}, 10_000);

test('registry keeps exact endpoint spelling and protected header ownership', () => {
  for (const adapter of MCP_ADAPTERS) {
    expect(adapterByEndpoint(adapter.endpoint.replace(/\/$/, ''))).toBe(adapter);
    expect(adapterByEndpoint(adapter.endpoint.replace(/\/$/, '')+'/')).toBe(adapter);
    for (const endpoint of [adapter.endpoint+'/', adapter.endpoint+'?token=sentinel', adapter.endpoint+'#fragment', adapter.endpoint.replace('https://','https://user:pass@'), adapter.endpoint.replace('/mcp','/other'), adapter.endpoint.replace('https://','http://'), adapter.endpoint.replace('https://','https://lookalike.')]) {
      if (endpoint === adapter.endpoint+'/' && !adapter.endpoint.endsWith('/')) continue;
      expect(adapterByEndpoint(endpoint)).toBeUndefined();
    }
    for (const header of ['Authorization','authorization','Mcp-Session-Id','MCP-Protocol-Version','Content-Type','Accept','Last-Event-ID']) expect(() => validateAdapter({...adapter,requestHeaders: {[header]: 'sentinel'}})).toThrow('protected header');
  }
});
