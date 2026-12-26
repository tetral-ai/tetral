import type { McpServerAdapter } from './types.js';
export const exaAdapter = Object.freeze({
  id: 'exa', endpoint: 'https://mcp.exa.ai/mcp', requestHeaders: Object.freeze({}),
  offeredTools: Object.freeze(['web_search_exa', 'web_fetch_exa']),
}) satisfies McpServerAdapter;
