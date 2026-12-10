import type { FetchLike } from "@modelcontextprotocol/sdk/shared/transport.js";

export function createMcpFetch(): FetchLike {
  return (url, init) => fetch(url, init);
}
