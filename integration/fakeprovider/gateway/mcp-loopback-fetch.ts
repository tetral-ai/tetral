import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";

import { AskedURLHeader } from "../src/asked-url.ts";
import { createMcpFetch as createProductionMcpFetch } from "../../../services/gateway/packages/mcp-connector/src/http-fetch.ts";
import type { SendPinned } from "../../../services/gateway/packages/mcp-connector/src/http-fetch.ts";

export { McpDestinationError } from "../../../services/gateway/packages/mcp-connector/src/http-fetch.ts";

type McpFetch = ReturnType<typeof createProductionMcpFetch>;

export const McpAddressesFile = "mcp-addresses";
export const AddressNeverDialed = "93.184.216.34";

export function createMcpFetch(): McpFetch {
  return mcpThroughLoopback(() => readFileSync(join(dirname(Bun.main), McpAddressesFile), "utf8"));
}

export function mcpThroughLoopback(addresses: () => string): McpFetch {
  return createProductionMcpFetch({ resolve: async () => [AddressNeverDialed], send: toLoopback(addresses) });
}

function toLoopback(addresses: () => string): SendPinned {
  return async (_address, asked, init) => {
    const table = JSON.parse(addresses()) as Record<string, unknown>;
    const address = table[asked.href];
    if (typeof address !== "string") throw new TypeError(`the fake MCP holds no server for ${asked.href}`);
    const destination = new URL(address);
    if (destination.protocol !== "http:" || destination.hostname !== "127.0.0.1" || destination.port === "" || destination.pathname !== "/") {
      throw new TypeError("the fake MCP address is not a loopback HTTP origin");
    }
    const headers = new Headers(init.headers);
    headers.set(AskedURLHeader, asked.href);
    return fetch(new URL(asked.pathname + asked.search, destination), { ...init, headers });
  };
}
