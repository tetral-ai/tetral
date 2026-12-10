import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";

import { AskedURLHeader } from "../src/asked-url.ts";
import { createMcpFetch as createProductionMcpFetch } from "../../../services/gateway/packages/mcp-connector/src/http-fetch.ts";

type McpFetch = ReturnType<typeof createProductionMcpFetch>;

export const McpAddressesFile = "mcp-addresses";

export function createMcpFetch(): McpFetch {
  return mcpThroughLoopback(createProductionMcpFetch(), () => readFileSync(join(dirname(Bun.main), McpAddressesFile), "utf8"));
}

export function mcpThroughLoopback(production: McpFetch, addresses: () => string): McpFetch {
  return async (url, init) => {
    const asked = new URL(url);
    const table = JSON.parse(addresses()) as Record<string, unknown>;
    const address = table[asked.href];
    if (typeof address !== "string") throw new TypeError(`the fake MCP holds no server for ${asked.href}`);
    const destination = new URL(address);
    if (destination.protocol !== "http:" || destination.hostname !== "127.0.0.1" || destination.port === "" || destination.pathname !== "/") {
      throw new TypeError("the fake MCP address is not a loopback HTTP origin");
    }
    const headers = new Headers(init?.headers);
    headers.set(AskedURLHeader, asked.href);
    return production(new URL(asked.pathname + asked.search, destination), { ...init, headers });
  };
}
