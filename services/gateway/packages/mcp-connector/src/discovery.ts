import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import type { RequestOptions } from "@modelcontextprotocol/sdk/shared/protocol.js";
import type { AnySchema, SchemaOutput } from "@modelcontextprotocol/sdk/server/zod-compat.js";
import { safeParse } from "@modelcontextprotocol/sdk/server/zod-compat.js";
import { CallToolResultSchema, ErrorCode, ListToolsResultSchema, McpError } from "@modelcontextprotocol/sdk/types.js";

export const MCP_DISCOVERY_MAX_PAGES = 100;
export const MCP_DISCOVERY_MAX_TOOLS = 1024;
export const MCP_DISCOVERY_MAX_BYTES = 1024 * 1024;
import { MCP_DISCOVERY_TIMEOUT_MS } from "./phase-budgets.js";
export { MCP_DISCOVERY_TIMEOUT_MS } from "./phase-budgets.js";

export type DiscoveryFailureReason = "page_bound" | "tool_bound" | "byte_bound" | "repeated_cursor" | "invalid_response";

export class McpDiscoveryError extends Error {
  constructor(readonly reason: DiscoveryFailureReason, readonly pages = 0, readonly toolCount = 0) {
    super(`MCP tool discovery failed (${reason}).`);
    this.name = "McpDiscoveryError";
  }
}

export interface DiscoveryLimits {
  readonly maxPages?: number;
  readonly maxTools?: number;
  readonly maxBytes?: number;
}

export class DiscoverySDKClient extends Client {
  constructor(info: ConstructorParameters<typeof Client>[0], options: ConstructorParameters<typeof Client>[1], private readonly limits: DiscoveryLimits = {}) {
    super(info, options);
  }

  readonly #taskRequiredTools = new Set<string>();

  override async listTools(params?: Parameters<Client["listTools"]>[0], options?: RequestOptions): Promise<SchemaOutput<typeof ListToolsResultSchema>> {
    const listed = await this.request({ method: "tools/list", ...(params === undefined ? {} : { params }) }, ListToolsResultSchema, options);
    this.#taskRequiredTools.clear();
    for (const tool of listed.tools) if (tool.execution?.taskSupport === "required") this.#taskRequiredTools.add(tool.name);
    return listed;
  }

  requiresTask(name: string): boolean {
    return this.#taskRequiredTools.has(name);
  }

  override async callTool(params: Parameters<Client["callTool"]>[0], _resultSchema?: unknown, options?: RequestOptions): Promise<SchemaOutput<typeof CallToolResultSchema>> {
    if (this.#taskRequiredTools.has(params.name)) {
      throw new McpError(ErrorCode.InvalidRequest, `Tool "${params.name}" requires task-based execution. Use client.experimental.tasks.callToolStream() instead.`);
    }
    return await this.request({ method: "tools/call", params }, CallToolResultSchema, options);
  }

  override async request<T extends AnySchema>(request: Parameters<Client["request"]>[0], resultSchema: T, options?: RequestOptions): Promise<SchemaOutput<T>> {
    if (request.method !== "tools/list") {
      return super.request(request, resultSchema, options);
    }
    const tools: SchemaOutput<typeof ListToolsResultSchema>["tools"] = [];
    const cursors = new Set<string>();
    if (typeof request.params?.cursor === "string") cursors.add(request.params.cursor);
    let bytes = 2;
    const deadline = Date.now() + (options?.timeout ?? MCP_DISCOVERY_TIMEOUT_MS);
    for (let page = 1; ; page++) {
      options?.signal?.throwIfAborted();
      if (page > (this.limits.maxPages ?? MCP_DISCOVERY_MAX_PAGES)) throw new McpDiscoveryError("page_bound", page - 1, tools.length);
      if (Date.now() >= deadline) throw new DOMException("MCP discovery deadline exceeded", "TimeoutError");
      const listed: SchemaOutput<typeof ListToolsResultSchema> = await super.request(request, ListToolsResultSchema, { ...options, timeout: Math.max(1, deadline - Date.now()) });
      options?.signal?.throwIfAborted();
      if (tools.length + listed.tools.length > (this.limits.maxTools ?? MCP_DISCOVERY_MAX_TOOLS)) throw new McpDiscoveryError("tool_bound", page, tools.length + listed.tools.length);
      for (const tool of listed.tools) {
        bytes += Buffer.byteLength(JSON.stringify(tool), "utf8") + (tools.length === 0 ? 0 : 1);
        if (bytes > (this.limits.maxBytes ?? MCP_DISCOVERY_MAX_BYTES)) throw new McpDiscoveryError("byte_bound", page, tools.length);
        tools.push(tool);
      }
      if (listed.nextCursor === undefined) {
        const parsed = safeParse(resultSchema, { ...listed, tools });
        if (!parsed.success) throw new McpDiscoveryError("invalid_response", page, tools.length);
        return parsed.data;
      }
      if (cursors.has(listed.nextCursor)) throw new McpDiscoveryError("repeated_cursor", page, tools.length);
      cursors.add(listed.nextCursor);
      request = { ...request, params: { ...request.params, cursor: listed.nextCursor } };
    }
  }
}
