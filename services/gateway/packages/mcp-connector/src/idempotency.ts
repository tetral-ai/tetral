import type { McpInlineMedia } from "./formatter.js";

export interface IdempotencyKey {
  readonly toolUseEventId: string;
}

export interface McpIdempotencyContext {
  readonly claimId: string;
  readonly workspaceId: string;
  readonly sessionId: string;
  readonly sessionThreadId: string;
  readonly bindingId: string;
  readonly bindingGeneration: number;
  readonly runtimeId: string;
  readonly runtimeProcessId: string;
  readonly deadline?: number | undefined;
  readonly firstCommitDeadline?: number;
  readonly phaseDeadline?: () => number | undefined;
}

export interface McpExecutorPayload {
  readonly mcpServerName: string;
  readonly toolName: string;
  readonly inputJson: string;
}

export interface PendingMcpToolResult {
  readonly resultJson: string;
  readonly media: readonly McpInlineMedia[];
}

export type IdempotencyClaim =
  | { readonly status: "new"; readonly executor: McpExecutorPayload }
  | { readonly status: "replay"; readonly resultJson: string }
  | { readonly status: "in_flight" }
  | { readonly status: "stale_custody" }
  | { readonly status: "conflict" };

export class McpIdempotencyOutcomeUnknownError extends Error {
  constructor(options?: ErrorOptions) {
    super("MCP commit outcome remains unknown", options);
  }
}

export class McpIdempotencyStaleCustodyError extends Error {
  constructor() {
    super("mcp tool result belongs to stale runtime custody");
    this.name = "McpIdempotencyStaleCustodyError";
  }
}

export class McpIdempotencyRejectedResultError extends Error {
  constructor(options?: ErrorOptions) {
    super("Agent Controller refused the MCP tool result", options);
    this.name = "McpIdempotencyRejectedResultError";
  }
}

export interface McpIdempotencyStore {
  claim(key: IdempotencyKey, context?: McpIdempotencyContext): IdempotencyClaim | Promise<IdempotencyClaim>;
  store(key: IdempotencyKey, pending: PendingMcpToolResult, context?: McpIdempotencyContext): string | Promise<string>;
  fail(key: IdempotencyKey, context?: McpIdempotencyContext): void | Promise<void>;
  kept(key: IdempotencyKey, context?: McpIdempotencyContext): void;
}

export function canonicalJson(value: unknown): string {
  if (Array.isArray(value)) {
    return `[${value.map((entry) => canonicalJson(entry)).join(",")}]`;
  }
  if (value !== null && typeof value === "object") {
    const object = value as Record<string, unknown>;
    return `{${Object.keys(object).sort().map((key) => `${JSON.stringify(key)}:${canonicalJson(object[key])}`).join(",")}}`;
  }
  return JSON.stringify(value);
}

export function storedResultIsComplete(resultJson: string, mediaCount: number | undefined): boolean {
  let parsed: unknown;
  try { parsed = JSON.parse(resultJson); } catch { return false; }
  if (parsed === null || typeof parsed !== "object" || Array.isArray(parsed)) return false;
  const content = (parsed as { content?: unknown }).content;
  if (!Array.isArray(content)) return false;
  let refs = 0;
  for (const block of content as unknown[]) {
    const carrier = typeof block === "object" && block !== null && (block as { type?: unknown }).type === "resource" ? (block as { resource?: unknown }).resource : block;
    if (typeof carrier !== "object" || carrier === null || !("attachment_ref" in carrier)) continue;
    const ref = (carrier as { attachment_ref?: unknown }).attachment_ref;
    if (typeof ref !== "string" || ref === "") return false;
    refs += 1;
  }
  return mediaCount === undefined || refs === mediaCount;
}
