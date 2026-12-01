import type { RunMcpToolResponse } from "@tetral/gateway-protocol/src/gen/tetral/provider_gateway/v1/provider_gateway.js";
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

export interface RunMcpToolObservation {
  readonly contentItems: number;
  readonly refreshTriggered: boolean;
}

export interface StoredRunMcpToolResponse extends RunMcpToolObservation {
  readonly response: RunMcpToolResponse;
}

export interface PendingRunMcpToolResponse {
  readonly status: RunMcpToolResponse["status"];
  readonly resultText: string;
  readonly attachments: readonly McpInlineMedia[];
  readonly errorKind?: RunMcpToolResponse["errorKind"];
  readonly retryStatus?: RunMcpToolResponse["retryStatus"];
}

export interface PendingStoredRunMcpToolResponse extends RunMcpToolObservation {
  readonly response: PendingRunMcpToolResponse;
}

export type IdempotencyClaim =
  | { readonly status: "new"; readonly executor: McpExecutorPayload }
  | { readonly status: "replay"; readonly stored: StoredRunMcpToolResponse }
  | { readonly status: "wait"; readonly stored: Promise<StoredRunMcpToolResponse | undefined> }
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

export interface McpIdempotencyStore {
  claim(key: IdempotencyKey, context?: McpIdempotencyContext): IdempotencyClaim | Promise<IdempotencyClaim>;
  store(key: IdempotencyKey, stored: PendingStoredRunMcpToolResponse, context?: McpIdempotencyContext): RunMcpToolResponse | Promise<RunMcpToolResponse>;
  fail(key: IdempotencyKey, context?: McpIdempotencyContext): void | Promise<void>;
}

type InFlightResponse = {
  readonly status: "in_flight";
  readonly executor: McpExecutorPayload;
  readonly promise: Promise<StoredRunMcpToolResponse | undefined>;
  readonly resolve: (stored: StoredRunMcpToolResponse | undefined) => void;
};

type CompletedResponse = {
  readonly status: "completed";
  readonly stored: StoredRunMcpToolResponse;
};

export class InMemoryMcpIdempotencyStore implements McpIdempotencyStore {
  readonly #responses = new Map<string, InFlightResponse | CompletedResponse>();

  constructor(private readonly executor: McpExecutorPayload) {}

  claim(key: IdempotencyKey, context?: McpIdempotencyContext): IdempotencyClaim {
    const mapKey = idempotencyMapKey(key, context);
    const existing = this.#responses.get(mapKey);
    if (existing === undefined) {
      let resolve!: (stored: StoredRunMcpToolResponse | undefined) => void;
      const promise = new Promise<StoredRunMcpToolResponse | undefined>((settle) => {
        resolve = settle;
      });
      this.#responses.set(mapKey, {
        status: "in_flight",
        executor: this.executor,
        promise,
        resolve,
      });
      return { status: "new", executor: this.executor };
    }
    if (existing.status === "in_flight") {
      return {
        status: "wait",
        stored: existing.promise.then((stored) => stored === undefined ? undefined : cloneStoredResponse(stored)),
      };
    }
    return { status: "replay", stored: cloneStoredResponse(existing.stored) };
  }

  store(key: IdempotencyKey, stored: PendingStoredRunMcpToolResponse, context?: McpIdempotencyContext): RunMcpToolResponse {
    if (stored.response.attachments.length > 0) {
      throw new Error("in-memory MCP idempotency cannot store media refs");
    }
    return this.storeCompleted(key, {
      response: {
        status: stored.response.status,
        resultText: stored.response.resultText,
        attachments: [],
        errorKind: stored.response.errorKind,
        retryStatus: stored.response.retryStatus,
      },
      contentItems: stored.contentItems,
      refreshTriggered: stored.refreshTriggered,
    }, context);
  }

  storeCompleted(key: IdempotencyKey, stored: StoredRunMcpToolResponse, context?: McpIdempotencyContext): RunMcpToolResponse {
    const mapKey = idempotencyMapKey(key, context);
    const frozen = cloneStoredResponse(stored);
    const existing = this.#responses.get(mapKey);
    this.#responses.set(mapKey, {
      status: "completed",
      stored: frozen,
    });
    if (existing?.status === "in_flight") {
      existing.resolve(cloneStoredResponse(frozen));
    }
    return cloneResponse(frozen.response);
  }

  fail(key: IdempotencyKey, context?: McpIdempotencyContext): void {
    const mapKey = idempotencyMapKey(key, context);
    const existing = this.#responses.get(mapKey);
    if (existing?.status === "in_flight") {
      this.#responses.delete(mapKey);
      existing.resolve(undefined);
    }
  }
}

function idempotencyMapKey(key: IdempotencyKey, context?: McpIdempotencyContext): string {
  if (context === undefined) {
    return key.toolUseEventId;
  }
  return `${context.workspaceId}\u0000${context.sessionId}\u0000${context.sessionThreadId}\u0000${key.toolUseEventId}`;
}

export function parseJSONObject(inputJson: string): Record<string, unknown> {
  const parsed = JSON.parse(inputJson) as unknown;
  if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) {
    throw new Error("input_json must be a JSON object");
  }
  return parsed as Record<string, unknown>;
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

export function serializePendingRunMcpToolResponse(stored: PendingStoredRunMcpToolResponse): string {
  return JSON.stringify({
    response: {
      status: stored.response.status,
      result_text: stored.response.resultText,
      attachments: stored.response.attachments.map((attachment) => ({
        mime: attachment.mime,
        size_bytes: attachment.data.byteLength,
        suggested_filename: attachment.suggestedFilename,
      })),
      error_kind: stored.response.errorKind ?? null,
      retry_status: stored.response.retryStatus ?? null,
    },
    content_items: stored.contentItems,
    refresh_triggered: stored.refreshTriggered,
  });
}

export function parseStoredRunMcpToolResponse(value: string): StoredRunMcpToolResponse {
  let parsed: unknown;
  try { parsed = JSON.parse(value); } catch { throw new Error("invalid stored MCP tool response"); }
  if (parsed === null || typeof parsed !== "object" || Array.isArray(parsed)) {
    throw new Error("invalid stored MCP tool response");
  }
  const record = parsed as Record<string, unknown>;
  const response = record.response;
  if (response === null || typeof response !== "object" || Array.isArray(response)) {
    throw new Error("invalid stored MCP tool response");
  }
  const responseRecord = response as Record<string, unknown>;
  const attachments = responseRecord.attachments;
  if (
    typeof responseRecord.status !== "number" ||
    typeof responseRecord.result_text !== "string" ||
    !Array.isArray(attachments) ||
    typeof record.content_items !== "number" ||
    typeof record.refresh_triggered !== "boolean"
  ) {
    throw new Error("invalid stored MCP tool response");
  }
  return {
    response: {
      status: responseRecord.status,
      resultText: responseRecord.result_text,
      attachments: attachments.map((attachment) => parseStoredAttachment(attachment)),
      errorKind: typeof responseRecord.error_kind === "number" ? responseRecord.error_kind : undefined,
      retryStatus: typeof responseRecord.retry_status === "number" ? responseRecord.retry_status : undefined,
    },
    contentItems: record.content_items,
    refreshTriggered: record.refresh_triggered,
  };
}

function parseStoredAttachment(value: unknown): RunMcpToolResponse["attachments"][number] {
  if (value === null || typeof value !== "object" || Array.isArray(value)) {
    throw new Error("invalid stored MCP tool response");
  }
  const record = value as Record<string, unknown>;
  if (
    typeof record.attachment_ref !== "string" || record.attachment_ref.length === 0 ||
    typeof record.mime !== "string" ||
    typeof record.size_bytes !== "number" || !Number.isInteger(record.size_bytes) || record.size_bytes <= 0
  ) {
    throw new Error("invalid stored MCP tool response");
  }
  return {
    attachmentRef: record.attachment_ref,
    mime: record.mime,
    sizeBytes: record.size_bytes,
    suggestedFilename: typeof record.suggested_filename === "string" ? record.suggested_filename : "",
  };
}

export function cloneResponse(response: RunMcpToolResponse): RunMcpToolResponse {
  return {
    status: response.status,
    resultText: response.resultText,
    attachments: response.attachments.map((attachment) => ({
      attachmentRef: attachment.attachmentRef,
      mime: attachment.mime,
      sizeBytes: attachment.sizeBytes,
      suggestedFilename: attachment.suggestedFilename,
    })),
    errorKind: response.errorKind,
    retryStatus: response.retryStatus,
  };
}

export function cloneStoredResponse(stored: StoredRunMcpToolResponse): StoredRunMcpToolResponse {
  return {
    response: cloneResponse(stored.response),
    contentItems: stored.contentItems,
    refreshTriggered: stored.refreshTriggered,
  };
}
