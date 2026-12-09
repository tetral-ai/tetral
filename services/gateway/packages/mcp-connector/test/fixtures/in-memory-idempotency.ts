import type { RunMcpToolResponse } from "@tetral/gateway-protocol/src/gen/tetral/provider_gateway/v1/provider_gateway.js";
import {
  cloneResponse,
  cloneStoredResponse,
  type IdempotencyClaim,
  type IdempotencyKey,
  type McpExecutorPayload,
  type McpIdempotencyContext,
  type McpIdempotencyStore,
  type PendingStoredRunMcpToolResponse,
  type StoredRunMcpToolResponse,
} from "../../src/idempotency.js";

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
