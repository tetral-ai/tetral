import {
  McpIdempotencyStaleCustodyError,
  type IdempotencyClaim,
  type IdempotencyKey,
  type McpExecutorPayload,
  type McpIdempotencyContext,
  type McpIdempotencyStore,
  type PendingMcpToolResult,
} from "../../src/idempotency.js";
import type { McpInlineMedia } from "../../src/formatter.js";

type Row =
  | { readonly status: "in_flight" }
  | { readonly status: "stored"; readonly resultJson: string };

export interface StoredMedia {
  readonly attachmentRef: string;
  readonly media: McpInlineMedia;
}

export class InMemoryMcpIdempotencyStore implements McpIdempotencyStore {
  readonly #rows = new Map<string, Row>();
  readonly media: StoredMedia[] = [];
  readonly relinquished: string[] = [];
  readonly keptClaims: string[] = [];
  readonly commits: PendingMcpToolResult[] = [];
  staleOnStore = false;
  #nextRef = 1;

  constructor(private readonly executor: McpExecutorPayload) {}

  claim(key: IdempotencyKey, context?: McpIdempotencyContext): IdempotencyClaim {
    const mapKey = idempotencyMapKey(key, context);
    const existing = this.#rows.get(mapKey);
    if (existing === undefined) {
      this.#rows.set(mapKey, { status: "in_flight" });
      return { status: "new", executor: this.executor };
    }
    if (existing.status === "in_flight") return { status: "in_flight" };
    return { status: "replay", resultJson: existing.resultJson };
  }

  store(key: IdempotencyKey, pending: PendingMcpToolResult, context?: McpIdempotencyContext): string {
    const mapKey = idempotencyMapKey(key, context);
    const existing = this.#rows.get(mapKey);
    if (existing?.status === "stored") return existing.resultJson;
    if (this.staleOnStore || existing === undefined) throw new McpIdempotencyStaleCustodyError();
    this.commits.push(pending);
    const parsed = JSON.parse(pending.resultJson) as { content: Record<string, unknown>[] };
    let index = 0;
    for (const block of parsed.content) {
      const carrier = block.type === "resource" ? block.resource as Record<string, unknown> : block;
      if (carrier.attachment_ref !== "") continue;
      const media = pending.media[index];
      if (media === undefined) throw new Error("result names more stored media than it carries");
      const attachmentRef = `att_${this.#nextRef++}`;
      carrier.attachment_ref = attachmentRef;
      carrier.size_bytes = media.data.byteLength;
      this.media.push({ attachmentRef, media });
      index += 1;
    }
    if (index !== pending.media.length) throw new Error("result carries media it does not name");
    const resultJson = JSON.stringify(parsed);
    this.#rows.set(mapKey, { status: "stored", resultJson });
    return resultJson;
  }

  kept(key: IdempotencyKey): void {
    this.keptClaims.push(key.toolUseEventId);
  }

  fail(key: IdempotencyKey, context?: McpIdempotencyContext): void {
    const mapKey = idempotencyMapKey(key, context);
    this.relinquished.push(key.toolUseEventId);
    if (this.#rows.get(mapKey)?.status === "in_flight") this.#rows.delete(mapKey);
  }
}

function idempotencyMapKey(key: IdempotencyKey, context?: McpIdempotencyContext): string {
  if (context === undefined) {
    return key.toolUseEventId;
  }
  return `${context.workspaceId}\u0000${context.sessionId}\u0000${context.sessionThreadId}\u0000${key.toolUseEventId}`;
}
