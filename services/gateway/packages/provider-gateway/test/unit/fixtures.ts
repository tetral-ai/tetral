import { createHmac } from "node:crypto";
import {
  ProviderRequestKind,
  ProviderContextRole,
  SystemCacheHint,
  SystemSegmentKind,
} from "@tetral/gateway-protocol/src/gen/tetral/provider_gateway/v1/provider_gateway.js";
import type {
  ProviderRequestAttachment,
  ProviderRequest,
} from "@tetral/gateway-protocol/src/gen/tetral/provider_gateway/v1/provider_gateway.js";
import type { FetchFunction } from "@ai-sdk/provider-utils";
import { diagnosticDefaults } from "@tetral/ts-observability";
import { createJsonLogger } from "../../src/logger.js";
import type { GatewayLogger } from "../../src/logger.js";

export function writtenLogs(records: unknown[], errors: unknown[] = records): GatewayLogger {
  return createJsonLogger({
    write: (line) => {
      const record = JSON.parse(line) as { readonly level?: unknown };
      (record.level === "ERROR" ? errors : records).push(record);
    },
    diagnostics: { ...diagnosticDefaults, level: "debug", burst: 1_000 },
  });
}

export function validProviderRequest(overrides: Partial<ProviderRequest> = {}): ProviderRequest {
  const request: ProviderRequest = {
    requestId: "req_1",
    outputContractVersion: 2,
    modelRequestStartEventId: "evt_00000000000000000000000000000000",
    threadRole: 1,
    threadVisibility: 1,
    modelRequestId: "mreq_1",
    requestKind: ProviderRequestKind.PROVIDER_REQUEST_KIND_AGENT_PROVIDER_REQUEST,
    workspaceId: "wksp_1",
    sessionId: "sesn_1",
    sessionThreadId: "thrd_1",
    bindingId: "bind_1",
    bindingGeneration: 42,
    runtimeProcessId: "process-test",
    runtimeBindingToken: "binding-token",
    model: {
      providerId: "openai",
      modelId: "gpt-test",
      variant: "",
    },
    system: [
      {
        kind: SystemSegmentKind.SYSTEM_SEGMENT_KIND_BASE,
        text: "You are concise.",
        cacheHint: SystemCacheHint.SYSTEM_CACHE_HINT_STABLE,
      },
    ],
    context: [
      {
        role: ProviderContextRole.PROVIDER_CONTEXT_ROLE_USER,
        content: [
          {
            text: { text: "hello" },
          },
        ],
      },
    ],
    tools: [
      {
        name: "Read",
        description: "Read a file.",
        function: { inputSchemaJson: JSON.stringify({ type: "object" }), outputSchemaJson: undefined },
      },
    ],
    attachments: [],
    limits: {
      maxOutputTokens: 1024,
      timeoutMs: 30_000,
    },
  };
  return { ...request, ...overrides };
}

export function validProviderAttachment(overrides: Partial<ProviderRequestAttachment> = {}): ProviderRequestAttachment {
  return {
    transient: {
      attachmentRef: "att_1",
      sourcePath: "/tmp/image.png",
      pageRange: "",
      detail: "auto",
    },
    mime: "image/png",
    filename: "image.png",
    ...overrides,
  };
}

export const unusedProviderFetch: FetchFunction = Object.assign(
  async (): Promise<Response> => {
    throw new Error("fixture provider fetch is not configured for this case");
  },
  { preconnect: () => {} },
);

export function signedRuntimeBindingToken(request: {
  readonly workspaceId: string;
  readonly sessionId: string;
  readonly sessionThreadId: string;
  readonly bindingId: string;
  readonly bindingGeneration: number;
}, runtimeId: string, key: string, expiresAt = "2027-01-01T00:05:00Z"): string {
  const payload = JSON.stringify({
    v: 1,
    workspace_id: request.workspaceId,
    session_id: request.sessionId,
    session_thread_id: request.sessionThreadId,
    binding_id: request.bindingId,
    binding_generation: request.bindingGeneration,
    runtime_id: runtimeId,
    runtime_process_id: "process-test",
    exp: Math.floor(new Date(expiresAt).getTime() / 1000),
  });
  const payloadPart = Buffer.from(payload, "utf8").toString("base64url");
  const signaturePart = createHmac("sha256", key).update(payloadPart).digest("base64url");
  return `rtbt_v1.${payloadPart}.${signaturePart}`;
}
