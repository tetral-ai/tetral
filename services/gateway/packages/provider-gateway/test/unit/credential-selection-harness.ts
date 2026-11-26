import { Metadata } from "@grpc/grpc-js";
import type { FetchFunction } from "@ai-sdk/provider-utils";
import {
  ProviderRequestKind,
  ProviderThreadRole,
  ProviderThreadVisibility,
} from "@tetral/gateway-protocol/src/gen/tetral/provider_gateway/v1/provider_gateway.js";
import type { ProviderRequest, ProviderStreamEvent } from "@tetral/gateway-protocol/src/gen/tetral/provider_gateway/v1/provider_gateway.js";
import { ProviderClientRegistry } from "../../src/providers/clients.js";
import { CachedPlatformCredentialPool, ProviderCredentialResolver } from "../../src/providers/credentials.js";
import type { GatewayCredentialStore } from "../../src/providers/credentials.js";
import { ProviderGatewayServiceShell } from "../../src/service.js";
import { validProviderRequest } from "./fixtures.js";

export const MasterKeyHex = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

export type Provider = "anthropic" | "openai" | "deepseek" | "moonshotai" | "zai";

export const lineupModel: Readonly<Record<Provider, string>> = {
  anthropic: "claude-opus-5-5",
  openai: "gpt-6-luna",
  deepseek: "deepseek-flash",
  moonshotai: "kimi-k3.1-pro",
  zai: "glm-5.3",
};

export interface OutgoingRequest {
  readonly host: string;
  readonly key: string;
}

export type ProviderAnswer = "stream" | "invalid-key" | "rate-limit";

export function scriptedFetch(outgoing: OutgoingRequest[], answer: (request: Request) => ProviderAnswer): FetchFunction {
  return Object.assign(async (input: Parameters<FetchFunction>[0], init?: Parameters<FetchFunction>[1]) => {
    const request = new Request(input, init);
    const url = new URL(request.url);
    outgoing.push({
      host: url.host,
      key: request.headers.get("x-api-key") ?? request.headers.get("authorization")?.replace(/^Bearer /, "") ?? "",
    });
    switch (answer(request)) {
      case "invalid-key":
        return Response.json({ error: { type: "authentication_error", code: "invalid_api_key", message: "invalid key" } }, { status: 401 });
      case "rate-limit":
        return Response.json({ error: { type: "rate_limit_error", code: "rate_limit_exceeded", message: "slow down" } }, { status: 429 });
      case "stream":
        return new Response(successStream(url), { status: 200, headers: { "content-type": "text/event-stream" } });
    }
  }, { preconnect: () => undefined }) satisfies FetchFunction;
}

function successStream(url: URL): string {
  const frames: readonly unknown[] = url.pathname.endsWith("/messages")
    ? [
        { type: "message_start", message: { id: "msg_1", type: "message", role: "assistant", model: "scripted", content: [], stop_reason: null, stop_sequence: null, usage: { input_tokens: 1, output_tokens: 1 } } },
        { type: "content_block_start", index: 0, content_block: { type: "text", text: "" } },
        { type: "content_block_delta", index: 0, delta: { type: "text_delta", text: "ok" } },
        { type: "content_block_stop", index: 0 },
        { type: "message_delta", delta: { stop_reason: "end_turn", stop_sequence: null }, usage: { output_tokens: 1 } },
        { type: "message_stop" },
      ]
    : url.pathname.endsWith("/responses")
      ? [
          { type: "response.created", response: { id: "resp_1", created_at: 1_786_000_000, model: "scripted", service_tier: null } },
          { type: "response.output_item.added", output_index: 0, item: { type: "message", id: "msg_1", role: "assistant", status: "in_progress", content: [] } },
          { type: "response.output_text.delta", item_id: "msg_1", output_index: 0, content_index: 0, delta: "ok", logprobs: [] },
          { type: "response.output_item.done", output_index: 0, item: { type: "message", id: "msg_1", role: "assistant", status: "completed", content: [{ type: "output_text", text: "ok", annotations: [], logprobs: [] }] } },
          { type: "response.completed", response: { incomplete_details: null, usage: { input_tokens: 1, input_tokens_details: { cached_tokens: 0 }, output_tokens: 1, output_tokens_details: { reasoning_tokens: 0 } }, service_tier: "default" } },
        ]
      : [
          { id: "chatcmpl_1", object: "chat.completion.chunk", created: 1, model: "scripted", choices: [{ index: 0, delta: { role: "assistant", content: "ok" }, finish_reason: null }] },
          { id: "chatcmpl_1", object: "chat.completion.chunk", created: 1, model: "scripted", choices: [{ index: 0, delta: {}, finish_reason: "stop" }], usage: { prompt_tokens: 1, completion_tokens: 1, total_tokens: 2 } },
        ];
  return `${frames.map((frame) => `data: ${JSON.stringify(frame)}\n\n`).join("")}${url.pathname.endsWith("/messages") || url.pathname.endsWith("/responses") ? "" : "data: [DONE]\n\n"}`;
}

export function gateway(store: GatewayCredentialStore, fetch: FetchFunction, masterKeyHex = MasterKeyHex): ProviderGatewayServiceShell {
  return new ProviderGatewayServiceShell({
    authenticator: {
      authenticate: async () => ({ ok: true, serviceAccount: { namespace: "tetral-agent-runtime", name: "agent-runtime", podUid: "pod_credentials" } }),
    },
    runtimeBindingTokenVerifier: { verify: () => true },
    ready: () => true,
    logger: { info: () => undefined, error: () => undefined },
    providerStreamer: new ProviderClientRegistry({ fetch }),
    credentialResolver: new ProviderCredentialResolver({
      store,
      platformPool: new CachedPlatformCredentialPool({ store, masterKeyHex, poolOptions: { random: () => 0 } }),
      masterKeyHex,
    }),
  });
}

export function modelRequest(sessionId: string, providerId: Provider, reviewer = false, workspaceId = "wksp_1"): ProviderRequest {
  return validProviderRequest({
    workspaceId,
    requestId: `req_${sessionId}_${providerId}${reviewer ? "_reviewer" : ""}`,
    modelRequestId: `mreq_${sessionId}_${providerId}${reviewer ? "_reviewer" : ""}`,
    sessionId,
    model: { providerId, modelId: lineupModel[providerId], variant: "" },
    tools: [],
    attachments: [],
    ...(reviewer
      ? {
          requestKind: ProviderRequestKind.PROVIDER_REQUEST_KIND_APPROVAL_REVIEWER,
          threadRole: ProviderThreadRole.PROVIDER_THREAD_ROLE_APPROVAL_REVIEWER,
          threadVisibility: ProviderThreadVisibility.PROVIDER_THREAD_VISIBILITY_INTERNAL,
          outputSchemaJson: JSON.stringify({ type: "object", properties: { outcome: { type: "string" } }, required: ["outcome"], additionalProperties: false }),
        }
      : {}),
  });
}

export async function answer(service: ProviderGatewayServiceShell, request: ProviderRequest): Promise<{ readonly finished: boolean; readonly error: ProviderStreamEvent["providerError"] }> {
  const metadata = new Metadata();
  metadata.set("authorization", "bearer request-token");
  const events: ProviderStreamEvent[] = [];
  for await (const event of service.streamProviderRequest(request, metadata)) {
    events.push(event);
  }
  return { finished: events.some((event) => event.finish !== undefined), error: events.find((event) => event.providerError !== undefined)?.providerError };
}

