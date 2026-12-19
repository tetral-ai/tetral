import { describe, expect, test } from "bun:test";
import {
  ProviderRequestKind,
  ProviderContextRole,
  SystemCacheHint,
  SystemSegmentKind,
} from "@tetral/gateway-protocol/src/gen/tetral/provider_gateway/v1/provider_gateway.js";
import type { ProviderRequest, ProviderContextEntry } from "@tetral/gateway-protocol/src/gen/tetral/provider_gateway/v1/provider_gateway.js";
import { lowerProviderRequest, remapOpenAICompatibleMessageMetadataForSDK, type ResolvedRequestMedia } from "../../src/request.js";
import { ZaiGLM54Rules } from "../../src/rules/zai.js";

describe("zai GLM request lowering", () => {
  test("zai-media-lowering sends an image at its place and a PDF at the PDF's place", () => {
    expect(ZaiGLM54Rules.supportedMedia).toEqual({
      exactMimes: ["application/pdf"],
      mimePrefixes: ["image/"],
    });

    const lowered = lowerZaiRequest(zaiRequest({
      context: [{
        role: ProviderContextRole.PROVIDER_CONTEXT_ROLE_USER,
        content: [
          { text: { text: "before" } },
          { media: { attachmentRef: "att_image", mime: "image/png" } },
          { text: { text: "between" } },
          { media: { attachmentRef: "att_pdf", mime: "application/pdf" } },
          { text: { text: "after" } },
        ],
      }],
    }), {
      resolvedMedia: [
        { kind: "image", mediaType: "image/png", data: new Uint8Array([1, 2]) },
        { kind: "pdf", data: new Uint8Array([3, 4]) },
      ],
    });
    expect(lowered.messages.at(-1)).toEqual({
      role: "user",
      content: [
        { type: "text", text: "before" },
        { type: "image", image: new Uint8Array([1, 2]), mediaType: "image/png" },
        { type: "text", text: "between" },
        { type: "file", data: new Uint8Array([3, 4]), filename: "document.pdf", mediaType: "application/pdf" },
        { type: "text", text: "after" },
      ],
    });
  });

  test("zai-media-lowering sends a plain text document as its content", () => {
    const lowered = lowerZaiRequest(zaiRequest({
      context: [{
        role: ProviderContextRole.PROVIDER_CONTEXT_ROLE_USER,
        content: [{ media: { attachmentRef: "att_text", mime: "text/plain" } }],
      }],
    }), { resolvedMedia: [{ kind: "text", text: "hello" }] });

    expect(lowered.messages.at(-1)).toEqual({
      role: "user",
      content: [{ type: "text", text: "hello" }],
    });
  });

  test("zai-reasoning-remap lifts interleaved reasoning_content under the zai provider key", () => {
    const withReasoning = lowerZaiRequest(zaiRequest({
      context: [{
        role: ProviderContextRole.PROVIDER_CONTEXT_ROLE_ASSISTANT,
        content: [
          { reasoning: { text: "hidden thought", metadataJson: "{}" } },
          { text: { text: "visible answer" } },
        ],
      }],
    }));
    const withoutReasoning = lowerZaiRequest(zaiRequest({
      context: [{
        role: ProviderContextRole.PROVIDER_CONTEXT_ROLE_ASSISTANT,
        content: [{ text: { text: "visible answer" } }],
      }],
    }));

    expect(withReasoning.messages).toEqual([{
      role: "assistant",
      content: [{ type: "text", text: "visible answer" }],
      providerOptions: { zai: { reasoning_content: "hidden thought" } },
    }]);
    expect(withoutReasoning.messages).toEqual([{
      role: "assistant",
      content: [{ type: "text", text: "visible answer" }],
      providerOptions: { zai: { reasoning_content: "" } },
    }]);
  });

  test("zai-reasoning-remap remaps per-message reasoning metadata to openaiCompatible only at the SDK boundary", () => {
    const lowered = lowerZaiRequest(zaiRequest({
      model: { providerId: "zai", modelId: "glm-5.4", variant: "high" },
      context: [{
        role: ProviderContextRole.PROVIDER_CONTEXT_ROLE_ASSISTANT,
        content: [
          { reasoning: { text: "hidden thought", metadataJson: "{}" } },
          { text: { text: "visible answer" } },
        ],
      }],
    }));
    const sdkMessages = remapOpenAICompatibleMessageMetadataForSDK(lowered.messages, ZaiGLM54Rules);

    expect(lowered.messages[0]).toEqual({
      role: "assistant",
      content: [{ type: "text", text: "visible answer" }],
      providerOptions: { zai: { reasoning_content: "hidden thought" } },
    });
    expect(sdkMessages[0]).toEqual({
      role: "assistant",
      content: [{ type: "text", text: "visible answer" }],
      providerOptions: { openaiCompatible: { reasoning_content: "hidden thought" } },
    });
    expect(lowered.options.providerOptions).toEqual({
      zai: {
        thinking: { type: "enabled", clear_thinking: false },
        reasoningEffort: "high",
      },
    });
  });

  test("zai-thinking-mode enables GLM thinking with clear_thinking false", () => {
    const lowered = lowerZaiRequest(zaiRequest());

    expect(lowered.options.providerOptions).toEqual({
      zai: {
        thinking: { type: "enabled", clear_thinking: false },
        reasoningEffort: "max",
      },
    });
  });

  test("zai-effort-lowering routes low, high and max reasoningEffort variants through zai providerOptions", () => {
    for (const effort of ["low", "high", "max"] as const) {
      const lowered = lowerZaiRequest(zaiRequest({
        model: { providerId: "zai", modelId: "glm-5.4", variant: effort },
      }));
      expect(lowered.options.providerOptions.zai).toMatchObject({ reasoningEffort: effort });
    }
    const defaultVariant = lowerZaiRequest(zaiRequest());
    expect(defaultVariant.options.providerOptions.zai).toMatchObject({ reasoningEffort: "max" });
    expect(() => lowerZaiRequest(zaiRequest({
      model: { providerId: "zai", modelId: "glm-5.4", variant: "medium" },
    }))).toThrow("unsupported model variant");
  });

  test("zai-cache-absence emits no cache-control metadata and uses the zai providerOptions key", () => {
    const lowered = lowerZaiRequest(zaiRequest({
      system: [
        { kind: SystemSegmentKind.SYSTEM_SEGMENT_KIND_BASE, text: "stable one", cacheHint: SystemCacheHint.SYSTEM_CACHE_HINT_STABLE },
        { kind: SystemSegmentKind.SYSTEM_SEGMENT_KIND_AGENT, text: "stable two", cacheHint: SystemCacheHint.SYSTEM_CACHE_HINT_SESSION },
      ],
      context: [
        textMessage("first"),
        textMessage("second"),
      ],
    }));

    expect(JSON.stringify(lowered.messages)).not.toContain("cacheControl");
    expect(Object.keys(lowered.options.providerOptions)).toEqual(["zai"]);
  });

  test("zai-sampling-defaults omits temperature, top_p, and top_k sampling defaults", () => {
    const lowered = lowerZaiRequest(zaiRequest());

    expect(lowered.options.temperature).toBeUndefined();
    expect(lowered.options.topP).toBeUndefined();
    expect(lowered.options.topK).toBeUndefined();
  });

  test("zai-schema-passthrough passes GLM openai-compatible schemas through without provider surgery", () => {
    const inputSchema = { type: "object", properties: { path: { type: "string" } }, required: ["path"] };
    const lowered = lowerZaiRequest(zaiRequest({
      tools: [{
        name: "Read",
        description: "Read a file",
        function: {
          inputSchemaJson: JSON.stringify(inputSchema),
          outputSchemaJson: JSON.stringify({ type: "object", properties: { text: { type: "string" } } }),
        },
      }],
    }));

    expect(lowered.tools.Read).toEqual({
      description: "Read a file",
      inputSchema: { kind: "ai-sdk-json-schema", schema: inputSchema },
      outputSchema: { kind: "ai-sdk-json-schema", schema: { type: "object", properties: { text: { type: "string" } } } },
    });
  });

  test("zai-error-mapping leaves provider-specific error overrides empty beyond generic classification", () => {
    expect(ZaiGLM54Rules.providerSpecificErrorRules).toEqual([]);
  });

  test("zai-output-limit sends the catalog's documented model output limit when the request sets none", () => {
    const unset = lowerZaiRequest(zaiRequest({ limits: { maxOutputTokens: 0, timeoutMs: 30_000 } }), 131_072);

    expect(unset.options.maxOutputTokens).toBe(131_072);
  });
});

function lowerZaiRequest(
  request: ProviderRequest,
  options: number | { readonly modelOutputTokenLimit?: number; readonly resolvedMedia?: readonly ResolvedRequestMedia[] } = 128_000,
) {
  const normalized = typeof options === "number" ? { modelOutputTokenLimit: options } : options;
  return lowerProviderRequest(request, ZaiGLM54Rules, {
    modelOutputTokenLimit: normalized.modelOutputTokenLimit ?? 128_000,
    resolvedMedia: normalized.resolvedMedia,
  });
}

function zaiRequest(overrides: Partial<ProviderRequest> = {}): ProviderRequest {
  return {
    outputContractVersion: 2,
    modelRequestStartEventId: "evt_1000000000000001",
    threadRole: 1,
    threadVisibility: 1,
    requestId: "req_1",
    modelRequestId: "mreq_1",
    requestKind: ProviderRequestKind.PROVIDER_REQUEST_KIND_AGENT_PROVIDER_REQUEST,
    workspaceId: "wksp_1",
    sessionId: "sesn_1",
    sessionThreadId: "thrd_1",
    bindingId: "bind_1",
    bindingGeneration: 1,
    runtimeProcessId: "process-test",
    runtimeBindingToken: "rtbt_v1.test",
    model: { providerId: "zai", modelId: "glm-5.4", variant: "" },
    system: [],
    context: [textMessage("hello")],
    tools: [],
    limits: { maxOutputTokens: 2048, timeoutMs: 30_000 },
    ...overrides,
  };
}

function textMessage(text: string): ProviderContextEntry {
  return {
    role: ProviderContextRole.PROVIDER_CONTEXT_ROLE_USER,
    content: [{ text: { text } }],
  };
}
