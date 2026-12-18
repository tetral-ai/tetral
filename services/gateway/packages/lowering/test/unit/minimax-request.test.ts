import { describe, expect, test } from "bun:test";
import {
  ProviderRequestKind,
  ProviderContextRole,
  SystemCacheHint,
  SystemSegmentKind,
} from "@tetral/gateway-protocol/src/gen/tetral/provider_gateway/v1/provider_gateway.js";
import type { ProviderRequest, ProviderContextEntry } from "@tetral/gateway-protocol/src/gen/tetral/provider_gateway/v1/provider_gateway.js";
import { lowerProviderRequest, type ResolvedRequestMedia } from "../../src/request.js";
import { MinimaxM4Rules } from "../../src/rules/minimax.js";

describe("minimax MiniMax-M4 request lowering", () => {
  const ephemeralCacheControl = { providerOptions: { anthropic: { cacheControl: { type: "ephemeral" } } } };
  const mediaCases: ReadonlyArray<readonly [string, string, ResolvedRequestMedia, unknown]> = [
    ["image", "image/png", { kind: "image", mediaType: "image/png", data: new Uint8Array([1, 2, 3]) }, { type: "image", image: new Uint8Array([1, 2, 3]), mediaType: "image/png" }],
    ["PDF", "application/pdf", { kind: "text", text: "ERROR: media application/pdf is not supported by minimax/minimax-m4." }, { type: "text", text: "ERROR: media application/pdf is not supported by minimax/minimax-m4." }],
  ];

  test.each(mediaCases)("minimax-media-lowering places a %s at its place in the user turn", (_name, mime, resolved, expected) => {
    expect(MinimaxM4Rules.supportedMedia).toEqual({
      exactMimes: [],
      mimePrefixes: ["image/"],
    });

    const lowered = lowerMinimaxRequest(minimaxRequest({
      context: [{
        role: ProviderContextRole.PROVIDER_CONTEXT_ROLE_USER,
        content: [
          { text: { text: "before" } },
          { media: { attachmentRef: "att_media", mime } },
          { text: { text: "after" } },
        ],
      }],
    }), { resolvedMedia: [resolved] });

    expect(lowered.messages.at(-1)).toEqual({
      role: "user",
      content: [
        { type: "text", text: "before" },
        expect.objectContaining(expected as Record<string, unknown>),
        { type: "text", text: "after", ...ephemeralCacheControl },
      ],
    });
  });

  test("minimax-media-lowering sends a plain text document as its content", () => {
    const lowered = lowerMinimaxRequest(minimaxRequest({
      context: [{
        role: ProviderContextRole.PROVIDER_CONTEXT_ROLE_USER,
        content: [{ media: { attachmentRef: "att_text", mime: "text/plain" } }],
      }],
    }), { resolvedMedia: [{ kind: "text", text: "hello" }] });

    expect(lowered.messages.at(-1)).toEqual({
      role: "user",
      content: [{ type: "text", text: "hello", ...ephemeralCacheControl }],
    });
  });

  test("minimax-reasoning-metadata replays a signed thinking block unchanged and keeps an unsigned thought as text", () => {
    const signed = lowerMinimaxRequest(minimaxRequest({
      context: [{
        role: ProviderContextRole.PROVIDER_CONTEXT_ROLE_ASSISTANT,
        content: [
          { reasoning: { text: "hidden thought", metadataJson: JSON.stringify({ anthropic: { signature: "sig_1" } }) } },
          { text: { text: "visible answer" } },
        ],
      }],
    }));
    const unsigned = lowerMinimaxRequest(minimaxRequest({
      context: [{
        role: ProviderContextRole.PROVIDER_CONTEXT_ROLE_ASSISTANT,
        content: [
          { reasoning: { text: "unsigned thought", metadataJson: "{}" } },
          { text: { text: "visible answer" } },
        ],
      }],
    }));

    expect(signed.messages[0]).toEqual({
      role: "assistant",
      content: [
        { type: "reasoning", text: "hidden thought", providerMetadata: { anthropic: { signature: "sig_1" } } },
        { type: "text", text: "visible answer", ...ephemeralCacheControl },
      ],
    });
    expect(unsigned.messages[0]).toMatchObject({
      role: "assistant",
      content: [
        { type: "text", text: "unsigned thought" },
        { type: "text", text: "visible answer" },
      ],
    });
  });

  test("minimax-tool-id-scrubbing turns a tool call id into the Anthropic spelling and keeps call and result paired", () => {
    const lowered = lowerMinimaxRequest(minimaxRequest({
      context: [{
        role: ProviderContextRole.PROVIDER_CONTEXT_ROLE_ASSISTANT,
        content: [
          { toolCall: {
            modelToolCallId: "call:with/slashes and spaces",
            name: "Read",
            inputJson: JSON.stringify({ path: "/tmp/a" }),
          } },
          { toolResult: {
            modelToolCallId: "call:with/slashes and spaces",
            isError: false,
            text: JSON.stringify({ text: "ok" }),
            parts: [],
          } },
        ],
      }],
    }));

    expect(lowered.messages[0]).toMatchObject({
      role: "assistant",
      content: [{ type: "tool-call", toolCallId: "call_with_slashes_and_spaces" }],
    });
    expect(lowered.messages[1]).toMatchObject({
      role: "tool",
      content: [{ type: "tool-result", toolCallId: "call_with_slashes_and_spaces" }],
    });
  });

  test("minimax-cache-placement places transient cache markers on the first two system turns and the last two content turns", () => {
    const lowered = lowerMinimaxRequest(minimaxRequest({
      system: [
        { kind: SystemSegmentKind.SYSTEM_SEGMENT_KIND_BASE, text: "stable one", cacheHint: SystemCacheHint.SYSTEM_CACHE_HINT_STABLE },
        { kind: SystemSegmentKind.SYSTEM_SEGMENT_KIND_AGENT, text: "stable two", cacheHint: SystemCacheHint.SYSTEM_CACHE_HINT_SESSION },
        { kind: SystemSegmentKind.SYSTEM_SEGMENT_KIND_TOOL_GUIDANCE, text: "stable three", cacheHint: SystemCacheHint.SYSTEM_CACHE_HINT_STABLE },
      ],
      context: [
        textMessage("first"),
        textMessage("second"),
        multipartUserMessage(["third-a", "third-b"]),
      ],
    }));

    expect(contentCacheControlType(lowered.messages[0])).toBe("ephemeral");
    expect(contentCacheControlType(lowered.messages[1])).toBe("ephemeral");
    expect(contentCacheControlType(lowered.messages[2])).toBeUndefined();
    expect(messageCacheControlType(lowered.messages[0])).toBeUndefined();
    expect(messageCacheControlType(lowered.messages[1])).toBeUndefined();
    expect(contentCacheControlType(lowered.messages[3])).toBeUndefined();
    expect(contentCacheControlType(lowered.messages[4])).toBe("ephemeral");
    expect(contentCacheControlType(lowered.messages[5])).toBe("ephemeral");
    expect(firstContentCacheControlType(lowered.messages[5])).toBeUndefined();
  });

  const effortCases: ReadonlyArray<readonly [string, string]> = [
    ["low", "low"],
    ["medium", "medium"],
    ["high", "high"],
    ["xhigh", "xhigh"],
    ["max", "max"],
    ["", "max"],
  ];

  test.each(effortCases)("minimax-effort-lowering sends the %s variant as output_config effort %s", (variant, effort) => {
    const lowered = lowerMinimaxRequest(minimaxRequest({
      model: { providerId: "minimax", modelId: "minimax-m4", variant },
    }));

    expect(lowered.options.providerOptions).toEqual({
      anthropic: {
        thinking: { type: "adaptive" },
        effort,
        sendReasoning: true,
        toolStreaming: false,
      },
    });
  });

  test.each(["minimal", "none"])("minimax-effort-lowering refuses the unsupported %s variant", (variant) => {
    expect(() => lowerMinimaxRequest(minimaxRequest({
      model: { providerId: "minimax", modelId: "minimax-m4", variant },
    }))).toThrow("unsupported model variant");
  });

  test("minimax-adaptive-thinking always asks for adaptive thinking and never for a disabling type", () => {
    const lowered = lowerMinimaxRequest(minimaxRequest());

    expect(lowered.options.providerOptions.anthropic).toMatchObject({ thinking: { type: "adaptive" } });
    expect(JSON.stringify(lowered.options.providerOptions)).not.toContain("disabled");
    expect(JSON.stringify(lowered.options.providerOptions.anthropic)).not.toContain("display");
  });

  test("minimax-tool-streaming-absence turns eager tool streaming off so the SDK sends no beta header", () => {
    const lowered = lowerMinimaxRequest(minimaxRequest());

    expect(lowered.options.providerOptions.anthropic).toMatchObject({ toolStreaming: false });
    expect(lowered.options.headers).toEqual({});
  });

  test("minimax-sampling-defaults omits temperature, top_p, and top_k sampling values", () => {
    const lowered = lowerMinimaxRequest(minimaxRequest());

    expect(lowered.options.temperature).toBeUndefined();
    expect(lowered.options.topP).toBeUndefined();
    expect(lowered.options.topK).toBeUndefined();
  });

  test("minimax-schema-passthrough passes tool schemas through unchanged", () => {
    const inputSchema = { type: "object", properties: { path: { type: "string" } }, required: ["path"] };
    const outputSchema = { type: "object", properties: { text: { type: "string" } } };
    const lowered = lowerMinimaxRequest(minimaxRequest({
      tools: [{
        name: "Read",
        description: "Read a file",
        function: {
          inputSchemaJson: JSON.stringify(inputSchema),
          outputSchemaJson: JSON.stringify(outputSchema),
        },
      }],
    }));

    expect(lowered.tools.Read).toEqual({
      description: "Read a file",
      inputSchema: { kind: "ai-sdk-json-schema", schema: inputSchema },
      outputSchema: { kind: "ai-sdk-json-schema", schema: outputSchema },
    });
  });

  test("minimax-schema-passthrough refuses a required structured output on a model without structured output", () => {
    expect(MinimaxM4Rules.structuredOutputStrategy).toBe("unsupported");
    expect(() => lowerMinimaxRequest(minimaxRequest({
      requestKind: ProviderRequestKind.PROVIDER_REQUEST_KIND_APPROVAL_REVIEWER,
      outputSchemaJson: JSON.stringify({ type: "object", properties: { text: { type: "string" } } }),
    }))).toThrow("does not support the required structured output");
  });

  test("minimax-error-mapping leaves provider-specific error overrides empty beyond generic classification", () => {
    expect(MinimaxM4Rules.providerSpecificErrorRules).toEqual([]);
  });

  const capCases: ReadonlyArray<readonly [string, number, number]> = [
    ["a larger request cap", 300_000, 262_144],
    ["an unset cap", 0, 262_144],
    ["a smaller request cap", 4_096, 4_096],
  ];

  test.each(capCases)("minimax-output-cap %s is clamped to the catalog's 262144 output limit", (_name, requested, expected) => {
    const lowered = lowerMinimaxRequest(minimaxRequest({
      limits: { maxOutputTokens: requested, timeoutMs: 30_000 },
    }));
    expect(lowered.options.maxOutputTokens).toBe(expected);
  });
});

function lowerMinimaxRequest(
  request: ProviderRequest,
  options: number | { readonly modelOutputTokenLimit?: number; readonly resolvedMedia?: readonly ResolvedRequestMedia[] } = 262_144,
) {
  const normalized = typeof options === "number" ? { modelOutputTokenLimit: options } : options;
  return lowerProviderRequest(request, MinimaxM4Rules, {
    modelOutputTokenLimit: normalized.modelOutputTokenLimit ?? 262_144,
    resolvedMedia: normalized.resolvedMedia,
  });
}

function minimaxRequest(overrides: Partial<ProviderRequest> = {}): ProviderRequest {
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
    model: { providerId: "minimax", modelId: "minimax-m4", variant: "" },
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

function multipartUserMessage(texts: readonly string[]): ProviderContextEntry {
  return {
    role: ProviderContextRole.PROVIDER_CONTEXT_ROLE_USER,
    content: texts.map((text) => ({ text: { text } })),
  };
}

function messageCacheControlType(message: unknown): unknown {
  return (((message as { providerOptions?: { anthropic?: { cacheControl?: { type?: unknown } } } }).providerOptions?.anthropic?.cacheControl)?.type);
}

function contentCacheControlType(message: unknown): unknown {
  const content = (message as { content?: readonly unknown[] }).content;
  const last = content?.[content.length - 1];
  return (((last as { providerOptions?: { anthropic?: { cacheControl?: { type?: unknown } } } } | undefined)?.providerOptions?.anthropic?.cacheControl)?.type);
}

function firstContentCacheControlType(message: unknown): unknown {
  const first = (message as { content?: readonly unknown[] }).content?.[0];
  return (((first as { providerOptions?: { anthropic?: { cacheControl?: { type?: unknown } } } } | undefined)?.providerOptions?.anthropic?.cacheControl)?.type);
}
