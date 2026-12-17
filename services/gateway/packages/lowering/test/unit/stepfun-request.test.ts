import { describe, expect, test } from "bun:test";
import {
  ProviderRequestKind,
  ProviderContextRole,
  SystemCacheHint,
  SystemSegmentKind,
} from "@tetral/gateway-protocol/src/gen/tetral/provider_gateway/v1/provider_gateway.js";
import type { ProviderRequest, ProviderContextEntry } from "@tetral/gateway-protocol/src/gen/tetral/provider_gateway/v1/provider_gateway.js";
import { lowerProviderRequest, remapOpenAICompatibleMessageMetadataForSDK, type ResolvedRequestMedia } from "../../src/request.js";
import { StepFunStep5Rules } from "../../src/rules/stepfun.js";

describe("stepfun step-5 request lowering", () => {
  test("stepfun-media-lowering sends an image at its place and the text that stands for a PDF at the PDF's place", () => {
    expect(StepFunStep5Rules.supportedMedia).toEqual({
      exactMimes: [],
      mimePrefixes: ["image/"],
    });

    const lowered = lowerStepFunRequest(stepFunRequest({
      context: [{
        role: ProviderContextRole.PROVIDER_CONTEXT_ROLE_USER,
        content: [
          { media: { attachmentRef: "att_pdf", mime: "application/pdf" } },
          { text: { text: "between" } },
          { media: { attachmentRef: "att_image", mime: "image/png" } },
        ],
      }],
    }), {
      resolvedMedia: [
        { kind: "text", text: "ERROR: media application/pdf is not supported by stepfun/step-5." },
        { kind: "image", mediaType: "image/png", data: new Uint8Array([1, 2]) },
      ],
    });

    expect(lowered.messages.at(-1)).toEqual({
      role: "user",
      content: [
        { type: "text", text: "ERROR: media application/pdf is not supported by stepfun/step-5." },
        { type: "text", text: "between" },
        { type: "image", image: new Uint8Array([1, 2]), mediaType: "image/png" },
      ],
    });
  });

  test("stepfun-reasoning-remap lifts interleaved reasoning_content under the stepfun provider key", () => {
    const withReasoning = lowerStepFunRequest(stepFunRequest({
      context: [{
        role: ProviderContextRole.PROVIDER_CONTEXT_ROLE_ASSISTANT,
        content: [
          { reasoning: { text: "hidden thought", metadataJson: "{}" } },
          { text: { text: "visible answer" } },
        ],
      }],
    }));
    const withoutReasoning = lowerStepFunRequest(stepFunRequest({
      context: [{
        role: ProviderContextRole.PROVIDER_CONTEXT_ROLE_ASSISTANT,
        content: [{ text: { text: "visible answer" } }],
      }],
    }));

    expect(withReasoning.messages).toEqual([{
      role: "assistant",
      content: [{ type: "text", text: "visible answer" }],
      providerOptions: { stepfun: { reasoning_content: "hidden thought" } },
    }]);
    expect(withoutReasoning.messages).toEqual([{
      role: "assistant",
      content: [{ type: "text", text: "visible answer" }],
      providerOptions: { stepfun: { reasoning_content: "" } },
    }]);
  });

  test("stepfun-reasoning-remap remaps per-message reasoning metadata to openaiCompatible only at the SDK boundary", () => {
    const lowered = lowerStepFunRequest(stepFunRequest({
      model: { providerId: "stepfun", modelId: "step-5", variant: "medium" },
      context: [{
        role: ProviderContextRole.PROVIDER_CONTEXT_ROLE_ASSISTANT,
        content: [
          { reasoning: { text: "hidden thought", metadataJson: "{}" } },
          { text: { text: "visible answer" } },
        ],
      }],
    }));
    const sdkMessages = remapOpenAICompatibleMessageMetadataForSDK(lowered.messages, StepFunStep5Rules);

    expect(sdkMessages[0]).toEqual({
      role: "assistant",
      content: [{ type: "text", text: "visible answer" }],
      providerOptions: { openaiCompatible: { reasoning_content: "hidden thought" } },
    });
    expect(lowered.options.providerOptions).toEqual({
      stepfun: { reasoningEffort: "medium" },
    });
  });

  test("stepfun-effort-lowering routes low, medium, high, xhigh and max reasoningEffort variants through stepfun providerOptions", () => {
    for (const effort of ["low", "medium", "high", "xhigh", "max"] as const) {
      const lowered = lowerStepFunRequest(stepFunRequest({
        model: { providerId: "stepfun", modelId: "step-5", variant: effort },
      }));
      expect(lowered.options.providerOptions.stepfun).toMatchObject({ reasoningEffort: effort });
    }
    const defaultVariant = lowerStepFunRequest(stepFunRequest());
    expect(defaultVariant.options.providerOptions.stepfun).toMatchObject({ reasoningEffort: "high" });
    expect(() => lowerStepFunRequest(stepFunRequest({
      model: { providerId: "stepfun", modelId: "step-5", variant: "minimal" },
    }))).toThrow("unsupported model variant");
  });

  test("stepfun-cache-absence emits no cache-control metadata and uses the stepfun providerOptions key", () => {
    const lowered = lowerStepFunRequest(stepFunRequest({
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
    expect(Object.keys(lowered.options.providerOptions)).toEqual(["stepfun"]);
  });

  test("stepfun-sampling-defaults omits temperature, top_p, and top_k sampling defaults", () => {
    const lowered = lowerStepFunRequest(stepFunRequest());

    expect(lowered.options.temperature).toBeUndefined();
    expect(lowered.options.topP).toBeUndefined();
    expect(lowered.options.topK).toBeUndefined();
  });

  test("stepfun-schema-passthrough passes schemas through and selects native JSON schema structured output", () => {
    const inputSchema = { type: "object", properties: { path: { type: "string" } }, required: ["path"] };
    const outputSchema = { type: "object", properties: { text: { type: "string" } } };
    const lowered = lowerStepFunRequest(stepFunRequest({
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

    const reviewer = lowerStepFunRequest(stepFunRequest({
      requestKind: ProviderRequestKind.PROVIDER_REQUEST_KIND_APPROVAL_REVIEWER,
      outputSchemaJson: JSON.stringify(outputSchema),
    }));
    expect(StepFunStep5Rules.structuredOutputStrategy).toBe("native_json_schema");
    expect(reviewer.structuredOutput).toEqual({
      strategy: "native_json_schema",
      schema: { kind: "ai-sdk-json-schema", schema: outputSchema },
    });
  });

  test("stepfun-error-mapping leaves provider-specific error overrides empty beyond generic classification", () => {
    expect(StepFunStep5Rules.providerSpecificErrorRules).toEqual([]);
  });

  test("stepfun-output-cap clamps to the catalog's 64K output limit and defaults to it when unset", () => {
    const clamped = lowerStepFunRequest(stepFunRequest({ limits: { maxOutputTokens: 100_000, timeoutMs: 30_000 } }), 65_536);
    const unset = lowerStepFunRequest(stepFunRequest({ limits: { maxOutputTokens: 0, timeoutMs: 30_000 } }), 65_536);

    expect(clamped.options.maxOutputTokens).toBe(65_536);
    expect(unset.options.maxOutputTokens).toBe(65_536);
  });
});

function lowerStepFunRequest(
  request: ProviderRequest,
  options: number | { readonly modelOutputTokenLimit?: number; readonly resolvedMedia?: readonly ResolvedRequestMedia[] } = 65_536,
) {
  const normalized = typeof options === "number" ? { modelOutputTokenLimit: options } : options;
  return lowerProviderRequest(request, StepFunStep5Rules, {
    modelOutputTokenLimit: normalized.modelOutputTokenLimit ?? 65_536,
    resolvedMedia: normalized.resolvedMedia,
  });
}

function stepFunRequest(overrides: Partial<ProviderRequest> = {}): ProviderRequest {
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
    model: { providerId: "stepfun", modelId: "step-5", variant: "" },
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
