import { describe, expect, test } from "bun:test";
import { readFile } from "node:fs/promises";
import {
  ProviderRequestKind,
  ProviderContextRole,
  SystemCacheHint,
  SystemSegmentKind,
} from "@tetral/gateway-protocol/src/gen/tetral/provider_gateway/v1/provider_gateway.js";
import type { ProviderContextItem, ProviderRequest } from "@tetral/gateway-protocol/src/gen/tetral/provider_gateway/v1/provider_gateway.js";
import { lowerProviderRequest, type ResolvedRequestMedia } from "../../src/request.js";
import { classifyProviderStreamError, ProviderRequestLoweringError } from "../../src/errors.js";
import { AnthropicOpus55Rules } from "../../src/rules/anthropic.js";

const approvalReviewerOutputSchemaJson = await readFile(
  new URL("../../../../../agent-runtime/assets/approval-reviewer-output-schema.json", import.meta.url),
  "utf8",
);

describe("anthropic request lowering", () => {

  test("classifies an unpaired Tool Result as a non-retryable lowering error", () => {
    let caught: unknown;
    try {
      lowerAnthropicRequest(anthropicRequest({
        context: [{
          role: ProviderContextRole.PROVIDER_CONTEXT_ROLE_ASSISTANT,
          content: [{
            toolResult: {
              modelToolCallId: "call_missing",
              isError: true,
              text: "missing",
              parts: [],
            },
          }],
        }],
      }));
    } catch (error) {
      caught = error;
    }
    expect(caught).toBeInstanceOf(ProviderRequestLoweringError);
    expect(classifyProviderStreamError(caught)).toMatchObject({
      code: "provider_request_invalid",
      retryable: false,
      fatal: true,
      statusCode: 400,
    });
  });

	const invalidToolContexts: Array<{
		readonly name: string;
		readonly content: ProviderContextItem[];
		readonly message: string;
	}> = [
		{
			name: "duplicate Tool Call identity",
			content: [
				{ toolCall: { modelToolCallId: "call_duplicate", name: "Read", inputJson: "{}" } },
				{ toolCall: { modelToolCallId: "call_duplicate", name: "Read", inputJson: "{}" } },
			],
			message: "Provider Tool Call identity is duplicated.",
		},
		{
			name: "duplicate Tool Result",
			content: [
				{ toolCall: { modelToolCallId: "call_result", name: "Read", inputJson: "{}" } },
				{ toolResult: { modelToolCallId: "call_result", isError: false, text: "{}", parts: [] } },
				{ toolResult: { modelToolCallId: "call_result", isError: false, text: "{}", parts: [] } },
			],
			message: "Provider Tool Result does not pair with exactly one prior Tool Call.",
		},
		{
			name: "a Tool Result with a text and parts",
			content: [
				{ toolCall: { modelToolCallId: "call_outcomes", name: "Read", inputJson: "{}" } },
				{ toolResult: { modelToolCallId: "call_outcomes", isError: false, text: "{}", parts: [{ text: "more", media: undefined }] } },
			],
			message: "Provider Tool Result must hold one text or a list of parts.",
		},
		{
			name: "a Tool Result with no output",
			content: [
				{ toolCall: { modelToolCallId: "call_outcomes", name: "Read", inputJson: "{}" } },
				{ toolResult: { modelToolCallId: "call_outcomes", isError: false, text: undefined, parts: [] } },
			],
			message: "Provider Tool Result must hold one text or a list of parts.",
		},
		{
			name: "a Tool Result part with no value",
			content: [
				{ toolCall: { modelToolCallId: "call_outcomes", name: "Read", inputJson: "{}" } },
				{ toolResult: { modelToolCallId: "call_outcomes", isError: false, text: undefined, parts: [{ text: undefined, media: undefined }] } },
			],
			message: "Provider Tool Result part must hold one text or one media reference.",
		},
	];
	for (const scenario of invalidToolContexts) {
		test(`rejects ${scenario.name} through the typed lowering boundary`, () => {
			expect(() => lowerAnthropicRequest(anthropicRequest({
				context: [{
					role: ProviderContextRole.PROVIDER_CONTEXT_ROLE_ASSISTANT,
					content: scenario.content,
				}],
			}))).toThrow(scenario.message);
		});
	}
  test("rejects a tool declaration that holds no function", () => {
    expect(() => lowerAnthropicRequest(anthropicRequest({
      tools: [{
        name: "apply_patch",
        description: "Apply a patch",
        function: undefined,
      }],
    }))).toThrow("tool declaration holds no function");
  });

  test("anthropic-content-normalization drops empty text and unsigned empty reasoning while preserving only declared signed reasoning", () => {
    const lowered = lowerAnthropicRequest(anthropicRequest({
      context: [
        {
          role: ProviderContextRole.PROVIDER_CONTEXT_ROLE_ASSISTANT,
          content: [
            { text: { text: "" } },
            { reasoning: { text: "", metadataJson: "{}" } },
            { reasoning: { text: "", metadataJson: JSON.stringify({ anthropic: {} }) } },
            { reasoning: { text: "", metadataJson: JSON.stringify({ anthropic: { signature: "sig_1" } }) } },
          ],
        },
        {
          role: ProviderContextRole.PROVIDER_CONTEXT_ROLE_ASSISTANT,
          content: [{ text: { text: "" } }],
        },
      ],
    }));

    const assistant = lowered.messages.find((message) => message.role === "assistant");
    expect(assistant).toMatchObject({
      role: "assistant",
      content: [
        { type: "reasoning", text: "", providerMetadata: { anthropic: { signature: "sig_1" } } },
      ],
    });
    expect(lowered.messages).toHaveLength(2);
  });

  test("signed reasoning-only history emits no invented Assistant text", () => {
    const lowered = lowerAnthropicRequest(anthropicRequest({
      context: [{
        role: ProviderContextRole.PROVIDER_CONTEXT_ROLE_ASSISTANT,
        content: [{ reasoning: { text: "thinking", metadataJson: JSON.stringify({ anthropic: { signature: "sig_1" } }) } }],
      }],
    }));

    expect(lowered.messages.find((message) => message.role === "assistant")).toMatchObject({
      role: "assistant",
      content: [
        { type: "reasoning", text: "thinking", providerMetadata: { anthropic: { signature: "sig_1" } } },
      ],
    });
  });

  test("anthropic-tool-id-scrubbing scrubs claude tool call ids to Anthropic's accepted character set", () => {
    const lowered = lowerAnthropicRequest(anthropicRequest({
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

    expect(lowered.messages[1]).toMatchObject({
      role: "assistant",
      content: [{ type: "tool-call", toolCallId: "call_with_slashes_and_spaces" }],
    });
    expect(lowered.messages[2]).toMatchObject({
      role: "tool",
      content: [{ type: "tool-result", toolCallId: "call_with_slashes_and_spaces" }],
    });
  });

  test("keeps one ordered assistant envelope and assigns collision-free scrubbed Tool ids", () => {
    const reasoningMetadata = JSON.stringify({ anthropic: { signature: "sig_collision" } });
    const lowered = lowerAnthropicRequest(anthropicRequest({
      context: [{
        role: ProviderContextRole.PROVIDER_CONTEXT_ROLE_ASSISTANT,
        content: [
          { text: { text: "before" } },
          { toolCall: { modelToolCallId: "call:a", name: "Alpha", inputJson: "{}" } },
          { reasoning: { text: "thinking", metadataJson: reasoningMetadata } },
          { toolCall: { modelToolCallId: "call/a", name: "Beta", inputJson: "{}" } },
          { text: { text: "after" } },
          { toolResult: {
            modelToolCallId: "call:a",
            isError: false,
            text: "alpha",
            parts: [],
          } },
          { toolResult: {
            modelToolCallId: "call/a",
            isError: false,
            text: "beta",
            parts: [],
          } },
        ],
      }],
    }));

    expect(lowered.messages.slice(1)).toMatchObject([
      {
        role: "assistant",
        content: [
          { type: "text", text: "before" },
          { type: "tool-call", toolCallId: "call_a", toolName: "Alpha", input: {} },
          { type: "reasoning", text: "thinking", providerMetadata: JSON.parse(reasoningMetadata) },
          { type: "tool-call", toolCallId: "call_a_2", toolName: "Beta", input: {} },
          { type: "text", text: "after" },
        ],
      },
      {
        role: "tool",
        content: [
          { type: "tool-result", toolCallId: "call_a", toolName: "Alpha", output: { type: "text", value: "alpha" } },
          { type: "tool-result", toolCallId: "call_a_2", toolName: "Beta", output: { type: "text", value: "beta" } },
        ],
      },
    ]);
  });

  test("anthropic-media-lowering sends an image, a PDF and a plain text document at their places in the user message", () => {
    expect(AnthropicOpus55Rules.supportedMedia).toEqual({
      exactMimes: ["application/pdf"],
      mimePrefixes: ["image/"],
    });
    const lowered = lowerAnthropicRequest(anthropicRequest({
      context: [{
        role: ProviderContextRole.PROVIDER_CONTEXT_ROLE_USER,
        content: [
          { text: { text: "before" } },
          { media: { attachmentRef: "att_image", mime: "image/png" } },
          { text: { text: "between" } },
          { media: { attachmentRef: "att_pdf", mime: "application/pdf" } },
          { media: { attachmentRef: "att_text", mime: "text/plain" } },
          { text: { text: "after" } },
        ],
      }],
    }), {
      resolvedMedia: [
        { kind: "image", mediaType: "image/png", data: new Uint8Array([1, 2]) },
        { kind: "pdf", data: new Uint8Array([3, 4]) },
        { kind: "text", text: "hello" },
      ],
    });

    expect(lowered.messages.at(-1)).toEqual({
      role: "user",
      content: [
        { type: "text", text: "before" },
        { type: "image", image: new Uint8Array([1, 2]), mediaType: "image/png" },
        { type: "text", text: "between" },
        { type: "file", data: new Uint8Array([3, 4]), filename: "document.pdf", mediaType: "application/pdf" },
        { type: "text", text: "hello" },
        { type: "text", text: "after" },
      ],
      providerOptions: { anthropic: { cacheControl: { type: "ephemeral" } } },
    });
  });

  test("anthropic-cache-placement places cache control at message level on first system and last non-system messages", () => {
    const lowered = lowerAnthropicRequest(anthropicRequest({
      system: [
        { kind: SystemSegmentKind.SYSTEM_SEGMENT_KIND_BASE, text: "stable one", cacheHint: SystemCacheHint.SYSTEM_CACHE_HINT_STABLE },
        { kind: SystemSegmentKind.SYSTEM_SEGMENT_KIND_AGENT, text: "stable two", cacheHint: SystemCacheHint.SYSTEM_CACHE_HINT_SESSION },
        { kind: SystemSegmentKind.SYSTEM_SEGMENT_KIND_TOOL_GUIDANCE, text: "stable three", cacheHint: SystemCacheHint.SYSTEM_CACHE_HINT_STABLE },
      ],
      context: [
        textMessage("first"),
        textMessage("second"),
        textMessage("third"),
      ],
    }));

    expect(cacheControlType(lowered.messages[0])).toBe("ephemeral");
    expect(cacheControlType(lowered.messages[1])).toBe("ephemeral");
    expect(cacheControlType(lowered.messages[2])).toBeUndefined();
    expect(cacheControlType(lowered.messages[3])).toBeUndefined();
    expect(cacheControlType(lowered.messages[4])).toBe("ephemeral");
    expect(cacheControlType(lowered.messages[5])).toBe("ephemeral");
  });

  test("anthropic-adaptive-thinking emits adaptive summarized thinking with the ModelRef effort variant", () => {
    const lowered = lowerAnthropicRequest(anthropicRequest({ model: { providerId: "anthropic", modelId: "claude-opus-5-5", variant: "xhigh" } }));

    expect(lowered.options.providerOptions).toEqual({
      anthropic: {
        thinking: { type: "adaptive", display: "summarized" },
        sendReasoning: true,
        effort: "xhigh",
      },
    });
    const defaultEffort = lowerAnthropicRequest(anthropicRequest({ model: { providerId: "anthropic", modelId: "claude-opus-5-5", variant: "" } }));
    expect(defaultEffort.options.providerOptions).toEqual({
      anthropic: {
        thinking: { type: "adaptive", display: "summarized" },
        sendReasoning: true,
        effort: "medium",
      },
    });
    expect(() => lowerAnthropicRequest(anthropicRequest({ model: { providerId: "anthropic", modelId: "claude-opus-5-5", variant: "standard" } }))).toThrow("unsupported model variant");
    expect(() => lowerAnthropicRequest(anthropicRequest({ model: { providerId: "anthropic", modelId: "claude-opus-5-5", variant: "fast" } }))).toThrow("unsupported model variant");
    expect(() => lowerAnthropicRequest(anthropicRequest({ model: { providerId: "anthropic", modelId: "claude-opus-5-5", variant: "turbo" } }))).toThrow();
  });

  test("anthropic-reasoning-metadata preserves Anthropic reasoning metadata and enables reasoning send-through", () => {
    const lowered = lowerAnthropicRequest(anthropicRequest({
      context: [{
        role: ProviderContextRole.PROVIDER_CONTEXT_ROLE_ASSISTANT,
        content: [
          { reasoning: { text: "foreign thought", metadataJson: JSON.stringify({ openai: { itemId: "rs_1" } }) } },
          { reasoning: { text: "native thought", metadataJson: JSON.stringify({ anthropic: { redactedData: "red_1" } }) } },
        ],
      }],
    }));

    expect(lowered.messages[1]).toMatchObject({
      role: "assistant",
      content: [
        { type: "text", text: "foreign thought" },
        { type: "reasoning", text: "native thought", providerMetadata: { anthropic: { redactedData: "red_1" } } },
      ],
    });
    expect((lowered.options.providerOptions.anthropic as Record<string, unknown>).sendReasoning).toBe(true);
  });

  test("anthropic-header-absence sends no anthropic-beta header", () => {
    const lowered = lowerAnthropicRequest(anthropicRequest());

    expect(lowered.options.headers).toEqual({});
  });

  test("anthropic-sampling-defaults omits temperature, top_p, and top_k sampling defaults", () => {
    const lowered = lowerAnthropicRequest(anthropicRequest());

    expect(lowered.options.temperature).toBeUndefined();
    expect(lowered.options.topP).toBeUndefined();
    expect(lowered.options.topK).toBeUndefined();
  });

  test("anthropic-schema-passthrough passes Anthropic tool schemas through without provider surgery", () => {
    const inputSchema = { type: "object", properties: { path: { type: "string" } }, required: ["path"] };
    const lowered = lowerAnthropicRequest(anthropicRequest({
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

  test("pins the exact Claude Bash provider schema and excludes GPT aliases", () => {
    const bashSchema = {
      type: "object",
      additionalProperties: false,
      properties: {
        command: { type: "string" },
        cwd: { type: "string" },
        timeout: { type: "integer", maximum: 600_000 },
        run_in_background: { type: "boolean" },
      },
      required: ["command"],
    };
    const lowered = lowerAnthropicRequest(anthropicRequest({
      tools: [{ name: "Bash", description: "Run a command", function: { inputSchemaJson: JSON.stringify(bashSchema) } }],
    }));

    expect(lowered.tools.Bash?.inputSchema).toEqual({ kind: "ai-sdk-json-schema", schema: bashSchema });
    const wireSchema = JSON.stringify(lowered.tools.Bash?.inputSchema);
    for (const forbidden of ["timeout_ms", "cmd", "workdir", "yield-time_ms"]) {
      expect(wireSchema).not.toContain(`\"${forbidden}\"`);
    }
  });

  test("anthropic-error-mapping leaves provider-specific error overrides empty beyond generic classification", () => {
    expect(AnthropicOpus55Rules.providerSpecificErrorRules).toEqual([]);
  });

  test("pins approval reviewer structured output to the configured Anthropic model rule", () => {
    const schema = JSON.parse(approvalReviewerOutputSchemaJson) as unknown;
    const lowered = lowerAnthropicRequest(anthropicRequest({
      requestKind: ProviderRequestKind.PROVIDER_REQUEST_KIND_APPROVAL_REVIEWER,
      outputSchemaJson: approvalReviewerOutputSchemaJson,
    }));

    expect(AnthropicOpus55Rules.structuredOutputStrategy).toBe("native_json_schema");
    expect(lowered.structuredOutput).toEqual({
      strategy: "native_json_schema",
      schema: { kind: "ai-sdk-json-schema", schema },
    });
    expect(lowerAnthropicRequest(anthropicRequest()).structuredOutput).toBeUndefined();
  });

  test("rejects missing, malformed, and cross-kind request output schemas during lowering", () => {
    for (const request of [
      anthropicRequest({
        requestKind: ProviderRequestKind.PROVIDER_REQUEST_KIND_APPROVAL_REVIEWER,
        outputSchemaJson: undefined,
      }),
      anthropicRequest({
        requestKind: ProviderRequestKind.PROVIDER_REQUEST_KIND_APPROVAL_REVIEWER,
        outputSchemaJson: "[]",
      }),
      anthropicRequest({ outputSchemaJson: approvalReviewerOutputSchemaJson }),
    ]) {
      try {
        lowerAnthropicRequest(request);
        throw new Error("expected structured-output lowering to reject the request");
      } catch (error) {
        expect(error).toBeInstanceOf(ProviderRequestLoweringError);
        expect((error as ProviderRequestLoweringError).providerError).toMatchObject({
          code: "provider_request_invalid",
          retryable: false,
          fatal: true,
          statusCode: 400,
        });
      }
    }
    expect(() => lowerAnthropicRequest(anthropicRequest({
      requestKind: ProviderRequestKind.PROVIDER_REQUEST_KIND_APPROVAL_REVIEWER,
      outputSchemaJson: "{",
    }))).toThrow("invalid approval reviewer output schema JSON");
  });

  test("L5 sanitizes lone UTF-16 surrogates before provider lowering", () => {
    const lowered = lowerAnthropicRequest(anthropicRequest({
      system: [{ kind: SystemSegmentKind.SYSTEM_SEGMENT_KIND_BASE, text: "bad \uD800 text", cacheHint: SystemCacheHint.SYSTEM_CACHE_HINT_STABLE }],
      context: [
        textMessage("bad \uDC00 text"),
        {
          role: ProviderContextRole.PROVIDER_CONTEXT_ROLE_ASSISTANT,
          content: [
            { toolCall: {
              modelToolCallId: "call_1",
              name: "Read",
              inputJson: JSON.stringify({ path: "bad \uD800 input" }),
            } },
            { toolResult: {
              modelToolCallId: "call_1",
              isError: false,
              text: "bad \uDC00 output",
              parts: [],
            } },
          ],
        },
      ],
      tools: [{
        name: "Read",
        description: "bad \uD800 description",
        function: {
          inputSchemaJson: JSON.stringify({ type: "object", properties: { q: { const: "bad \uD800 schema" } } }),
          outputSchemaJson: undefined,
        },
      }],
    }));

    expect(lowered.messages[0]).toMatchObject({ role: "system", content: "bad \uFFFD text" });
    expect(lowered.messages[1]).toMatchObject({ role: "user", content: [{ type: "text", text: "bad \uFFFD text" }] });
    expect(lowered.messages[2]).toMatchObject({ role: "assistant", content: [{ type: "tool-call", input: { path: "bad \uFFFD input" } }] });
    expect(lowered.messages[3]).toMatchObject({ role: "tool", content: [{ type: "tool-result", output: { type: "text", value: "bad \uFFFD output" } }] });
    expect(lowered.tools.Read).toMatchObject({
      description: "bad \uFFFD description",
      inputSchema: { schema: { properties: { q: { const: "bad \uFFFD schema" } } } },
    });
  });

  test("L6 a request whose settled media do not match its media references fails loudly", () => {
    const image = { kind: "image", mediaType: "image/png", data: new Uint8Array([1]) } as const;
    const oneReference = anthropicRequest({
      context: [{
        role: ProviderContextRole.PROVIDER_CONTEXT_ROLE_USER,
        content: [{ media: { attachmentRef: "att_1", mime: "image/png" } }],
      }],
    });

    for (const resolvedMedia of [[], [image, image]]) {
      let caught: unknown;
      try {
        lowerAnthropicRequest(oneReference, { resolvedMedia });
      } catch (error) {
        caught = error;
      }

      expect(caught).toBeInstanceOf(ProviderRequestLoweringError);
      expect(classifyProviderStreamError(caught)).toMatchObject({
        code: "provider_request_invalid",
        retryable: false,
        fatal: true,
      });
    }
  });

  test("L8 clamps request max_output_tokens to the catalog model output cap", () => {
    const capped = lowerAnthropicRequest(anthropicRequest({ limits: { maxOutputTokens: 999_999, timeoutMs: 30_000 } }), 4096);
    const belowCap = lowerAnthropicRequest(anthropicRequest({ limits: { maxOutputTokens: 1024, timeoutMs: 30_000 } }), 4096);

    expect(capped.options.maxOutputTokens).toBe(4096);
    expect(belowCap.options.maxOutputTokens).toBe(1024);
  });

  test("L8 sends the catalog's documented model output limit when the request sets none", () => {
    const unset = lowerAnthropicRequest(anthropicRequest({ limits: { maxOutputTokens: 0, timeoutMs: 30_000 } }), 384_000);

    expect(unset.options.maxOutputTokens).toBe(384_000);
  });
});

function lowerAnthropicRequest(
  request: ProviderRequest,
  options: number | { readonly modelOutputTokenLimit?: number; readonly resolvedMedia?: readonly ResolvedRequestMedia[] } = 16_384,
) {
  const normalized = typeof options === "number" ? { modelOutputTokenLimit: options } : options;
  return lowerProviderRequest(request, AnthropicOpus55Rules, {
    modelOutputTokenLimit: normalized.modelOutputTokenLimit ?? 16_384,
    resolvedMedia: normalized.resolvedMedia,
  });
}

function anthropicRequest(overrides: Partial<ProviderRequest> = {}): ProviderRequest {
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
    model: { providerId: "anthropic", modelId: "claude-opus-5-5", variant: "" },
    system: [{ kind: SystemSegmentKind.SYSTEM_SEGMENT_KIND_BASE, text: "You are concise.", cacheHint: SystemCacheHint.SYSTEM_CACHE_HINT_STABLE }],
    context: [textMessage("hello")],
    tools: [],
    limits: { maxOutputTokens: 2048, timeoutMs: 30_000 },
    ...overrides,
  };
}

function textMessage(text: string) {
  return {
    role: ProviderContextRole.PROVIDER_CONTEXT_ROLE_USER,
    content: [{ text: { text } }],
  };
}

function cacheControlType(message: unknown): unknown {
  return (((message as { providerOptions?: { anthropic?: { cacheControl?: { type?: unknown } } } }).providerOptions?.anthropic?.cacheControl)?.type);
}
