import {
  ProviderContextRole,
  ProviderRequestKind,
  SystemCacheHint,
} from "@tetral/gateway-protocol/src/gen/tetral/provider_gateway/v1/provider_gateway.js";
import type {
  ProviderContextEntry,
  ProviderContextItem,
  ProviderMediaRef,
  ProviderToolCall,
  ProviderToolResult,
  ProviderRequest,
  RuntimeToolDefinition,
  SystemSegment,
} from "@tetral/gateway-protocol/src/gen/tetral/provider_gateway/v1/provider_gateway.js";
import { reviewerThreadRequest } from "@tetral/gateway-protocol/src/bounds.js";
import { ProviderRequestLoweringError } from "./errors.js";
import type { ProviderRules } from "./rules/rules.js";

export interface LoweredProviderRequest {
  readonly messages: readonly LoweredProviderMessage[];
  readonly tools: Readonly<Record<string, LoweredToolDefinition>>;
  readonly structuredOutput?: LoweredStructuredOutput;
  readonly options: LoweredProviderOptions;
}

export type LoweredProviderMessage =
  | LoweredSystemMessage
  | LoweredUserMessage
  | LoweredAssistantMessage
  | LoweredToolMessage;

export interface LoweredSystemMessage {
  readonly role: "system";
  readonly content: string | readonly LoweredTextPart[];
  readonly providerOptions?: Readonly<Record<string, unknown>>;
}

export interface LoweredUserMessage {
  readonly role: "user";
  readonly content: readonly LoweredUserContentPart[];
  readonly providerOptions?: Readonly<Record<string, unknown>>;
}

export interface LoweredAssistantMessage {
  readonly role: "assistant";
  readonly content: readonly LoweredAssistantContentPart[];
  readonly providerOptions?: Readonly<Record<string, unknown>>;
}

export interface LoweredToolMessage {
  readonly role: "tool";
  readonly content: readonly LoweredToolResultPart[];
  readonly providerOptions?: Readonly<Record<string, unknown>>;
}

export type LoweredUserContentPart = LoweredTextPart | LoweredImagePart | LoweredFilePart;
export type LoweredAssistantContentPart = LoweredTextPart | LoweredReasoningPart | LoweredToolCallPart;

export interface LoweredTextPart {
  readonly type: "text";
  readonly text: string;
  readonly providerOptions?: Readonly<Record<string, unknown>>;
}

export interface LoweredImagePart {
  readonly type: "image";
  readonly image: Uint8Array;
  readonly mediaType: string;
  readonly providerOptions?: Readonly<Record<string, unknown>>;
}

export interface LoweredFilePart {
  readonly type: "file";
  readonly data: Uint8Array;
  readonly filename: string;
  readonly mediaType: string;
  readonly providerOptions?: Readonly<Record<string, unknown>>;
}

export interface LoweredReasoningPart {
  readonly type: "reasoning";
  readonly text: string;
  readonly providerMetadata: Readonly<Record<string, unknown>>;
  readonly providerOptions?: Readonly<Record<string, unknown>>;
}

export interface LoweredToolCallPart {
  readonly type: "tool-call";
  readonly toolCallId: string;
  readonly toolName: string;
  readonly input: unknown;
  readonly providerOptions?: Readonly<Record<string, unknown>>;
}

export interface LoweredToolResultPart {
  readonly type: "tool-result";
  readonly toolCallId: string;
  readonly toolName: string;
  readonly output: LoweredToolResultOutput;
  readonly providerOptions?: Readonly<Record<string, unknown>>;
}

export type LoweredToolResultOutput =
  | { readonly type: "text"; readonly value: string }
  | { readonly type: "error-text"; readonly value: string }
  | { readonly type: "content"; readonly value: readonly LoweredUserContentPart[] };

export interface LoweredToolDefinition {
  readonly description: string;
  readonly inputSchema: LoweredJsonSchema;
  readonly outputSchema?: LoweredJsonSchema;
  readonly providerOptions?: Readonly<Record<string, unknown>>;
}

export interface LoweredJsonSchema {
  readonly kind: "ai-sdk-json-schema";
  readonly schema: unknown;
}

export type LoweredStructuredOutput =
  | { readonly strategy: "native_json_schema"; readonly schema: LoweredJsonSchema }
  | { readonly strategy: "json_object"; readonly schema: LoweredJsonSchema };

export interface LoweredProviderOptions {
  readonly providerOptions: Readonly<Record<string, unknown>>;
  readonly headers: Readonly<Record<string, string>>;
  readonly maxOutputTokens?: number;
  readonly temperature?: number;
  readonly topP?: number;
  readonly topK?: number;
}

interface LoweredMessageEnvelope {
  readonly message: LoweredProviderMessage;
  readonly systemCacheCandidate: boolean;
}

export interface LowerProviderRequestOptions {
  readonly modelOutputTokenLimit: number;
  readonly resolvedMedia?: readonly ResolvedRequestMedia[] | undefined;
}

export type ResolvedRequestMedia =
  | { readonly kind: "image"; readonly mediaType: string; readonly data: Uint8Array }
  | { readonly kind: "pdf"; readonly data: Uint8Array }
  | { readonly kind: "text"; readonly text: string };

const PdfFilename = "document.pdf";

export function lowerProviderRequest(request: ProviderRequest, rules: ProviderRules, options: LowerProviderRequestOptions): LoweredProviderRequest {
  if (request.model?.providerId !== rules.providerId || request.model.modelId !== rules.modelId) {
    throw new Error("gateway_protocol_error: provider rules do not match request model");
  }
  if (request.limits === undefined) {
    throw new Error("gateway_protocol_error: request limits are required");
  }
  if (!Number.isInteger(options.modelOutputTokenLimit) || options.modelOutputTokenLimit <= 0) {
    throw new Error("gateway_protocol_error: model output token limit is required");
  }
  const media = [...(options.resolvedMedia ?? [])];
  const envelopes = [
    ...request.system.map((segment) => lowerSystemSegment(segment)),
    ...lowerProviderContext(request.context, rules, media),
  ];
  if (media.length > 0) {
    throw invalidMediaResolution();
  }
  const messages = applyCacheControl(envelopes, rules);
  const structuredOutput = lowerRequestStructuredOutput(request, rules);

  return {
    messages,
    tools: lowerTools(request.tools, rules),
    ...(structuredOutput !== undefined ? { structuredOutput } : {}),
    options: lowerProviderOptions(request, rules, options),
  };
}

export function remapOpenAICompatibleMessageMetadataForSDK(
  messages: readonly LoweredProviderMessage[],
  rules: ProviderRules,
): readonly LoweredProviderMessage[] {
  const reasoning = rules.reasoning;
  if (rules.providerFamily !== "openai-compatible" || reasoning.strategy !== "provider-options") {
    return messages;
  }
  return messages.map((message) => {
    if (message.role !== "assistant") {
      return message;
    }
    const reasoningContent = providerOptionString(message.providerOptions, reasoning.providerKey, reasoning.fieldName);
    if (reasoningContent === undefined) {
      return message;
    }
    return {
      ...message,
      providerOptions: moveProviderOptionField(
        message.providerOptions ?? {},
        reasoning.providerKey,
        reasoning.fieldName,
        "openaiCompatible",
        { [reasoning.fieldName]: reasoningContent },
      ),
    };
  });
}

function lowerSystemSegment(segment: SystemSegment): LoweredMessageEnvelope {
  return {
    message: {
      role: "system",
      content: sanitizeText(segment.text),
    },
    systemCacheCandidate: segment.cacheHint === SystemCacheHint.SYSTEM_CACHE_HINT_STABLE ||
      segment.cacheHint === SystemCacheHint.SYSTEM_CACHE_HINT_SESSION,
  };
}

interface LoweredProviderToolCallIdentity {
  readonly toolCallId: string;
  readonly toolName: string;
}

function lowerProviderContext(
  context: readonly ProviderContextEntry[],
  rules: ProviderRules,
  media: ResolvedRequestMedia[],
): readonly LoweredMessageEnvelope[] {
  const toolCalls = new Map<string, LoweredProviderToolCallIdentity>();
  const providerToolCallIds = new Set<string>();
  const toolResults = new Set<string>();
  return context.flatMap((entry) => entry.role === ProviderContextRole.PROVIDER_CONTEXT_ROLE_USER
    ? lowerUserEntry(entry, media)
    : lowerProviderContextEntry(entry, rules, toolCalls, providerToolCallIds, toolResults, media));
}

export function providerRequestMediaRefs(context: readonly ProviderContextEntry[]): ProviderMediaRef[] {
  return context.flatMap((entry) => entry.content.flatMap((item) => item.media !== undefined
    ? [item.media]
    : (item.toolResult?.parts ?? []).flatMap((part) => part.media !== undefined ? [part.media] : [])));
}

function takeSettledMedia(media: ResolvedRequestMedia[]): LoweredUserContentPart | undefined {
  const settled = media.shift();
  if (settled === undefined) {
    throw invalidMediaResolution();
  }
  switch (settled.kind) {
    case "image":
      return { type: "image", image: settled.data, mediaType: settled.mediaType };
    case "pdf":
      return { type: "file", data: settled.data, filename: PdfFilename, mediaType: "application/pdf" };
    case "text": {
      const text = sanitizeText(settled.text);
      return text.length > 0 ? { type: "text", text } : undefined;
    }
  }
}

function lowerUserEntry(
  entry: ProviderContextEntry,
  media: ResolvedRequestMedia[],
): readonly LoweredMessageEnvelope[] {
  const content: LoweredUserContentPart[] = [];
  for (const item of entry.content) {
    if (item.text !== undefined) {
      const text = sanitizeText(item.text.text);
      if (text.length > 0) {
        content.push({ type: "text", text });
      }
      continue;
    }
    if (item.media === undefined) {
      throw new Error("gateway_protocol_error: user provider context may contain only text and media");
    }
    const settled = takeSettledMedia(media);
    if (settled !== undefined) {
      content.push(settled);
    }
  }
  return content.length === 0 ? [] : [{ message: { role: "user", content }, systemCacheCandidate: false }];
}

function lowerProviderContextEntry(
  entry: ProviderContextEntry,
  rules: ProviderRules,
  toolCalls: Map<string, LoweredProviderToolCallIdentity>,
  providerToolCallIds: Set<string>,
  toolResults: Set<string>,
  media: ResolvedRequestMedia[],
): readonly LoweredMessageEnvelope[] {
  if (entry.role !== ProviderContextRole.PROVIDER_CONTEXT_ROLE_ASSISTANT) {
    throw new Error("gateway_protocol_error: only user and assistant messages carry text or reasoning parts");
  }
  if (rules.reasoning.strategy === "provider-options") {
    return lowerProviderOptionsReasoningEntry(entry, rules, toolCalls, providerToolCallIds, toolResults, media);
  }

  const assistantContent: LoweredAssistantContentPart[] = [];
  const toolContent: LoweredToolResultPart[] = [];
  const toolMedia: LoweredUserContentPart[] = [];

  for (const item of entry.content) {
    if (item.text !== undefined) {
      const text = sanitizeText(item.text.text);
      if (text.length > 0) {
        assistantContent.push({ type: "text", text });
      }
      continue;
    }
    if (item.reasoning !== undefined) {
      const lowered = lowerReasoningContent(item, rules);
      if (lowered !== undefined) {
        assistantContent.push(lowered);
      }
      continue;
    }
    if (item.toolCall !== undefined) {
      assistantContent.push(lowerToolCall(item.toolCall, rules, toolCalls, providerToolCallIds));
      continue;
    }
    if (item.toolResult !== undefined) {
      toolContent.push(lowerToolResult(item.toolResult, rules, toolCalls, toolResults, media, toolMedia));
    }
  }

  const envelopes: LoweredMessageEnvelope[] = [];
  if (assistantContent.length > 0) {
    envelopes.push({ message: { role: "assistant", content: assistantContent }, systemCacheCandidate: false });
  }
  envelopes.push(...toolResultEnvelopes(toolContent, toolMedia));
  return envelopes;
}

function toolResultEnvelopes(
  toolContent: readonly LoweredToolResultPart[],
  toolMedia: readonly LoweredUserContentPart[],
): readonly LoweredMessageEnvelope[] {
  const envelopes: LoweredMessageEnvelope[] = [];
  if (toolContent.length > 0) {
    envelopes.push({ message: { role: "tool", content: toolContent }, systemCacheCandidate: false });
  }
  if (toolMedia.length > 0) {
    envelopes.push({ message: { role: "user", content: toolMedia }, systemCacheCandidate: false });
  }
  return envelopes;
}

function invalidMediaResolution(): ProviderRequestLoweringError {
  return new ProviderRequestLoweringError({
    code: "provider_request_invalid",
    message: "Settled media does not match the provider request.",
    retryable: false,
    fatal: true,
    statusCode: 400,
  });
}

function lowerProviderOptionsReasoningEntry(
  entry: ProviderContextEntry,
  rules: ProviderRules,
  toolCalls: Map<string, LoweredProviderToolCallIdentity>,
  providerToolCallIds: Set<string>,
  toolResults: Set<string>,
  media: ResolvedRequestMedia[],
): readonly LoweredMessageEnvelope[] {
  if (rules.reasoning.strategy !== "provider-options") {
    throw new Error("gateway_protocol_error: provider-options reasoning strategy is not configured");
  }
  const reasoningRules = rules.reasoning;

  const normalParts: LoweredAssistantContentPart[] = [];
  const toolParts: LoweredToolResultPart[] = [];
  const toolMedia: LoweredUserContentPart[] = [];
  const reasoningParts: string[] = [];

  for (const item of entry.content) {
    if (item.text !== undefined) {
      const text = sanitizeText(item.text.text);
      if (text.length > 0) {
        normalParts.push({ type: "text", text });
      }
      continue;
    }
    if (item.reasoning !== undefined) {
      reasoningParts.push(sanitizeText(item.reasoning.text));
      continue;
    }
    if (item.toolCall !== undefined) {
      normalParts.push(lowerToolCall(item.toolCall, rules, toolCalls, providerToolCallIds));
      continue;
    }
    if (item.toolResult !== undefined) {
      toolParts.push(lowerToolResult(item.toolResult, rules, toolCalls, toolResults, media, toolMedia));
    }
  }

  const envelopes: LoweredMessageEnvelope[] = [];
  if (normalParts.length > 0 || reasoningParts.length > 0) {
    envelopes.push({ message: { role: "assistant", content: normalParts }, systemCacheCandidate: false });
  }
  envelopes.push(...toolResultEnvelopes(toolParts, toolMedia));

  const reasoningContent = reasoningParts.length > 0 ? reasoningParts.join("") : "";
  let reasoningApplied = false;
  return envelopes.map((envelope) => {
    if (envelope.message.role !== "assistant") {
      return envelope;
    }
    const content = reasoningApplied ? "" : reasoningContent;
    reasoningApplied = true;
    return {
      ...envelope,
      message: withProviderOption(envelope.message, reasoningRules.providerKey, {
        [reasoningRules.fieldName]: reasoningRules.ensureAssistantReasoning ? content : reasoningContent,
      }),
    };
  });
}

function lowerReasoningContent(item: ProviderContextItem, rules: ProviderRules): LoweredReasoningPart | LoweredTextPart | undefined {
  const reasoning = item.reasoning;
  if (reasoning === undefined) {
    return undefined;
  }
  const text = sanitizeText(reasoning.text);
  if (rules.reasoning.strategy !== "provider-metadata") {
    return text.length > 0 ? { type: "text", text } : undefined;
  }
  const metadata = transformProviderReasoningMetadata(parseMetadataJson(reasoning.metadataJson), rules.reasoning);
  const providerMetadata = providerMetadataFor(metadata, rules.reasoning.metadataKey);
  if (providerMetadata !== undefined && (!rules.reasoning.requireProviderMetadataContent || hasAnyMetadata(providerMetadata))) {
    if (
      text.length === 0 &&
      (!rules.reasoning.preserveEmptySignedReasoning || !hasSignedMetadata(providerMetadata)) &&
      (!rules.reasoning.preserveEmptyProviderMetadata || !hasAnyMetadata(providerMetadata))
    ) {
      return undefined;
    }
    return { type: "reasoning", text, providerMetadata: metadata };
  }
  if (text.length === 0 || rules.reasoning.unmatchedReasoning === "drop") {
    return undefined;
  }
  return { type: "reasoning", text, providerMetadata: { [rules.reasoning.metadataKey]: { signature: "" } } };
}

function lowerToolCall(
  tool: ProviderToolCall,
  rules: ProviderRules,
  toolCalls: Map<string, LoweredProviderToolCallIdentity>,
  providerToolCallIds: Set<string>,
): LoweredToolCallPart {
  if (toolCalls.has(tool.modelToolCallId)) {
    throw invalidProviderToolContext("Provider Tool Call identity is duplicated.");
  }
  const sanitizedToolCallId = sanitizeText(tool.modelToolCallId);
  const toolCallId = rules.scrubToolCallIds
    ? allocateProviderToolCallId(scrubClaudeToolCallId(sanitizedToolCallId), providerToolCallIds)
    : registerProviderToolCallId(sanitizedToolCallId, providerToolCallIds);
  const toolName = sanitizeText(tool.name);
  const input = parseProviderJson(tool.inputJson, "tool input");
  toolCalls.set(tool.modelToolCallId, { toolCallId, toolName });
  return {
    type: "tool-call",
    toolCallId,
    toolName,
    input,
  };
}

function lowerToolResult(
  result: ProviderToolResult,
  rules: ProviderRules,
  toolCalls: ReadonlyMap<string, LoweredProviderToolCallIdentity>,
  toolResults: Set<string>,
  media: ResolvedRequestMedia[],
  toolMedia: LoweredUserContentPart[],
): LoweredToolResultPart {
  const call = toolCalls.get(result.modelToolCallId);
  if (call === undefined || toolResults.has(result.modelToolCallId)) {
    throw invalidProviderToolContext("Provider Tool Result does not pair with exactly one prior Tool Call.");
  }
  toolResults.add(result.modelToolCallId);
  if ((result.text !== undefined) === (result.parts.length > 0)) {
    throw invalidProviderToolContext("Provider Tool Result must hold one text or a list of parts.");
  }
  const textOutput = (value: string): LoweredToolResultOutput => ({ type: result.isError ? "error-text" : "text", value });
  if (result.text !== undefined) {
    return { type: "tool-result", ...call, output: textOutput(sanitizeText(result.text)) };
  }
  const content: LoweredUserContentPart[] = [];
  for (const part of result.parts) {
    if ((part.text !== undefined) === (part.media !== undefined)) {
      throw invalidProviderToolContext("Provider Tool Result part must hold one text or one media reference.");
    }
    if (part.media !== undefined) {
      const settled = takeSettledMedia(media);
      if (settled !== undefined) {
        content.push(settled);
      }
      continue;
    }
    const text = sanitizeText(part.text ?? "");
    if (text.length > 0) {
      content.push({ type: "text", text });
    }
  }
  if (rules.providerFamily === "openai-compatible") {
    const texts: string[] = [];
    for (const part of content) {
      if (part.type === "text") {
        texts.push(part.text);
      } else {
        toolMedia.push(part);
      }
    }
    return { type: "tool-result", ...call, output: textOutput(texts.join("\n")) };
  }
  return {
    type: "tool-result",
    ...call,
    output: content.length === 0 ? textOutput("") : { type: "content", value: content },
  };
}

function lowerTools(tools: readonly RuntimeToolDefinition[], rules: ProviderRules): Readonly<Record<string, LoweredToolDefinition>> {
  const loweredTools: Record<string, LoweredToolDefinition> = {};
  for (const tool of tools) {
    const toolName = sanitizeText(tool.name);
    if (Object.hasOwn(loweredTools, toolName)) {
      throw new Error("gateway_protocol_error: tool names collide after surrogate sanitization");
    }
    if (tool.function === undefined) {
      throw new Error("gateway_protocol_error: tool declaration holds no function");
    }
    loweredTools[toolName] = {
      description: sanitizeText(tool.description),
      inputSchema: wrapJsonSchema(lowerJsonSchema(parseProviderJson(tool.function.inputSchemaJson, `${tool.name} input schema`), rules)),
      ...(tool.function.outputSchemaJson !== undefined ? { outputSchema: wrapJsonSchema(lowerJsonSchema(parseProviderJson(tool.function.outputSchemaJson, `${tool.name} output schema`), rules)) } : {}),
      ...(rules.toolOptions !== undefined ? { providerOptions: providerToolOptions(rules.toolOptions) } : {}),
    };
  }
  return loweredTools;
}

function lowerRequestStructuredOutput(request: ProviderRequest, rules: ProviderRules): LoweredStructuredOutput | undefined {
  const approvalReviewerRequest = request.requestKind === ProviderRequestKind.PROVIDER_REQUEST_KIND_APPROVAL_REVIEWER;
  if (!approvalReviewerRequest) {
    if (request.outputSchemaJson !== undefined) {
      throw invalidReviewerOutputSchema("Request output schema is not allowed for this request kind.");
    }
    return undefined;
  }
  if (request.outputSchemaJson === undefined) {
    throw invalidReviewerOutputSchema("Approval reviewer output schema is required.");
  }
  if (rules.structuredOutputStrategy === "unsupported") {
    throw new ProviderRequestLoweringError({
      code: "provider_configuration_invalid",
      message: "The selected provider model does not support the required structured output.",
      retryable: false,
      fatal: true,
      statusCode: 500,
    });
  }
  const schema = parseProviderJson(request.outputSchemaJson, "approval reviewer output schema");
  if (typeof schema !== "object" || schema === null || Array.isArray(schema)) {
    throw invalidReviewerOutputSchema("Approval reviewer output schema must be a JSON object.");
  }
  const lowered = lowerJsonSchema(schema, rules);
  return {
    strategy: rules.structuredOutputStrategy,
    schema: wrapJsonSchema(rules.providerFamily === "openai" ? requireEveryProperty(lowered) : lowered),
  };
}

function requireEveryProperty(schema: unknown): unknown {
  if (Array.isArray(schema)) {
    return schema.map(requireEveryProperty);
  }
  if (typeof schema !== "object" || schema === null) {
    return schema;
  }
  const output: Record<string, unknown> = {};
  for (const [key, value] of Object.entries(schema)) {
    switch (key) {
      case "properties":
      case "$defs":
      case "definitions":
        output[key] = Object.fromEntries(Object.entries(value as Record<string, unknown>).map(([name, member]) => [name, requireEveryProperty(member)]));
        break;
      case "items":
      case "anyOf":
      case "oneOf":
      case "allOf":
        output[key] = requireEveryProperty(value);
        break;
      default:
        output[key] = value;
        break;
    }
  }
  if (output.type === "object") {
    output.required = Object.keys(output.properties as Record<string, unknown>);
    output.additionalProperties = false;
  }
  return output;
}

function invalidReviewerOutputSchema(message: string): ProviderRequestLoweringError {
  return new ProviderRequestLoweringError({
    code: "provider_request_invalid",
    message,
    retryable: false,
    fatal: true,
    statusCode: 400,
  });
}

function lowerProviderOptions(request: ProviderRequest, rules: ProviderRules, options: LowerProviderRequestOptions): LoweredProviderOptions {
  const providerOptions = applyRequestProviderOptions(
    applyDynamicProviderOptions(
      mergeProviderOptionEffort(rules.providerOptions, request, rules),
      request,
      options,
      rules,
    ),
    request,
    rules,
  );
  return {
    providerOptions,
    headers: rules.headers,
    ...(rules.maxOutputTokens === "clamp" ? { maxOutputTokens: clampedOutputTokens(request, rules, options) } : {}),
    ...(rules.sampling.temperature !== undefined ? { temperature: rules.sampling.temperature } : {}),
    ...(rules.sampling.topP !== undefined ? { topP: rules.sampling.topP } : {}),
    ...(rules.sampling.topK !== undefined ? { topK: rules.sampling.topK } : {}),
  };
}

function clampedOutputTokens(request: ProviderRequest, rules: ProviderRules, options: LowerProviderRequestOptions): number {
  const outputLimit = effectiveOutputTokenLimit(request, options);
  const thinkingBudget = dynamicThinkingBudgetTokens(request, rules, options);
  return outputLimit - thinkingBudget;
}

function applyDynamicProviderOptions(
  providerOptions: Readonly<Record<string, unknown>>,
  request: ProviderRequest,
  options: LowerProviderRequestOptions,
  rules: ProviderRules,
): Readonly<Record<string, unknown>> {
  if (rules.dynamicProviderOptions === undefined) {
    return providerOptions;
  }
  const dynamic: Record<string, unknown> = {};
  if (rules.dynamicProviderOptions.thinkingBudget !== undefined) {
    dynamic.thinking = {
      type: rules.dynamicProviderOptions.thinkingBudget.type,
      budgetTokens: dynamicThinkingBudgetTokens(request, rules, options),
    };
  }
  return withProviderOptionObject(providerOptions, rules.dynamicProviderOptions.providerKey, dynamic);
}

function dynamicThinkingBudgetTokens(
  request: ProviderRequest,
  rules: ProviderRules,
  options: LowerProviderRequestOptions,
): number {
  if (rules.dynamicProviderOptions?.thinkingBudget === undefined) {
    return 0;
  }
  return Math.min(
    rules.dynamicProviderOptions.thinkingBudget.maxBudgetTokens,
    Math.max(0, Math.floor(effectiveOutputTokenLimit(request, options) / 2 - 1)),
  );
}

function effectiveOutputTokenLimit(request: ProviderRequest, options: LowerProviderRequestOptions): number {
  const requested = request.limits?.maxOutputTokens ?? 0;
  return requested > 0 ? Math.min(requested, options.modelOutputTokenLimit) : options.modelOutputTokenLimit;
}

function applyRequestProviderOptions(
  providerOptions: Readonly<Record<string, unknown>>,
  request: ProviderRequest,
  rules: ProviderRules,
): Readonly<Record<string, unknown>> {
  if (rules.requestOptions === undefined) {
    return providerOptions;
  }
  const dynamic: Record<string, unknown> = {};
  if (rules.requestOptions.promptCacheKeyField === "promptCacheKey" && rules.requestOptions.promptCacheKeySource === "session_id") {
    dynamic.promptCacheKey = request.sessionId;
  }
  return withProviderOptionObject(providerOptions, rules.requestOptions.providerKey, dynamic);
}

function providerToolOptions(toolOptions: NonNullable<ProviderRules["toolOptions"]>): Readonly<Record<string, unknown>> {
  return withProviderOptionObject({}, toolOptions.providerKey, {
    ...(toolOptions.strict === false ? { strict: false } : {}),
  });
}

function mergeProviderOptionEffort(
  providerOptions: Readonly<Record<string, unknown>>,
  request: ProviderRequest,
  rules: ProviderRules,
): Readonly<Record<string, unknown>> {
  const variant = request.model?.variant ?? "";
  if (rules.effort === undefined) {
    return providerOptions;
  }
  if (rules.effort.noEffortVariants.includes(variant)) {
    return providerOptions;
  }
  const effort = variant;
  if (!rules.effort.allowed.includes(effort)) {
    if (reviewerThreadRequest(request.requestKind)) {
      return providerOptions;
    }
    throw new Error("gateway_protocol_error: unsupported model variant for provider");
  }
  const providerValue = providerOptions[rules.effort.providerKey];
  const providerObject = typeof providerValue === "object" && providerValue !== null && !Array.isArray(providerValue)
    ? providerValue as Record<string, unknown>
    : {};
  return {
    ...providerOptions,
    [rules.effort.providerKey]: {
      ...providerObject,
      [rules.effort.providerOptionKey]: effort,
    },
  };
}

function applyCacheControl(
  envelopes: readonly LoweredMessageEnvelope[],
  rules: ProviderRules,
): readonly LoweredProviderMessage[] {
  if (rules.cacheControl === undefined) {
    return envelopes.map((envelope) => envelope.message);
  }
  const cacheControl = rules.cacheControl;
  const systemIndexes = envelopes
    .map((envelope, index) => ({ envelope, index }))
    .filter(({ envelope }) => envelope.message.role === "system" && envelope.systemCacheCandidate)
    .slice(0, cacheControl.firstSystemMessages)
    .map(({ index }) => index);
  const nonSystemIndexes = envelopes
    .map((envelope, index) => ({ envelope, index }))
    .filter(({ envelope }) => envelope.message.role !== "system")
    .slice(-cacheControl.lastNonSystemMessages)
    .map(({ index }) => index);
  const cached = new Set([...systemIndexes, ...nonSystemIndexes]);
  return envelopes.map((envelope, index) => cached.has(index) ? withCacheControl(envelope.message, cacheControl) : envelope.message);
}

function withCacheControl(message: LoweredProviderMessage, cacheControl: NonNullable<ProviderRules["cacheControl"]>): LoweredProviderMessage {
  switch (cacheControl.placement) {
    case "message":
      return withMessageCacheControl(message, cacheControl);
    case "content":
      return withContentCacheControl(message, cacheControl);
  }
}

function withContentCacheControl(message: LoweredProviderMessage, cacheControl: NonNullable<ProviderRules["cacheControl"]>): LoweredProviderMessage {
  if (message.role === "system") {
    const content = typeof message.content === "string"
      ? [{ type: "text" as const, text: message.content }]
      : message.content;
    if (content.length === 0) {
      return message;
    }
    const lastIndex = content.length - 1;
    return { ...message, content: content.map((part, index) => index === lastIndex ? withPartProviderOption(part, cacheControl) : part) };
  }
  if (message.content.length === 0) {
    return message;
  }
  const lastIndex = message.content.length - 1;
  switch (message.role) {
    case "user":
      return { ...message, content: message.content.map((part, index) => index === lastIndex ? withPartProviderOption(part, cacheControl) : part) };
    case "assistant":
      return { ...message, content: message.content.map((part, index) => index === lastIndex ? withPartProviderOption(part, cacheControl) : part) };
    case "tool":
      return { ...message, content: message.content.map((part, index) => index === lastIndex ? withPartProviderOption(part, cacheControl) : part) };
  }
}

function withMessageCacheControl(message: LoweredProviderMessage, cacheControl: NonNullable<ProviderRules["cacheControl"]>): LoweredProviderMessage {
  const existingProviderOptions = "providerOptions" in message ? message.providerOptions ?? {} : {};
  const existingProviderValue = existingProviderOptions[cacheControl.providerKey];
  const existingProviderObject = typeof existingProviderValue === "object" && existingProviderValue !== null && !Array.isArray(existingProviderValue)
    ? existingProviderValue as Record<string, unknown>
    : {};
  return {
    ...message,
    providerOptions: {
      ...existingProviderOptions,
      [cacheControl.providerKey]: {
        ...existingProviderObject,
        cacheControl: { type: "ephemeral" },
      },
    },
  };
}

function withPartProviderOption<T extends LoweredUserContentPart | LoweredAssistantContentPart | LoweredToolResultPart>(
  part: T,
  cacheControl: NonNullable<ProviderRules["cacheControl"]>,
): T {
  return {
    ...part,
    providerOptions: withProviderOptionObject(part.providerOptions ?? {}, cacheControl.providerKey, {
      cacheControl: { type: "ephemeral" },
    }),
  };
}

function withProviderOption<T extends LoweredProviderMessage>(
  message: T,
  providerKey: string,
  providerValue: Readonly<Record<string, unknown>>,
): T {
  return {
    ...message,
    providerOptions: withProviderOptionObject(
      "providerOptions" in message ? message.providerOptions ?? {} : {},
      providerKey,
      providerValue,
    ),
  };
}

function withProviderOptionObject(
  providerOptions: Readonly<Record<string, unknown>>,
  providerKey: string,
  providerValue: Readonly<Record<string, unknown>>,
): Readonly<Record<string, unknown>> {
  const existingProviderValue = providerOptions[providerKey];
  const existingProviderObject = typeof existingProviderValue === "object" && existingProviderValue !== null && !Array.isArray(existingProviderValue)
    ? existingProviderValue as Record<string, unknown>
    : {};
  return {
    ...providerOptions,
    [providerKey]: {
      ...existingProviderObject,
      ...providerValue,
    },
  };
}

function providerOptionString(
  providerOptions: Readonly<Record<string, unknown>> | undefined,
  providerKey: string,
  fieldName: string,
): string | undefined {
  const value = providerOptions?.[providerKey];
  if (!isPlainRecord(value)) {
    return undefined;
  }
  const field = value[fieldName];
  return typeof field === "string" ? field : undefined;
}

function moveProviderOptionField(
  providerOptions: Readonly<Record<string, unknown>>,
  sourceProviderKey: string,
  sourceFieldName: string,
  targetProviderKey: string,
  targetProviderValue: Readonly<Record<string, unknown>>,
): Readonly<Record<string, unknown>> {
  const output: Record<string, unknown> = { ...providerOptions };
  const sourceValue = output[sourceProviderKey];
  if (isPlainRecord(sourceValue)) {
    const sourceCopy = { ...sourceValue };
    delete sourceCopy[sourceFieldName];
    if (Object.keys(sourceCopy).length === 0) {
      delete output[sourceProviderKey];
    } else {
      output[sourceProviderKey] = sourceCopy;
    }
  }
  return withProviderOptionObject(output, targetProviderKey, targetProviderValue);
}

function isPlainRecord(value: unknown): value is Readonly<Record<string, unknown>> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function providerMetadataFor(metadata: Readonly<Record<string, unknown>>, key: string): Readonly<Record<string, unknown>> | undefined {
  const value = metadata[key];
  return typeof value === "object" && value !== null && !Array.isArray(value)
    ? value as Readonly<Record<string, unknown>>
    : undefined;
}

function hasSignedMetadata(metadata: Readonly<Record<string, unknown>>): boolean {
  return typeof metadata.signature === "string" || typeof metadata.redactedData === "string";
}

function hasAnyMetadata(metadata: Readonly<Record<string, unknown>>): boolean {
  return Object.keys(metadata).length > 0;
}

function transformProviderReasoningMetadata(
  metadata: Readonly<Record<string, unknown>>,
  rules: Extract<ProviderRules["reasoning"], { strategy: "provider-metadata" }>,
): Readonly<Record<string, unknown>> {
  if (rules.stripProviderMetadataKeys === undefined || rules.stripProviderMetadataKeys.length === 0) {
    return metadata;
  }
  const providerValue = providerMetadataFor(metadata, rules.metadataKey);
  if (providerValue === undefined) {
    return metadata;
  }
  const stripped = Object.fromEntries(Object.entries(providerValue).filter(([key]) => !rules.stripProviderMetadataKeys?.includes(key)));
  return {
    ...metadata,
    [rules.metadataKey]: stripped,
  };
}

function parseMetadataJson(value: string): Readonly<Record<string, unknown>> {
  const parsed = parseJson(value === "" ? "{}" : value, "reasoning metadata");
  return typeof parsed === "object" && parsed !== null && !Array.isArray(parsed) ? parsed as Readonly<Record<string, unknown>> : {};
}

function parseProviderJson(value: string, label: string): unknown {
  return sanitizeProviderJsonValue(parseJson(value, label));
}

function parseJson(value: string, label: string): unknown {
  try {
    return JSON.parse(value) as unknown;
  } catch {
    throw new Error(`gateway_protocol_error: invalid ${label} JSON`);
  }
}

function wrapJsonSchema(schema: unknown): LoweredJsonSchema {
  return { kind: "ai-sdk-json-schema", schema };
}

function lowerJsonSchema(schema: unknown, rules: ProviderRules): unknown {
  switch (rules.schemaStrategy) {
    case "passthrough":
      return schema;
    case "openai-codex":
      return lowerOpenAIJsonSchema(schema);
    case "moonshot":
      return lowerMoonshotJsonSchema(schema);
  }
}

const openAIAllowedSchemaKeywords = new Set([
  "type",
  "properties",
  "required",
  "additionalProperties",
  "items",
  "$ref",
  "$defs",
  "definitions",
  "anyOf",
  "oneOf",
  "allOf",
  "enum",
  "description",
  "format",
  "multipleOf",
  "minimum",
  "maximum",
  "exclusiveMinimum",
  "exclusiveMaximum",
  "minLength",
  "maxLength",
  "pattern",
  "minItems",
  "maxItems",
]);

function lowerOpenAIJsonSchema(schema: unknown): unknown {
  if (typeof schema === "boolean") {
    return { type: "string" };
  }
  if (Array.isArray(schema) || typeof schema !== "object" || schema === null) {
    return { type: "string" };
  }
  const input = schema as Record<string, unknown>;
  const output: Record<string, unknown> = {};
  for (const [key, value] of Object.entries(input)) {
    if (key === "const") {
      output.enum ??= [value];
      continue;
    }
    if (!openAIAllowedSchemaKeywords.has(key)) {
      continue;
    }
    switch (key) {
      case "type": {
        const loweredType = lowerOpenAISchemaType(value);
        if (loweredType !== undefined) {
          output.type = loweredType;
        }
        break;
      }
      case "properties":
        if (typeof value === "object" && value !== null && !Array.isArray(value)) {
          output.properties = Object.fromEntries(Object.entries(value as Record<string, unknown>).map(([propertyName, propertySchema]) => [
            propertyName,
            lowerOpenAIJsonSchema(propertySchema),
          ]));
        }
        break;
      case "items":
        output.items = Array.isArray(value)
          ? lowerOpenAIJsonSchema(value[0] ?? {})
          : lowerOpenAIJsonSchema(value);
        break;
      case "$defs":
      case "definitions":
        if (typeof value === "object" && value !== null && !Array.isArray(value)) {
          output[key] = Object.fromEntries(Object.entries(value as Record<string, unknown>).map(([definitionName, definitionSchema]) => [
            definitionName,
            lowerOpenAIJsonSchema(definitionSchema),
          ]));
        }
        break;
      case "anyOf":
      case "oneOf":
      case "allOf":
        if (Array.isArray(value)) {
          output[key] = value.map((schema) => lowerOpenAIJsonSchema(schema));
        }
        break;
      case "additionalProperties":
        output.additionalProperties = typeof value === "object" && value !== null && !Array.isArray(value)
          ? lowerOpenAIJsonSchema(value)
          : value;
        break;
      default:
        output[key] = value;
        break;
    }
  }
  output.type ??= inferOpenAISchemaType(output);
  if (output.type === "object" && output.properties === undefined) {
    output.properties = {};
  }
  if (output.type === "array" && output.items === undefined) {
    output.items = { type: "string" };
  }
  return output;
}

function lowerOpenAISchemaType(value: unknown): string | readonly string[] | undefined {
  if (typeof value === "string") {
    return value === "null" ? undefined : value;
  }
  if (!Array.isArray(value)) {
    return undefined;
  }
  const candidates = value.filter((entry): entry is string => typeof entry === "string" && entry !== "null");
  return candidates.length === 0 ? undefined : candidates.length === 1 ? candidates[0] : candidates;
}

function inferOpenAISchemaType(schema: Readonly<Record<string, unknown>>): string {
  if (schema.properties !== undefined) {
    return "object";
  }
  if (schema.items !== undefined) {
    return "array";
  }
  if (schema.enum !== undefined || schema.format !== undefined) {
    return "string";
  }
  if (
    schema.minimum !== undefined ||
    schema.maximum !== undefined ||
    schema.exclusiveMinimum !== undefined ||
    schema.exclusiveMaximum !== undefined ||
    schema.multipleOf !== undefined
  ) {
    return "number";
  }
  return "string";
}

function lowerMoonshotJsonSchema(schema: unknown): unknown {
  if (Array.isArray(schema)) {
    return schema.map((item) => lowerMoonshotJsonSchema(item));
  }
  if (typeof schema !== "object" || schema === null) {
    return schema;
  }
  const input = schema as Record<string, unknown>;
  if (typeof input.$ref === "string") {
    return { $ref: input.$ref };
  }
  return Object.fromEntries(Object.entries(input).map(([key, value]) => [
    key,
    key === "items" && Array.isArray(value)
      ? lowerMoonshotJsonSchema(value[0] ?? {})
      : lowerMoonshotJsonSchema(value),
  ]));
}

function sanitizeProviderJsonValue(value: unknown): unknown {
  if (typeof value === "string") {
    return sanitizeText(value);
  }
  if (Array.isArray(value)) {
    return value.map((item) => sanitizeProviderJsonValue(item));
  }
  if (typeof value === "object" && value !== null) {
    return Object.fromEntries(
      Object.entries(value).map(([key, entry]) => [
        sanitizeText(key),
        sanitizeProviderJsonValue(entry),
      ]),
    );
  }
  return value;
}

function scrubClaudeToolCallId(value: string): string {
  return value.replace(/[^A-Za-z0-9_-]/g, "_");
}

function allocateProviderToolCallId(base: string, used: Set<string>): string {
  if (!used.has(base)) {
    used.add(base);
    return base;
  }
  for (let collision = 2; ; collision += 1) {
    const suffix = `_${collision}`;
    const candidate = `${base.slice(0, Math.max(0, 128 - suffix.length))}${suffix}`;
    if (!used.has(candidate)) {
      used.add(candidate);
      return candidate;
    }
  }
}

function registerProviderToolCallId(toolCallId: string, used: Set<string>): string {
  if (used.has(toolCallId)) {
    throw invalidProviderToolContext("Provider Tool Call identities collide after text sanitation.");
  }
  used.add(toolCallId);
  return toolCallId;
}

function invalidProviderToolContext(message: string): ProviderRequestLoweringError {
  return new ProviderRequestLoweringError({
    code: "provider_request_invalid",
    message,
    retryable: false,
    fatal: true,
    statusCode: 400,
  });
}

function sanitizeText(value: string): string {
  return value.toWellFormed();
}
