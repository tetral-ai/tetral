import ContentLimits from "./content-limits.json";

import type {
	ProviderContextItem,
	ProviderMediaRef,
	ProviderRequest,
	ProviderStreamEvent,
	ProviderToolResult,
	RequestUsage,
} from "./gen/tetral/provider_gateway/v1/provider_gateway.js";
import {
	ProviderContextRole,
	ProviderFinishReason,
	ProviderRequestKind,
	ProviderStreamEventType,
	SystemCacheHint,
	SystemSegmentKind,
} from "./gen/tetral/provider_gateway/v1/provider_gateway.js";

export const MaxIdBytes = 128;
export const MaxTokenBytes = 1024;
export const MaxTextBytes = 64 * 1024;
export const MaxApprovalReviewInstructionsBytes = MaxTextBytes + 4 * 1024;
export const MaxProviderContextTextJsonBytes = ContentLimits.MaxProviderContextTextJsonBytes;
export const MaxProviderRequestToolOutputJsonBytes = ContentLimits.MaxProviderRequestToolOutputJsonBytes;
const MaxProviderToolCallInputJsonBytes = ContentLimits.MaxProviderToolCallInputJsonBytes;
const MaxProviderUsageJsonBytes = 16 * 1024;
export const MaxMcpToolInputJsonBytes = 64 * 1024;
export const MaxProviderErrorMessageBytes = 8 * 1024;
export const MaxSchemaBytes = 32 * 1024;
export const MaxMetadataBytes = ContentLimits.MaxMetadataBytes;
export const MaxBindingGeneration = 0xffffffff;
export const MaxStableReasoningPartsPerRequest = ContentLimits.MaxStableReasoningPartsPerRequest;
export const MaxStableReasoningBytesPerRequest = ContentLimits.MaxStableReasoningBytesPerRequest;
export const MaxProviderRequestMessageBytes = ContentLimits.MaxProviderRequestMessageBytes;
export const MaxProviderResponseFrameBytes = ContentLimits.MaxProviderResponseFrameBytes;
const ProviderOutputContractVersion = 2;
export function validProviderEventId(value: string): boolean {
  return /^evt_[0-9a-f]{32}$/.test(value);
}
export function validProviderCompleteText(value: string): boolean {
  return hasOnlyUnicodeScalars(value) && validJsonString(value, MaxProviderContextTextJsonBytes);
}
export function validProviderToolCallInputJson(value: string): boolean {
  return validJson(value, MaxProviderToolCallInputJsonBytes);
}
export function validProviderMetadataJson(value: string): boolean {
  return validMetadata(value);
}

export function reviewerThreadRequest(kind: ProviderRequestKind): boolean {
	return (
		kind === ProviderRequestKind.PROVIDER_REQUEST_KIND_APPROVAL_REVIEWER ||
		kind ===
			ProviderRequestKind.PROVIDER_REQUEST_KIND_APPROVAL_REVIEWER_COMPACTION
	);
}

export type ValidationResult =
	| { readonly ok: true }
	| {
			readonly ok: false;
			readonly message: "invalid internal request";
			readonly code?: string;
			readonly member?: string;
	  };

export function validateProviderRequest(
	request: ProviderRequest,
): ValidationResult {
  if (request.outputContractVersion !== ProviderOutputContractVersion) {
    return invalidRequest("unsupported_output_contract", "output_contract_version");
  }
  if (invalidBytes(request.modelRequestStartEventId, MaxIdBytes) || !hasOnlyUnicodeScalars(request.modelRequestStartEventId)) {
    return invalidRequest("invalid_start_event_id", "model_request_start_event_id");
  }
	for (const [member, value] of [
		["request_id", request.requestId],
		["model_request_id", request.modelRequestId],
		["workspace_id", request.workspaceId],
		["session_id", request.sessionId],
		["session_thread_id", request.sessionThreadId],
		["binding_id", request.bindingId],
		["runtime_process_id", request.runtimeProcessId],
	] as const) {
		if (invalidBytes(value, MaxIdBytes)) {
			return invalidRequest("invalid_identifier", member);
		}
	}
	if (
		invalidBytes(request.runtimeBindingToken, MaxTokenBytes) ||
		invalidBindingGeneration(request.bindingGeneration)
	) {
		return invalidRequest("invalid_binding", "runtime_binding");
	}
	if (
		!validEnumValue(
			request.requestKind,
			ProviderRequestKind.PROVIDER_REQUEST_KIND_AGENT_PROVIDER_REQUEST,
			ProviderRequestKind.PROVIDER_REQUEST_KIND_COMPACTION_SUMMARY,
			ProviderRequestKind.PROVIDER_REQUEST_KIND_APPROVAL_REVIEWER,
			ProviderRequestKind.PROVIDER_REQUEST_KIND_APPROVAL_REVIEWER_COMPACTION,
		)
	) {
		return invalidRequest("invalid_request_kind", "request_kind");
	}
	const approvalReviewerRequest =
		request.requestKind ===
		ProviderRequestKind.PROVIDER_REQUEST_KIND_APPROVAL_REVIEWER;
	if (
		(approvalReviewerRequest &&
			(request.outputSchemaJson === undefined ||
				!validJsonObject(request.outputSchemaJson, MaxSchemaBytes))) ||
		(!approvalReviewerRequest && request.outputSchemaJson !== undefined)
	) {
		return invalidRequest("invalid_output_schema", "output_schema_json");
	}
	if (
		request.model === undefined ||
		invalidBytes(request.model.providerId, MaxIdBytes) ||
		invalidBytes(request.model.modelId, MaxIdBytes)
	) {
		return invalidRequest("invalid_model", "model");
	}
	if (
		request.model.variant !== "" &&
		(!reviewerThreadRequest(request.requestKind) ||
			invalidBytes(request.model.variant, MaxIdBytes))
	) {
		return invalidRequest("unsupported_model_variant", "model.variant");
	}
	for (const segment of request.system) {
		if (
			!validEnumValue(
				segment.kind,
				SystemSegmentKind.SYSTEM_SEGMENT_KIND_BASE,
				SystemSegmentKind.SYSTEM_SEGMENT_KIND_TOOL_GUIDANCE,
				SystemSegmentKind.SYSTEM_SEGMENT_KIND_AGENT,
				SystemSegmentKind.SYSTEM_SEGMENT_KIND_APPROVAL_REVIEWER_POLICY,
				SystemSegmentKind.SYSTEM_SEGMENT_KIND_DRIVES,
				SystemSegmentKind.SYSTEM_SEGMENT_KIND_COMPUTERS,
			) ||
			!validEnumValue(
				segment.cacheHint,
				SystemCacheHint.SYSTEM_CACHE_HINT_STABLE,
				SystemCacheHint.SYSTEM_CACHE_HINT_SESSION,
				SystemCacheHint.SYSTEM_CACHE_HINT_NONE,
			) ||
			invalidBytes(
				segment.text,
				segment.kind ===
					SystemSegmentKind.SYSTEM_SEGMENT_KIND_APPROVAL_REVIEWER_POLICY
					? MaxApprovalReviewInstructionsBytes
					: MaxTextBytes,
			)
		) {
			return invalidRequest("invalid_system_segment", "system");
		}
	}
	const providerToolCalls = new Set<string>();
	const providerToolResults = new Set<string>();
	for (const entry of request.context) {
		if (
			!validEnum(
				entry.role,
				ProviderContextRole.PROVIDER_CONTEXT_ROLE_USER,
				ProviderContextRole.PROVIDER_CONTEXT_ROLE_ASSISTANT,
			) ||
			entry.content.length === 0
		) {
			return invalidRequest("invalid_provider_context", "context");
		}
		for (const item of entry.content) {
			if (
				!validProviderContextItem(
					item,
					entry.role,
					providerToolCalls,
					providerToolResults,
				)
			) {
				return invalidRequest(
					"invalid_provider_context_item",
					"context.content",
				);
			}
		}
	}
	for (const tool of request.tools) {
		if (
			invalidBytes(tool.name, MaxIdBytes) ||
			invalidBytes(tool.description, MaxTextBytes) ||
			tool.function === undefined ||
			!validJsonObject(tool.function.inputSchemaJson, MaxSchemaBytes) ||
			(tool.function.outputSchemaJson !== undefined &&
				!validJsonObject(tool.function.outputSchemaJson, MaxSchemaBytes))
		) {
			return invalidRequest("invalid_tool_definition", "tools");
		}
	}
	if (
		request.limits === undefined ||
		request.limits.maxOutputTokens < 0 ||
		request.limits.timeoutMs <= 0
	) {
		return invalidRequest("invalid_limits", "limits");
	}
	return { ok: true };
}

export function validateProviderStreamEvent(
	event: ProviderStreamEvent,
): ValidationResult {
  if (!Number.isInteger(event.frameSequence) || event.frameSequence <= 0 || event.frameSequence > 0xffffffff) {
    return invalidRequest("invalid_frame_sequence", "frame_sequence");
  }
  const payloadCount = [event.thinkingStarted, event.textComplete,
    event.reasoningComplete, event.toolCallComplete, event.finish,
    event.providerError].filter(payload => payload !== undefined).length;
  if (payloadCount !== 1) return invalidRequest();
  switch (event.type) {
    case ProviderStreamEventType.PROVIDER_STREAM_EVENT_TYPE_THINKING_STARTED:
      return event.thinkingStarted !== undefined &&
        !invalidBytes(event.thinkingStarted.providerPartId, MaxIdBytes) &&
        validProviderEventId(event.thinkingStarted.eventId) ? { ok: true } : invalidRequest();
    case ProviderStreamEventType.PROVIDER_STREAM_EVENT_TYPE_TEXT_COMPLETE:
      return event.textComplete !== undefined &&
        !invalidBytes(event.textComplete.providerPartId, MaxIdBytes) &&
        validProviderEventId(event.textComplete.eventId) && event.textComplete.text.length > 0 &&
        validProviderCompleteText(event.textComplete.text) ? { ok: true } : invalidRequest();
    case ProviderStreamEventType.PROVIDER_STREAM_EVENT_TYPE_REASONING_COMPLETE:
      return event.reasoningComplete !== undefined &&
        !invalidBytes(event.reasoningComplete.providerPartId, MaxIdBytes) &&
        validProviderEventId(event.reasoningComplete.thinkingEventId) &&
        validProviderCompleteText(event.reasoningComplete.text) &&
        validMetadata(event.reasoningComplete.providerMetadataJson) ? { ok: true } : invalidRequest();
    case ProviderStreamEventType.PROVIDER_STREAM_EVENT_TYPE_TOOL_CALL_COMPLETE:
      return event.toolCallComplete !== undefined &&
        !invalidBytes(event.toolCallComplete.modelToolCallId, MaxIdBytes) &&
        !invalidBytes(event.toolCallComplete.name, MaxIdBytes) &&
        validProviderToolCallInputJson(event.toolCallComplete.inputJson) &&
        validMetadata(event.toolCallComplete.providerMetadataJson) ? { ok: true } : invalidRequest();
		case ProviderStreamEventType.PROVIDER_STREAM_EVENT_TYPE_FINISH:
			return event.finish !== undefined &&
				validEnumValue(
					event.finish.reason,
					ProviderFinishReason.PROVIDER_FINISH_REASON_STOP,
					ProviderFinishReason.PROVIDER_FINISH_REASON_LENGTH,
					ProviderFinishReason.PROVIDER_FINISH_REASON_TOOL_CALLS,
					ProviderFinishReason.PROVIDER_FINISH_REASON_CONTENT_FILTER,
					ProviderFinishReason.PROVIDER_FINISH_REASON_ERROR,
					ProviderFinishReason.PROVIDER_FINISH_REASON_OTHER,
					ProviderFinishReason.PROVIDER_FINISH_REASON_UNKNOWN,
				) &&
				(event.finish.usage === undefined ||
					validRequestUsage(event.finish.usage)) &&
				optionalPositiveInteger(event.finish.contextWindowTokens) &&
				optionalPositiveInteger(event.finish.inputLimitTokens) &&
				optionalPositiveInteger(event.finish.outputTokenLimit) &&
				validMetadata(event.finish.metadataJson)
				? { ok: true }
				: invalidRequest();
		case ProviderStreamEventType.PROVIDER_STREAM_EVENT_TYPE_PROVIDER_ERROR:
			return event.providerError?.error !== undefined &&
				!invalidBytes(event.providerError.error.code, MaxIdBytes) &&
				!invalidBytes(
					event.providerError.error.message,
					MaxProviderErrorMessageBytes,
				) &&
				nonNegativeInteger(event.providerError.error.statusCode) &&
				nonNegativeInteger(event.providerError.error.retryAfterMs) &&
				validMetadata(event.providerError.metadataJson)
				? { ok: true }
				: invalidRequest();
		default:
			return invalidRequest();
	}
}

function validProviderContextItem(
	item: ProviderContextItem,
	role: ProviderContextRole,
	toolCalls: Set<string>,
	toolResults: Set<string>,
): boolean {
	const payloadCount = [
		item.text,
		item.reasoning,
		item.toolCall,
		item.toolResult,
		item.media,
	].filter((payload) => payload !== undefined).length;
	if (payloadCount !== 1) {
		return false;
	}
	if (item.text !== undefined) {
		return (
			item.text.text.length > 0 &&
			validJsonString(item.text.text, MaxProviderContextTextJsonBytes)
		);
	}
	if (item.media !== undefined) {
		return (
			role === ProviderContextRole.PROVIDER_CONTEXT_ROLE_USER &&
			validMediaRef(item.media)
		);
	}
	if (role !== ProviderContextRole.PROVIDER_CONTEXT_ROLE_ASSISTANT) {
		return false;
	}
	if (item.reasoning !== undefined) {
		return (
			validJsonString(item.reasoning.text, MaxProviderContextTextJsonBytes) &&
			validMetadata(item.reasoning.metadataJson)
		);
	}
	if (item.toolCall !== undefined) {
		if (
			invalidBytes(item.toolCall.modelToolCallId, MaxIdBytes) ||
			invalidBytes(item.toolCall.name, MaxIdBytes) ||
			!validJson(item.toolCall.inputJson, MaxProviderToolCallInputJsonBytes) ||
			toolCalls.has(item.toolCall.modelToolCallId)
		) {
			return false;
		}
		toolCalls.add(item.toolCall.modelToolCallId);
		return true;
	}
	const result = item.toolResult;
	if (
		result === undefined ||
		invalidBytes(result.modelToolCallId, MaxIdBytes) ||
		!toolCalls.has(result.modelToolCallId) ||
		toolResults.has(result.modelToolCallId)
	) {
		return false;
	}
	if (!validToolResultOutput(result)) {
		return false;
	}
	toolResults.add(result.modelToolCallId);
	return true;
}

/**
 * A tool result holds its output as the one text or as a list of parts, never
 * both and never neither. Its bound counts text alone: the one text, or the sum
 * of its text parts. A media part counts nothing.
 */
function validToolResultOutput(result: ProviderToolResult): boolean {
	if (result.text !== undefined) {
		return (
			result.parts.length === 0 &&
			hasOnlyUnicodeScalars(result.text) &&
			!exceedsBytes(result.text, MaxProviderRequestToolOutputJsonBytes)
		);
	}
	if (result.parts.length === 0) {
		return false;
	}
	let textBytes = 0;
	for (const part of result.parts) {
		if ((part.text !== undefined) === (part.media !== undefined)) {
			return false;
		}
		if (part.media !== undefined) {
			if (!validMediaRef(part.media)) {
				return false;
			}
			continue;
		}
		const text = part.text ?? "";
		if (!hasOnlyUnicodeScalars(text)) {
			return false;
		}
		textBytes += new TextEncoder().encode(text).byteLength;
	}
	return textBytes <= MaxProviderRequestToolOutputJsonBytes;
}

function validMediaRef(media: ProviderMediaRef): boolean {
	return (
		!invalidBytes(media.attachmentRef, MaxIdBytes) &&
		!invalidBytes(media.mime, MaxIdBytes)
	);
}

function validRequestUsage(usage: RequestUsage): boolean {
	return (
		nonNegativeInteger(usage.inputTotalTokens) &&
		nonNegativeInteger(usage.inputUncachedTokens) &&
		optionalNonNegativeInteger(usage.inputCacheReadTokens) &&
		optionalNonNegativeInteger(usage.inputCacheWriteTokens) &&
		nonNegativeInteger(usage.outputTotalTokens) &&
		optionalNonNegativeInteger(usage.outputReasoningTokens) &&
		optionalNonNegativeInteger(usage.totalTokens) &&
		(usage.providerUsageJson === "" ||
			validJson(usage.providerUsageJson, MaxProviderUsageJsonBytes))
	);
}

export function truncateUtf8Bytes(value: string, maxBytes: number): string {
	const encoder = new TextEncoder();
	if (encoder.encode(value).byteLength <= maxBytes) {
		return value;
	}
	const characters: string[] = [];
	let usedBytes = 0;
	for (const character of value) {
		const characterBytes = encoder.encode(character).byteLength;
		if (usedBytes + characterBytes > maxBytes) {
			break;
		}
		characters.push(character);
		usedBytes += characterBytes;
	}
	return characters.join("");
}

function nonNegativeInteger(value: number): boolean {
	return Number.isInteger(value) && value >= 0;
}

function optionalNonNegativeInteger(value: number | undefined): boolean {
	return value === undefined || nonNegativeInteger(value);
}

function optionalPositiveInteger(value: number | undefined): boolean {
	return value === undefined || (Number.isInteger(value) && value > 0);
}

function invalidBytes(value: string, limit: number): boolean {
	return value.length === 0 || exceedsBytes(value, limit);
}

function exceedsBytes(value: string, limit: number): boolean {
	return new TextEncoder().encode(value).byteLength > limit;
}

function validJsonString(value: string, limit: number): boolean {
	return !exceedsBytes(JSON.stringify(value), limit);
}

function invalidBindingGeneration(value: number): boolean {
	return !Number.isInteger(value) || value <= 0 || value > MaxBindingGeneration;
}

function validEnum(value: number, min: number, max: number): boolean {
	return Number.isInteger(value) && value >= min && value <= max;
}

function validEnumValue(value: number, ...allowed: readonly number[]): boolean {
	return Number.isInteger(value) && allowed.includes(value);
}

function validMetadata(value: string): boolean {
	return value === "" || validJsonObject(value, MaxMetadataBytes);
}

function validJsonObject(value: string, limit: number): boolean {
	const parsed = parseJson(value, limit);
	return (
		typeof parsed === "object" && parsed !== null && !Array.isArray(parsed)
	);
}

function validJson(value: string, limit: number): boolean {
	return parseJson(value, limit) !== undefined;
}

function parseJson(value: string, limit: number): unknown {
	if (invalidBytes(value, limit)) {
		return undefined;
	}
	try {
		const parsed = JSON.parse(value) as unknown;
		return hasOnlyUnicodeScalarsInJson(parsed) ? parsed : undefined;
	} catch {
		return undefined;
	}
}

function hasOnlyUnicodeScalarsInJson(value: unknown): boolean {
	if (typeof value === "string") return hasOnlyUnicodeScalars(value);
	if (value === null || typeof value === "boolean" || typeof value === "number")
		return true;
	if (Array.isArray(value)) return value.every(hasOnlyUnicodeScalarsInJson);
	if (
		typeof value !== "object" ||
		Object.getPrototypeOf(value) !== Object.prototype
	)
		return false;
	return Object.entries(value).every(
		([key, member]) =>
			hasOnlyUnicodeScalars(key) && hasOnlyUnicodeScalarsInJson(member),
	);
}

function hasOnlyUnicodeScalars(value: string): boolean {
	for (let index = 0; index < value.length; index += 1) {
		const code = value.charCodeAt(index);
		if (code >= 0xd800 && code <= 0xdbff) {
			const next = value.charCodeAt(index + 1);
			if (index + 1 >= value.length || next < 0xdc00 || next > 0xdfff)
				return false;
			index += 1;
		} else if (code >= 0xdc00 && code <= 0xdfff) {
			return false;
		}
	}
	return true;
}

function invalidRequest(code?: string, member?: string): ValidationResult {
	return {
		ok: false,
		message: "invalid internal request",
		...(code === undefined ? {} : { code }),
		...(member === undefined ? {} : { member }),
	};
}
