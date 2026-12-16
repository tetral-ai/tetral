import { NormalizedProviderEventType } from "./normalized-stream.js";
import type { NormalizedProviderEvent } from "./normalized-stream.js";
import type {
  ProviderError,
} from "@tetral/gateway-protocol/src/gen/tetral/provider_gateway/v1/provider_gateway.js";
import { MaxIdBytes, MaxProviderErrorMessageBytes, truncateUtf8Bytes } from "@tetral/gateway-protocol/src/bounds.js";

export interface ProviderErrorInput {
  readonly code?: string | undefined;
  readonly message?: string | undefined;
  readonly retryable?: boolean | undefined;
  readonly fatal?: boolean | undefined;
  readonly statusCode?: number | undefined;
  readonly retryAfterMs?: number | undefined;
}

export interface ProviderSpecificErrorInput {
  readonly statusCode?: number | undefined;
  readonly providerCode?: string | undefined;
}

export type ProviderStreamTimeoutKind = "first_byte_timeout" | "inter_chunk_timeout" | "overall_timeout";

export class ProviderRequestLoweringError extends Error {
  constructor(readonly providerError: ProviderErrorInput, options?: ErrorOptions) {
    super(providerError.message ?? "Provider request could not be lowered.", options);
    this.name = "ProviderRequestLoweringError";
  }
}

export class ProviderStreamTimeoutError extends Error {
  constructor(readonly kind: ProviderStreamTimeoutKind) {
    super(timeoutMessage(kind));
    this.name = "ProviderStreamTimeoutError";
  }
}

export function providerErrorEvent(input: ProviderErrorInput): NormalizedProviderEvent {
  return {
    type: NormalizedProviderEventType.ProviderError,
    providerError: {
      metadataJson: "{}",
      error: normalizeProviderError(input),
    },
  };
}

export function normalizeProviderError(input: ProviderErrorInput): ProviderError {
  const code = boundedIdentifier(input.code) ?? "provider_unknown";
  return {
    code,
    message: boundedMessage(input.message) ?? defaultProviderErrorMessage(code),
    retryable: input.retryable ?? false,
    fatal: input.fatal ?? !input.retryable,
    statusCode: nonNegativeInteger(input.statusCode),
    retryAfterMs: nonNegativeInteger(input.retryAfterMs),
  };
}

export function classifyProviderStreamError(error: unknown): ProviderErrorInput {
  if (error instanceof ProviderRequestLoweringError) {
    return error.providerError;
  }
  if (error instanceof DOMException && error.name === "AbortError") {
    return {
      code: "provider_cancelled",
      message: "Provider request was cancelled.",
      retryable: false,
      fatal: false,
      statusCode: 499,
    };
  }
  if (error instanceof ProviderStreamTimeoutError) {
    return {
      code: "provider_timeout",
      message: error.message,
      retryable: true,
      fatal: false,
      statusCode: 504,
    };
  }
  return {
    code: "provider_stream_error",
    message: "Provider stream failed.",
    retryable: true,
    fatal: false,
    statusCode: 502,
  };
}

export function classifyOpenAIProviderError(input: ProviderSpecificErrorInput): ProviderErrorInput | undefined {
  if (input.statusCode === 404) {
    return {
      code: "provider_stream_error",
      message: "Provider returned a retryable not-found error.",
      retryable: true,
      fatal: false,
      statusCode: 404,
    };
  }
  switch (input.providerCode) {
    case "usage_not_included":
      return {
        code: "provider_plan_required",
        message: "Provider plan does not include access for this model or feature.",
        retryable: false,
        fatal: true,
        statusCode: input.statusCode,
      };
    case "insufficient_quota":
    case "usage_limit_reached":
      return {
        code: "provider_quota_exhausted",
        message: "Provider quota is exhausted or the plan needs attention.",
        retryable: false,
        fatal: true,
        statusCode: input.statusCode,
      };
    case "invalid_prompt":
      return {
        code: "provider_request_invalid",
        message: "Provider rejected the prompt; revise the request before retrying.",
        retryable: false,
        fatal: true,
        statusCode: input.statusCode,
      };
    case "server_is_overloaded":
    case "server_error":
      return {
        code: "provider_stream_error",
        message: "Provider returned a retryable server error.",
        retryable: true,
        fatal: false,
        statusCode: input.statusCode,
      };
    default:
      return undefined;
  }
}

function timeoutMessage(kind: ProviderStreamTimeoutKind): string {
  switch (kind) {
    case "first_byte_timeout":
      return "Provider did not start streaming before the timeout.";
    case "inter_chunk_timeout":
      return "Provider stream stalled before the next chunk.";
    case "overall_timeout":
      return "Provider request timed out.";
  }
}

function boundedIdentifier(value: string | undefined): string | undefined {
  if (value === undefined || value.length === 0) {
    return undefined;
  }
  return truncateUtf8Bytes(value, MaxIdBytes);
}

function boundedMessage(value: string | undefined): string | undefined {
  if (value === undefined || value.length === 0) {
    return undefined;
  }
  return truncateUtf8Bytes(value, MaxProviderErrorMessageBytes);
}

function defaultProviderErrorMessage(code: string): string {
  switch (code) {
    case "provider_unavailable":
      return "Provider is unavailable.";
    case "provider_cancelled":
      return "Provider request was cancelled.";
    case "provider_timeout":
      return "Provider request timed out.";
    case "context_overflow":
      return "Provider context window exceeded.";
    default:
      return "Provider request failed.";
  }
}

function nonNegativeInteger(value: number | undefined): number {
  return value !== undefined && Number.isInteger(value) && value >= 0 ? value : 0;
}
