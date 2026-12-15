import type { RequestUsage } from "@tetral/gateway-protocol/src/gen/tetral/provider_gateway/v1/provider_gateway.js";
import { boundedRedactedJson } from "./redaction.js";

export type ProviderUsageWireFamily = "anthropic-wire" | "openai-wire";

export interface ProviderUsageInput {
  readonly inputTokens?: number | undefined;
  readonly outputTokens?: number | undefined;
  readonly totalTokens?: number | undefined;
  readonly reasoningTokens?: number | undefined;
  readonly cachedInputTokens?: number | undefined;
  readonly inputTokenDetails?: {
    readonly noCacheTokens?: number | undefined;
    readonly cacheReadTokens?: number | undefined;
    readonly cacheWriteTokens?: number | undefined;
  } | undefined;
  readonly outputTokenDetails?: {
    readonly reasoningTokens?: number | undefined;
  } | undefined;
}

export interface ProviderUsageNormalizationOptions {
  readonly wireFamily: ProviderUsageWireFamily;
  readonly providerUsage?: unknown;
}

const ProviderUsageJsonMaxBytes = 16 * 1024;

export function normalizeProviderUsage(
  input: ProviderUsageInput | undefined,
  options: ProviderUsageNormalizationOptions,
): RequestUsage | undefined {
  if (input === undefined) {
    return undefined;
  }
  const cacheRead = optionalNonNegativeInteger(input.inputTokenDetails?.cacheReadTokens ?? input.cachedInputTokens);
  const cacheWrite = optionalNonNegativeInteger(input.inputTokenDetails?.cacheWriteTokens);
  const sdkInputTokens = nonNegativeInteger(input.inputTokens);
  const inputUncachedTokens = options.wireFamily === "anthropic-wire"
    ? (optionalNonNegativeInteger(input.inputTokenDetails?.noCacheTokens) ?? Math.max(0, sdkInputTokens - (cacheRead ?? 0) - (cacheWrite ?? 0)))
    : Math.max(0, sdkInputTokens - (cacheRead ?? 0));
  const inputTotalTokens = inputUncachedTokens + (cacheRead ?? 0) + (cacheWrite ?? 0);
  const outputTotalTokens = nonNegativeInteger(input.outputTokens);
  const outputReasoningTokens = optionalNonNegativeInteger(input.outputTokenDetails?.reasoningTokens ?? input.reasoningTokens);
  const totalTokens = inputTotalTokens + outputTotalTokens;
  return {
    inputTotalTokens,
    inputUncachedTokens,
    ...(cacheRead !== undefined ? { inputCacheReadTokens: cacheRead } : {}),
    ...(cacheWrite !== undefined ? { inputCacheWriteTokens: cacheWrite } : {}),
    outputTotalTokens,
    ...(outputReasoningTokens !== undefined ? { outputReasoningTokens } : {}),
    totalTokens,
    providerUsageJson: boundedProviderUsageJson(options.providerUsage ?? input),
  };
}

function nonNegativeInteger(value: number | undefined): number {
  return value !== undefined && Number.isInteger(value) && value >= 0 ? value : 0;
}

function optionalNonNegativeInteger(value: number | undefined): number | undefined {
  return value !== undefined && Number.isInteger(value) && value >= 0 ? value : undefined;
}

function boundedProviderUsageJson(value: unknown): string {
  return boundedRedactedJson(value, ProviderUsageJsonMaxBytes);
}
