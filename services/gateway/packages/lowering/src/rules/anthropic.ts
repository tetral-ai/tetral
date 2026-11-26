import { modelMediaSupport } from "@tetral/gateway-protocol/src/model-media.js";

import type { ProviderRules } from "./rules.js";

export const AnthropicRuleIds = [
  "anthropic-content-normalization",
  "anthropic-tool-id-scrubbing",
  "anthropic-media-lowering",
  "anthropic-cache-placement",
  "anthropic-adaptive-thinking",
  "anthropic-reasoning-metadata",
  "anthropic-header-absence",
  "anthropic-sampling-defaults",
  "anthropic-schema-passthrough",
  "anthropic-error-mapping",
  "anthropic-output-cap",
] as const;

export const AnthropicEffortTiers = ["low", "medium", "high", "xhigh", "max"] as const;

function anthropicRules(modelId: string, defaultEffort: (typeof AnthropicEffortTiers)[number]): ProviderRules {
  return {
    ruleIds: AnthropicRuleIds,
    providerId: "anthropic",
    modelId,
    providerFamily: "anthropic",
    reasoning: {
      strategy: "provider-metadata",
      metadataKey: "anthropic",
      preserveEmptySignedReasoning: true,
      preserveEmptyProviderMetadata: false,
      requireProviderMetadataContent: false,
      unmatchedReasoning: "text",
    },
    scrubToolCallIds: true,
    cacheControl: {
      placement: "message",
      providerKey: "anthropic",
      firstSystemMessages: 2,
      lastNonSystemMessages: 2,
    },
    supportedMedia: modelMediaSupport("anthropic", modelId),
    effort: {
      allowed: AnthropicEffortTiers,
      noEffortVariants: [""],
      providerKey: "anthropic",
      providerOptionKey: "effort",
    },
    requestOptions: undefined,
    toolOptions: undefined,
    freeformTools: undefined,
    providerOptions: {
      anthropic: {
        thinking: { type: "adaptive", display: "summarized" },
        effort: defaultEffort,
        sendReasoning: true,
      },
    },
    dynamicProviderOptions: undefined,
    headers: {},
    sampling: {
      temperature: undefined,
      topP: undefined,
      topK: undefined,
    },
    maxOutputTokens: "clamp",
    schemaStrategy: "passthrough",
    structuredOutputStrategy: "native_json_schema",
    providerSpecificErrorRules: [],
  };
}

export const AnthropicOpus55Rules: ProviderRules = anthropicRules("claude-opus-5-5", "medium");

export const AnthropicFable52Rules: ProviderRules = anthropicRules("claude-fable-5-2", "high");

export const AnthropicSonnet55Rules: ProviderRules = anthropicRules("claude-sonnet-5-5", "high");

export const AnthropicHaiku55Rules: ProviderRules = anthropicRules("claude-haiku-5-5", "medium");
