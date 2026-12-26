import { modelMediaSupport } from "@tetral/gateway-protocol/src/model-media.js";

import type { ProviderRules } from "./rules.js";

export const OpenAIRuleIds = [
  "openai-reasoning-metadata",
  "openai-effort-lowering",
  "openai-request-options",
  "openai-tool-strictness",
  "openai-base-reasoning",
  "openai-output-cap-omission",
  "openai-media-lowering",
  "openai-header-absence",
  "openai-sampling-defaults",
  "openai-schema-lowering",
  "openai-error-mapping",
  "openai-output-cap",
] as const;

export const OpenAIEffortTiers = ["low", "medium", "high", "xhigh", "max"] as const;

export const OpenAIDefaultEffort = "medium" as const;

function openAIRules(
  modelId: string,
  structuredOutputStrategy: ProviderRules["structuredOutputStrategy"],
  efforts: readonly string[] = OpenAIEffortTiers,
): ProviderRules {
  return {
    ruleIds: OpenAIRuleIds,
    providerId: "openai",
    modelId,
    providerFamily: "openai",
    reasoning: {
      strategy: "provider-metadata",
      metadataKey: "openai",
      preserveEmptySignedReasoning: false,
      preserveEmptyProviderMetadata: true,
      requireProviderMetadataContent: true,
      unmatchedReasoning: "drop",
      stripProviderMetadataKeys: ["id", "itemId", "item_id"],
    },
    scrubToolCallIds: false,
    cacheControl: undefined,
    supportedMedia: modelMediaSupport("openai", modelId),
    effort: {
      allowed: efforts,
      noEffortVariants: [""],
      providerKey: "openai",
      providerOptionKey: "reasoningEffort",
    },
    requestOptions: {
      providerKey: "openai",
      promptCacheKeyField: "promptCacheKey",
      promptCacheKeySource: "session_id",
    },
    toolOptions: {
      providerKey: "openai",
      strict: false,
    },
    providerOptions: {
      openai: {
        store: false,
        promptCacheKey: "",
        textVerbosity: "low",
        reasoningEffort: OpenAIDefaultEffort,
        reasoningSummary: "auto",
        include: ["reasoning.encrypted_content"],
        forceReasoning: true,
      },
    },
    dynamicProviderOptions: undefined,
    headers: {},
    sampling: {
      temperature: undefined,
      topP: undefined,
      topK: undefined,
    },
    maxOutputTokens: "omit",
    schemaStrategy: "openai-codex",
    structuredOutputStrategy,
    providerSpecificErrorRules: [
      "404_retryable",
      "usage_not_included_non_retryable",
      "insufficient_quota_non_retryable",
      "invalid_prompt_non_retryable",
      "server_is_overloaded_retryable",
      "server_error_retryable",
    ],
  };
}

export const OpenAIGPT62AstraRules: ProviderRules = openAIRules("gpt-6.2-astra", "unsupported");

export const OpenAIGPT62SolRules: ProviderRules = openAIRules("gpt-6.2-sol", "unsupported");

export const OpenAIGPT6LunaRules: ProviderRules = openAIRules("gpt-6-luna", "native_json_schema", ["none", ...OpenAIEffortTiers]);
