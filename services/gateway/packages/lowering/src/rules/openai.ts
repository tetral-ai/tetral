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

export const OpenAIGPT55DefaultEffort = "medium" as const;

export const OpenAIGPT55Rules: ProviderRules = {
  ruleIds: OpenAIRuleIds,
  providerId: "openai",
  modelId: "gpt-5.5",
  providerFamily: "openai",
  reasoning: {
    strategy: "provider-metadata",
    metadataKey: "openai",
    preserveEmptySignedReasoning: false,
    preserveEmptyProviderMetadata: true,
    requireProviderMetadataContent: true,
    unmatchedReasoning: "text",
    stripProviderMetadataKeys: ["id", "itemId", "item_id"],
  },
  scrubToolCallIds: false,
  cacheControl: undefined,
  supportedMedia: {
    exactMimes: ["application/pdf"],
    mimePrefixes: ["image/"],
  },
  effort: {
    allowed: ["none", "low", "medium", "high", "xhigh"],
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
  freeformTools: "openai-custom",
  providerOptions: {
    openai: {
      store: false,
      promptCacheKey: "",
      textVerbosity: "low",
      reasoningEffort: OpenAIGPT55DefaultEffort,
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
  structuredOutputStrategy: "unsupported",
  providerSpecificErrorRules: [
    "404_retryable",
    "usage_not_included_non_retryable",
    "insufficient_quota_non_retryable",
    "invalid_prompt_non_retryable",
    "server_is_overloaded_retryable",
    "server_error_retryable",
  ],
};

export const OpenAIGPT56SolDefaultEffort = "medium" as const;
export const OpenAIGPT56SolEffortTiers = ["none", "low", "medium", "high", "xhigh"] as const;

export const OpenAIGPT56SolRules: ProviderRules = {
  ...OpenAIGPT55Rules,
  modelId: "gpt-5.6-sol",
  effort: {
    ...OpenAIGPT55Rules.effort!,
    allowed: OpenAIGPT56SolEffortTiers,
  },
  providerOptions: {
    openai: {
      store: false,
      promptCacheKey: "",
      textVerbosity: "low",
      reasoningEffort: OpenAIGPT56SolDefaultEffort,
      reasoningSummary: "auto",
      include: ["reasoning.encrypted_content"],
      forceReasoning: true,
    },
  },
};
