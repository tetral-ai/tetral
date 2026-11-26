import { modelMediaSupport } from "@tetral/gateway-protocol/src/model-media.js";

import type { ProviderRules } from "./rules.js";

export const DeepSeekRuleIds = [
  "deepseek-reasoning-default",
  "deepseek-reasoning-remap",
  "deepseek-media-lowering",
  "deepseek-provider-options",
  "deepseek-effort-lowering",
  "deepseek-sampling-defaults",
  "deepseek-cache-absence",
  "deepseek-schema-passthrough",
  "deepseek-error-mapping",
  "deepseek-output-cap",
] as const;

export const DeepSeekFlashDefaultEffort = "high" as const;

export const DeepSeekFlashRules: ProviderRules = {
  ruleIds: DeepSeekRuleIds,
  providerId: "deepseek",
  modelId: "deepseek-flash",
  providerFamily: "openai-compatible",
  reasoning: {
    strategy: "provider-options",
    providerKey: "deepseek",
    fieldName: "reasoning_content",
    ensureAssistantReasoning: true,
  },
  scrubToolCallIds: false,
  cacheControl: undefined,
  supportedMedia: modelMediaSupport("deepseek", "deepseek-flash"),
  effort: {
    allowed: ["low", "medium", "high", "max"],
    noEffortVariants: [""],
    providerKey: "deepseek",
    providerOptionKey: "reasoningEffort",
  },
  requestOptions: undefined,
  toolOptions: undefined,
  freeformTools: undefined,
  providerOptions: {
    deepseek: {
      reasoningEffort: DeepSeekFlashDefaultEffort,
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
  structuredOutputStrategy: "json_object",
  providerSpecificErrorRules: [],
};
