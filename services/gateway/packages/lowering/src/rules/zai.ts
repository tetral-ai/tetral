import { modelMediaSupport } from "@tetral/gateway-protocol/src/model-media.js";

import type { ProviderRules } from "./rules.js";

export const ZaiGLMRuleIds = [
  "zai-media-lowering",
  "zai-reasoning-remap",
  "zai-thinking-mode",
  "zai-effort-lowering",
  "zai-cache-absence",
  "zai-sampling-defaults",
  "zai-schema-passthrough",
  "zai-error-mapping",
  "zai-output-cap",
] as const;

export const ZaiGLM54DefaultEffort = "max" as const;

export const ZaiGLM54Rules: ProviderRules = {
  ruleIds: ZaiGLMRuleIds,
  providerId: "zai",
  modelId: "glm-5.4",
  providerFamily: "openai-compatible",
  reasoning: {
    strategy: "provider-options",
    providerKey: "zai",
    fieldName: "reasoning_content",
    ensureAssistantReasoning: true,
  },
  scrubToolCallIds: false,
  cacheControl: undefined,
  supportedMedia: modelMediaSupport("zai", "glm-5.4"),
  effort: {
    allowed: ["low", "high", "max"],
    noEffortVariants: [""],
    providerKey: "zai",
    providerOptionKey: "reasoningEffort",
  },
  requestOptions: undefined,
  toolOptions: undefined,
  providerOptions: {
    zai: {
      thinking: { type: "enabled", clear_thinking: false },
      reasoningEffort: ZaiGLM54DefaultEffort,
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
  structuredOutputStrategy: "unsupported",
  providerSpecificErrorRules: [],
};
