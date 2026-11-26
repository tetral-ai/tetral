import type { ProviderRules } from "./rules.js";

export const ZaiGLM52RuleIds = [
  "zai-unsupported-media",
  "zai-reasoning-remap",
  "zai-thinking-mode",
  "zai-effort-lowering",
  "zai-cache-absence",
  "zai-sampling-defaults",
  "zai-schema-passthrough",
  "zai-error-mapping",
  "zai-output-cap",
] as const;

export const ZaiGLM52DefaultEffort = "high" as const;

export const ZaiGLM52Rules: ProviderRules = {
  ruleIds: ZaiGLM52RuleIds,
  providerId: "zai",
  modelId: "glm-5.2",
  providerFamily: "openai-compatible",
  reasoning: {
    strategy: "provider-options",
    providerKey: "zai",
    fieldName: "reasoning_content",
    ensureAssistantReasoning: true,
  },
  scrubToolCallIds: false,
  cacheControl: undefined,
  supportedMedia: {
    exactMimes: [],
    mimePrefixes: [],
  },
  effort: {
    allowed: ["high", "max"],
    noEffortVariants: [""],
    providerKey: "zai",
    providerOptionKey: "reasoningEffort",
  },
  requestOptions: undefined,
  toolOptions: undefined,
  freeformTools: undefined,
  providerOptions: {
    zai: {
      thinking: { type: "enabled", clear_thinking: false },
      reasoningEffort: ZaiGLM52DefaultEffort,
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
