import { modelMediaSupport } from "@tetral/gateway-protocol/src/model-media.js";

import type { ProviderRules } from "./rules.js";

export const StepFunStep5RuleIds = [
  "stepfun-media-lowering",
  "stepfun-reasoning-remap",
  "stepfun-effort-lowering",
  "stepfun-cache-absence",
  "stepfun-sampling-defaults",
  "stepfun-schema-passthrough",
  "stepfun-error-mapping",
  "stepfun-output-cap",
] as const;

export const StepFunStep5DefaultEffort = "high" as const;

export const StepFunStep5Rules: ProviderRules = {
  ruleIds: StepFunStep5RuleIds,
  providerId: "stepfun",
  modelId: "step-5",
  providerFamily: "openai-compatible",
  reasoning: {
    strategy: "provider-options",
    providerKey: "stepfun",
    fieldName: "reasoning_content",
    ensureAssistantReasoning: true,
  },
  scrubToolCallIds: false,
  cacheControl: undefined,
  supportedMedia: modelMediaSupport("stepfun", "step-5"),
  effort: {
    allowed: ["low", "medium", "high", "xhigh", "max"],
    noEffortVariants: [""],
    providerKey: "stepfun",
    providerOptionKey: "reasoningEffort",
  },
  requestOptions: undefined,
  toolOptions: undefined,
  providerOptions: {
    stepfun: {
      reasoningEffort: StepFunStep5DefaultEffort,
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
