import { modelMediaSupport } from "@tetral/gateway-protocol/src/model-media.js";

import type { ProviderRules } from "./rules.js";

export const MinimaxM4RuleIds = [
  "minimax-media-lowering",
  "minimax-reasoning-metadata",
  "minimax-cache-placement",
  "minimax-adaptive-thinking",
  "minimax-effort-lowering",
  "minimax-tool-streaming-absence",
  "minimax-sampling-defaults",
  "minimax-schema-passthrough",
  "minimax-error-mapping",
  "minimax-output-cap",
] as const;

export const MinimaxM4EffortTiers = ["low", "medium", "high", "xhigh", "max"] as const;

export const MinimaxM4DefaultEffort = "max" as const;

export const MinimaxM4Rules: ProviderRules = {
  ruleIds: MinimaxM4RuleIds,
  providerId: "minimax",
  modelId: "minimax-m4",
  providerFamily: "anthropic",
  reasoning: {
    strategy: "provider-metadata",
    metadataKey: "anthropic",
    preserveEmptySignedReasoning: true,
    preserveEmptyProviderMetadata: false,
    requireProviderMetadataContent: false,
    unmatchedReasoning: "empty-signature",
  },
  scrubToolCallIds: true,
  cacheControl: {
    placement: "content",
    providerKey: "anthropic",
    firstSystemMessages: 2,
    lastNonSystemMessages: 2,
  },
  supportedMedia: modelMediaSupport("minimax", "minimax-m4"),
  effort: {
    allowed: MinimaxM4EffortTiers,
    noEffortVariants: [""],
    providerKey: "anthropic",
    providerOptionKey: "effort",
  },
  requestOptions: undefined,
  toolOptions: undefined,
  providerOptions: {
    anthropic: {
      thinking: { type: "adaptive" },
      effort: MinimaxM4DefaultEffort,
      sendReasoning: true,
      toolStreaming: false,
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
