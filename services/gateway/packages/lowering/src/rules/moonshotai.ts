import { modelMediaSupport } from "@tetral/gateway-protocol/src/model-media.js";

import type { ProviderRules } from "./rules.js";

export const MoonshotKimiRuleIds = [
  "kimi-content-media-lowering",
  "kimi-cache-placement",
  "kimi-tool-streaming",
  "kimi-beta-effort-absence",
  "kimi-sampling-defaults",
  "kimi-schema-lowering",
  "kimi-error-mapping",
  "kimi-terminal-cache-usage",
  "kimi-output-cap",
] as const;

export const MoonshotKimiK31ProRules: ProviderRules = {
  ruleIds: MoonshotKimiRuleIds,
  providerId: "moonshotai",
  modelId: "kimi-k3.1-pro",
  providerFamily: "anthropic",
  reasoning: {
    strategy: "provider-metadata",
    metadataKey: "anthropic",
    preserveEmptySignedReasoning: true,
    preserveEmptyProviderMetadata: false,
    requireProviderMetadataContent: false,
    unmatchedReasoning: "empty-signature",
  },
  scrubToolCallIds: false,
  cacheControl: {
    placement: "content",
    providerKey: "anthropic",
    firstSystemMessages: 2,
    lastNonSystemMessages: 2,
  },
  supportedMedia: modelMediaSupport("moonshotai", "kimi-k3.1-pro"),
  effort: undefined,
  requestOptions: undefined,
  toolOptions: undefined,
  providerOptions: {
    anthropic: {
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
  schemaStrategy: "moonshot",
  structuredOutputStrategy: "unsupported",
  providerSpecificErrorRules: [],
};

export const MoonshotKimiK32FlashRules: ProviderRules = {
  ...MoonshotKimiK31ProRules,
  modelId: "kimi-k3.2-flash",
  supportedMedia: modelMediaSupport("moonshotai", "kimi-k3.2-flash"),
};
