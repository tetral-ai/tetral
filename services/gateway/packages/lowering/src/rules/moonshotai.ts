import { modelMediaSupport } from "@tetral/gateway-protocol/src/model-media.js";

import type { ProviderRules } from "./rules.js";

export const MoonshotKimiRuleIds = [
  "kimi-content-media-lowering",
  "kimi-cache-placement",
  "kimi-tool-streaming",
  "kimi-effort-lowering",
  "kimi-sampling-defaults",
  "kimi-schema-lowering",
  "kimi-error-mapping",
  "kimi-terminal-cache-usage",
  "kimi-output-cap",
] as const;

export const MoonshotKimiEfforts = ["low", "high", "max"] as const;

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
  effort: {
    allowed: MoonshotKimiEfforts,
    noEffortVariants: [""],
    providerKey: "anthropic",
    providerOptionKey: "effort",
  },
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

export const MoonshotKimiChatRuleIds = [
  "kimi-chat-media-lowering",
  "kimi-chat-reasoning-remap",
  "kimi-chat-effort-lowering",
  "kimi-chat-cache-absence",
  "kimi-chat-sampling-defaults",
  "kimi-chat-schema-lowering",
  "kimi-chat-error-mapping",
  "kimi-chat-output-cap",
] as const;

export const MoonshotKimiK31ProChatRules: ProviderRules = {
  ruleIds: MoonshotKimiChatRuleIds,
  providerId: "moonshotai",
  modelId: "kimi-k3.1-pro",
  providerFamily: "openai-compatible",
  reasoning: {
    strategy: "provider-options",
    providerKey: "moonshotai",
    fieldName: "reasoning_content",
    ensureAssistantReasoning: true,
  },
  scrubToolCallIds: false,
  cacheControl: undefined,
  supportedMedia: modelMediaSupport("moonshotai", "kimi-k3.1-pro"),
  effort: {
    allowed: MoonshotKimiEfforts,
    noEffortVariants: [""],
    providerKey: "moonshotai",
    providerOptionKey: "reasoningEffort",
  },
  requestOptions: undefined,
  toolOptions: undefined,
  providerOptions: {},
  dynamicProviderOptions: undefined,
  headers: {},
  sampling: {
    temperature: undefined,
    topP: undefined,
    topK: undefined,
  },
  maxOutputTokens: "clamp",
  maxOutputTokensField: "max_completion_tokens",
  schemaStrategy: "moonshot",
  structuredOutputStrategy: "unsupported",
  providerSpecificErrorRules: [],
};
