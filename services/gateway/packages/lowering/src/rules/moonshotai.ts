import type { ProviderRules } from "./rules.js";

export const MoonshotKimiK3RuleIds = [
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

export const MoonshotKimiK3DefaultEffort = undefined;

export const MoonshotKimiK3Rules: ProviderRules = {
  ruleIds: MoonshotKimiK3RuleIds,
  providerId: "moonshotai",
  modelId: "kimi-k3",
  providerFamily: "anthropic",
  reasoning: {
    strategy: "provider-metadata",
    metadataKey: "anthropic",
    preserveEmptySignedReasoning: true,
    preserveEmptyProviderMetadata: false,
    requireProviderMetadataContent: false,
    unmatchedReasoning: "text",
  },
  scrubToolCallIds: false,
  cacheControl: {
    placement: "content",
    providerKey: "anthropic",
    firstSystemMessages: 2,
    lastNonSystemMessages: 2,
  },
  supportedMedia: {
    exactMimes: ["application/pdf", "text/plain"],
    mimePrefixes: ["image/"],
  },
  effort: undefined,
  requestOptions: undefined,
  toolOptions: undefined,
  freeformTools: undefined,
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
