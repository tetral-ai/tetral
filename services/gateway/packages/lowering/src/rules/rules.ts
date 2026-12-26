export interface ProviderRules {
  readonly ruleIds: readonly string[];
  readonly providerId: string;
  readonly modelId: string;
  readonly providerFamily: "anthropic" | "openai" | "openai-compatible";
  readonly reasoning: ProviderReasoningRules;
  readonly scrubToolCallIds: boolean;
  readonly cacheControl: ProviderCacheControlRules | undefined;
  readonly supportedMedia: ProviderMediaSupport;
  readonly effort: ProviderEffortRules | undefined;
  readonly requestOptions: ProviderRequestOptionRules | undefined;
  readonly toolOptions: ProviderToolOptionRules | undefined;
  readonly providerOptions: Readonly<Record<string, unknown>>;
  readonly dynamicProviderOptions: ProviderDynamicOptionRules | undefined;
  readonly headers: Readonly<Record<string, string>>;
  readonly sampling: ProviderSamplingRules;
  readonly maxOutputTokens: "clamp" | "omit";
  readonly maxOutputTokensField?: "max_completion_tokens";
  readonly schemaStrategy: "passthrough" | "openai-codex" | "moonshot";
  readonly structuredOutputStrategy: "native_json_schema" | "json_object" | "unsupported";
  readonly providerSpecificErrorRules: readonly string[];
}

export type ProviderReasoningRules =
  | ProviderMetadataReasoningRules
  | ProviderOptionsReasoningRules;

export interface ProviderMetadataReasoningRules {
  readonly strategy: "provider-metadata";
  readonly metadataKey: string;
  readonly preserveEmptySignedReasoning: boolean;
  readonly preserveEmptyProviderMetadata: boolean;
  readonly requireProviderMetadataContent: boolean;
  readonly unmatchedReasoning: "drop" | "empty-signature";
  readonly stripProviderMetadataKeys?: readonly string[];
}

export interface ProviderOptionsReasoningRules {
  readonly strategy: "provider-options";
  readonly providerKey: string;
  readonly fieldName: "reasoning_content";
  readonly ensureAssistantReasoning: boolean;
}

export interface ProviderCacheControlRules {
  readonly placement: "message" | "content";
  readonly providerKey: string;
  readonly firstSystemMessages: number;
  readonly lastNonSystemMessages: number;
}

export interface ProviderMediaSupport {
  readonly exactMimes: readonly string[];
  readonly mimePrefixes: readonly string[];
}

export interface ProviderEffortRules {
  readonly allowed: readonly string[];
  readonly noEffortVariants: readonly string[];
  readonly providerKey: string;
  readonly providerOptionKey: string;
}

export interface ProviderRequestOptionRules {
  readonly providerKey: string;
  readonly promptCacheKeyField?: "promptCacheKey";
  readonly promptCacheKeySource?: "session_id";
}

export interface ProviderToolOptionRules {
  readonly providerKey: string;
  readonly strict?: false;
}

export interface ProviderDynamicOptionRules {
  readonly providerKey: string;
  readonly thinkingBudget?: {
    readonly type: "enabled";
    readonly maxBudgetTokens: number;
  };
}

export interface ProviderSamplingRules {
  readonly temperature: number | undefined;
  readonly topP: number | undefined;
  readonly topK: number | undefined;
}
