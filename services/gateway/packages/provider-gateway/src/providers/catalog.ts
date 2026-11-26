export type GatewaySupplyMode =
  | "anthropic-api-key"
  | "openai-api-key"
  | "openai-chatgpt-oauth"
  | "deepseek-api-key"
  | "moonshotai-code-api-key"
  | "zai-coding-api-key";

export type GatewaySupplyProviderId = "anthropic" | "openai" | "deepseek" | "moonshotai" | "zai";

export interface GatewayModelCatalogEntry {
  readonly providerId: string;
  readonly modelId: string;
  readonly apiModelId: string;
  readonly supplyProviderId: GatewaySupplyProviderId;
  readonly providerFamily: "anthropic" | "openai" | "openai-compatible";
  readonly supplyModes: readonly GatewaySupplyMode[];
  readonly baseURLs: readonly string[];
  readonly platformHosted: boolean;
  readonly modelContextWindowTokens: number;
  readonly modelOutputTokenLimit: number;
  readonly supplyModeLimitOverrides?: Readonly<Partial<Record<GatewaySupplyMode, {
    readonly contextWindowTokens: number;
    readonly inputLimitTokens?: number | undefined;
  }>>> | undefined;
}

export interface GatewayModelLimits {
  readonly contextWindowTokens: number;
  readonly inputLimitTokens?: number | undefined;
  readonly outputTokenLimit: number;
}

export const GatewayModelCatalog: readonly GatewayModelCatalogEntry[] = [
  {
    providerId: "openai",
    modelId: "gpt-5.5",
    apiModelId: "gpt-5.5",
    supplyProviderId: "openai",
    providerFamily: "openai",
    supplyModes: ["openai-api-key", "openai-chatgpt-oauth"],
    baseURLs: ["https://api.openai.com", "https://chatgpt.com/backend-api/codex/responses"],
    platformHosted: true,
    modelContextWindowTokens: 1_050_000,
    modelOutputTokenLimit: 128_000,
    supplyModeLimitOverrides: {
      "openai-chatgpt-oauth": {
        contextWindowTokens: 400_000,
        inputLimitTokens: 272_000,
      },
    },
  },
  {
    providerId: "openai",
    modelId: "gpt-5.6-sol",
    apiModelId: "gpt-5.6-sol",
    supplyProviderId: "openai",
    providerFamily: "openai",
    supplyModes: ["openai-api-key", "openai-chatgpt-oauth"],
    baseURLs: ["https://api.openai.com", "https://chatgpt.com/backend-api/codex/responses"],
    platformHosted: true,
    modelContextWindowTokens: 1_050_000,
    modelOutputTokenLimit: 128_000,
    supplyModeLimitOverrides: {
      "openai-chatgpt-oauth": {
        contextWindowTokens: 500_000,
        inputLimitTokens: 372_000,
      },
    },
  },
  {
    providerId: "anthropic",
    modelId: "claude-opus-4-8",
    apiModelId: "claude-opus-4-8",
    supplyProviderId: "anthropic",
    providerFamily: "anthropic",
    supplyModes: ["anthropic-api-key"],
    baseURLs: ["https://api.anthropic.com"],
    platformHosted: true,
    modelContextWindowTokens: 1_000_000,
    modelOutputTokenLimit: 128_000,
  },
  {
    providerId: "anthropic",
    modelId: "claude-fable-5",
    apiModelId: "claude-fable-5",
    supplyProviderId: "anthropic",
    providerFamily: "anthropic",
    supplyModes: ["anthropic-api-key"],
    baseURLs: ["https://api.anthropic.com"],
    platformHosted: true,
    modelContextWindowTokens: 1_000_000,
    modelOutputTokenLimit: 128_000,
  },
  {
    providerId: "deepseek",
    modelId: "deepseek-v4-pro",
    apiModelId: "deepseek-v4-pro",
    supplyProviderId: "deepseek",
    providerFamily: "openai-compatible",
    supplyModes: ["deepseek-api-key"],
    baseURLs: ["https://api.deepseek.com"],
    platformHosted: true,
    modelContextWindowTokens: 1_000_000,
    modelOutputTokenLimit: 384_000,
  },
  {
    providerId: "moonshotai",
    modelId: "kimi-k3",
    apiModelId: "k3",
    supplyProviderId: "moonshotai",
    providerFamily: "anthropic",
    supplyModes: ["moonshotai-code-api-key"],
    baseURLs: ["https://api.kimi.com/coding/v1"],
    platformHosted: false,
    modelContextWindowTokens: 1_048_576,
    modelOutputTokenLimit: 131_072,
  },
  {
    providerId: "zai",
    modelId: "glm-5.2",
    apiModelId: "glm-5.2",
    supplyProviderId: "zai",
    providerFamily: "openai-compatible",
    supplyModes: ["zai-coding-api-key"],
    baseURLs: ["https://api.z.ai/api/coding/paas/v4"],
    platformHosted: false,
    modelContextWindowTokens: 1_048_576,
    modelOutputTokenLimit: 131_072,
  },
];

export function lookupGatewayModel(providerId: string, modelId: string): GatewayModelCatalogEntry | undefined {
  return GatewayModelCatalog.find((entry) => entry.providerId === providerId && entry.modelId === modelId);
}

export function routeEffectiveGatewayModelLimits(
  entry: GatewayModelCatalogEntry,
  supplyMode: GatewaySupplyMode,
): GatewayModelLimits {
  const override = entry.supplyModeLimitOverrides?.[supplyMode];
  return {
    contextWindowTokens: override?.contextWindowTokens ?? entry.modelContextWindowTokens,
    inputLimitTokens: override?.inputLimitTokens,
    outputTokenLimit: entry.modelOutputTokenLimit,
  };
}
