export type GatewaySupplyMode =
  | "anthropic-api-key"
  | "openai-api-key"
  | "openai-chatgpt-oauth"
  | "deepseek-api-key"
  | "moonshotai-api-key"
  | "moonshotai-code-api-key"
  | "zai-api-key"
  | "zai-coding-api-key"
  | "stepfun-api-key"
  | "minimax-api-key";

export type GatewaySupplyProviderId = "anthropic" | "openai" | "deepseek" | "moonshotai" | "zai" | "stepfun" | "minimax";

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
  readonly imageCountLimit: number;
  readonly imagePixelRule?: GatewayImagePixelRule | undefined;
  readonly pdfPageLimit: number;
  readonly supplyModeLimitOverrides?: Readonly<Partial<Record<GatewaySupplyMode, {
    readonly contextWindowTokens: number;
    readonly inputLimitTokens?: number | undefined;
  }>>> | undefined;
}

export interface GatewayImagePixelRule {
  readonly aboveImageCount: number;
  readonly maxEdgePx: number;
}

export interface GatewayModelLimits {
  readonly contextWindowTokens: number;
  readonly inputLimitTokens?: number | undefined;
  readonly outputTokenLimit: number;
}

export const GatewayModelCatalog: readonly GatewayModelCatalogEntry[] = [
  {
    providerId: "openai",
    modelId: "gpt-6.2-astra",
    apiModelId: "gpt-6.2-astra",
    supplyProviderId: "openai",
    providerFamily: "openai",
    supplyModes: ["openai-api-key", "openai-chatgpt-oauth"],
    baseURLs: ["https://api.openai.com", "https://chatgpt.com/backend-api/codex/responses"],
    platformHosted: true,
    modelContextWindowTokens: 1_050_000,
    modelOutputTokenLimit: 128_000,
    imageCountLimit: 1_500,
    pdfPageLimit: 100,
  },
  {
    providerId: "openai",
    modelId: "gpt-6.2-sol",
    apiModelId: "gpt-6.2-sol",
    supplyProviderId: "openai",
    providerFamily: "openai",
    supplyModes: ["openai-api-key", "openai-chatgpt-oauth"],
    baseURLs: ["https://api.openai.com", "https://chatgpt.com/backend-api/codex/responses"],
    platformHosted: true,
    modelContextWindowTokens: 1_050_000,
    modelOutputTokenLimit: 128_000,
    imageCountLimit: 1_500,
    pdfPageLimit: 100,
  },
  {
    providerId: "openai",
    modelId: "gpt-6-luna",
    apiModelId: "gpt-6-luna",
    supplyProviderId: "openai",
    providerFamily: "openai",
    supplyModes: ["openai-api-key", "openai-chatgpt-oauth"],
    baseURLs: ["https://api.openai.com", "https://chatgpt.com/backend-api/codex/responses"],
    platformHosted: true,
    modelContextWindowTokens: 1_050_000,
    modelOutputTokenLimit: 128_000,
    imageCountLimit: 1_500,
    pdfPageLimit: 100,
  },
  {
    providerId: "anthropic",
    modelId: "claude-opus-5-5",
    apiModelId: "claude-opus-5-5",
    supplyProviderId: "anthropic",
    providerFamily: "anthropic",
    supplyModes: ["anthropic-api-key"],
    baseURLs: ["https://api.anthropic.com"],
    platformHosted: true,
    modelContextWindowTokens: 1_000_000,
    modelOutputTokenLimit: 128_000,
    imageCountLimit: 600,
    imagePixelRule: { aboveImageCount: 20, maxEdgePx: 2_000 },
    pdfPageLimit: 600,
  },
  {
    providerId: "anthropic",
    modelId: "claude-fable-5-2",
    apiModelId: "claude-fable-5-2",
    supplyProviderId: "anthropic",
    providerFamily: "anthropic",
    supplyModes: ["anthropic-api-key"],
    baseURLs: ["https://api.anthropic.com"],
    platformHosted: true,
    modelContextWindowTokens: 1_000_000,
    modelOutputTokenLimit: 128_000,
    imageCountLimit: 600,
    imagePixelRule: { aboveImageCount: 20, maxEdgePx: 2_000 },
    pdfPageLimit: 600,
  },
  {
    providerId: "anthropic",
    modelId: "claude-sonnet-5-5",
    apiModelId: "claude-sonnet-5-5",
    supplyProviderId: "anthropic",
    providerFamily: "anthropic",
    supplyModes: ["anthropic-api-key"],
    baseURLs: ["https://api.anthropic.com"],
    platformHosted: true,
    modelContextWindowTokens: 1_000_000,
    modelOutputTokenLimit: 128_000,
    imageCountLimit: 600,
    imagePixelRule: { aboveImageCount: 20, maxEdgePx: 2_000 },
    pdfPageLimit: 600,
  },
  {
    providerId: "anthropic",
    modelId: "claude-haiku-5-5",
    apiModelId: "claude-haiku-5-5",
    supplyProviderId: "anthropic",
    providerFamily: "anthropic",
    supplyModes: ["anthropic-api-key"],
    baseURLs: ["https://api.anthropic.com"],
    platformHosted: true,
    modelContextWindowTokens: 1_000_000,
    modelOutputTokenLimit: 128_000,
    imageCountLimit: 600,
    imagePixelRule: { aboveImageCount: 20, maxEdgePx: 2_000 },
    pdfPageLimit: 600,
  },
  {
    providerId: "deepseek",
    modelId: "deepseek-flash",
    apiModelId: "deepseek-flash",
    supplyProviderId: "deepseek",
    providerFamily: "openai-compatible",
    supplyModes: ["deepseek-api-key"],
    baseURLs: ["https://api.deepseek.com"],
    platformHosted: true,
    modelContextWindowTokens: 1_000_000,
    modelOutputTokenLimit: 384_000,
    imageCountLimit: 600,
    imagePixelRule: { aboveImageCount: 14, maxEdgePx: 4_096 },
    pdfPageLimit: 0,
  },
  {
    providerId: "moonshotai",
    modelId: "kimi-k3.1-pro",
    apiModelId: "k3.1-pro",
    supplyProviderId: "moonshotai",
    providerFamily: "anthropic",
    supplyModes: ["moonshotai-api-key", "moonshotai-code-api-key"],
    baseURLs: ["https://api.kimi.com/coding/v1"],
    platformHosted: false,
    modelContextWindowTokens: 1_048_576,
    modelOutputTokenLimit: 131_072,
    imageCountLimit: 100,
    pdfPageLimit: 0,
  },
  {
    providerId: "moonshotai",
    modelId: "kimi-k3.2-flash",
    apiModelId: "k3.2-flash",
    supplyProviderId: "moonshotai",
    providerFamily: "anthropic",
    supplyModes: ["moonshotai-code-api-key"],
    baseURLs: ["https://api.kimi.com/coding/v1"],
    platformHosted: false,
    modelContextWindowTokens: 1_048_576,
    modelOutputTokenLimit: 131_072,
    imageCountLimit: 100,
    pdfPageLimit: 0,
  },
  {
    providerId: "zai",
    modelId: "glm-5.4",
    apiModelId: "glm-5.4",
    supplyProviderId: "zai",
    providerFamily: "openai-compatible",
    supplyModes: ["zai-api-key", "zai-coding-api-key"],
    baseURLs: ["https://api.z.ai/api/coding/paas/v4"],
    platformHosted: false,
    modelContextWindowTokens: 1_000_000,
    modelOutputTokenLimit: 128_000,
    imageCountLimit: 100,
    imagePixelRule: { aboveImageCount: 0, maxEdgePx: 6_000 },
    pdfPageLimit: 100,
  },
  {
    providerId: "stepfun",
    modelId: "step-5",
    apiModelId: "step-5",
    supplyProviderId: "stepfun",
    providerFamily: "openai-compatible",
    supplyModes: ["stepfun-api-key"],
    baseURLs: ["https://api.stepfun.com/v1"],
    platformHosted: true,
    modelContextWindowTokens: 1_000_000,
    modelOutputTokenLimit: 65_536,
    imageCountLimit: 60,
    pdfPageLimit: 0,
  },
  {
    providerId: "minimax",
    modelId: "minimax-m4",
    apiModelId: "MiniMax-M4",
    supplyProviderId: "minimax",
    providerFamily: "anthropic",
    supplyModes: ["minimax-api-key"],
    baseURLs: ["https://api.minimax.cn/anthropic/v1"],
    platformHosted: true,
    modelContextWindowTokens: 1_000_000,
    modelOutputTokenLimit: 262_144,
    imageCountLimit: 200,
    pdfPageLimit: 0,
  },
];

export interface GatewayStandardRoute {
  readonly baseURL: string;
  readonly supplyMode: Extract<GatewaySupplyMode, "moonshotai-api-key" | "zai-api-key">;
  readonly models: Readonly<Record<string, string>>;
}

export const GatewayStandardRoutes: Readonly<Partial<Record<string, GatewayStandardRoute>>> = {
  moonshotai: { baseURL: "https://api.moonshot.cn/v1", supplyMode: "moonshotai-api-key", models: { "moonshotai/kimi-k3.1-pro": "kimi-k3.1-pro" } },
  zai: { baseURL: "https://api.z.ai/api/paas/v4", supplyMode: "zai-api-key", models: { "zai/glm-5.4": "glm-5.4" } },
};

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

export interface GatewayModelLimitsDescription {
  readonly contextWindowTokens: number;
  readonly inputLimitTokens?: number;
  readonly outputTokenLimit: number;
  readonly nativeContextWindowTokens: number;
}

export function describeGatewayModelLimits(
  entry: GatewayModelCatalogEntry,
  supplyMode: GatewaySupplyMode | undefined,
): GatewayModelLimitsDescription {
  const limits = supplyMode === undefined
    ? { contextWindowTokens: entry.modelContextWindowTokens, inputLimitTokens: undefined, outputTokenLimit: entry.modelOutputTokenLimit }
    : routeEffectiveGatewayModelLimits(entry, supplyMode);
  return {
    contextWindowTokens: limits.contextWindowTokens,
    ...(limits.inputLimitTokens === undefined ? {} : { inputLimitTokens: limits.inputLimitTokens }),
    outputTokenLimit: limits.outputTokenLimit,
    nativeContextWindowTokens: entry.modelContextWindowTokens,
  };
}
