import { describe, expect, test } from "bun:test";
import { GatewayProviderRules, lookupGatewayProviderRules } from "@tetral/gateway-lowering/src/rules/index.js";
import { ModelMediaModelIds, modelMediaSupport } from "@tetral/gateway-protocol/src/model-media.js";
import {
  describeGatewayModelLimits,
  GatewayModelCatalog,
  lookupGatewayModel,
  routeEffectiveGatewayModelLimits,
} from "../../src/providers/catalog.js";

const lineup = [
  "openai/gpt-6.2-astra",
  "openai/gpt-6.2-sol",
  "openai/gpt-6-luna",
  "anthropic/claude-opus-5-5",
  "anthropic/claude-fable-5-2",
  "anthropic/claude-sonnet-5-5",
  "anthropic/claude-haiku-5-5",
  "deepseek/deepseek-flash",
  "moonshotai/kimi-k3.1-pro",
  "moonshotai/kimi-k3.2-flash",
  "zai/glm-5.4",
  "stepfun/step-5",
  "minimax/minimax-m4",
];

function byModel<T>(value: (entry: (typeof GatewayModelCatalog)[number]) => T): Record<string, T> {
  return Object.fromEntries(GatewayModelCatalog.map((entry) => [`${entry.providerId}/${entry.modelId}`, value(entry)]));
}

describe("Gateway model catalog", () => {
  test("holds the lineup in its order, as the lowering rules and the media table do", () => {
    expect(GatewayModelCatalog.map((entry) => `${entry.providerId}/${entry.modelId}`)).toEqual(lineup);
    expect(GatewayProviderRules.map((rules) => `${rules.providerId}/${rules.modelId}`)).toEqual(lineup);
    expect(ModelMediaModelIds).toEqual(lineup);
    for (const entry of GatewayModelCatalog) {
      expect(entry.modelContextWindowTokens, entry.modelId).toBeGreaterThan(0);
      expect(entry.modelOutputTokenLimit, entry.modelId).toBeGreaterThan(0);
      expect(Number.isInteger(entry.imageCountLimit), entry.modelId).toBe(true);
    }
  });

  test("holds the published provider model ID, supply, endpoint and hosting of each model", () => {
    expect(byModel((entry) => [entry.apiModelId, entry.supplyProviderId, entry.providerFamily, entry.supplyModes, entry.baseURLs, entry.platformHosted])).toEqual({
      "openai/gpt-6.2-astra": ["gpt-6.2-astra", "openai", "openai", ["openai-api-key", "openai-chatgpt-oauth"], ["https://api.openai.com", "https://chatgpt.com/backend-api/codex/responses"], true],
      "openai/gpt-6.2-sol": ["gpt-6.2-sol", "openai", "openai", ["openai-api-key", "openai-chatgpt-oauth"], ["https://api.openai.com", "https://chatgpt.com/backend-api/codex/responses"], true],
      "openai/gpt-6-luna": ["gpt-6-luna", "openai", "openai", ["openai-api-key", "openai-chatgpt-oauth"], ["https://api.openai.com", "https://chatgpt.com/backend-api/codex/responses"], true],
      "anthropic/claude-opus-5-5": ["claude-opus-5-5", "anthropic", "anthropic", ["anthropic-api-key"], ["https://api.anthropic.com"], true],
      "anthropic/claude-fable-5-2": ["claude-fable-5-2", "anthropic", "anthropic", ["anthropic-api-key"], ["https://api.anthropic.com"], true],
      "anthropic/claude-sonnet-5-5": ["claude-sonnet-5-5", "anthropic", "anthropic", ["anthropic-api-key"], ["https://api.anthropic.com"], true],
      "anthropic/claude-haiku-5-5": ["claude-haiku-5-5", "anthropic", "anthropic", ["anthropic-api-key"], ["https://api.anthropic.com"], true],
      "deepseek/deepseek-flash": ["deepseek-flash", "deepseek", "openai-compatible", ["deepseek-api-key"], ["https://api.deepseek.com"], true],
      "moonshotai/kimi-k3.1-pro": ["k3.1-pro", "moonshotai", "anthropic", ["moonshotai-api-key", "moonshotai-code-api-key"], ["https://api.kimi.com/coding/v1"], false],
      "moonshotai/kimi-k3.2-flash": ["k3.2-flash", "moonshotai", "anthropic", ["moonshotai-code-api-key"], ["https://api.kimi.com/coding/v1"], false],
      "zai/glm-5.4": ["glm-5.4", "zai", "openai-compatible", ["zai-api-key", "zai-coding-api-key"], ["https://api.z.ai/api/coding/paas/v4"], false],
      "stepfun/step-5": ["step-5", "stepfun", "openai-compatible", ["stepfun-api-key"], ["https://api.stepfun.com/v1"], true],
      "minimax/minimax-m4": ["MiniMax-M4", "minimax", "anthropic", ["minimax-api-key"], ["https://api.minimax.cn/anthropic/v1"], true],
    });
  });

  test("holds each model's published token, image and PDF limits", () => {
    expect(byModel((entry) => [entry.modelContextWindowTokens, entry.modelOutputTokenLimit, entry.imageCountLimit, entry.imagePixelRule, entry.pdfPageLimit])).toEqual({
      "openai/gpt-6.2-astra": [1_050_000, 128_000, 1_500, undefined, 100],
      "openai/gpt-6.2-sol": [1_050_000, 128_000, 1_500, undefined, 100],
      "openai/gpt-6-luna": [1_050_000, 128_000, 1_500, undefined, 100],
      "anthropic/claude-opus-5-5": [1_000_000, 128_000, 600, { aboveImageCount: 20, maxEdgePx: 2_000 }, 600],
      "anthropic/claude-fable-5-2": [1_000_000, 128_000, 600, { aboveImageCount: 20, maxEdgePx: 2_000 }, 600],
      "anthropic/claude-sonnet-5-5": [1_000_000, 128_000, 600, { aboveImageCount: 20, maxEdgePx: 2_000 }, 600],
      "anthropic/claude-haiku-5-5": [1_000_000, 128_000, 600, { aboveImageCount: 20, maxEdgePx: 2_000 }, 600],
      "deepseek/deepseek-flash": [1_000_000, 384_000, 600, { aboveImageCount: 14, maxEdgePx: 4_096 }, 0],
      "moonshotai/kimi-k3.1-pro": [1_048_576, 131_072, 100, undefined, 0],
      "moonshotai/kimi-k3.2-flash": [1_048_576, 131_072, 100, undefined, 0],
      "zai/glm-5.4": [1_000_000, 128_000, 100, { aboveImageCount: 0, maxEdgePx: 6_000 }, 100],
      "stepfun/step-5": [1_000_000, 65_536, 60, undefined, 0],
      "minimax/minimax-m4": [1_000_000, 262_144, 200, undefined, 0],
    });
  });

  test("takes exactly the media the model's limits allow, a PDF and images and nothing else, in its lowering record as in the media table", () => {
    for (const entry of GatewayModelCatalog) {
      const id = `${entry.providerId}/${entry.modelId}`;
      const support = modelMediaSupport(entry.providerId, entry.modelId);
      expect(lookupGatewayProviderRules(entry.providerId, entry.modelId)?.supportedMedia, id).toEqual(support);
      expect(support, id).toEqual({
        exactMimes: entry.pdfPageLimit > 0 ? ["application/pdf"] : [],
        mimePrefixes: entry.imageCountLimit > 0 ? ["image/"] : [],
      });
    }
  });

  test("gives an OpenAI model the same limits on both supply routes", () => {
    for (const modelId of ["gpt-6.2-astra", "gpt-6.2-sol", "gpt-6-luna"]) {
      const entry = lookupGatewayModel("openai", modelId);
      expect(entry?.supplyModeLimitOverrides, modelId).toBeUndefined();
      for (const supplyMode of ["openai-api-key", "openai-chatgpt-oauth"] as const) {
        expect(routeEffectiveGatewayModelLimits(entry!, supplyMode), `${modelId} ${supplyMode}`).toEqual({
          contextWindowTokens: 1_050_000,
          inputLimitTokens: undefined,
          outputTokenLimit: 128_000,
        });
      }
    }
  });

  test("describes a model's limits on its supply route beside the model's own window", () => {
    expect(byModel((entry) => entry.supplyModes.map((supplyMode) => describeGatewayModelLimits(entry, supplyMode)))).toEqual(
      byModel((entry) => entry.supplyModes.map(() => ({
        contextWindowTokens: entry.modelContextWindowTokens,
        outputTokenLimit: entry.modelOutputTokenLimit,
        nativeContextWindowTokens: entry.modelContextWindowTokens,
      }))),
    );
    const narrowedOnOneRoute = {
      ...lookupGatewayModel("openai", "gpt-6.2-astra")!,
      supplyModeLimitOverrides: { "openai-chatgpt-oauth": { contextWindowTokens: 272_000, inputLimitTokens: 258_000 } },
    } as const;
    expect([
      describeGatewayModelLimits(narrowedOnOneRoute, "openai-chatgpt-oauth"),
      describeGatewayModelLimits(narrowedOnOneRoute, "openai-api-key"),
      describeGatewayModelLimits(narrowedOnOneRoute, undefined),
    ]).toEqual([
      { contextWindowTokens: 272_000, inputLimitTokens: 258_000, outputTokenLimit: 128_000, nativeContextWindowTokens: 1_050_000 },
      { contextWindowTokens: 1_050_000, outputTokenLimit: 128_000, nativeContextWindowTokens: 1_050_000 },
      { contextWindowTokens: 1_050_000, outputTokenLimit: 128_000, nativeContextWindowTokens: 1_050_000 },
    ]);
  });

  test("fails closed for providerless and same-provider non-catalog models", () => {
    expect(lookupGatewayModel("", "gpt-6.2-astra")).toBeUndefined();
    expect(lookupGatewayModel("openai", "gpt-4.1")).toBeUndefined();
    expect(lookupGatewayModel("anthropic", "claude-opus-4-9")).toBeUndefined();
    expect(lookupGatewayModel("zai", "glm-5.1")).toBeUndefined();
  });
});
