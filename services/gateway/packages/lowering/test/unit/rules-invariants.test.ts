import { describe, expect, test } from "bun:test";
import {
  AnthropicFable52Rules,
  AnthropicHaiku55Rules,
  AnthropicOpus55Rules,
  AnthropicSonnet55Rules,
} from "../../src/rules/anthropic.js";
import { DeepSeekFlashDefaultEffort, DeepSeekFlashRules } from "../../src/rules/deepseek.js";
import { MinimaxM4DefaultEffort, MinimaxM4Rules } from "../../src/rules/minimax.js";
import { MoonshotKimiK31ProRules } from "../../src/rules/moonshotai.js";
import {
  OpenAIDefaultEffort,
  OpenAIGPT62AstraRules,
  OpenAIGPT62SolRules,
  OpenAIGPT6LunaRules,
} from "../../src/rules/openai.js";
import { StepFunStep5DefaultEffort, StepFunStep5Rules } from "../../src/rules/stepfun.js";
import { ZaiGLM54DefaultEffort, ZaiGLM54Rules } from "../../src/rules/zai.js";
import { GatewayAuxiliaryRuleIds, GatewayProviderRules } from "../../src/rules/index.js";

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
  "zai/glm-5.4",
  "stepfun/step-5",
  "minimax/minimax-m4",
];

const defaultEffort: Record<string, string | undefined> = {
  "openai/gpt-6.2-astra": "medium",
  "openai/gpt-6.2-sol": "medium",
  "openai/gpt-6-luna": "medium",
  "anthropic/claude-opus-5-5": "medium",
  "anthropic/claude-fable-5-2": "high",
  "anthropic/claude-sonnet-5-5": "high",
  "anthropic/claude-haiku-5-5": "medium",
  "deepseek/deepseek-flash": "high",
  "moonshotai/kimi-k3.1-pro": undefined,
  "zai/glm-5.4": "max",
  "stepfun/step-5": "max",
  "minimax/minimax-m4": "max",
};

const anthropicRules = [AnthropicOpus55Rules, AnthropicFable52Rules, AnthropicSonnet55Rules, AnthropicHaiku55Rules];
const openAIRules = [OpenAIGPT62AstraRules, OpenAIGPT62SolRules, OpenAIGPT6LunaRules];

function sentEffort(rules: (typeof GatewayProviderRules)[number]): unknown {
  if (rules.effort === undefined) {
    return undefined;
  }
  const options = rules.providerOptions[rules.effort.providerKey] as Record<string, unknown> | undefined;
  return options?.[rules.effort.providerOptionKey];
}

describe("provider lowering rule invariants", () => {
  test("the registry holds one record per lineup model in lineup order", () => {
    expect(GatewayProviderRules.map((rules) => `${rules.providerId}/${rules.modelId}`)).toEqual(lineup);
  });

  test("each record sends the lineup default effort, which its allowed efforts hold", () => {
    for (const rules of GatewayProviderRules) {
      const id = `${rules.providerId}/${rules.modelId}`;
      expect(sentEffort(rules), id).toBe(defaultEffort[id]);
      if (rules.effort !== undefined) {
        expect(rules.effort.allowed, id).toContain(defaultEffort[id]!);
      }
    }
    expect(OpenAIDefaultEffort).toBe("medium");
    expect(DeepSeekFlashDefaultEffort).toBe("high");
    expect(ZaiGLM54DefaultEffort).toBe("max");
    expect(StepFunStep5DefaultEffort).toBe("max");
    expect(MinimaxM4DefaultEffort).toBe("max");
  });

  test("kimi-k3.1-pro sends neither an effort nor a thinking option", () => {
    expect(MoonshotKimiK31ProRules.effort).toBeUndefined();
    expect(MoonshotKimiK31ProRules.providerOptions.anthropic).not.toHaveProperty("effort");
    expect(MoonshotKimiK31ProRules.providerOptions.anthropic).not.toHaveProperty("thinking");
    expect(MoonshotKimiK31ProRules.dynamicProviderOptions).toBeUndefined();
    expect(MoonshotKimiK31ProRules.schemaStrategy).toBe("moonshot");
  });

  test("no record sends a header", () => {
    for (const rules of GatewayProviderRules) {
      expect(rules.headers, `${rules.providerId}/${rules.modelId}`).toEqual({});
    }
  });

  test("the Anthropic records differ only in model and effort", () => {
    const shape = ({ modelId: _modelId, providerOptions, ...rest }: (typeof anthropicRules)[number]) => ({
      ...rest,
      providerOptions: { anthropic: { ...(providerOptions.anthropic as Record<string, unknown>), effort: undefined } },
    });
    for (const rules of anthropicRules) {
      expect(shape(rules)).toEqual(shape(AnthropicOpus55Rules));
      expect(rules.providerOptions.anthropic).toMatchObject({ thinking: { type: "adaptive", display: "summarized" } });
    }
  });

  test("the OpenAI records differ only in model and structured output", () => {
    const shape = ({ modelId: _modelId, structuredOutputStrategy: _strategy, supportedMedia: _media, ...rest }: (typeof openAIRules)[number]) => rest;
    for (const rules of openAIRules) {
      expect(shape(rules)).toEqual(shape(OpenAIGPT62AstraRules));
    }
  });

  test("structured output with a JSON schema is the strategy of luna and the Anthropic models", () => {
    const strategy = Object.fromEntries(GatewayProviderRules.map((rules) => [`${rules.providerId}/${rules.modelId}`, rules.structuredOutputStrategy]));
    expect(strategy).toEqual({
      "openai/gpt-6.2-astra": "unsupported",
      "openai/gpt-6.2-sol": "unsupported",
      "openai/gpt-6-luna": "native_json_schema",
      "anthropic/claude-opus-5-5": "native_json_schema",
      "anthropic/claude-fable-5-2": "native_json_schema",
      "anthropic/claude-sonnet-5-5": "native_json_schema",
      "anthropic/claude-haiku-5-5": "native_json_schema",
      "deepseek/deepseek-flash": "json_object",
      "moonshotai/kimi-k3.1-pro": "unsupported",
      "zai/glm-5.4": "unsupported",
      "stepfun/step-5": "native_json_schema",
      "minimax/minimax-m4": "unsupported",
    });
  });

  test("supported media follow the lineup media", () => {
    const media = Object.fromEntries(GatewayProviderRules.map((rules) => [`${rules.providerId}/${rules.modelId}`, rules.supportedMedia]));
    const imageAndPdf = { exactMimes: ["application/pdf"], mimePrefixes: ["image/"] };
    const imageOnly = { exactMimes: [], mimePrefixes: ["image/"] };
    expect(media).toEqual({
      "openai/gpt-6.2-astra": imageAndPdf,
      "openai/gpt-6.2-sol": imageAndPdf,
      "openai/gpt-6-luna": imageAndPdf,
      "anthropic/claude-opus-5-5": imageAndPdf,
      "anthropic/claude-fable-5-2": imageAndPdf,
      "anthropic/claude-sonnet-5-5": imageAndPdf,
      "anthropic/claude-haiku-5-5": imageAndPdf,
      "deepseek/deepseek-flash": imageOnly,
      "moonshotai/kimi-k3.1-pro": imageOnly,
      "zai/glm-5.4": imageAndPdf,
      "stepfun/step-5": imageOnly,
      "minimax/minimax-m4": imageOnly,
    });
  });

  test("rule id sets stay pinned to the implemented provider behavior matrix", () => {
    expect(AnthropicOpus55Rules.ruleIds).toEqual([
      "anthropic-content-normalization",
      "anthropic-tool-id-scrubbing",
      "anthropic-media-lowering",
      "anthropic-cache-placement",
      "anthropic-adaptive-thinking",
      "anthropic-reasoning-metadata",
      "anthropic-header-absence",
      "anthropic-sampling-defaults",
      "anthropic-schema-passthrough",
      "anthropic-error-mapping",
      "anthropic-output-cap",
    ]);
    expect(OpenAIGPT62AstraRules.ruleIds).toEqual([
      "openai-reasoning-metadata",
      "openai-effort-lowering",
      "openai-request-options",
      "openai-tool-strictness",
      "openai-base-reasoning",
      "openai-output-cap-omission",
      "openai-media-lowering",
      "openai-header-absence",
      "openai-sampling-defaults",
      "openai-schema-lowering",
      "openai-error-mapping",
      "openai-output-cap",
    ]);
    expect(DeepSeekFlashRules.ruleIds).toEqual([
      "deepseek-reasoning-default",
      "deepseek-reasoning-remap",
      "deepseek-media-lowering",
      "deepseek-provider-options",
      "deepseek-effort-lowering",
      "deepseek-sampling-defaults",
      "deepseek-cache-absence",
      "deepseek-schema-passthrough",
      "deepseek-error-mapping",
      "deepseek-output-cap",
    ]);
    expect(MoonshotKimiK31ProRules.ruleIds).toEqual([
      "kimi-content-media-lowering",
      "kimi-cache-placement",
      "kimi-tool-streaming",
      "kimi-beta-effort-absence",
      "kimi-sampling-defaults",
      "kimi-schema-lowering",
      "kimi-error-mapping",
      "kimi-terminal-cache-usage",
      "kimi-output-cap",
    ]);
    expect(ZaiGLM54Rules.ruleIds).toEqual([
      "zai-media-lowering",
      "zai-reasoning-remap",
      "zai-thinking-mode",
      "zai-effort-lowering",
      "zai-cache-absence",
      "zai-sampling-defaults",
      "zai-schema-passthrough",
      "zai-error-mapping",
      "zai-output-cap",
    ]);
    expect(StepFunStep5Rules.ruleIds).toEqual([
      "stepfun-media-lowering",
      "stepfun-reasoning-remap",
      "stepfun-effort-lowering",
      "stepfun-cache-absence",
      "stepfun-sampling-defaults",
      "stepfun-schema-passthrough",
      "stepfun-error-mapping",
      "stepfun-output-cap",
    ]);
    expect(MinimaxM4Rules.ruleIds).toEqual([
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
    ]);
    expect(GatewayAuxiliaryRuleIds).toEqual(["OAI-OAUTH"]);
  });

  test("only the empty string is treated as no-effort ModelRef.variant", () => {
    for (const rules of GatewayProviderRules) {
      if (rules.effort === undefined) {
        continue;
      }
      expect(rules.effort.noEffortVariants, `${rules.providerId}/${rules.modelId}`).toEqual([""]);
    }
  });
});
