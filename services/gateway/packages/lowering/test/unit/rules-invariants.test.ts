import { describe, expect, test } from "bun:test";
import {
  AnthropicFable52Rules,
  AnthropicHaiku55Rules,
  AnthropicOpus55Rules,
  AnthropicSonnet55Rules,
} from "../../src/rules/anthropic.js";
import {
  OpenAIGPT62AstraRules,
  OpenAIGPT62SolRules,
  OpenAIGPT6LunaRules,
} from "../../src/rules/openai.js";
import { GatewayProviderRules } from "../../src/rules/index.js";

const anthropicRules = [AnthropicOpus55Rules, AnthropicFable52Rules, AnthropicSonnet55Rules, AnthropicHaiku55Rules];
const openAIRules = [OpenAIGPT62AstraRules, OpenAIGPT62SolRules, OpenAIGPT6LunaRules];

describe("provider lowering rule invariants", () => {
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

  test("the OpenAI records differ only in model, effort and structured output", () => {
    const shape = ({ modelId: _modelId, structuredOutputStrategy: _strategy, supportedMedia: _media, effort: _effort, ...rest }: (typeof openAIRules)[number]) => rest;
    for (const rules of openAIRules) {
      expect(shape(rules)).toEqual(shape(OpenAIGPT62AstraRules));
    }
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
