import { AnthropicFable52Rules, AnthropicHaiku55Rules, AnthropicOpus55Rules, AnthropicSonnet55Rules } from "./anthropic.js";
import { DeepSeekFlashRules } from "./deepseek.js";
import { MinimaxM4Rules } from "./minimax.js";
import { MoonshotKimiK31ProChatRules, MoonshotKimiK31ProRules, MoonshotKimiK32FlashRules } from "./moonshotai.js";
import { OpenAIGPT62AstraRules, OpenAIGPT62SolRules, OpenAIGPT6LunaRules } from "./openai.js";
import { StepFunStep5Rules } from "./stepfun.js";
import { ZaiGLM54Rules } from "./zai.js";

import type { ProviderRules } from "./rules.js";

export const GatewayProviderRules = [
  OpenAIGPT62AstraRules,
  OpenAIGPT62SolRules,
  OpenAIGPT6LunaRules,
  AnthropicOpus55Rules,
  AnthropicFable52Rules,
  AnthropicSonnet55Rules,
  AnthropicHaiku55Rules,
  DeepSeekFlashRules,
  MoonshotKimiK31ProRules,
  MoonshotKimiK32FlashRules,
  ZaiGLM54Rules,
  StepFunStep5Rules,
  MinimaxM4Rules,
] as const;
export const GatewayAuxiliaryRuleIds = ["OAI-OAUTH"] as const;

export const GatewayStandardRouteRules = [MoonshotKimiK31ProChatRules] as const;

export function lookupGatewayStandardRouteRules(providerId: string, modelId: string): ProviderRules | undefined {
  return GatewayStandardRouteRules.find((rules) => rules.providerId === providerId && rules.modelId === modelId)
    ?? lookupGatewayProviderRules(providerId, modelId);
}

export function lookupGatewayProviderRules(providerId: string, modelId: string): ProviderRules | undefined {
  return GatewayProviderRules.find((rules) => rules.providerId === providerId && rules.modelId === modelId);
}
