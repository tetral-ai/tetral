import { AnthropicFable5Rules, AnthropicOpus48Rules } from "./anthropic.js";
import { DeepSeekV4ProRules } from "./deepseek.js";
import { MoonshotKimiK3Rules } from "./moonshotai.js";
import { OpenAIGPT55Rules, OpenAIGPT56SolRules } from "./openai.js";
import { ZaiGLM52Rules } from "./zai.js";

export const GatewayProviderRules = [
  AnthropicOpus48Rules,
  AnthropicFable5Rules,
  DeepSeekV4ProRules,
  MoonshotKimiK3Rules,
  OpenAIGPT55Rules,
  OpenAIGPT56SolRules,
  ZaiGLM52Rules,
] as const;
export const GatewayAuxiliaryRuleIds = ["OAI-OAUTH"] as const;

export function lookupGatewayProviderRules(providerId: string, modelId: string) {
  return GatewayProviderRules.find((rules) => rules.providerId === providerId && rules.modelId === modelId);
}
