package agent

import (
	"fmt"
	"slices"
	"strings"
)

var lineup = [...]string{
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
}

var contextWindowTokens = map[string]int64{
	"openai/gpt-6.2-astra":        1_050_000,
	"openai/gpt-6.2-sol":          1_050_000,
	"openai/gpt-6-luna":           1_050_000,
	"anthropic/claude-opus-5-5":   1_000_000,
	"anthropic/claude-fable-5-2":  1_000_000,
	"anthropic/claude-sonnet-5-5": 1_000_000,
	"anthropic/claude-haiku-5-5":  1_000_000,
	"deepseek/deepseek-flash":     1_000_000,
	"moonshotai/kimi-k3.1-pro":    1_048_576,
	"moonshotai/kimi-k3.2-flash":  1_048_576,
	"zai/glm-5.4":                 1_000_000,
	"stepfun/step-5":              1_000_000,
	"minimax/minimax-m4":          1_000_000,
}

const MinimumContextWindowTokens int64 = 32_000

var platformHostedProviders = [...]string{"anthropic", "openai", "deepseek", "stepfun", "minimax"}

// A provider's own endpoint takes the provider's ID; a key stored without an
// endpoint uses it.
var providerEndpointLabels = map[string]string{
	"openai":     "OpenAI (api.openai.com)",
	"anthropic":  "Anthropic (api.anthropic.com)",
	"deepseek":   "DeepSeek (api.deepseek.com)",
	"moonshotai": "Kimi (api.moonshot.cn)",
	"zai":        "Z.ai (api.z.ai)",
	"stepfun":    "StepFun (api.stepfun.com)",
	"minimax":    "MiniMax (api.minimax.cn)",
}

type StandardEndpoint struct {
	BaseURL string
	Models  map[string]string
}

var standardEndpoints = map[string]StandardEndpoint{
	"moonshotai": {BaseURL: "https://api.moonshot.cn/v1", Models: map[string]string{"moonshotai/kimi-k3.1-pro": "kimi-k3.1-pro"}},
	"zai":        {BaseURL: "https://api.z.ai/api/paas/v4", Models: map[string]string{"zai/glm-5.4": "glm-5.4"}},
}

var addressesOfUnboundKeys = map[string]string{
	"moonshotai": "https://api.kimi.com/coding/v1",
	"zai":        "https://api.z.ai/api/coding/paas/v4",
}

func StandardEndpointOf(providerID string) (StandardEndpoint, bool) {
	endpoint, ok := standardEndpoints[providerID]
	return endpoint, ok
}

func AddressOfUnboundKeys(providerID string) string { return addressesOfUnboundKeys[providerID] }

type PublicEndpoint struct {
	ID            string
	Label         string
	Default       bool
	DefaultEffort *Effort
}

func PublicEndpoints(modelID string) []PublicEndpoint {
	provider := ModelProvider(modelID)
	standard, separate := standardEndpoints[provider]
	if separate && standard.Models[modelID] == "" {
		return []PublicEndpoint{}
	}
	level, _ := DefaultEffortAt(modelID, standard.BaseURL)
	return []PublicEndpoint{{ID: provider, Label: providerEndpointLabels[provider], Default: true, DefaultEffort: effortObject(level)}}
}

func Providers() []string {
	var providers []string
	for _, model := range lineup {
		if provider := ModelProvider(model); !slices.Contains(providers, provider) {
			providers = append(providers, provider)
		}
	}
	return providers
}

func ProviderModels(providerID string) []string {
	var models []string
	for _, model := range lineup {
		if ModelProvider(model) == providerID {
			models = append(models, model)
		}
	}
	return models
}

func SupportedModelIDs() []string { return slices.Clone(lineup[:]) }

func PlatformHostedProviders() []string { return slices.Clone(platformHostedProviders[:]) }

func IsSupportedModel(modelID string) bool { return slices.Contains(lineup[:], modelID) }

func IsPlatformHostedProvider(providerID string) bool {
	return slices.Contains(platformHostedProviders[:], providerID)
}

func ModelContextWindowTokens(modelID string) (int64, bool) {
	tokens, ok := contextWindowTokens[modelID]
	return tokens, ok
}

func ModelProvider(modelID string) string {
	provider, _, _ := strings.Cut(modelID, "/")
	return provider
}

func UnsupportedModelMessage() string {
	return fmt.Sprintf("model must be one of %s", strings.Join(lineup[:], ", "))
}
