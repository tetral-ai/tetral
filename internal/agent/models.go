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
	"zai/glm-5.3",
}

var platformHostedProviders = [...]string{"anthropic", "openai", "deepseek"}

func SupportedModelIDs() []string { return slices.Clone(lineup[:]) }

func PlatformHostedProviders() []string { return slices.Clone(platformHostedProviders[:]) }

func IsSupportedModel(modelID string) bool { return slices.Contains(lineup[:], modelID) }

func IsPlatformHostedProvider(providerID string) bool {
	return slices.Contains(platformHostedProviders[:], providerID)
}

func ModelProvider(modelID string) string {
	provider, _, _ := strings.Cut(modelID, "/")
	return provider
}

func UnsupportedModelMessage() string {
	return fmt.Sprintf("model must be one of %s", strings.Join(lineup[:], ", "))
}
