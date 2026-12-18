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
	"zai/glm-5.4",
	"stepfun/step-5",
	"minimax/minimax-m4",
}

// retired lists the models the lineup no longer offers but that an Agent
// version stored by an earlier release may name. Such a version still reads
// as it was stored; a Session cannot be created with it, and a Session that
// may use it takes only an interrupt.
var retired = [...]string{
	"zai/glm-5.3",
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
	"zai/glm-5.4":                 1_000_000,
	"stepfun/step-5":              1_000_000,
	"minimax/minimax-m4":          1_000_000,
}

const MinimumContextWindowTokens int64 = 32_000

var platformHostedProviders = [...]string{"anthropic", "openai", "deepseek", "stepfun"}

func SupportedModelIDs() []string { return slices.Clone(lineup[:]) }

func PlatformHostedProviders() []string { return slices.Clone(platformHostedProviders[:]) }

// RecordedModelIDs lists every model an Agent version may name when it is
// read: the lineup, then the retired models.
func RecordedModelIDs() []string { return slices.Concat(lineup[:], retired[:]) }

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
