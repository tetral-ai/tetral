package agent

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"
)

const (
	EffortExplicit = "explicit"
	EffortDefault  = "default"
	EffortProvider = "provider"
)

var effortLevels = map[string][]string{
	"openai/gpt-6.2-astra":        {"low", "medium", "high", "xhigh", "max"},
	"openai/gpt-6.2-sol":          {"low", "medium", "high", "xhigh", "max"},
	"openai/gpt-6-luna":           {"none", "low", "medium", "high", "xhigh", "max"},
	"anthropic/claude-opus-5-5":   {"low", "medium", "high", "xhigh", "max"},
	"anthropic/claude-fable-5-2":  {"low", "medium", "high", "xhigh", "max"},
	"anthropic/claude-sonnet-5-5": {"low", "medium", "high", "xhigh", "max"},
	"anthropic/claude-haiku-5-5":  {"low", "medium", "high", "xhigh", "max"},
	"deepseek/deepseek-flash":     {"low", "high", "max"},
	"moonshotai/kimi-k3.1-pro":    {"low", "high", "max"},
	"moonshotai/kimi-k3.2-flash":  {"low", "high", "max"},
	"zai/glm-5.4":                 {"low", "high", "max"},
	"stepfun/step-5":              {"low", "medium", "high", "xhigh", "max"},
	"minimax/minimax-m4":          {"low", "medium", "high", "xhigh", "max"},
}

var engineDefaultEfforts = map[string]string{
	"openai/gpt-6.2-astra":        "medium",
	"openai/gpt-6.2-sol":          "medium",
	"openai/gpt-6-luna":           "medium",
	"anthropic/claude-opus-5-5":   "medium",
	"anthropic/claude-fable-5-2":  "high",
	"anthropic/claude-sonnet-5-5": "high",
	"anthropic/claude-haiku-5-5":  "medium",
	"deepseek/deepseek-flash":     "high",
	"zai/glm-5.4":                 "max",
	"stepfun/step-5":              "max",
	"minimax/minimax-m4":          "max",
}

var addressDefaultEfforts = map[string]map[string]string{
	"https://api.moonshot.cn/v1":     {"moonshotai/kimi-k3.1-pro": "max"},
	"https://api.kimi.com/coding/v1": {"moonshotai/kimi-k3.1-pro": "high", "moonshotai/kimi-k3.2-flash": "high"},
	"https://api.kimi.ai/coding/v1":  {"moonshotai/kimi-k3.1-pro": "high", "moonshotai/kimi-k3.2-flash": "high"},
}

func EffortLevels(modelID string) []string { return slices.Clone(effortLevels[modelID]) }

func EngineDefaultEffort(modelID string) (string, bool) {
	level, ok := engineDefaultEfforts[modelID]
	return level, ok
}

func DefaultEffortAt(modelID, baseURL string) (string, bool) {
	if level, ok := engineDefaultEfforts[modelID]; ok {
		return level, true
	}
	level, ok := addressDefaultEfforts[baseURL][modelID]
	return level, ok
}

type Effort struct {
	Type string `json:"type"`
}

func effortObject(level string) *Effort {
	if level == "" {
		return nil
	}
	return &Effort{Type: level}
}

type EffectiveEffort struct {
	Level  string `json:"level,omitempty"`
	Source string `json:"source"`
	Route  Route  `json:"route,omitzero"`
}

type Route struct {
	Model         string `json:"model"`
	BaseURL       string `json:"base_url"`
	UpstreamModel string `json:"upstream_model"`
}

func (e EffectiveEffort) LeftOutByEarlierReleases(modelID string) bool {
	return e.Level != "" && e.Level != engineDefaultEfforts[modelID]
}

func (config AgentConfig) VersionEffort() EffectiveEffort {
	if config.Effort != "" {
		return EffectiveEffort{Level: config.Effort, Source: EffortExplicit}
	}
	return EffectiveEffort{Level: engineDefaultEfforts[config.Model], Source: EffortDefault}
}

func (config AgentConfig) EffortWithoutRecord() EffectiveEffort {
	effort := config.VersionEffort()
	if effort.Level == "" {
		effort.Source = EffortProvider
	}
	return effort
}

func (config AgentConfig) EffortOn(route Route) EffectiveEffort {
	if config.Effort != "" {
		return config.VersionEffort()
	}
	if level, ok := DefaultEffortAt(config.Model, route.BaseURL); ok {
		return EffectiveEffort{Level: level, Source: EffortDefault}
	}
	return EffectiveEffort{Source: EffortProvider, Route: route}
}

type SessionEfforts struct {
	Main   EffectiveEffort `json:"main"`
	Listed []ListedEffort  `json:"listed,omitempty"`
}

type ListedEffort struct {
	AgentID string `json:"agent_id"`
	Version int    `json:"version"`
	EffectiveEffort
}

func DecodeSessionEfforts(stored string) (*SessionEfforts, error) {
	if stored == "" {
		return nil, nil
	}
	efforts := &SessionEfforts{}
	if err := json.Unmarshal([]byte(stored), efforts); err != nil {
		return nil, fmt.Errorf("the efforts of a session are invalid: %w", err)
	}
	return efforts, nil
}

func (efforts *SessionEfforts) SentToMain() string {
	if efforts == nil {
		return ""
	}
	return efforts.Main.Level
}

func (efforts *SessionEfforts) SentToListed(agentID string, version int) string {
	if efforts != nil {
		for _, listed := range efforts.Listed {
			if listed.AgentID == agentID && listed.Version == version {
				return listed.Level
			}
		}
	}
	return ""
}

func (efforts *SessionEfforts) OfMain(config AgentConfig) EffectiveEffort {
	if efforts == nil {
		return config.EffortWithoutRecord()
	}
	return efforts.Main
}

func (efforts *SessionEfforts) OfListed(agentID string, version int, config AgentConfig) EffectiveEffort {
	if efforts != nil {
		for _, listed := range efforts.Listed {
			if listed.AgentID == agentID && listed.Version == version {
				return listed.EffectiveEffort
			}
		}
	}
	return config.EffortWithoutRecord()
}

func ConfiguredModel(config AgentConfig, effort EffectiveEffort) ModelConfig {
	return ModelConfig{ID: config.Model, ContextWindowTokens: config.ContextWindowTokens, Effort: effortObject(effort.Level)}
}

func storedModel(modelID, effort string) string {
	if effort == "" {
		return modelID
	}
	return modelID + "@" + effort
}

func SplitStoredModel(stored string) (modelID, effort string) {
	modelID, effort, _ = strings.Cut(stored, "@")
	return modelID, effort
}

func decodeEffort(modelID, path string, raw json.RawMessage) (string, error) {
	var level string
	if string(raw) == "null" {
		return "", &ValidationError{Message: path + " cannot be null"}
	}
	if err := json.Unmarshal(raw, &level); err != nil {
		var object map[string]json.RawMessage
		if err := json.Unmarshal(raw, &object); err != nil {
			return "", &ValidationError{Message: path + " must be a string or object"}
		}
		for key := range object {
			if key != "type" {
				return "", &ValidationError{Message: path + "." + key + " is an unknown field"}
			}
		}
		rawType, ok := object["type"]
		if !ok {
			return "", &ValidationError{Message: path + ".type is required"}
		}
		if level, err = decodeRequiredStringField(path+".type", rawType); err != nil {
			return "", err
		}
	}
	return level, validateEffort(modelID, level, path)
}

func validateEffort(modelID, level, path string) error {
	if slices.Contains(effortLevels[modelID], level) {
		return nil
	}
	return &ValidationError{Message: fmt.Sprintf("%s must be one of %s for %s", path, strings.Join(effortLevels[modelID], ", "), modelID)}
}
