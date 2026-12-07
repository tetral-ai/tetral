package runtimeapi

import (
	"testing"

	agentcontroller "github.com/tetral-ai/tetral/services/agent-controller"
)

type settings map[string]string

func (s settings) Getenv(name string) string { return s[name] }

func TestTheLimitOfOpenSubAgentsIsThreeUnlessTheEnvironmentNamesAPositiveInteger(t *testing.T) {
	t.Parallel()
	for value, want := range map[string]int{"": 3, "1": 1, " 7 ": 7, "3": 3} {
		config, err := ConfigFromEnv(settings{EnvMaxOpenSubagents: value}, agentcontroller.Shared{})
		if err != nil || config.MaxOpenSubagents != want {
			t.Errorf("with %s=%q the limit is %d (%v); want %d", EnvMaxOpenSubagents, value, config.MaxOpenSubagents, err, want)
		}
	}
	for _, value := range []string{"0", "-1", "three", "2.5", "99999999999"} {
		if config, err := ConfigFromEnv(settings{EnvMaxOpenSubagents: value}, agentcontroller.Shared{}); err == nil {
			t.Errorf("with %s=%q the limit is %d; want the value refused", EnvMaxOpenSubagents, value, config.MaxOpenSubagents)
		}
	}
}
