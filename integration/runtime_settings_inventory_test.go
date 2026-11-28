package integration

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"testing"
)

func TestRuntimeSettingsAreNamedByTheInventorysRuntimeFamiliesWithTheirDefaults(t *testing.T) {
	probe := startTransportProbe(t)
	answer := probe.do(map[string]any{"id": "settings", "step": "settings"})
	body, err := os.ReadFile(filepath.Join("..", "deploy", "managed", "configuration-inventory.json"))
	if err != nil {
		t.Fatal(err)
	}
	var inventory struct {
		Families []struct {
			ID                     string         `json:"id"`
			Owner                  string         `json:"owner"`
			EnvironmentKeys        []string       `json:"environment_keys"`
			DerivedEnvironmentKeys []string       `json:"derived_environment_keys"`
			Defaults               map[string]any `json:"defaults"`
		} `json:"families"`
	}
	if err := json.Unmarshal(body, &inventory); err != nil {
		t.Fatal(err)
	}
	named := map[string]bool{}
	defaults := map[string]any{}
	for _, family := range inventory.Families {
		if family.Owner != "services/agent-runtime" {
			continue
		}
		for _, key := range slices.Concat(family.EnvironmentKeys, family.DerivedEnvironmentKeys) {
			named[key] = true
		}
		for name, value := range family.Defaults {
			defaults[name] = value
		}
	}
	rows, _ := answer["settings"].([]any)
	if len(rows) == 0 {
		t.Fatalf("the probe printed no settings: %v", answer)
	}
	defaultOf := map[string]string{}
	var unnamed []string
	for _, row := range rows {
		setting, _ := row.(map[string]any)
		name, _ := setting["name"].(string)
		if !named[name] {
			unnamed = append(unnamed, name)
		}
		if value, ok := setting["default"].(string); ok {
			defaultOf[name] = value
		}
	}
	if len(unnamed) > 0 {
		t.Fatalf("the inventory's Runtime families do not name the settings %v", unnamed)
	}
	for inventoryName, setting := range map[string]string{"max_local_sessions": "TETRAL_RUNTIME_MAX_LOCAL_SESSIONS"} {
		want, ok := defaults[inventoryName].(float64)
		if !ok {
			t.Fatalf("the inventory's Runtime family has no default %s", inventoryName)
		}
		if got := defaultOf[setting]; got != strconv.FormatFloat(want, 'f', -1, 64) {
			t.Fatalf("setting %s defaults to %q in the config module and to %v in the inventory", setting, got, want)
		}
	}
}
