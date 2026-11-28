package integration

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"testing"
)

var runtimeSettingOfInventoryDefault = map[string]map[string]string{
	"runtime-pod": {"max_local_sessions": "TETRAL_RUNTIME_MAX_LOCAL_SESSIONS"},
	"runtime-process-custody": {
		"registration_ms":    "TETRAL_RUNTIME_REGISTER_TIMEOUT_MS",
		"report_timeout_ms":  "TETRAL_RUNTIME_REPORT_TIMEOUT_MS",
		"report_interval_ms": "TETRAL_RUNTIME_REPORT_INTERVAL_MS",
		"freshness_ms":       "TETRAL_RUNTIME_PROCESS_FRESHNESS_MS",
	},
}

func TestRuntimeSettingsAreNamedByTheInventorysRuntimeFamiliesWithTheirDefaults(t *testing.T) {
	probe := startTransportProbe(t)
	answer := probe.do(map[string]any{"id": "settings", "step": "settings"})
	body, err := os.ReadFile(filepath.Join("..", "deploy", "managed", "configuration-inventory.json"))
	if err != nil {
		t.Fatal(err)
	}
	var inventory struct {
		Families []struct {
			ID                     string                     `json:"id"`
			Owner                  string                     `json:"owner"`
			EnvironmentKeys        []string                   `json:"environment_keys"`
			DerivedEnvironmentKeys []string                   `json:"derived_environment_keys"`
			Defaults               map[string]json.RawMessage `json:"defaults"`
		} `json:"families"`
	}
	if err := json.Unmarshal(body, &inventory); err != nil {
		t.Fatal(err)
	}
	named := map[string]bool{}
	stated := map[string]string{}
	for _, family := range inventory.Families {
		if family.Owner == "services/agent-runtime" {
			for _, key := range slices.Concat(family.EnvironmentKeys, family.DerivedEnvironmentKeys) {
				named[key] = true
			}
		}
		for name, setting := range runtimeSettingOfInventoryDefault[family.ID] {
			stated[setting] = string(family.Defaults[name])
		}
		if family.ID == "runtime-bridge-rpc-deadlines" {
			for _, raw := range family.Defaults {
				var deadline struct {
					EnvironmentKey string `json:"environment_key"`
					TimeoutMs      *int64 `json:"timeout_ms"`
				}
				if err := json.Unmarshal(raw, &deadline); err != nil {
					t.Fatal(err)
				}
				if deadline.TimeoutMs != nil {
					stated[deadline.EnvironmentKey] = strconv.FormatInt(*deadline.TimeoutMs, 10)
				}
			}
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
	var differing []string
	for setting, want := range stated {
		if got, printed := defaultOf[setting]; !printed || got != want {
			differing = append(differing, fmt.Sprintf("%s defaults to %q in the config module and to %s in the inventory", setting, got, want))
		}
	}
	slices.Sort(differing)
	if len(differing) > 0 || len(stated) == 0 {
		t.Fatalf("the config module's defaults differ from the inventory's (%d stated): %q", len(stated), differing)
	}
}
