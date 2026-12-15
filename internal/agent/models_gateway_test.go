package agent

import (
	"bytes"
	"encoding/json"
	"maps"
	"os/exec"
	"path/filepath"
	"slices"
	"testing"
)

func TestPlatformHostedProvidersAreTheGatewayHostedEntries(t *testing.T) {
	t.Parallel()
	command := exec.Command("bun", "-e", `
import { GatewayModelCatalog } from "./packages/provider-gateway/src/providers/catalog.ts";
console.log(JSON.stringify([...new Set(GatewayModelCatalog.filter((entry) => entry.platformHosted).map((entry) => entry.providerId))]));`)
	command.Dir = filepath.Join("..", "..", "services", "gateway")
	var stderr bytes.Buffer
	command.Stderr = &stderr
	output, err := command.Output()
	if err != nil {
		t.Fatalf("evaluate the Gateway catalog: %v\n%s", err, stderr.String())
	}
	var hosted []string
	if err := json.Unmarshal(output, &hosted); err != nil {
		t.Fatalf("decode the Gateway hosted providers %q: %v", output, err)
	}
	slices.Sort(hosted)
	api := PlatformHostedProviders()
	slices.Sort(api)
	if !slices.Equal(api, hosted) {
		t.Fatalf("the API treats %v as platform-hosted; the Gateway hosts %v", api, hosted)
	}
	for _, model := range SupportedModelIDs() {
		provider := ModelProvider(model)
		if IsPlatformHostedProvider(provider) != slices.Contains(hosted, provider) {
			t.Fatalf("%s: the API and the Gateway disagree on hosting %s", model, provider)
		}
	}
}

func TestEveryModelsContextWindowIsTheOneTheGatewaysCatalogHolds(t *testing.T) {
	t.Parallel()
	command := exec.Command("bun", "-e", `
import { GatewayModelCatalog } from "./packages/provider-gateway/src/providers/catalog.ts";
console.log(JSON.stringify(GatewayModelCatalog.map((entry) => [entry.providerId + "/" + entry.modelId, entry.modelContextWindowTokens])));`)
	command.Dir = filepath.Join("..", "..", "services", "gateway")
	var stderr bytes.Buffer
	command.Stderr = &stderr
	output, err := command.Output()
	if err != nil {
		t.Fatalf("evaluate the Gateway catalog: %v\n%s", err, stderr.String())
	}
	var entries [][2]json.RawMessage
	if err := json.Unmarshal(output, &entries); err != nil {
		t.Fatalf("decode the Gateway catalog's windows %q: %v", output, err)
	}
	gateway := map[string]int64{}
	for _, entry := range entries {
		var model string
		var window int64
		if err := json.Unmarshal(entry[0], &model); err != nil {
			t.Fatalf("decode the model of %s: %v", entry, err)
		}
		if err := json.Unmarshal(entry[1], &window); err != nil {
			t.Fatalf("decode the window of %s: %v", entry, err)
		}
		if _, twice := gateway[model]; twice {
			t.Fatalf("the Gateway catalog holds %s twice", model)
		}
		gateway[model] = window
	}
	api := map[string]int64{}
	for _, model := range SupportedModelIDs() {
		window, ok := ModelContextWindowTokens(model)
		if !ok || window < MinimumContextWindowTokens {
			t.Fatalf("the API holds the context window %d, %v for %s; want one of at least %d", window, ok, model, MinimumContextWindowTokens)
		}
		api[model] = window
	}
	if !maps.Equal(api, gateway) || len(contextWindowTokens) != len(api) {
		t.Fatalf("the API holds the context windows %v of %d entries; the Gateway holds %v", api, len(contextWindowTokens), gateway)
	}
}
