package agent

import (
	"bytes"
	"encoding/json"
	"os/exec"
	"path/filepath"
	"slices"
	"testing"
)

func TestPlatformHostedProvidersAreTheGatewayHostedEntries(t *testing.T) {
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
