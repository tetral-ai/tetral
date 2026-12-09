package httpapi

import (
	"bytes"
	"encoding/json"
	"os/exec"
	"path/filepath"
	"slices"
	"testing"

	"github.com/tetral-ai/tetral/internal/agent"
)

type gatewayCatalogLimits struct {
	ID     string
	Input  int
	Output int
}

func TestModelCatalogIsTheLineupWithTheGatewayLimits(t *testing.T) {
	t.Parallel()
	command := exec.Command("bun", "-e", `
import { GatewayModelCatalog } from "./packages/provider-gateway/src/providers/catalog.ts";
console.log(JSON.stringify(GatewayModelCatalog.map((entry) => ({
  ID: entry.providerId + "/" + entry.modelId,
  Input: entry.modelContextWindowTokens,
  Output: entry.modelOutputTokenLimit,
}))));`)
	command.Dir = filepath.Join("..", "..", "services", "gateway")
	var stderr bytes.Buffer
	command.Stderr = &stderr
	output, err := command.Output()
	if err != nil {
		t.Fatalf("evaluate the Gateway catalog: %v\n%s", err, stderr.String())
	}
	var gateway []gatewayCatalogLimits
	if err := json.Unmarshal(output, &gateway); err != nil {
		t.Fatalf("decode the Gateway catalog %q: %v", output, err)
	}
	var served []gatewayCatalogLimits
	var servedIDs []string
	for _, entry := range currentModelCatalog() {
		served = append(served, gatewayCatalogLimits{ID: entry.ID, Input: entry.MaxInputTokens, Output: entry.MaxTokens})
		servedIDs = append(servedIDs, entry.ID)
	}
	if !slices.Equal(servedIDs, agent.SupportedModelIDs()) {
		t.Fatalf("/v1/models serves %v; the API admits %v", servedIDs, agent.SupportedModelIDs())
	}
	if !slices.Equal(served, gateway) {
		t.Fatalf("/v1/models serves %v; the Gateway routes %v", served, gateway)
	}
}
