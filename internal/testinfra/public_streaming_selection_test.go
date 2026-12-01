package testinfra

import (
	"slices"
	"testing"
)

func TestPublicStreamingChangesSelectActualProtocolConsumers(t *testing.T) {
	root := serviceSelectionFixture(t)
	inventory, err := LoadInventory()
	if err != nil {
		t.Fatal(err)
	}
	for _, changed := range []string{
		"services/entry/eventstream/preview_hub.go", "internal/eventstream/request_final_messages.go",
		"internal/eventwire/preview_event.go", "services/gateway/packages/provider-gateway/src/providers/preview-publisher.ts",
		"services/gateway/packages/protocol/src/preview-limits.json",
		"integration/public_streaming_test_support_test.go", "integration/testdata/public-streaming.json",
	} {
		t.Run(changed, func(t *testing.T) {
			revision := Revision{ChangedPaths: []string{changed}}
			selected, err := affectedSelections(t.Context(), root, inventory, &revision)
			if err != nil {
				t.Fatal(err)
			}
			if revision.FullFallbackCause != "" {
				t.Fatalf("known preview owner fell back to Full: %s", revision.FullFallbackCause)
			}
			groups := map[string]Selection{}
			for _, selection := range selected {
				groups[selection.Group] = selection
			}
			for _, owner := range []string{"go", "runtime", "gateway"} {
				if _, ok := groups[owner]; !ok {
					t.Errorf("missing %s evidence", owner)
				}
			}
			if !slices.Contains(groups["go"].Packages, "github.com/tetral-ai/tetral/integration") {
				t.Errorf("missing the streaming compositions: %v", groups["go"].Packages)
			}
		})
	}
}

func TestNATSDependencyRejectsMissingStarterAndFixture(t *testing.T) {
	t.Setenv(EnvNATSFixture, "")
	if _, err := LoadNATSFixture(); err == nil {
		t.Fatal("missing mandatory broker fixture accepted")
	}
	if _, err := startDependenciesWith(t.Context(), []string{"nats"}, nil, dependencyStarters{}); err == nil {
		t.Fatal("missing broker starter accepted")
	}
}
