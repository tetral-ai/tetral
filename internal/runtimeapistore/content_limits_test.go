package runtimeapistore

import (
	"encoding/json"
	"os"
	"testing"

	"github.com/tetral-ai/tetral/internal/runtimecontrol"
)

func TestRuntimeAPIContentLimitsMatchCanonicalProviderPolicy(t *testing.T) {
	t.Parallel()
	body, err := os.ReadFile("../../services/gateway/packages/protocol/src/content-limits.json")
	if err != nil {
		t.Fatal(err)
	}
	var policy map[string]int
	if err := json.Unmarshal(body, &policy); err != nil {
		t.Fatal(err)
	}
	projections := map[string]int{
		"MaxProviderContextTextJsonBytes":   runtimecontrol.RuntimeContextTextJSONMaxBytes,
		"MaxProviderToolCallInputJsonBytes": runtimecontrol.RuntimeToolInputJSONMaxBytes,
		"MaxMetadataBytes":                  runtimecontrol.RuntimeProviderMetadataMaxBytes,
		"MaxStableReasoningPartsPerRequest": MaxStableReasoningPartsPerRequest,
		"MaxStableReasoningBytesPerRequest": MaxStableReasoningBytesPerRequest,
	}
	projections["MaxProviderRequestToolOutputJsonBytes"] = runtimecontrol.RuntimeToolOutputJSONMaxBytes
	for name, value := range projections {
		if canonical, exists := policy[name]; !exists || canonical != value {
			t.Errorf("RuntimeAPI %s = %d; canonical provider-content policy = %d (present %v)", name, value, canonical, exists)
		}
	}
}
