package agent

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"

	"github.com/tetral-ai/tetral/api"
)

func TestEveryModelEnumOfTheFileIsTheLineup(t *testing.T) {
	t.Parallel()
	data, err := api.Files.ReadFile(api.File)
	if err != nil {
		t.Fatal(err)
	}
	var file any
	if err := json.Unmarshal(data, &file); err != nil {
		t.Fatal(err)
	}
	modelEnums := 0
	var walk func(path string, value any)
	walk = func(path string, value any) {
		switch typed := value.(type) {
		case map[string]any:
			if values, ok := typed["enum"].([]any); ok && listsLineupProviderModelIDs(values) {
				modelEnums++
				got := make([]string, 0, len(values))
				for _, value := range values {
					text, _ := value.(string)
					got = append(got, text)
				}
				want, named := SupportedModelIDs(), "the lineup"
				if path == "$.components.schemas.EngineAgentRecordedModelID" {
					want, named = RecordedModelIDs(), "the lineup and the retired models"
				}
				if !slices.Equal(got, want) {
					t.Errorf("%s.enum = %v; want %s %v", path, got, named, want)
				}
			}
			for key, child := range typed {
				walk(path+"."+key, child)
			}
		case []any:
			for _, child := range typed {
				walk(path, child)
			}
		}
	}
	walk("$", file)
	if modelEnums != 3 {
		t.Fatalf("the file has %d enums of model IDs; want 3 (EngineAgentModelID and ModelInfo.id, the lineup, and EngineAgentRecordedModelID)", modelEnums)
	}
}

func listsLineupProviderModelIDs(values []any) bool {
	for _, value := range values {
		text, ok := value.(string)
		if !ok {
			continue
		}
		provider, model, found := strings.Cut(text, "/")
		if found && model != "" && slices.ContainsFunc(SupportedModelIDs(), func(id string) bool { return ModelProvider(id) == provider }) {
			return true
		}
	}
	return false
}
