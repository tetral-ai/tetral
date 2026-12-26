package agent

import (
	"bytes"
	"encoding/json"
	"slices"
	"strings"
	"testing"

	"github.com/santhosh-tekuri/jsonschema/v6"

	"github.com/tetral-ai/tetral/api"
)

const (
	requestModelSchema  = "EngineAgentModelID"
	responseModelSchema = "EngineResponseModelID"
)

func TestTheFileListsTheLineupOnlyWhereARequestNamesAModelAndAnAnswerNamesAModelByItsShape(t *testing.T) {
	t.Parallel()
	file := apiFile(t)
	var enums []string
	var walk func(path string, value any)
	walk = func(path string, value any) {
		switch typed := value.(type) {
		case map[string]any:
			if values, ok := typed["enum"].([]any); ok && listsLineupProviderModelIDs(values) {
				enums = append(enums, path)
				got := make([]string, 0, len(values))
				for _, value := range values {
					text, _ := value.(string)
					got = append(got, text)
				}
				if !slices.Equal(got, SupportedModelIDs()) {
					t.Errorf("%s.enum = %v; want the lineup %v", path, got, SupportedModelIDs())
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
	if want := []string{"$.components.schemas." + requestModelSchema}; !slices.Equal(enums, want) {
		t.Fatalf("the enums of model IDs are at %v; want only %v", enums, want)
	}

	requests, responses := operationsReaching(file, requestModelSchema)
	if want := []string{"POST /v1/agents", "POST /v1/agents/{agent_id}", "POST /v1/sessions"}; !slices.Equal(requests, want) {
		t.Errorf("the requests that name a model of the lineup are %v; want %v", requests, want)
	}
	if len(responses) != 0 {
		t.Errorf("the answers of %v list the lineup; an answer names a model by its shape (%s)", responses, responseModelSchema)
	}
	if requests, responses := operationsReaching(file, responseModelSchema); len(requests) != 0 || len(responses) == 0 {
		t.Errorf("%s is reached by the requests %v and the answers %v; want answers only", responseModelSchema, requests, responses)
	}

	model, models := compiled(t, responseModelSchema), compiled(t, "ModelInfo")
	for _, id := range append(SupportedModelIDs(), "zai/glm-5.3", "acme/model-of-a-later-release", "acme/m2.5_preview") {
		if err := model.Validate(id); err != nil {
			t.Errorf("an answer that names %q: %v; want it read", id, err)
		}
	}
	for _, id := range []string{"", "glm-5.4", "zai/", "/glm-5.4", "Zai/glm-5.4", "zai/GLM-5.4", "zai/glm 5.4", "zai/glm-5.4/x"} {
		if model.Validate(id) == nil {
			t.Errorf("an answer that names %q is read; want it refused as no model ID", id)
		}
	}
	item := func(id string, line any) any {
		return map[string]any{"id": id, "type": "model", "display_name": "A model", "created_at": "2027-01-01T00:00:00Z", "max_tokens": json.Number("1000"),
			"max_input_tokens": json.Number("100000"), "lifecycle": "active", "deprecated_at": nil, "retires_at": nil, "line": line,
			"effort": map[string]any{"levels": []any{map[string]any{"type": "low"}}, "default": nil, "default_policy": "endpoint"}}
	}
	if err := models.Validate(item("acme/model-of-a-later-release", "mythos")); err != nil {
		t.Errorf("a model of /v1/models that a later release adds, in a line it adds: %v; want it read", err)
	}
	if models.Validate(item("acme/model-of-a-later-release", "Mythos Line")) == nil {
		t.Errorf("a model of /v1/models whose line is no identifier is read; want it refused")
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

func apiFile(t *testing.T) map[string]any {
	t.Helper()
	data, err := api.Files.ReadFile(api.File)
	if err != nil {
		t.Fatal(err)
	}
	var file map[string]any
	if err := json.Unmarshal(data, &file); err != nil {
		t.Fatal(err)
	}
	return file
}

func operationsReaching(file map[string]any, schema string) (requests, responses []string) {
	components, _ := file["components"].(map[string]any)
	schemas, _ := components["schemas"].(map[string]any)
	reaches := map[string]bool{schema: true}
	for grew := true; grew; {
		grew = false
		for name, body := range schemas {
			if !reaches[name] && refersToAny(body, reaches) {
				reaches[name], grew = true, true
			}
		}
	}
	paths, _ := file["paths"].(map[string]any)
	for path, item := range paths {
		operations, _ := item.(map[string]any)
		for method, operation := range operations {
			fields, ok := operation.(map[string]any)
			if !ok {
				continue
			}
			name := strings.ToUpper(method) + " " + path
			if refersToAny(fields["requestBody"], reaches) {
				requests = append(requests, name)
			}
			if refersToAny(fields["responses"], reaches) {
				responses = append(responses, name)
			}
		}
	}
	slices.Sort(requests)
	slices.Sort(responses)
	return requests, responses
}

func refersToAny(value any, schemas map[string]bool) bool {
	switch typed := value.(type) {
	case map[string]any:
		if ref, ok := typed["$ref"].(string); ok && schemas[strings.TrimPrefix(ref, "#/components/schemas/")] {
			return true
		}
		for _, child := range typed {
			if refersToAny(child, schemas) {
				return true
			}
		}
	case []any:
		for _, child := range typed {
			if refersToAny(child, schemas) {
				return true
			}
		}
	}
	return false
}

func compiled(t *testing.T, schema string) *jsonschema.Schema {
	t.Helper()
	data, err := api.Files.ReadFile(api.File)
	if err != nil {
		t.Fatal(err)
	}
	document, err := jsonschema.UnmarshalJSON(bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	compiler := jsonschema.NewCompiler()
	compiler.AssertFormat()
	if err := compiler.AddResource("file:///engine-v1.json", document); err != nil {
		t.Fatal(err)
	}
	compiledSchema, err := compiler.Compile("file:///engine-v1.json#/components/schemas/" + schema)
	if err != nil {
		t.Fatal(err)
	}
	return compiledSchema
}
