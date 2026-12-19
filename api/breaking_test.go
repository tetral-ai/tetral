package api_test

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"

	"github.com/tetral-ai/tetral/api"
)

type document = map[string]any

func theFile(t *testing.T) []byte {
	t.Helper()
	data, err := api.Files.ReadFile(api.File)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func edited(t *testing.T, edit func(*testing.T, document)) []byte {
	t.Helper()
	decoder := json.NewDecoder(bytes.NewReader(theFile(t)))
	decoder.UseNumber()
	var file document
	if err := decoder.Decode(&file); err != nil {
		t.Fatal(err)
	}
	edit(t, file)
	out, err := json.Marshal(file)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func within(t *testing.T, value any, keys ...string) document {
	t.Helper()
	for _, key := range keys {
		holder, _ := value.(document)
		next, held := holder[key]
		if !held {
			t.Fatalf("the API file holds no %q under %q", key, keys)
		}
		value = next
	}
	found, isObject := value.(document)
	if !isObject {
		t.Fatalf("the API file holds no object under %q", keys)
	}
	return found
}

func schema(t *testing.T, file document, name string) document {
	t.Helper()
	return within(t, file, "components", "schemas", name)
}

func operation(t *testing.T, file document, path, method string) document {
	t.Helper()
	return within(t, file, "paths", path, method)
}

func parameter(name string, required bool) document {
	return document{"name": name, "in": "query", "required": required, "schema": document{"type": "string"}}
}

func TestAChangeOfTheFileThatMayBreakAClientIsFoundAndOneThatOnlyAddsOrDescribesIsNot(t *testing.T) {
	t.Parallel()
	const stream = "/v1/sessions/{session_id}/events/stream"
	for _, row := range []struct {
		name  string
		edit  func(t *testing.T, file document)
		found []string
	}{
		{name: "the file written anew with nothing changed", edit: func(*testing.T, document) {}},
		{name: "a new path", edit: func(t *testing.T, file document) {
			within(t, file, "paths")["/v1/reports"] = document{"get": document{"operationId": "reports.list", "responses": document{"200": document{"description": "ok"}}}}
		}},
		{name: "a new operation of a path", edit: func(t *testing.T, file document) {
			within(t, file, "paths", "/v1/models")["delete"] = document{"operationId": "models.delete", "responses": document{"204": document{"description": "gone"}}}
		}},
		{name: "a new schema and a new optional property", edit: func(t *testing.T, file document) {
			within(t, file, "components", "schemas")["ModelNote"] = document{"type": "string"}
			within(t, schema(t, file, "ModelInfo"), "properties")["note"] = document{"$ref": "#/components/schemas/ModelNote"}
		}},
		{name: "a new optional query parameter", edit: func(t *testing.T, file document) {
			list := operation(t, file, "/v1/models", "get")
			list["parameters"] = append(list["parameters"].([]any), parameter("line", false))
		}},
		{name: "other words", edit: func(t *testing.T, file document) {
			within(t, file, "info")["description"] = "other words"
			operation(t, file, "/v1/models", "get")["summary"] = "other words"
			within(t, schema(t, file, "ModelInfo"), "properties", "display_name")["description"] = "other words"
			within(t, file, "x-edge-answers")["description"] = "other words"
		}},

		{name: "an operation removed", edit: func(t *testing.T, file document) { delete(within(t, file, "paths", "/v1/models"), "get") },
			found: []string{"/paths/~1v1~1models/get: removed"}},
		{name: "a path removed", edit: func(t *testing.T, file document) { delete(within(t, file, "paths"), "/v1/models") },
			found: []string{"/paths/~1v1~1models: removed"}},
		{name: "a property removed", edit: func(t *testing.T, file document) {
			delete(within(t, schema(t, file, "ModelInfo"), "properties"), "line")
		},
			found: []string{"/components/schemas/ModelInfo/properties/line: removed"}},
		{name: "a property named as documentation is removed", edit: func(t *testing.T, file document) {
			delete(within(t, schema(t, file, "CreateAgentParams"), "properties"), "description")
		}, found: []string{"/components/schemas/CreateAgentParams/properties/description: removed"}},
		{name: "a property of another type", edit: func(t *testing.T, file document) {
			within(t, schema(t, file, "ModelInfo"), "properties", "max_tokens")["type"] = "string"
		}, found: []string{"/components/schemas/ModelInfo/properties/max_tokens/type: changed from "}},
		{name: "a property a request must now send", edit: func(t *testing.T, file document) {
			params := schema(t, file, "CreateSessionParams")
			params["required"] = append(params["required"].([]any), "title")
		}, found: []string{"/components/schemas/CreateSessionParams/required: changed from "}},
		{name: "a new required property", edit: func(t *testing.T, file document) {
			params := schema(t, file, "CreateSessionParams")
			within(t, params, "properties")["purpose"] = document{"type": "string"}
			params["required"] = append(params["required"].([]any), "purpose")
		}, found: []string{"/components/schemas/CreateSessionParams/required: changed from "}},
		{name: "a schema under another name", edit: func(t *testing.T, file document) {
			schemas := within(t, file, "components", "schemas")
			schemas["ModelPage"] = schemas["ModelList"]
			delete(schemas, "ModelList")
			within(t, operation(t, file, "/v1/models", "get"), "responses", "200", "content", "application/json", "schema")["$ref"] = "#/components/schemas/ModelPage"
		}, found: []string{"/components/schemas/ModelList: removed", "/paths/~1v1~1models/get/responses/200/content/application~1json/schema/$ref: changed from "}},
		{name: "a new type of error", edit: func(t *testing.T, file document) {
			kind := within(t, schema(t, file, "ErrorDetail"), "properties", "type")
			kind["enum"] = append(kind["enum"].([]any), "overloaded_error")
		}, found: []string{"/components/schemas/ErrorDetail/properties/type/enum: changed from "}},
		{name: "a new status of an operation", edit: func(t *testing.T, file document) {
			within(t, operation(t, file, "/v1/models", "get"), "responses")["429"] = document{"description": "slow down"}
		}, found: []string{"/paths/~1v1~1models/get/responses/429: added"}},
		{name: "another type of error of a status", edit: func(t *testing.T, file document) {
			within(t, operation(t, file, "/v1/models", "get"), "responses", "400")["x-error-types"] = []any{"invalid_request_error", "conflict_error"}
		}, found: []string{"/paths/~1v1~1models/get/responses/400/x-error-types: changed from "}},
		{name: "a new event of a stream", edit: func(t *testing.T, file document) {
			within(t, operation(t, file, stream, "get"), "responses", "200", "content", "text/event-stream", "x-events")["agent.note"] = document{"$ref": "#/components/schemas/AgentMessageEvent"}
		}, found: []string{"/paths/~1v1~1sessions~1{session_id}~1events~1stream/get/responses/200/content/text~1event-stream/x-events/agent.note: added"}},
		{name: "an event of a stream removed", edit: func(t *testing.T, file document) {
			delete(within(t, operation(t, file, stream, "get"), "responses", "200", "content", "text/event-stream", "x-events"), "agent.message")
		}, found: []string{"/x-events/agent.message: removed"}},
		{name: "another type of the answer while the service stops", edit: func(t *testing.T, file document) {
			within(t, file, "x-edge-answers", "types")["503"] = "overloaded_error"
		}, found: []string{"/x-edge-answers/types/503: changed from "}},
		{name: "the wait of the answer while the service stops removed", edit: func(t *testing.T, file document) {
			within(t, file, "x-edge-answers", "headers")["503"] = []any{}
		}, found: []string{"/x-edge-answers/headers/503: changed from "}},
		{name: "the methods of an undeclared method's answer removed", edit: func(t *testing.T, file document) {
			delete(within(t, file, "x-undeclared-paths", "headers"), "405")
		}, found: []string{"/x-undeclared-paths/headers/405: removed"}},
		{name: "an operation that takes any query name", edit: func(t *testing.T, file document) {
			delete(operation(t, file, "/v1/models", "get"), "x-closed-query")
		}, found: []string{"/paths/~1v1~1models/get/x-closed-query: removed"}},
		{name: "a query parameter removed", edit: func(t *testing.T, file document) {
			list := operation(t, file, "/v1/models", "get")
			list["parameters"] = list["parameters"].([]any)[:1]
		}, found: []string{"/paths/~1v1~1models/get/parameters/query page: removed", "/paths/~1v1~1models/get/parameters/query include: removed", "/paths/~1v1~1models/get/parameters/header X-Tetral-Workspace-Id: removed"}},
		{name: "a query parameter a request must now send", edit: func(t *testing.T, file document) {
			list := operation(t, file, "/v1/models", "get")
			list["parameters"] = append(list["parameters"].([]any), parameter("line", true))
		}, found: []string{"/paths/~1v1~1models/get/parameters/query line: added, and a request must send it"}},
		{name: "a smaller largest page", edit: func(t *testing.T, file document) {
			limit := operation(t, file, "/v1/api_keys", "get")["parameters"].([]any)[0].(document)
			limit["schema"].(document)["maximum"] = json.Number("50")
		}, found: []string{"/paths/~1v1~1api_keys/get/parameters/query limit/schema/maximum: changed from 100 to 50"}},
	} {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()
			found, err := api.BreakingChanges(theFile(t), edited(t, row.edit))
			if err != nil {
				t.Fatal(err)
			}
			if len(found) != len(row.found) {
				t.Fatalf("found %q; want %d changes: %q", found, len(row.found), row.found)
			}
			for _, want := range row.found {
				var named bool
				for _, change := range found {
					named = named || strings.Contains(change, want)
				}
				if !named {
					t.Fatalf("found %q; want a change naming %q", found, want)
				}
			}
		})
	}
}

func TestAFileThatIsNoOpenAPIDocumentIsComparedWithNothing(t *testing.T) {
	t.Parallel()
	for name, broken := range map[string]string{
		"no JSON":         `{"openapi":"3.1.0","paths":`,
		"two values":      `{"openapi":"3.1.0","paths":{}} {}`,
		"no version":      `{"paths":{}}`,
		"no paths":        `{"openapi":"3.1.0"}`,
		"an empty file":   ``,
		"a list of paths": `{"openapi":"3.1.0","paths":[]}`,
	} {
		if found, err := api.BreakingChanges([]byte(broken), theFile(t)); err == nil || !strings.HasPrefix(err.Error(), "the base file: ") {
			t.Errorf("a base that is %s was compared: %q, %v", name, found, err)
		}
		if found, err := api.BreakingChanges(theFile(t), []byte(broken)); err == nil || !strings.HasPrefix(err.Error(), "the changed file: ") {
			t.Errorf("a changed file that is %s was compared: %q, %v", name, found, err)
		}
	}
}

func TestATransitionIsApprovedOnlyForTheExactTwoFilesItNames(t *testing.T) {
	t.Parallel()
	base, head := theFile(t), edited(t, func(_ *testing.T, file document) { delete(file["paths"].(document), "/v1/models") })
	approvals := func(from, to, reason string) []byte {
		out, _ := json.Marshal(document{"transitions": []any{document{"from_sha256": from, "to_sha256": to, "reason": reason}}})
		return out
	}
	exact := approvals(api.FileDigest(base), api.FileDigest(head), "the models are served elsewhere")
	if reason, approved, err := api.ApprovedTransition(exact, base, head); err != nil || !approved || reason != "the models are served elsewhere" {
		t.Fatalf("the transition the list names = %q, %t, %v; want it approved for its reason", reason, approved, err)
	}
	for name, pair := range map[string][2][]byte{
		"backwards":             {head, base},
		"to a file one byte on": {base, append(bytes.Clone(head), '\n')},
		"from another file":     {append(bytes.Clone(base), '\n'), head},
		"of the base to itself": {base, base},
	} {
		if reason, approved, err := api.ApprovedTransition(exact, pair[0], pair[1]); err != nil || approved || reason != "" {
			t.Errorf("the transition %s = %q, %t, %v; want it not approved", name, reason, approved, err)
		}
	}
	if _, approved, err := api.ApprovedTransition([]byte(`{"transitions":[]}`), base, head); err != nil || approved {
		t.Fatalf("a transition under an empty list = %t, %v; want it not approved", approved, err)
	}
	for name, list := range map[string][]byte{
		"no JSON":             []byte(`{"transitions":`),
		"an unknown field":    []byte(`{"transitions":[],"any":true}`),
		"two values":          []byte(`{"transitions":[]} {}`),
		"a short digest":      approvals("abc", api.FileDigest(head), "why"),
		"an uppercase digest": approvals(strings.ToUpper(api.FileDigest(base)), api.FileDigest(head), "why"),
		"no reason":           approvals(api.FileDigest(base), api.FileDigest(head), " "),
	} {
		if _, approved, err := api.ApprovedTransition(list, base, head); err == nil || approved {
			t.Errorf("a list that holds %s was read: approved %t, %v", name, approved, err)
		}
	}
}
