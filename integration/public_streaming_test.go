package integration

import (
	"reflect"
	"sort"
	"strings"
	"testing"
)

func countPublicEvents(snapshot publicSnapshot, kind string) int {
	count := 0
	for _, event := range snapshot.Events {
		if publicEventType(event) == kind {
			count++
		}
	}
	return count
}
func publicKeys(object map[string]any) []string {
	result := make([]string, 0, len(object))
	for key := range object {
		result = append(result, key)
	}
	sort.Strings(result)
	return result
}
func requirePublicKeys(t *testing.T, object map[string]any, keys ...string) {
	t.Helper()
	sort.Strings(keys)
	if !reflect.DeepEqual(publicKeys(object), keys) {
		t.Fatalf("public wrapper keys=%v expected=%v", publicKeys(object), keys)
	}
}
func assertPublicPreviewShapes(t *testing.T, snapshot publicSnapshot, allowed []string, expected []string) {
	t.Helper()
	types := map[string]bool{}
	for _, kind := range allowed {
		types[kind] = true
	}
	starts := map[string]string{}
	previews := map[string]string{}
	finals := map[string]string{}
	for _, event := range snapshot.Events {
		switch publicEventType(event) {
		case "event_start":
			requirePublicKeys(t, event, "type", "event")
			body, ok := event["event"].(map[string]any)
			if !ok {
				t.Fatal("invalid preview start")
			}
			requirePublicKeys(t, body, "id", "type")
			id, kind := publicEventID(body), publicEventType(body)
			if id == "" || !types[kind] || starts[id] != "" {
				t.Fatal("unexpected or duplicate preview start")
			}
			starts[id] = kind
		case "event_delta":
			requirePublicKeys(t, event, "type", "event_id", "delta")
			id, _ := event["event_id"].(string)
			if starts[id] != "agent.message" {
				t.Fatal("delta lacks matching message start")
			}
			delta, ok := event["delta"].(map[string]any)
			if !ok {
				t.Fatal("invalid delta")
			}
			requirePublicKeys(t, delta, "type", "index", "content")
			if delta["type"] != "content_delta" || delta["index"] != float64(0) {
				t.Fatal("wrong delta shape")
			}
			content, ok := delta["content"].(map[string]any)
			if !ok {
				t.Fatal("invalid delta content")
			}
			requirePublicKeys(t, content, "type", "text")
			text, ok := content["text"].(string)
			if !ok || text == "" || content["type"] != "text" || strings.ContainsRune(text, '�') {
				t.Fatal("invalid Unicode preview text")
			}
			previews[id] += text
		case "agent.message":
			finals[publicEventID(event)] = publicText(event)
		}
	}
	for id, prefix := range previews {
		if !strings.HasPrefix(finals[id], prefix) {
			t.Fatalf("preview is not an original event's contiguous prefix: id=%s", id)
		}
	}
	if len(allowed) == 0 && (len(previews) > 0 || len(starts) > 0) {
		t.Fatal("formal-only viewer received preview")
	}
	publicLogAssertion(t, "exact-preview-wrappers-and-per-event-prefix")
}
