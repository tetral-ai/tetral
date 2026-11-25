package integration

import (
	"strings"
)

func publicPreviewText(snapshot publicSnapshot, id string) string {
	var result strings.Builder
	for _, event := range snapshot.Events {
		if publicEventType(event) != "event_delta" || event["event_id"] != id {
			continue
		}
		delta, _ := event["delta"].(map[string]any)
		content, _ := delta["content"].(map[string]any)
		text, _ := content["text"].(string)
		result.WriteString(text)
	}
	return result.String()
}
