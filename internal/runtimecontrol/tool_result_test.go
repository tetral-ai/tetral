package runtimecontrol

import (
	"strings"
	"testing"
)

func TestToolResultOutputBoundCountsTextAlone(t *testing.T) {
	t.Parallel()
	part := func(output any) map[string]any {
		return map[string]any{"type": "tool_result", "modelToolCallId": "call", "output": output}
	}
	text := func(value string) map[string]any { return map[string]any{"type": "text", "text": value} }
	media := map[string]any{"type": "media", "attachmentRef": "att_1", "mimeType": "image/png"}
	exact := strings.Repeat("x", RuntimeToolOutputJSONMaxBytes)
	half := exact[:RuntimeToolOutputJSONMaxBytes/2]
	for name, output := range map[string]any{
		"one text at the bound":             exact,
		"an empty text":                     "",
		"an escape-dense text at the bound": strings.Repeat("\"", RuntimeToolOutputJSONMaxBytes),
		"text parts at the bound and media": []any{text(half), media, text(half), media},
		"media alone":                       []any{media},
	} {
		if err := ValidateStoredRuntimeContextPart(part(output)); err != nil {
			t.Errorf("%s is refused: %v", name, err)
		}
	}
	for name, output := range map[string]any{
		"one text a byte over":       exact + "x",
		"text parts a byte over":     []any{text(half), media, text(half + "x")},
		"an empty list":              []any{},
		"an object":                  map[string]any{"text": "seen"},
		"a part of another type":     []any{map[string]any{"type": "image", "attachmentRef": "att_1", "mimeType": "image/png"}},
		"a text part with a member":  []any{map[string]any{"type": "text", "text": "seen", "code": float64(7)}},
		"a media part without a ref": []any{map[string]any{"type": "media", "mimeType": "image/png"}},
	} {
		if err := ValidateStoredRuntimeContextPart(part(output)); err == nil {
			t.Errorf("%s is accepted", name)
		}
	}
	marked := part("failed")
	marked["isError"] = true
	if err := ValidateStoredRuntimeContextPart(marked); err != nil {
		t.Errorf("an error mark is refused: %v", err)
	}
	marked["isError"] = false
	if err := ValidateStoredRuntimeContextPart(marked); err == nil {
		t.Error("a false error mark is accepted: a stored result holds the mark as true or not at all")
	}
}
