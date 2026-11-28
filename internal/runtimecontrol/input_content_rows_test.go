package runtimecontrol

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
)

func inputContentItem(storedBytes int) json.RawMessage {
	return json.RawMessage(`{"t":"` + strings.Repeat("a", storedBytes-len(`{"t":""}`)) + `"}`)
}

func TestARequestsInputContentIsCutIntoRowsByCountAndByTheStoredBytesOfOneRow(t *testing.T) {
	half := (InputContentRowTargetBytes - 3) / 2
	for _, c := range []struct {
		name     string
		items    []json.RawMessage
		maxItems int
		want     []int
	}{
		{"two items that fill a row exactly", []json.RawMessage{inputContentItem(half), inputContentItem(InputContentRowTargetBytes - 3 - half)}, 512, []int{2}},
		{"two items one byte over a row", []json.RawMessage{inputContentItem(half), inputContentItem(InputContentRowTargetBytes - 2 - half)}, 512, []int{1, 2}},
		{"items cut by count", []json.RawMessage{inputContentItem(10), inputContentItem(10), inputContentItem(10), inputContentItem(10), inputContentItem(10)}, 2, []int{2, 4, 5}},
		{"an item larger than a row stands alone", []json.RawMessage{inputContentItem(10), inputContentItem(InputContentRowTargetBytes), inputContentItem(10)}, 512, []int{1, 2, 3}},
		{"items measured in their stored form", []json.RawMessage{json.RawMessage(`{"t":"` + strings.Repeat(`\u003c`, half-len(`{"t":""}`)) + `"}`), inputContentItem(InputContentRowTargetBytes - 3 - half)}, 512, []int{2}},
	} {
		t.Run(c.name, func(t *testing.T) {
			ends, err := InputContentRowEnds(c.items, c.maxItems)
			if err != nil || !reflect.DeepEqual(ends, c.want) {
				t.Fatalf("InputContentRowEnds = %v, %v; want %v", ends, err, c.want)
			}
			start := 0
			for _, end := range ends {
				row, err := InputContentJSON(c.items[start:end]...)
				if err != nil {
					t.Fatal(err)
				}
				if end-start > 1 && len(row) > InputContentRowTargetBytes {
					t.Fatalf("the row of items %d..%d stores %d bytes; want at most %d", start, end, len(row), InputContentRowTargetBytes)
				}
				start = end
			}
		})
	}
}
