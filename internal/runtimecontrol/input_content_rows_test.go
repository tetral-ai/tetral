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

func TestEveryBoundaryOfTheCutByCountAloneIsABoundaryOfTheCutByCountAndBytes(t *testing.T) {
	const maxItems = 512
	third := InputContentRowTargetBytes / 3
	for _, c := range []struct {
		name  string
		count int
		large []int
	}{
		{"large items before the first multiple of the count", 1030, []int{0, 1, 2, 3, 4}},
		{"large items across a multiple of the count", 1030, []int{509, 510, 511, 512, 513, 514, 515}},
		{"large items after a multiple of the count", 1030, []int{512, 513, 514, 515, 1024, 1025, 1026}},
		{"large items before, across and after", 1537, []int{3, 4, 5, 6, 1022, 1023, 1024, 1025, 1530, 1531, 1532}},
	} {
		t.Run(c.name, func(t *testing.T) {
			large := map[int]bool{}
			for _, index := range c.large {
				large[index] = true
			}
			small := inputContentItem(10)
			big := inputContentItem(third)
			items := make([]json.RawMessage, c.count)
			for index := range items {
				items[index] = small
				if large[index] {
					items[index] = big
				}
			}
			ends, err := InputContentRowEnds(items, maxItems)
			if err != nil {
				t.Fatal(err)
			}
			boundaries := map[int]bool{}
			start := 0
			for _, end := range ends {
				if end <= start || end-start > maxItems {
					t.Fatalf("the cut %v holds a row of items %d..%d", ends, start, end)
				}
				row, err := InputContentJSON(items[start:end]...)
				if err != nil {
					t.Fatal(err)
				}
				if end-start > 1 && len(row) > InputContentRowTargetBytes {
					t.Fatalf("the row of items %d..%d stores %d bytes; want at most %d", start, end, len(row), InputContentRowTargetBytes)
				}
				boundaries[end] = true
				start = end
			}
			if start != len(items) {
				t.Fatalf("the cut %v ends at %d of %d items", ends, start, len(items))
			}
			for end := maxItems; end < len(items)+maxItems; end += maxItems {
				if !boundaries[min(end, len(items))] {
					t.Fatalf("the cut %v has no boundary at %d, a boundary of the cut by %d alone", ends, min(end, len(items)), maxItems)
				}
			}
			t.Logf("the cut of %d items: %v", len(items), ends)
		})
	}
}
