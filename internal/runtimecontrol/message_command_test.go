package runtimecontrol

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
)

const (
	cutWorkspace = "wks_cut"
	cutSession   = "ses_cut"
	cutThread    = "thr_cut"
)

func textMessage(text string) json.RawMessage {
	encoded, err := json.Marshal(map[string]any{"type": "user.message", "content": []map[string]any{{"type": "text", "text": text}}})
	if err != nil {
		panic(err)
	}
	return encoded
}

func draftOverhead(t *testing.T) int {
	t.Helper()
	draft, err := UserMessageDraftJSON(textMessage(""))
	if err != nil {
		t.Fatal(err)
	}
	return len(draft)
}

func sequencesFrom(first int64, count int) []int64 {
	sequences := make([]int64, count)
	for index := range sequences {
		sequences[index] = first + int64(index)
	}
	return sequences
}

func widestCommandBytes(sequence int64, messagesJSONBytes int) int {
	shape := WidestUnboundMessageCommand(cutWorkspace, cutSession, cutThread, sequence)
	shape.MessagesJSONBytes = messagesJSONBytes
	return shape.EncodedBytes()
}

func TestTheMessagesOfACommandAreMeasuredAsJobRunnerEncodesThem(t *testing.T) {
	items := []json.RawMessage{textMessage("alpha"), textMessage(`<b>&"quoted"` + " "), textMessage(strings.Repeat("é", 40))}
	encoded, err := MessagesCommandJSON(items)
	if err != nil {
		t.Fatal(err)
	}
	drafts, err := MessageDraftsJSON(items)
	if err != nil {
		t.Fatal(err)
	}
	measured := emptyMessagesCommandJSON + len(drafts) - 1
	for _, draft := range drafts {
		measured += len(draft)
	}
	if measured != len(encoded) {
		t.Fatalf("measured %d bytes; the encoded messages hold %d: %s", measured, len(encoded), encoded)
	}
}

func TestARequestsMessagesAreCutSoThatEachRowsCommandFitsOneDeliveryUnderEveryBinding(t *testing.T) {
	overhead := draftOverhead(t)
	const first = 7
	fill := func(sequence int64, count int) int {
		budget := RuntimeCommandDeliveryBytes
		for {
			if widestCommandBytes(sequence, emptyMessagesCommandJSON+count-1+count*overhead+budget) <= RuntimeCommandDeliveryBytes {
				return budget
			}
			budget--
		}
	}
	exact := fill(first+1, 2)
	half := exact / 2
	for _, c := range []struct {
		name     string
		items    []json.RawMessage
		maxItems int
		want     []int
	}{
		{"two messages that fill one command exactly", []json.RawMessage{textMessage(strings.Repeat("a", half)), textMessage(strings.Repeat("a", exact-half))}, 512, []int{2}},
		{"two messages one byte over one command", []json.RawMessage{textMessage(strings.Repeat("a", half)), textMessage(strings.Repeat("a", exact-half+1))}, 512, []int{1, 2}},
		{"messages cut by count", []json.RawMessage{textMessage("a"), textMessage("b"), textMessage("c"), textMessage("d"), textMessage("e")}, 2, []int{2, 4, 5}},
		{"a message whose own command cannot fit stands alone", []json.RawMessage{textMessage("a"), textMessage(strings.Repeat("b", RuntimeCommandDeliveryBytes)), textMessage("c")}, 512, []int{1, 2, 3}},
	} {
		t.Run(c.name, func(t *testing.T) {
			ends, err := MessageRowEnds(cutWorkspace, cutSession, cutThread, c.items, sequencesFrom(first, len(c.items)), c.maxItems)
			if err != nil || !reflect.DeepEqual(ends, c.want) {
				t.Fatalf("MessageRowEnds = %v, %v; want %v", ends, err, c.want)
			}
			assertRowsFit(t, c.items, ends, first)
		})
	}
}

func assertRowsFit(t *testing.T, items []json.RawMessage, ends []int, first int64) {
	t.Helper()
	start := 0
	for _, end := range ends {
		encoded, err := MessagesCommandJSON(items[start:end])
		if err != nil {
			t.Fatal(err)
		}
		if size := widestCommandBytes(first+int64(end-1), len(encoded)); end-start > 1 && size > RuntimeCommandDeliveryBytes {
			t.Fatalf("the row of items %d..%d travels in a command of %d bytes; want at most %d", start, end, size, RuntimeCommandDeliveryBytes)
		}
		start = end
	}
}

func TestEveryBoundaryOfTheCutByCountAloneIsABoundaryOfTheCutOfMessages(t *testing.T) {
	const maxItems = 512
	third := RuntimeCommandDeliveryBytes / 3
	for _, c := range []struct {
		name  string
		count int
		large []int
	}{
		{"large messages before the first multiple of the count", 1030, []int{0, 1, 2, 3, 4}},
		{"large messages across a multiple of the count", 1030, []int{509, 510, 511, 512, 513, 514, 515}},
		{"large messages after a multiple of the count", 1030, []int{512, 513, 514, 515, 1024, 1025, 1026}},
		{"large messages before, across and after", 1537, []int{3, 4, 5, 6, 1022, 1023, 1024, 1025, 1530, 1531, 1532}},
	} {
		t.Run(c.name, func(t *testing.T) {
			small, big := textMessage("small"), textMessage(strings.Repeat("x", third))
			items := make([]json.RawMessage, c.count)
			for index := range items {
				items[index] = small
			}
			for _, index := range c.large {
				items[index] = big
			}
			ends, err := MessageRowEnds(cutWorkspace, cutSession, cutThread, items, sequencesFrom(1, len(items)), maxItems)
			if err != nil {
				t.Fatal(err)
			}
			assertRowsFit(t, items, ends, 1)
			boundaries := map[int]bool{}
			start := 0
			for _, end := range ends {
				if end <= start || end-start > maxItems {
					t.Fatalf("the cut %v holds a row of items %d..%d", ends, start, end)
				}
				boundaries[end] = true
				start = end
			}
			if start != len(items) {
				t.Fatalf("the cut %v ends at %d of %d items", ends, start, len(items))
			}
			for _, end := range CountRowEnds(len(items), maxItems) {
				if !boundaries[end] {
					t.Fatalf("the cut %v has no boundary at %d, a boundary of the cut by %d alone", ends, end, maxItems)
				}
			}
		})
	}
}

func TestTheCutByCountAloneEndsARowAtEveryMultipleOfTheCount(t *testing.T) {
	for _, c := range []struct {
		items, maxItems int
		want            []int
	}{
		{0, 512, nil},
		{1, 512, []int{1}},
		{512, 512, []int{512}},
		{513, 512, []int{512, 513}},
	} {
		if got := CountRowEnds(c.items, c.maxItems); !reflect.DeepEqual(got, c.want) {
			t.Fatalf("CountRowEnds(%d, %d) = %v; want %v", c.items, c.maxItems, got, c.want)
		}
	}
}
