package runtimecontrol

import (
	"encoding/json"
	"reflect"
	"testing"
)

const storedFormText = "<b>&</b>\u2028\u2029" + "\x01" + `\u003c`

const storedFormWant = `{"text":"<b>&</b>` + "\u2028\u2029" + `\u0001\\u003c","type":"text"}`

func TestAValueIsStoredInTheFormItsBoundMeasures(t *testing.T) {
	value := map[string]any{"type": "text", "text": storedFormText}
	stored, err := StoredJSON(value)
	if err != nil || stored != storedFormWant {
		t.Fatalf("StoredJSON = %q, %v; want %q", stored, err, storedFormWant)
	}
	if RuntimeJSONBytes(value) != len(stored) {
		t.Fatalf("the bound measures %d bytes; the stored form holds %d", RuntimeJSONBytes(value), len(stored))
	}
	var decoded map[string]any
	if err := json.Unmarshal([]byte(stored), &decoded); err != nil || !reflect.DeepEqual(decoded, value) {
		t.Fatalf("the stored form decodes to %v, %v; want %v", decoded, err, value)
	}
}

func TestInputContentIsStoredWithoutTheEncoderEscapesOfItsItems(t *testing.T) {
	item, err := json.Marshal(map[string]any{"type": "text", "text": storedFormText})
	if err != nil {
		t.Fatal(err)
	}
	content, err := InputContentJSON(item, item)
	if want := "[" + storedFormWant + "," + storedFormWant + "]"; err != nil || content != want {
		t.Fatalf("InputContentJSON = %q, %v; want %q", content, err, want)
	}
	var decoded, original []any
	if err := json.Unmarshal([]byte(content), &decoded); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal([]byte("["+string(item)+","+string(item)+"]"), &original); err != nil || !reflect.DeepEqual(decoded, original) {
		t.Fatalf("the stored content decodes to %v; want %v", decoded, original)
	}
}
