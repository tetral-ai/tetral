package agentruntimebridge

import (
	"bytes"
	"encoding/json"
	"fmt"
	"regexp"
	"testing"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"github.com/tetral-ai/tetral/internal/testvector"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
)

var vectorTime = regexp.MustCompile(`"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d+)?Z"`)

func pinBridgeContext(t *testing.T, name string, loaded *bridgev1.LoadContextResponse) {
	t.Helper()
	pinned := proto.Clone(loaded).(*bridgev1.LoadContextResponse)
	pinned.RuntimeBindingToken = ""
	pinned.Continuation = ""
	encoded, err := protojson.MarshalOptions{UseProtoNames: true}.Marshal(pinned)
	if err != nil {
		t.Fatal(err)
	}
	var compact bytes.Buffer
	if err := json.Compact(&compact, encoded); err != nil {
		t.Fatal(err)
	}
	times := map[string]string{}
	stable := vectorTime.ReplaceAllFunc(compact.Bytes(), func(found []byte) []byte {
		if _, ok := times[string(found)]; !ok {
			times[string(found)] = fmt.Sprintf(`"2026-01-01T00:00:%02dZ"`, len(times)+1)
		}
		return []byte(times[string(found)])
	})
	testvector.PinJSON(t, "services/agent-runtime/testdata/bridge-context/"+name+".json", stable)
}

func loadedJSON(t *testing.T, loaded *bridgev1.LoadContextResponse) string {
	t.Helper()
	encoded, err := protojson.MarshalOptions{UseProtoNames: true}.Marshal(loaded)
	if err != nil {
		t.Fatal(err)
	}
	return string(encoded)
}
