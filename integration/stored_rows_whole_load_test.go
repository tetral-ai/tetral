package integration

import (
	"fmt"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/sessionrpc"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
)

func (s *rowsSession) wholeLoadSize() int {
	s.t.Helper()
	loaded := s.load(s.mainID)
	for _, input := range loaded.GetInputs() {
		if input.ContentJson == nil {
			content := s.queryString(`SELECT content_json FROM session_runtime_inbox WHERE workspace_id='default' AND session_id=$1 AND runtime_input_id=$2`, input.GetRuntimeInputId())
			input.ContentJson = &content
		}
	}
	loaded.Continuation = ""
	return proto.Size(loaded)
}

func TestAColdLoadOfQueuedRowsThatFitsOneAnswerIsReturnedWholeWithNoContinuation(t *testing.T) {
	limit := sessionrpc.MaxBridgeAPIGRPCMessageBytes
	for _, c := range []struct {
		name  string
		whole int
		paged bool
	}{
		{"a whole load of exactly the method's largest message", limit, false},
		{"a whole load one byte larger", limit + 1, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			s := newRowsSession(t)
			s.configure()
			var accepted []string
			var rows []string
			for request, count := range []int{23, 23, 21} {
				texts := make([]string, 0, count)
				for message := range count {
					texts = append(texts, largeText(request*23+message))
				}
				accepted = append(accepted, texts...)
				requestRows := s.accept(textEvents(texts)...)
				if len(requestRows) != 1 {
					t.Fatalf("the request of %d messages made the rows %v; want one", count, requestRows)
				}
				rows = append(rows, requestRows[0])
			}

			before := s.wholeLoadSize()
			var last *bridgev1.LoadedInput
			for _, input := range s.load(s.mainID).GetInputs() {
				if input.GetRuntimeInputId() == rows[len(rows)-1] {
					last = input
				}
			}
			if last == nil {
				t.Fatalf("the load holds no row %s", rows[len(rows)-1])
			}
			grown := func(length int) int {
				content, err := runtimecontrol.InputContentJSON(mustMessagePayload(t, strings.Repeat("t", length)))
				if err != nil {
					t.Fatal(err)
				}
				added := proto.Clone(last).(*bridgev1.LoadedInput)
				added.RuntimeInputId = strings.Repeat("r", len(last.GetRuntimeInputId()))
				added.ContentJson, added.ContentBytes, added.AcceptOrder = &content, int64(len(content)), last.GetAcceptOrder()+1
				return before + proto.Size(&bridgev1.LoadContextResponse{Inputs: []*bridgev1.LoadedInput{added}})
			}
			length := c.whole - before - 64
			for range 8 {
				if got := grown(length); got != c.whole {
					length += c.whole - got
				}
			}
			if length < 1 || length > 1_000_000 || grown(length) != c.whole {
				t.Fatalf("no last message of at most 1,000,000 bytes makes a whole load of %d bytes from %d", c.whole, before)
			}
			text := strings.Repeat("t", length)
			accepted = append(accepted, text)
			tuner := s.message(text)
			rows = append(rows, tuner)
			if got := s.wholeLoadSize(); got != c.whole {
				t.Fatalf("the whole load holds %d bytes; want %d", got, c.whole)
			}
			t.Logf("the whole load of %d rows holds %d bytes, the last message %d bytes", len(rows), c.whole, length)

			reader, ctx := s.overGRPC()
			for attempt := range 2 {
				answer, err := reader.LoadContext(ctx, &bridgev1.LoadContextRequest{Scope: s.scope(s.mainID)})
				if err != nil {
					t.Fatalf("load %d: %v", attempt+1, err)
				}
				size := proto.Size(answer)
				if size > limit {
					t.Fatalf("load %d answers %d bytes; its method's largest message is %d", attempt+1, size, limit)
				}
				if !c.paged {
					if answer.GetContinuation() != "" || size != c.whole {
						t.Fatalf("load %d answers %d bytes with continuation %t; want the whole load of %d bytes in one answer", attempt+1, size, answer.GetContinuation() != "", c.whole)
					}
					for _, input := range answer.GetInputs() {
						if input.ContentJson == nil {
							t.Fatalf("load %d leaves out the content of %s", attempt+1, input.GetRuntimeInputId())
						}
					}
				} else if answer.GetContinuation() == "" {
					t.Fatalf("load %d answers %d bytes with no continuation; want the content that does not fit left out", attempt+1, size)
				}
				loaded := s.loadAllThrough(ctx, reader, s.scope(s.mainID), nil)
				t.Logf("load %d answers %v", attempt+1, loaded.sizes)
				for _, inputID := range rows {
					if loaded.statuses[inputID] != s.waitingStatus(inputID) {
						t.Fatalf("load %d: the row %s is %q; want %s", attempt+1, inputID, loaded.statuses[inputID], s.waitingStatus(inputID))
					}
				}
				if fmt.Sprint(loaded.order) != fmt.Sprint(rows) || strings.Join(loaded.texts, "|") != strings.Join(accepted, "|") {
					t.Fatalf("load %d holds the rows %v and %d messages; want %v and the %d accepted messages in order", attempt+1, loaded.order, len(loaded.texts), rows, len(accepted))
				}
			}
		})
	}
}
