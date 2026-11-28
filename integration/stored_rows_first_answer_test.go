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

func oneRowContinuationBytes(t *testing.T, rows int, length int) int {
	t.Helper()
	s := newRowsSession(t)
	s.configure()
	for range rows {
		s.message(strings.Repeat("a", length))
	}
	owed := s.message(strings.Repeat("p", 1_000_000))
	loaded := s.load(s.mainID)
	for _, input := range loaded.GetInputs() {
		if (input.ContentJson == nil) != (input.GetRuntimeInputId() == owed) {
			t.Fatalf("the probe's load leaves out the content of %s; want only %s", input.GetRuntimeInputId(), owed)
		}
	}
	if loaded.GetContinuation() == "" {
		t.Fatal("the probe's load owes no row")
	}
	return len(loaded.GetContinuation())
}

func TestTheFirstAnswerOfALoadThatSpansTwoAnswersHoldsEveryNextRowThatFitsWithItsContinuation(t *testing.T) {
	const rows, length = 100, 665_000
	limit := sessionrpc.MaxBridgeAPIGRPCMessageBytes
	continuationBytes := oneRowContinuationBytes(t, rows, length)
	for _, c := range []struct {
		name   string
		answer int
		first  int
		second int
	}{
		{"the next row and the continuation of the last fill the message exactly", limit, rows + 1, 1},
		{"the next row and the continuation of the last are one byte larger", limit + 1, rows, 2},
	} {
		t.Run(c.name, func(t *testing.T) {
			s := newRowsSession(t)
			s.configure()
			filler := strings.Repeat("a", length)
			var texts, ids []string
			for range rows {
				texts = append(texts, filler)
				ids = append(ids, s.message(filler))
			}
			base := s.load(s.mainID)
			if base.GetContinuation() != "" || len(base.GetInputs()) != rows {
				t.Fatalf("the load of %d rows = %d inputs, continuation %t; want them whole", rows, len(base.GetInputs()), base.GetContinuation() != "")
			}
			last := base.GetInputs()[rows-1]
			input := func(text string, order int64, filled bool) *bridgev1.LoadedInput {
				content, err := runtimecontrol.InputContentJSON(mustMessagePayload(t, text))
				if err != nil {
					t.Fatal(err)
				}
				added := proto.Clone(last).(*bridgev1.LoadedInput)
				added.RuntimeInputId = strings.Repeat("r", len(last.GetRuntimeInputId()))
				added.AcceptOrder, added.ContentBytes, added.ContentJson = last.GetAcceptOrder()+order, int64(len(content)), nil
				if filled {
					added.ContentJson = &content
				}
				return added
			}
			answer := func(tuner int) int {
				shaped := proto.Clone(base).(*bridgev1.LoadContextResponse)
				shaped.Inputs = append(shaped.Inputs, input(strings.Repeat("t", tuner), 1, true), input(filler, 2, false))
				shaped.Continuation = strings.Repeat("c", continuationBytes)
				return proto.Size(shaped)
			}
			tuner := length
			for range 8 {
				tuner += c.answer - answer(tuner)
			}
			if tuner < 1 || tuner > 1_000_000 || answer(tuner) != c.answer {
				t.Fatalf("no next message of at most 1,000,000 bytes makes an answer of %d bytes", c.answer)
			}
			tunerText := strings.Repeat("t", tuner)
			texts = append(texts, tunerText, filler)
			ids = append(ids, s.message(tunerText), s.message(filler))

			reader, ctx := s.overGRPC()
			for attempt := range 2 {
				first, err := reader.LoadContext(ctx, &bridgev1.LoadContextRequest{Scope: s.scope(s.mainID)})
				if err != nil {
					t.Fatalf("load %d: %v", attempt+1, err)
				}
				size := proto.Size(first)
				bodies := 0
				for index, loaded := range first.GetInputs() {
					if loaded.GetRuntimeInputId() != ids[index] || loaded.GetStatus() != s.waitingStatus(ids[index]) {
						t.Fatalf("load %d: input %d is %s %s; want %s %s", attempt+1, index, loaded.GetRuntimeInputId(), loaded.GetStatus(), ids[index], s.waitingStatus(ids[index]))
					}
					if loaded.ContentJson != nil {
						if bodies != index {
							t.Fatalf("load %d holds the content of row %d after leaving out row %d", attempt+1, index, bodies)
						}
						bodies++
					}
				}
				if size > limit || first.GetContinuation() == "" || bodies != c.first {
					t.Fatalf("load %d answers %d bytes with %d of %d rows' content, continuation %t; want the first %d rows' content within %d bytes", attempt+1, size, bodies, len(ids), first.GetContinuation() != "", c.first, limit)
				}
				if c.answer == limit && size != limit {
					t.Fatalf("load %d answers %d bytes; want exactly %d", attempt+1, size, limit)
				}
				rest, err := reader.ReadInputContent(ctx, &bridgev1.ReadInputContentRequest{Scope: s.scope(s.mainID), Continuation: first.GetContinuation()})
				if err != nil {
					t.Fatalf("load %d, the continuation: %v", attempt+1, err)
				}
				page := rest.GetPage()
				var owed []string
				got := map[string]string{}
				for _, content := range page.GetContents() {
					owed = append(owed, content.GetRuntimeInputId())
					got[content.GetRuntimeInputId()] = content.GetContentJson()
				}
				if page.GetContinuation() != "" || fmt.Sprint(owed) != fmt.Sprint(ids[c.first:]) {
					t.Fatalf("load %d, the continuation answers the rows %v, continuation %t; want %v and the end", attempt+1, owed, page.GetContinuation() != "", ids[c.first:])
				}
				for index, inputID := range ids {
					content := got[inputID]
					if index < c.first {
						content = first.GetInputs()[index].GetContentJson()
					}
					want, err := runtimecontrol.InputContentJSON(mustMessagePayload(t, texts[index]))
					if err != nil {
						t.Fatal(err)
					}
					if content != want {
						t.Fatalf("load %d: the content of row %d differs from the accepted message", attempt+1, index)
					}
				}
				t.Logf("load %d answers [LoadContext=%d with %d rows' content, ReadInputContent=%d with %d rows]; the next message %d bytes", attempt+1, size, bodies, proto.Size(rest), len(owed), tuner)
			}
		})
	}
}
