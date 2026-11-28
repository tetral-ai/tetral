package integration

import (
	"reflect"
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
)

func TestASettlementThatGrowsAnEntryRefusesAContinuationThatLeftItOutAndNotOneThatDeliveredIt(t *testing.T) {
	for _, c := range []struct {
		name      string
		callFirst bool
		batches   int
	}{
		{"the first answer delivered the entry", true, 3},
		{"the continuation left the entry out", false, 3},
		{"the continuation left the entry out behind answers of unchanged entries", false, 6},
	} {
		t.Run(c.name, func(t *testing.T) {
			s := newRowsSession(t)
			s.configure()
			opener := s.message("hello")
			s.acceptByTheRuntime(opener)
			s.running(s.mainID, opener)
			if committed := s.commit(s.mainID, opener); committed.GetCommitted() == nil {
				t.Fatalf("the opener's commit = %v", committed)
			}
			const requestID = "mreq_tools"
			var call string
			startTheCall := func() {
				s.start(s.mainID, requestID, s.through(s.mainID))
				call = s.call(s.mainID, requestID, "call_read", "Read", `{"path":"/tmp/example"}`, "allow")
			}
			if c.callFirst {
				startTheCall()
			}
			for batch := range c.batches {
				texts := make([]string, 0, 23)
				for message := range 23 {
					texts = append(texts, largeText(23*batch+message))
				}
				if c.callFirst {
					s.accept(textEvents(texts)...)
					continue
				}
				for _, input := range s.acceptInDeliverableRows(texts) {
					s.acceptByTheRuntime(input)
					if committed := s.commit(s.mainID, input); committed.GetCommitted() == nil {
						t.Fatalf("the commit of batch %d = %v", batch, committed)
					}
				}
			}
			if !c.callFirst {
				startTheCall()
			}
			parts := func() int {
				return s.count(`SELECT count(*) FROM session_message_parts part JOIN session_messages message
					ON message.workspace_id = part.workspace_id AND message.message_id = part.message_id
					WHERE message.workspace_id='default' AND message.session_id=$1 AND message.model_request_id=$2`, requestID)
			}

			scope := s.scope(s.mainID)
			loaded := s.load(s.mainID)
			if loaded.GetContinuation() == "" {
				t.Fatal("the load has no continuation")
			}
			var delivered, found bool
			var owed []int64
			for _, entry := range loaded.GetEntries() {
				if entry.GetModelRequestId() == requestID {
					found, delivered = true, len(entry.GetPartsJson()) > 0
				}
				if len(entry.GetPartsJson()) == 0 && entry.GetContentBytes() > 0 {
					owed = append(owed, entry.GetSequence())
				}
			}
			if !found || delivered != c.callFirst {
				t.Fatalf("the assistant entry in the first answer: found %t, parts delivered %t; want delivered %t", found, delivered, c.callFirst)
			}
			before := parts()
			s.settle(s.mainID, call, "a terminal result")
			if after := parts(); after != before+1 {
				t.Fatalf("the assistant entry holds %d parts after the settlement; want %d", after, before+1)
			}

			read, err := s.bridge.ReadInputContent(s.ctx, &bridgev1.ReadInputContentRequest{Scope: scope, Continuation: loaded.GetContinuation()})
			if !c.callFirst {
				assistant := int64(s.count(`SELECT sequence FROM session_messages WHERE workspace_id='default' AND session_id=$1 AND model_request_id=$2`, requestID))
				answered, next := 0, 0
				for ; err == nil; answered++ {
					page := read.GetPage()
					if page == nil {
						t.Fatalf("read %d after the settlement answers no page; want unchanged entries or the refusal", answered+1)
					}
					for _, entry := range page.GetEntries() {
						if next >= len(owed) || entry.GetSequence() != owed[next] || entry.GetSequence() == assistant || entry.GetForkCopy() || entry.GetFirstPartIndex() != 0 ||
							!reflect.DeepEqual(entry.GetPartsJson(), s.storedParts(entry.GetSequence())) {
							t.Fatalf("read %d after the settlement holds the entry %d with %d parts; want the next owed entry before the changed entry %d, whole at its stored bytes", answered+1, entry.GetSequence(), len(entry.GetPartsJson()), assistant)
						}
						next++
					}
					if len(page.GetContents()) != 0 {
						t.Fatalf("read %d after the settlement answers %d rows after the changed entry %d; want the refusal at the latest in place of its content", answered+1, len(page.GetContents()), assistant)
					}
					if page.GetContinuation() == "" {
						t.Fatalf("the load goes to its end at read %d after the settlement with the changed entry %d; want the refusal", answered+1, assistant)
					}
					read, err = s.bridge.ReadInputContent(s.ctx, &bridgev1.ReadInputContentRequest{Scope: scope, Continuation: page.GetContinuation()})
				}
				if status.Code(err) != codes.FailedPrecondition || !strings.Contains(status.Convert(err).Message(), "names entries that changed") {
					t.Fatalf("read %d after the settlement = %v; want FailedPrecondition naming entries that changed", answered+1, err)
				}
				t.Logf("the read %d after the settlement is refused, after %d answers of %d unchanged entries", answered+1, answered, next)
				return
			}
			pages := 0
			for err == nil && read.GetPage() != nil {
				pages++
				if entries := read.GetPage().GetEntries(); len(entries) > 0 {
					t.Fatalf("page %d holds %d entries; want only mailbox rows after the delivered entries", pages, len(entries))
				}
				next := read.GetPage().GetContinuation()
				if next == "" {
					break
				}
				read, err = s.bridge.ReadInputContent(s.ctx, &bridgev1.ReadInputContentRequest{Scope: scope, Continuation: next})
			}
			if err != nil || pages == 0 || read.GetPage().GetContinuation() != "" {
				t.Fatalf("the reads after the settlement = %d pages, %v, %v; want the rest of the rows to the end", pages, read, err)
			}
		})
	}
}
