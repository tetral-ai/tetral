package integration

import (
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/tetral-ai/tetral/internal/sessionevent"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
)

func TestASettlementThatGrowsAnEntryRefusesAContinuationThatLeftItOutAndNotOneThatDeliveredIt(t *testing.T) {
	for _, c := range []struct {
		name      string
		callFirst bool
	}{
		{"the first answer delivered the entry", true},
		{"the continuation left the entry out", false},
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
			for batch := range 3 {
				events := make([]sessionevent.IncomingEvent, 0, 23)
				for message := range 23 {
					events = append(events, sessionevent.IncomingEvent{Type: sessionevent.EventTypeUserMessage, Content: []sessionevent.ContentBlock{{Type: "text", Text: largeText(23*batch + message)}}})
				}
				input := s.accept(events...)[0]
				if !c.callFirst {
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
			for _, entry := range loaded.GetEntries() {
				if entry.GetModelRequestId() == requestID {
					found, delivered = true, len(entry.GetPartsJson()) > 0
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
				if status.Code(err) != codes.FailedPrecondition || !strings.Contains(status.Convert(err).Message(), "names entries that changed") {
					t.Fatalf("the read after the settlement = %v, %v; want FailedPrecondition naming entries that changed", read, err)
				}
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
