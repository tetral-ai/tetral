package integration

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/tetral-ai/tetral/internal/agent"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/session"
	"github.com/tetral-ai/tetral/internal/sessionevent"
	"github.com/tetral-ai/tetral/internal/sessionrpc"
	"github.com/tetral-ai/tetral/internal/workspace"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
)

type loadedContents struct {
	texts    []string
	statuses map[string]string
	order    []string
}

func largeText(index int) string {
	return strings.Repeat(fmt.Sprintf("message %03d ", index), 1_000_000/12+1)[:1_000_000]
}

func (l *loadedContents) add(t *testing.T, inputID, contentJSON string) {
	t.Helper()
	var items []struct {
		Content []struct {
			Text string `json:"text"`
		} `json:"content"`
	}
	if err := json.Unmarshal([]byte(contentJSON), &items); err != nil {
		t.Fatalf("the content of %s: %v", inputID, err)
	}
	l.order = append(l.order, inputID)
	for _, item := range items {
		for _, block := range item.Content {
			l.texts = append(l.texts, block.Text)
		}
	}
}

func checkAnswerSize(t *testing.T, method string, answer proto.Message) {
	t.Helper()
	if size := proto.Size(answer); size > sessionrpc.MaxBridgeAPIGRPCMessageBytes {
		t.Fatalf("the %s answer holds %d bytes; its method's largest message is %d", method, size, sessionrpc.MaxBridgeAPIGRPCMessageBytes)
	}
}

func (s *rowsSession) loadAll(scope *bridgev1.RuntimeScope, beforeEachPage func()) loadedContents {
	s.t.Helper()
	loaded, err := s.bridge.LoadContext(s.ctx, &bridgev1.LoadContextRequest{Scope: scope})
	if err != nil {
		s.t.Fatalf("the cold load: %v", err)
	}
	checkAnswerSize(s.t, "LoadContext", loaded)
	out := loadedContents{statuses: map[string]string{}}
	for _, input := range loaded.GetInputs() {
		out.statuses[input.GetRuntimeInputId()] = input.GetStatus()
		if input.ContentJson != nil {
			out.add(s.t, input.GetRuntimeInputId(), input.GetContentJson())
		}
	}
	for continuation := loaded.GetContinuation(); continuation != ""; {
		if beforeEachPage != nil {
			beforeEachPage()
		}
		read, err := s.bridge.ReadInputContent(s.ctx, &bridgev1.ReadInputContentRequest{Scope: scope, Continuation: continuation})
		if err != nil {
			s.t.Fatalf("the content read: %v", err)
		}
		checkAnswerSize(s.t, "ReadInputContent", read)
		page := read.GetPage()
		if page == nil || len(page.GetContents()) == 0 {
			s.t.Fatalf("the content read = %v; want a page", read)
		}
		for _, content := range page.GetContents() {
			out.add(s.t, content.GetRuntimeInputId(), content.GetContentJson())
		}
		continuation = page.GetContinuation()
	}
	return out
}

func TestALargeColdLoadReturnsEachAcceptedMessageOnceInParts(t *testing.T) {
	s := newRowsSession(t)
	s.configure()
	var accepted []string
	var inputIDs []string
	for request := range 3 {
		events := make([]sessionevent.IncomingEvent, 0, 23)
		for message := range 23 {
			text := largeText(request*23 + message)
			accepted = append(accepted, text)
			events = append(events, sessionevent.IncomingEvent{Type: sessionevent.EventTypeUserMessage, Content: []sessionevent.ContentBlock{{Type: "text", Text: text}}})
		}
		inputIDs = append(inputIDs, s.accept(events...)...)
	}
	if len(inputIDs) != 3 {
		t.Fatalf("the accepted requests' rows = %v; want three", inputIDs)
	}
	compare := func(name string, got loadedContents, want []string) {
		t.Helper()
		if len(got.texts) != len(want) {
			t.Fatalf("%s holds %d messages; want %d", name, len(got.texts), len(want))
		}
		for index := range want {
			if got.texts[index] != want[index] {
				t.Fatalf("%s: message %d differs from the accepted one", name, index)
			}
		}
		for _, inputID := range got.order {
			if stored := s.mailbox(inputID); got.statuses[inputID] != stored {
				t.Fatalf("%s: the row of %s is %q; want its stored status %q", name, inputID, got.statuses[inputID], stored)
			}
		}
	}

	first := s.scope(s.mainID)
	var later string
	firstLoad := s.loadAll(first, func() {
		if later == "" {
			later = largeText(69)
			s.accept(sessionevent.IncomingEvent{Type: sessionevent.EventTypeUserMessage, Content: []sessionevent.ContentBlock{{Type: "text", Text: later}}})
		}
	})
	if later == "" {
		t.Fatal("the first load had no continuation")
	}
	compare("the first load", firstLoad, accepted)

	all := append(append([]string{}, accepted...), later)
	again, err := s.bridge.LoadContext(s.ctx, &bridgev1.LoadContextRequest{Scope: first})
	if err != nil || again.GetContinuation() == "" {
		t.Fatalf("the first client's second load = continuation %q, %v; want one", again.GetContinuation(), err)
	}
	checkAnswerSize(t, "LoadContext", again)

	s.unbind()
	s.startNewPod()
	s.prepare(s.leaseInput(inputIDs[0]))
	second := s.scope(s.mainID)
	secondLoad := s.loadAll(second, nil)
	compare("the second client's load", secondLoad, all)

	stale, err := s.bridge.ReadInputContent(s.ctx, &bridgev1.ReadInputContentRequest{Scope: first, Continuation: again.GetContinuation()})
	if err != nil || stale.GetStale() == nil {
		t.Fatalf("the first client's next read = %v, %v; want stale", stale, err)
	}

	reload, err := s.bridge.LoadContext(s.ctx, &bridgev1.LoadContextRequest{Scope: second})
	if err != nil || reload.GetContinuation() == "" {
		t.Fatalf("the second client's load for the deletion = %v, %v", reload.GetContinuation(), err)
	}
	pending := reload.GetContinuation()
	apiClient := dbconnect.NewClientForTesting(s.workloads.OpenWorkload(t, "api", nil))
	sessions := session.NewService(agent.NewService(agent.NewPostgreSQLAgentStore(apiClient)), nil, session.NewPostgreSQLSessionStore(apiClient), nil)
	if _, err := sessions.Delete(s.ctx, workspace.DefaultID, s.sessionID); err != nil {
		t.Fatalf("the API's deletion of the Session: %v", err)
	}
	if _, err := s.bridge.ReadInputContent(s.ctx, &bridgev1.ReadInputContentRequest{Scope: second, Continuation: pending}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("the read of the deleted Session: %v; want FailedPrecondition", err)
	}
}
