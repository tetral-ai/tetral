package runtimeapistore

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	"github.com/tetral-ai/tetral/internal/eventstream"
	"github.com/tetral-ai/tetral/internal/workspace"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

type servedEvents struct {
	h      *heldThread
	child  *heldThread
	reader *eventstream.PostgreSQLReader
	calls  map[string]string
}

func (s servedEvents) told(event eventstream.Event) (string, bool) {
	s.h.t.Helper()
	body, err := json.Marshal(event)
	if err != nil {
		s.h.t.Fatalf("the served form of %s: %v", event.Type, err)
	}
	var served struct {
		Thread     *string `json:"session_thread_id"`
		Permission string  `json:"evaluated_permission"`
		Stop       *struct {
			Type   string   `json:"type"`
			Events []string `json:"event_ids"`
		} `json:"stop_reason"`
	}
	if err := json.Unmarshal(body, &served); err != nil {
		s.h.t.Fatalf("the served form of %s: %v", event.Type, err)
	}
	of := map[string]string{"": "the Session", s.h.thread: "the main thread", s.child.thread: "the sub-agent"}[event.ThreadID]
	aboutAWaitingCall := event.Type == "agent.tool_use" && served.Permission == "ask" || event.Type == "user.tool_confirmation"
	if event.ThreadID != s.child.thread && event.Type != "session.status_idle" && !aboutAWaitingCall {
		return "", false
	}
	line := event.Type + " of " + of
	if served.Permission != "" {
		line += ", " + served.Permission
	}
	if served.Stop != nil {
		line += ", " + served.Stop.Type
		for _, waiting := range served.Stop.Events {
			line += ", waits for " + s.calls[waiting]
		}
	}
	switch {
	case served.Thread == nil:
		line += ", names no thread"
	case *served.Thread == s.child.thread:
		line += ", names the sub-agent"
	default:
		line += ", names " + *served.Thread
	}
	return line, true
}

func (s servedEvents) listed(thread string) []string {
	s.h.t.Helper()
	options := eventstream.ListOptions{Limit: 100, Order: "asc"}
	var result eventstream.ListResult
	var err error
	if thread == "" {
		result, err = s.reader.ListSessionEvents(s.h.ctx, workspace.DefaultID, s.h.session, options)
	} else {
		result, err = s.reader.ListThreadEvents(s.h.ctx, workspace.DefaultID, s.h.session, thread, options)
	}
	if err != nil || result.NextPage != nil {
		s.h.t.Fatalf("the list of the events of %q: next page %v, %v", thread, result.NextPage, err)
	}
	lines := []string{}
	for _, event := range result.Data {
		if line, ok := s.told(event); ok {
			lines = append(lines, line)
		}
	}
	return lines
}

func (s servedEvents) streamed(thread string) []string {
	s.h.t.Helper()
	var changes []eventstream.StreamChange
	var err error
	if thread == "" {
		changes, err = s.reader.ListSessionEventChanges(s.h.ctx, workspace.DefaultID, s.h.session, 0, eventstream.MaxStreamBatchSize)
	} else {
		changes, err = s.reader.ListThreadEventChanges(s.h.ctx, workspace.DefaultID, s.h.session, thread, 0, eventstream.MaxStreamBatchSize)
	}
	if err != nil || len(changes) == eventstream.MaxStreamBatchSize {
		s.h.t.Fatalf("the changes of the events of %q: %d, %v", thread, len(changes), err)
	}
	seen := map[string]bool{}
	lines := []string{}
	for _, change := range changes {
		if seen[change.Event.ID] {
			continue
		}
		seen[change.Event.ID] = true
		if line, ok := s.told(change.Event); ok {
			lines = append(lines, line)
		}
	}
	return lines
}

func TestACallOfASubAgentThatAsksTheClientAndItsAnswerAreOnTheSessionsStreamWithTheirThreadAndEveryOtherEventOfItsTurnIsOnItsOwnStreamOnly(t *testing.T) {
	t.Parallel()
	bench := newEngineBench(t)
	h := bench.threadOf("two_streams")
	child := h.parentOf("worker")[0]
	served := servedEvents{h, child, eventstream.NewPostgreSQLReader(bench.client), map[string]string{}}

	child.openRequest()
	said, err := h.store.WriteEvent(child.caller, &agentcontrollerv1.WriteEventRequest{Scope: child.scope, RuntimeWriteId: child.request + ":text", ModelRequestId: child.request,
		PreallocatedEventId: new("evt_000000000000000000000000000000a1"), EventType: "agent.message", PayloadJson: `{"type":"agent.message","content":[{"type":"text","text":"I build it."}]}`,
		AssistantContextDelta: &agentcontrollerv1.RuntimeContextDelta{Parts: []*agentcontrollerv1.RuntimeContextPart{
			{Content: &agentcontrollerv1.RuntimeContextPart_Text{Text: &agentcontrollerv1.RuntimeContextText{Text: "I build it."}}}}}})
	if err != nil || said.GetCommitted() == nil {
		t.Fatalf("the sub-agent's message: %v, %v", said, err)
	}
	bench.reportsItsProcess()
	child.declare(declared{Model: "toolu_refused", Tool: "exec_command", Input: `{"cmd":"rm -rf /","computer_id":"` + child.laptop.ComputerID + `"}`,
		Permission: "deny", Route: "machine_tool", Refusal: "The reviewer refused the command.", Evaluation: `{"type":"auto","evaluated_permission":{"type":"deny","reason_code":"high_risk"}}`})
	bench.reportsItsProcess()
	asked := child.declare(commandOn(child.laptop.ComputerID, "toolu_asks", "make", "ask"))
	child.endRequest("tool_calls")
	child.rest("requires_action", asked)
	askedByTheMainAgent := h.askedWith(commandOn(h.laptop.ComputerID, "toolu_main_asks", "make", "ask"))[0]
	served.calls[asked], served.calls[askedByTheMainAgent] = "the sub-agent's call", "the main agent's call"
	h.rest("requires_action", askedByTheMainAgent)
	child.answer(asked, "allow", "")
	child.startRun(child.delivered("tool_confirmation"))
	child.terminate()
	h.answer(askedByTheMainAgent, "deny", "Not now.")
	var taken []string
	for _, input := range h.deliver() {
		_, id, _ := strings.Cut(input, " ")
		taken = append(taken, id)
	}
	h.startRun(taken...)
	h.rest("end_turn")

	ofTheSession := []string{
		"session.thread_created of the sub-agent, names the sub-agent",
		"agent.thread_message_received of the sub-agent, names no thread",
		"session.thread_status_running of the sub-agent, names the sub-agent",
		"agent.tool_use of the sub-agent, ask, names the sub-agent",
		"session.thread_status_idle of the sub-agent, requires_action, waits for the sub-agent's call, names the sub-agent",
		"agent.tool_use of the main thread, ask, names no thread",
		"session.status_idle of the Session, requires_action, waits for the main agent's call, waits for the sub-agent's call, names no thread",
		"user.tool_confirmation of the sub-agent, names the sub-agent",
		"session.thread_status_running of the sub-agent, names the sub-agent",
		"agent.thread_message_sent of the sub-agent, names no thread",
		"session.thread_status_terminated of the sub-agent, names the sub-agent",
		"session.status_idle of the Session, requires_action, waits for the main agent's call, names no thread",
		"user.tool_confirmation of the main thread, names no thread",
		"session.status_idle of the Session, end_turn, names no thread",
	}
	ofTheSubAgent := []string{
		"session.thread_created of the sub-agent, names the sub-agent",
		"agent.thread_message_received of the sub-agent, names no thread",
		"session.thread_status_running of the sub-agent, names the sub-agent",
		"span.model_request_start of the sub-agent, names no thread",
		"agent.message of the sub-agent, names no thread",
		"agent.tool_use of the sub-agent, deny, names no thread",
		"agent.tool_use of the sub-agent, ask, names no thread",
		"span.model_request_end of the sub-agent, names no thread",
		"session.thread_status_idle of the sub-agent, requires_action, waits for the sub-agent's call, names the sub-agent",
		"user.tool_confirmation of the sub-agent, names no thread",
		"session.thread_status_running of the sub-agent, names the sub-agent",
		"agent.tool_result of the sub-agent, names no thread",
		"agent.tool_result of the sub-agent, names no thread",
		"agent.thread_message_sent of the sub-agent, names no thread",
		"session.error of the sub-agent, names no thread",
		"session.thread_status_terminated of the sub-agent, names the sub-agent",
	}
	ofTheMainThread := []string{
		"agent.tool_use of the main thread, ask, names no thread",
		"session.status_idle of the main thread, requires_action, waits for the main agent's call, names no thread",
		"user.tool_confirmation of the main thread, names no thread",
		"session.status_idle of the main thread, end_turn, names no thread",
	}
	for _, stream := range []struct {
		name   string
		thread string
		want   []string
	}{{"the Session's stream", "", ofTheSession}, {"the sub-agent's stream", child.thread, ofTheSubAgent}, {"the main thread's stream", h.thread, ofTheMainThread}} {
		if got := served.listed(stream.thread); !reflect.DeepEqual(got, stream.want) {
			t.Errorf("listed on %s are\n%q\nwant\n%q", stream.name, got, stream.want)
		}
		if got := served.streamed(stream.thread); !reflect.DeepEqual(got, stream.want) {
			t.Errorf("streamed on %s are\n%q\nwant\n%q", stream.name, got, stream.want)
		}
	}
}
