package integration

import (
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/tetral-ai/tetral/internal/agent"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/eventstream"
	"github.com/tetral-ai/tetral/internal/eventwire"
	"github.com/tetral-ai/tetral/internal/session"
	"github.com/tetral-ai/tetral/internal/sessionevent"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/sessionfixture"
	"github.com/tetral-ai/tetral/internal/workspace"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
)

var servedNames = map[string]string{
	"target_thread_id": "to_session_thread_id", "target_task_name": "to_agent_name",
	"source_thread_id": "from_session_thread_id", "source_task_name": "from_agent_name",
	"task_name": "agent_name", "message": "content",
}

var servedConstants = map[string]bool{"id": true, "type": true, "processed_at": true, "stop_details": true, "workflow_run_id": true}

func storedAgainstServed(stored string, served []byte) (string, error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal([]byte(stored), &fields); err != nil {
		return "", err
	}
	var servedFields map[string]json.RawMessage
	if err := json.Unmarshal(served, &servedFields); err != nil {
		return "", err
	}
	var drift []string
	for key, value := range fields {
		if key == "type" {
			continue
		}
		if servedConstants[key] {
			drift = append(drift, "-"+key)
			continue
		}
		name := key
		if renamed, ok := servedNames[key]; ok {
			name = renamed
			if trimmed := strings.TrimSpace(string(value)); trimmed == "null" || trimmed == `""` {
				continue
			}
		}
		if _, ok := servedFields[name]; !ok {
			drift = append(drift, "-"+key)
		}
	}
	for key := range servedFields {
		if servedConstants[key] {
			continue
		}
		found := false
		for stored := range fields {
			if stored == key || servedNames[stored] == key {
				found = true
			}
		}
		if !found {
			drift = append(drift, "+"+key)
		}
	}
	sort.Strings(drift)
	return strings.Join(drift, ","), nil
}

func (s *rowsSession) servedEvents(reader *eventstream.PostgreSQLReader, threadIDs ...string) map[string][]byte {
	s.t.Helper()
	served := map[string][]byte{}
	collect := func(list func(page string) (eventstream.ListResult, error)) {
		page := ""
		for {
			result, err := list(page)
			if err != nil {
				s.t.Fatal(err)
			}
			for _, event := range result.Data {
				body, err := json.Marshal(event)
				if err != nil {
					s.t.Fatal(err)
				}
				served[event.ID] = body
			}
			if result.NextPage == nil || *result.NextPage == "" {
				return
			}
			page = *result.NextPage
		}
	}
	collect(func(page string) (eventstream.ListResult, error) {
		return reader.ListSessionEvents(s.ctx, workspace.DefaultID, s.sessionID, eventstream.ListOptions{Limit: 100, Page: page})
	})
	for _, threadID := range threadIDs {
		collect(func(page string) (eventstream.ListResult, error) {
			return reader.ListThreadEvents(s.ctx, workspace.DefaultID, s.sessionID, threadID, eventstream.ListOptions{Limit: 100, Page: page})
		})
	}
	return served
}

func TestEveryStoredPayloadHoldsTheKeysOfItsServedEvent(t *testing.T) {
	s := newRowsSession(t)
	reader := eventstream.NewPostgreSQLReader(dbconnect.NewClientForTesting(s.workloads.OpenWorkload(t, "event_stream", nil)), eventstream.WithPageTokenSecret([]byte("stored-rows-payload-page-secret!")))
	terminate := func(threadID string) {
		t.Helper()
		response, err := s.bridge.CommitRuntimeTermination(s.ctx, &bridgev1.CommitRuntimeTerminationRequest{
			Scope: s.scope(threadID), RuntimeWriteId: s.writeID("terminate"),
			Failure: &bridgev1.RuntimeFailure{Type: "provider", Code: "provider_error", Message: "The provider failed."},
		})
		if err != nil || response.GetCommitted() == nil {
			t.Fatalf("termination of %s = %v, %v", threadID, response, err)
		}
	}

	apiClient := dbconnect.NewClientForTesting(s.workloads.OpenWorkload(t, "api", nil))
	sessions := session.NewService(agent.NewService(agent.NewPostgreSQLAgentStore(apiClient)), nil, session.NewPostgreSQLSessionStore(apiClient), nil)
	title := "renamed"
	if _, err := sessions.Update(s.ctx, workspace.DefaultID, s.sessionID, session.UpdateRequest{Title: &title, TitlePresent: true}); err != nil {
		t.Fatalf("the Session's update: %v", err)
	}
	runID, waiting := s.waitForApproval(s.mainID, "read the file")
	confirmation := s.accept(sessionevent.IncomingEvent{Type: sessionevent.EventTypeUserToolConfirmation, ToolUseID: waiting, Result: "allow"})[0]
	s.acceptByTheRuntime(confirmation)
	runID = s.running(s.mainID, confirmation)
	s.commit(s.mainID, confirmation)
	s.settle(s.mainID, waiting, "the file")
	s.start(s.mainID, "mreq_answer", 3)
	if response, err := s.bridge.WriteEvent(s.ctx, &bridgev1.WriteEventRequest{
		Scope: s.scope(s.mainID), RuntimeWriteId: s.writeID("thinking"), ModelRequestId: "mreq_answer", EventType: "agent.thinking",
		PayloadJson:         `{"type":"agent.thinking"}`,
		PreallocatedEventId: proto.String(fmt.Sprintf("evt_%032x", time.Now().UnixNano())),
	}); err != nil || response.GetCommitted() == nil {
		t.Fatalf("the thinking = %v, %v", response, err)
	}
	if response, err := s.bridge.WriteEvent(s.ctx, &bridgev1.WriteEventRequest{
		Scope: s.scope(s.mainID), RuntimeWriteId: s.writeID("message"), ModelRequestId: "mreq_answer", EventType: "agent.message",
		PayloadJson:           `{"type":"agent.message","content":[{"type":"text","text":"answer"}]}`,
		AssistantContextDelta: sessionfixture.BridgeTextContextDeltaForTest("answer"),
		PreallocatedEventId:   proto.String(fmt.Sprintf("evt_%032x", time.Now().UnixNano())),
	}); err != nil || response.GetCommitted() == nil {
		t.Fatalf("the agent message = %v, %v", response, err)
	}
	s.end(s.mainID, &bridgev1.WriteRequestEndRequest{ModelRequestId: "mreq_answer", FinishReason: "end_turn"})
	s.idle(s.mainID, runID, "end_turn")

	runID, _ = s.openRun(s.mainID, "delegate")
	s.start(s.mainID, "mreq_delegate", 5)
	childID, _ := s.spawn("mreq_delegate", "worker", "do the task")
	s.send("mreq_delegate", childID, "one more thing")
	idler, _ := s.spawn("mreq_delegate", "idler", "nothing")
	s.childRun(idler, "nothing to do", s.mailRows(idler)[0].InputID)
	s.end(s.mainID, &bridgev1.WriteRequestEndRequest{ModelRequestId: "mreq_delegate", FinishReason: "tool_calls"})
	mail := s.mailRows(childID)
	for _, row := range mail {
		s.acceptByTheRuntime(row.InputID)
	}
	s.running(childID, mail[0].InputID, mail[1].InputID)
	for _, row := range mail {
		s.commit(childID, row.InputID)
	}
	s.start(childID, "mreq_child_retry", 2)
	s.end(childID, &bridgev1.WriteRequestEndRequest{
		ModelRequestId: "mreq_child_retry", FinishReason: "error", IsError: true, ErrorKind: "provider_error",
		Reschedule: &bridgev1.RequestEndReschedule{Attempt: 1, Deadline: time.Now().Add(time.Minute).UTC().Format(time.RFC3339Nano), BackoffMs: 1000},
	})
	terminate(childID)
	s.compact("mreq_summary")
	s.start(s.mainID, "mreq_retry", 6)
	s.end(s.mainID, &bridgev1.WriteRequestEndRequest{
		ModelRequestId: "mreq_retry", FinishReason: "error", IsError: true, ErrorKind: "provider_error",
		Reschedule: &bridgev1.RequestEndReschedule{Attempt: 1, Deadline: time.Now().Add(time.Minute).UTC().Format(time.RFC3339Nano), BackoffMs: 1000},
	})
	s.start(s.mainID, "mreq_failed", 6)
	terminate(s.mainID)
	other := newRowsSessionIn(t, s.admin, s.workloads)
	other.unbind()
	other.bindOn(s.podUID)
	other.interrupt(other.mainID)

	seen := map[string]bool{}
	for session, threads := range map[*rowsSession][]string{s: {childID, idler}, other: nil} {
		served := session.servedEvents(reader, threads...)
		rows, err := s.admin.QueryContext(s.ctx, `SELECT event_id, type, payload_json FROM session_events
			WHERE workspace_id='default' AND session_id=$1 AND visibility='public' ORDER BY created_at, sequence`, session.sessionID)
		if err != nil {
			t.Fatal(err)
		}
		for rows.Next() {
			var eventID, eventType, payload string
			if err := rows.Scan(&eventID, &eventType, &payload); err != nil {
				t.Fatal(err)
			}
			body, ok := served[eventID]
			if !ok {
				continue
			}
			seen[eventType] = true
			if drift, err := storedAgainstServed(payload, body); err != nil || drift != "" {
				t.Errorf("%s stores %s and is served as %s: %s %v", eventType, payload, body, drift, err)
			}
		}
		_ = rows.Close()
	}
	var missing []string
	for _, eventType := range eventwire.PublicEventTypes() {
		if !seen[eventType] {
			missing = append(missing, eventType)
		}
	}
	t.Logf("types without a stored event in this scenario: %s", strings.Join(missing, ","))
}
