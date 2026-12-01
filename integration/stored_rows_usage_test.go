package integration

import (
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/id"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/session"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/sessionfixture"
	"github.com/tetral-ai/tetral/internal/workspace"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
)

func (s *rowsSession) answer(threadID, requestID, text string) string {
	s.t.Helper()
	response, err := s.bridge.WriteEvent(s.ctx, &bridgev1.WriteEventRequest{
		Scope: s.scope(threadID), RuntimeWriteId: s.writeID("message"), ModelRequestId: requestID, EventType: "agent.message",
		PayloadJson:           fmt.Sprintf(`{"type":"agent.message","content":[{"type":"text","text":%q}]}`, text),
		AssistantContextDelta: sessionfixture.BridgeTextContextDeltaForTest(text),
		PreallocatedEventId:   proto.String(fmt.Sprintf("evt_%032x", time.Now().UnixNano())),
	})
	if err != nil || response.GetCommitted() == nil {
		s.t.Fatalf("the message of %s = %v, %v", requestID, response, err)
	}
	return response.GetCommitted().GetEventId()
}

func TestUsageCountsEndedRequestsAndTheStreamShowsOnlyProviderAnswers(t *testing.T) {
	s := newRowsSession(t)
	api := session.NewPostgreSQLSessionStore(dbconnect.NewClientForTesting(storagetest.OpenRuntimeRoleDBWithTracer(t, s.workloads, nil)))
	usage := func() string {
		t.Helper()
		thread, err := api.GetThread(s.ctx, workspace.DefaultID, s.sessionID, s.mainID)
		if err != nil {
			t.Fatalf("the API's read of the thread: %v", err)
		}
		encoded, err := json.Marshal(thread.Usage)
		if err != nil {
			t.Fatal(err)
		}
		return string(encoded)
	}
	frames := subscribeToSessionStream(t, s)

	runID, _ := s.openRun(s.mainID, "hello")
	before := usage()
	s.start(s.mainID, "mreq_answer", s.through(s.mainID))
	if open := usage(); open != before {
		t.Fatalf("the usage while the request is open = %s; before it %s", open, before)
	}
	message := s.answer(s.mainID, "mreq_answer", "the answer")
	late := subscribeToSessionStream(t, s)
	cacheRead := int64(3)
	providerEnd := s.end(s.mainID, &bridgev1.WriteRequestEndRequest{ModelRequestId: "mreq_answer", FinishReason: "end_turn",
		Usage: &bridgev1.RequestUsage{InputTokens: 10, OutputTokens: 4, CacheReadInputTokens: &cacheRead}}).GetCommitted().GetRequestEndEventId()
	servedLate := map[string]bool{}
	lateDeadline := time.After(30 * time.Second)
	for !servedLate[providerEnd] {
		select {
		case frame, open := <-late:
			if !open {
				t.Fatal("the stream opened during the request closed")
			}
			servedLate[frame.ID] = true
		case <-lateDeadline:
			t.Fatalf("the stream opened during the request served %v and not the request's end %s", servedLate, providerEnd)
		}
	}
	if !servedLate[message] || servedLate[runID] {
		t.Fatalf("the stream opened during the request served %v; want the request's message %s, stored before it opened, and not the run's start %s", servedLate, message, runID)
	}
	var after session.Usage
	if err := json.Unmarshal([]byte(usage()), &after); err != nil {
		t.Fatal(err)
	}
	if after.InputTokens != 10 || after.OutputTokens != 4 || after.CacheReadInputTokens != 3 ||
		after.CacheCreation.Ephemeral1hInputTokens == nil || *after.CacheCreation.Ephemeral1hInputTokens != 0 {
		t.Fatalf("the usage after the end = %+v; before it %s", after, before)
	}
	var zero session.Usage
	if err := json.Unmarshal([]byte(before), &zero); err != nil || zero.InputTokens != 0 || zero.CacheCreation.Ephemeral1hInputTokens != nil {
		t.Fatalf("the usage before the request = %s, %v; want zero counters and null cache creation", before, err)
	}

	s.compactSaying("mreq_summary", "the summary")
	summaryMessage := s.queryString(`SELECT event_id FROM session_events WHERE workspace_id='default' AND session_id=$1 AND model_request_id='mreq_summary' AND type='agent.message'`)
	s.idle(s.mainID, runID, "end_turn")

	trunk, err := s.bridge.EnsureApprovalReviewerTrunk(s.ctx, &bridgev1.EnsureApprovalReviewerTrunkRequest{Scope: s.scope(s.mainID), EnsureOperationId: id.New("ensure_")})
	if err != nil || trunk.GetCommitted() == nil {
		t.Fatalf("the reviewer trunk = %v, %v", trunk, err)
	}
	reviewer := trunk.GetCommitted().GetReviewerThreadId()
	reviewRun, _ := s.openRun(reviewer, "")
	s.startKind(reviewer, "mreq_review", runtimecontrol.RequestKindApprovalReviewer, 0)
	reviewMessage := s.answer(reviewer, "mreq_review", "approve")
	s.end(reviewer, &bridgev1.WriteRequestEndRequest{ModelRequestId: "mreq_review", FinishReason: "end_turn"})
	s.idle(reviewer, reviewRun, "end_turn")
	s.idle(s.mainID, s.running(s.mainID), "end_turn")
	last := s.queryString(`SELECT event_id FROM session_events WHERE workspace_id='default' AND session_id=$1 AND session_visible ORDER BY insert_stream_position DESC LIMIT 1`)

	served := map[string]bool{}
	deadline := time.After(30 * time.Second)
	for !served[last] {
		select {
		case frame, open := <-frames:
			if !open {
				t.Fatal("the stream closed")
			}
			served[frame.ID] = true
		case <-deadline:
			t.Fatalf("the stream served %v and not the last event %s", served, last)
		}
	}
	if !served[providerEnd] || !served[message] {
		t.Fatalf("the stream served %v; want the provider request's end %s and its message %s", served, providerEnd, message)
	}
	if served[summaryMessage] || served[reviewMessage] {
		t.Fatalf("the stream served the summary's message %t and the reviewer's message %t; want neither", served[summaryMessage], served[reviewMessage])
	}
}

func (s *rowsSession) queryString(query string, args ...any) string {
	s.t.Helper()
	var out string
	if err := s.admin.QueryRowContext(s.ctx, query, append([]any{s.sessionID}, args...)...).Scan(&out); err != nil {
		s.t.Fatalf("%s: %v", query, err)
	}
	return out
}
