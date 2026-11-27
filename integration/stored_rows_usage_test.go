package integration

import (
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/eventstream"
	"github.com/tetral-ai/tetral/internal/httpapi"
	"github.com/tetral-ai/tetral/internal/id"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/session"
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
	api := session.NewPostgreSQLSessionStore(dbconnect.NewClientForTesting(s.workloads.OpenWorkload(t, "api", nil)))
	reader := eventstream.NewPostgreSQLReader(dbconnect.NewClientForTesting(s.workloads.OpenWorkload(t, "event_stream", nil)))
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
	finals := func(endEventID string) []string {
		t.Helper()
		var out []string
		var after int64
		for {
			page, err := reader.ListRequestFinalMessages(s.ctx, eventstream.ReadScope{WorkspaceID: workspace.DefaultID, SessionID: s.sessionID}, endEventID, after, 1)
			var notFound *httpapi.NotFoundError
			if errors.As(err, &notFound) {
				return append(out, "not found")
			}
			if err != nil {
				t.Fatalf("the stream's final messages of %s: %v", endEventID, err)
			}
			if len(page) == 0 {
				return out
			}
			out = append(out, page[0].Event.ID)
			after = page[0].Sequence
		}
	}

	runID, _ := s.openRun(s.mainID, "hello")
	before := usage()
	s.start(s.mainID, "mreq_answer", s.through(s.mainID))
	if open := usage(); open != before {
		t.Fatalf("the usage while the request is open = %s; before it %s", open, before)
	}
	message := s.answer(s.mainID, "mreq_answer", "the answer")
	cacheRead := int64(3)
	providerEnd := s.end(s.mainID, &bridgev1.WriteRequestEndRequest{ModelRequestId: "mreq_answer", FinishReason: "end_turn",
		Usage: &bridgev1.RequestUsage{InputTokens: 10, OutputTokens: 4, CacheReadInputTokens: &cacheRead}}).GetCommitted().GetRequestEndEventId()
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

	s.compact("mreq_summary")
	summaryEnd := s.queryString(`SELECT event_id FROM session_events WHERE workspace_id='default' AND session_id=$1 AND model_request_id='mreq_summary' AND type='span.model_request_end'`)
	s.idle(s.mainID, runID, "end_turn")

	trunk, err := s.bridge.EnsureApprovalReviewerTrunk(s.ctx, &bridgev1.EnsureApprovalReviewerTrunkRequest{Scope: s.scope(s.mainID), EnsureOperationId: id.New("ensure_")})
	if err != nil || trunk.GetCommitted() == nil {
		t.Fatalf("the reviewer trunk = %v, %v", trunk, err)
	}
	reviewer := trunk.GetCommitted().GetReviewerThreadId()
	reviewRun, _ := s.openRun(reviewer, "")
	s.startKind(reviewer, "mreq_review", runtimecontrol.RequestKindApprovalReviewer, 0)
	s.answer(reviewer, "mreq_review", "approve")
	reviewEnd := s.end(reviewer, &bridgev1.WriteRequestEndRequest{ModelRequestId: "mreq_review", FinishReason: "end_turn"}).GetCommitted().GetRequestEndEventId()
	s.idle(reviewer, reviewRun, "end_turn")

	if got := finals(providerEnd); len(got) != 1 || got[0] != message {
		t.Fatalf("the provider request's final messages = %v; want %s", got, message)
	}
	if got := finals(summaryEnd); len(got) != 0 {
		t.Fatalf("the summary request's final messages = %v; want none", got)
	}
	if got := finals(reviewEnd); len(got) != 1 || got[0] != "not found" {
		t.Fatalf("the reviewer request's final messages = %v; want none served", got)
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
