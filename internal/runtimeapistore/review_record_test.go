package runtimeapistore

import (
	"reflect"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

func TestAReviewsRecordIsStoredInItsReviewerThreadUnderItsReviewsWriteIDAndNoDeveloperIsServedIt(t *testing.T) {
	t.Parallel()
	bench := newEngineBench(t)
	h := bench.threadOf("review_records")
	h.startRun(h.say("build it"))
	decided := h.review("review_decided").opens()
	if written, err := h.store.WriteEvent(h.caller, decided.record("decision", nil)); err != nil || written.GetCommitted() == nil {
		t.Fatalf("the record of a decision: %v, %v", written, err)
	}
	for _, kind := range []string{"timeout", "parse_failure", "runtime_failure"} {
		failed := h.review("review_failed_by_" + kind).opens()
		if written, err := h.store.WriteEvent(h.caller, failed.record("failure", map[string]any{"failure_kind": kind})); err != nil || written.GetCommitted() == nil {
			t.Fatalf("the record of a failure by %s: %v, %v", kind, written, err)
		}
	}
	again, err := h.store.WriteEvent(h.caller, decided.record("decision", nil))
	if err != nil || again.GetDuplicate() == nil {
		t.Fatalf("the same record of a decision written again: %v, %v; want it a duplicate", again, err)
	}
	want := []storedEvent{
		{"approval_review.decision", "internal", false}, {"approval_review.failure", "internal", false},
		{"approval_review.failure", "internal", false}, {"approval_review.failure", "internal", false},
	}
	if stored := decided.eventsStored("approval_review."); !reflect.DeepEqual(stored, want) {
		t.Fatalf("the reviewer thread stores the records %+v; want %+v", stored, want)
	}
	if served := decided.servedToADeveloper(); len(served) != 0 {
		t.Fatalf("a developer is served %q of the reviewer thread; want nothing", served)
	}
	if served := h.servedToADeveloper(); len(served) == 0 {
		t.Fatal("a developer is served nothing of the reviewed thread; want its events, as a thread that is public is served")
	}
}

func TestAReviewsRecordIsRefusedBeforeItIsStoredOutsideItsReviewerThreadOrUnderAnotherWriteIDOrWithoutAFieldOfItsKind(t *testing.T) {
	t.Parallel()
	bench := newEngineBench(t)
	bench.listens()
	h := bench.threadOf("review_refusals")
	child := h.parentOf("worker")[0]
	review := h.review("review_1").opens()
	other := child.review("review_2").opens()
	in := func(thread *heldThread, write *agentcontrollerv1.WriteEventRequest) *agentcontrollerv1.WriteEventRequest {
		write.Scope = thread.scope
		return write
	}
	under := func(id string, write *agentcontrollerv1.WriteEventRequest) *agentcontrollerv1.WriteEventRequest {
		write.RuntimeWriteId = id
		return write
	}
	on := func(request string, write *agentcontrollerv1.WriteEventRequest) *agentcontrollerv1.WriteEventRequest {
		write.ModelRequestId = request
		return write
	}
	refusals := []struct {
		name  string
		write *agentcontrollerv1.WriteEventRequest
		code  codes.Code
	}{
		{"a decision in the reviewed main thread", in(h, review.record("decision", nil)), codes.FailedPrecondition},
		{"a failure in the reviewed main thread", in(h, review.record("failure", nil)), codes.FailedPrecondition},
		{"a decision in a public sub-agent thread", in(child, review.record("decision", map[string]any{"parent_thread_id": h.thread})), codes.FailedPrecondition},
		{"a decision in the reviewer thread of another thread", in(other.heldThread, review.record("decision", nil)), codes.FailedPrecondition},
		{"a decision that names another reviewed thread", review.record("decision", map[string]any{"parent_thread_id": child.thread}), codes.FailedPrecondition},
		{"a decision under the write ID of a failure", under("rwrite_review_1_failure", review.record("decision", nil)), codes.InvalidArgument},
		{"a failure under the write ID of a decision", under("rwrite_review_1_decision", review.record("failure", nil)), codes.InvalidArgument},
		{"a decision under the write ID of another review", under("rwrite_review_2_decision", review.record("decision", nil)), codes.InvalidArgument},
		{"a decision under a write ID without the prefix", under("review_1_decision", review.record("decision", nil)), codes.InvalidArgument},
		{"a decision under a write ID with a longer suffix", under("rwrite_review_1_decision_2", review.record("decision", nil)), codes.InvalidArgument},
		{"a decision on a model request", on("mreq_review_1_1", review.record("decision", nil)), codes.InvalidArgument},
		{"a decision of another type", review.record("decision", map[string]any{"type": "approval_review.failure"}), codes.InvalidArgument},
		{"a decision with a field no record has", review.record("decision", map[string]any{"confidence": "high"}), codes.InvalidArgument},
		{"a decision with the kind of a failure", review.record("decision", map[string]any{"failure_kind": "timeout"}), codes.InvalidArgument},
		{"a failure with an outcome", review.record("failure", map[string]any{"outcome": "deny"}), codes.InvalidArgument},
		{"a decision whose outcome is no outcome", review.record("decision", map[string]any{"outcome": "ask"}), codes.InvalidArgument},
		{"a decision whose risk is no level", review.record("decision", map[string]any{"risk_level": "severe"}), codes.InvalidArgument},
		{"a decision whose authorization is no level", review.record("decision", map[string]any{"user_authorization": "critical"}), codes.InvalidArgument},
		{"a decision whose rationale is no text", review.record("decision", map[string]any{"rationale": 7}), codes.InvalidArgument},
		{"a failure of no kind", review.record("failure", map[string]any{"failure_kind": "interrupted"}), codes.InvalidArgument},
		{"a failure of two kinds", review.record("failure", map[string]any{"failure_kind": []string{"timeout", "parse_failure"}}), codes.InvalidArgument},
	}
	for _, field := range []string{"review_id", "parent_thread_id", "target_model_request_id", "target_model_tool_call_id", "target_tool_name", "outcome", "risk_level", "user_authorization", "rationale"} {
		refusals = append(refusals, struct {
			name  string
			write *agentcontrollerv1.WriteEventRequest
			code  codes.Code
		}{"a decision without " + field, review.record("decision", map[string]any{field: nil}), codes.InvalidArgument},
			struct {
				name  string
				write *agentcontrollerv1.WriteEventRequest
				code  codes.Code
			}{"a decision with an empty " + field, review.record("decision", map[string]any{field: ""}), codes.InvalidArgument})
	}
	for _, field := range []string{"review_id", "parent_thread_id", "target_model_request_id", "target_model_tool_call_id", "target_tool_name", "failure_kind", "message"} {
		refusals = append(refusals, struct {
			name  string
			write *agentcontrollerv1.WriteEventRequest
			code  codes.Code
		}{"a failure without " + field, review.record("failure", map[string]any{field: nil}), codes.InvalidArgument})
	}
	var records int
	count := func() int {
		t.Helper()
		if err := h.admin.QueryRowContext(h.ctx, `SELECT count(*) FROM session_events WHERE session_id = $1 AND type LIKE 'approval_review.%'`, h.session).Scan(&records); err != nil {
			t.Fatal(err)
		}
		return records
	}
	for _, refusal := range refusals {
		t.Run(refusal.name, func(t *testing.T) {
			written, err := h.store.WriteEvent(h.caller, refusal.write)
			if status.Code(err) != refusal.code {
				t.Fatalf("the write was answered %v, %v; want it refused %s", written, err, refusal.code)
			}
			if stored := count(); stored != 0 {
				t.Fatalf("the refused write left %d records of a review; want none", stored)
			}
		})
	}
	for _, kind := range []string{"decision", "failure"} {
		if written, err := h.store.WriteEvent(h.caller, review.record(kind, nil)); err != nil || written.GetCommitted() == nil {
			t.Fatalf("after the refusals the record of a %s: %v, %v; want it stored", kind, written, err)
		}
	}
	if stored := count(); stored != 2 {
		t.Fatalf("the Session stores %d records of a review; want the two that were valid", stored)
	}
}

func TestTheOpeningTextOfAReviewIsStoredInTheHistoryOfItsReviewerThreadUnderItsSourceOnceAndNoDeveloperIsServedIt(t *testing.T) {
	t.Parallel()
	bench := newEngineBench(t)
	h := bench.threadOf("review_opening")
	h.startRun(h.say("build it"))
	review := h.review("review_1")
	commit := func() *agentcontrollerv1.CommitInputsContextApplication {
		t.Helper()
		committed, err := review.store.CommitInputs(review.caller, &agentcontrollerv1.CommitInputsRequest{Scope: review.scope, RuntimeInputId: review.input,
			ApprovalReviewText: []string{"the policy", "the action under review"}})
		if err != nil || committed.GetCommitted().GetContext() == nil {
			t.Fatalf("the commit of the opening text: %v, %v", committed, err)
		}
		return committed.GetCommitted().GetContext()
	}
	source := "approval_review"
	want := []*agentcontrollerv1.LoadedEntry{{Sequence: 1, Kind: "user", Source: &source, InputKey: &review.input,
		PartsJson: []string{`{"text":"the policy","type":"text"}`, `{"text":"the action under review","type":"text"}`}}}
	for _, time := range []string{"first", "second"} {
		entries := commit().GetCommittedEntries()
		for _, entry := range entries {
			entry.ContentBytes = 0
		}
		if len(entries) != len(want) || !proto.Equal(entries[0], want[0]) {
			t.Fatalf("the %s commit of the opening text answered the entries %v; want %v", time, entries, want)
		}
	}
	var stored string
	if err := h.admin.QueryRowContext(h.ctx, `SELECT string_agg(concat_ws(' ', message.kind, message.source, message.input_key, message.sequence,
		(SELECT string_agg(part.data_json, ' ' ORDER BY part.part_index) FROM session_message_parts part WHERE part.workspace_id = message.workspace_id AND part.message_id = message.message_id)), '; ')
		FROM session_messages message WHERE message.session_id = $1 AND message.session_thread_id = $2`, h.session, review.thread).Scan(&stored); err != nil {
		t.Fatal(err)
	}
	if held := "user approval_review " + review.input + ` 1 {"text":"the policy","type":"text"} {"text":"the action under review","type":"text"}`; stored != held {
		t.Fatalf("the reviewer thread stores the messages %s; want the one %s", stored, held)
	}
	if served := review.servedToADeveloper(); len(served) != 0 {
		t.Fatalf("a developer is served %q of the reviewer thread; want nothing", served)
	}
}
