package runtimeapistore

import (
	"context"
	"database/sql"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/internalgrpc/auth"
	"github.com/tetral-ai/tetral/internal/roletoken"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/runtimefixture"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/sessionfixture"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

type developerMessageLoads struct {
	t       *testing.T
	ctx     context.Context
	admin   *sql.DB
	store   *PostgreSQLStore
	session string
	binding *agentcontrollerv1.RuntimeBindingRef
}

func newDeveloperMessageLoads(t *testing.T, sessionID, mainThread, childThread string) *developerMessageLoads {
	t.Helper()
	const runtimeID = "runtime-1"
	ctx := context.Background()
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	client := dbconnect.NewClientForTesting(runtime)
	ctx, controller := runtimefixture.RegisterController(ctx, t, client)
	authority := runtimecontrol.AuthorityFrom(ctx)
	authority.Freshness = controller.Limit(benchProcessFreshness)
	ctx = runtimecontrol.ContextWithAuthority(ctx, authority)
	sessionfixture.SeedRuntimeAPISession(t, admin, "default", sessionID, mainThread)
	sessionfixture.SeedRuntimeAPIChildThread(t, admin, "default", sessionID, mainThread, childThread)
	process := runtimefixture.AcceptingProcess(ctx, t, client, runtimecontrol.ProcessIdentity{RuntimeID: runtimeID, ID: "process-1"}, 1)
	binding := runtimefixture.Bind(ctx, t, client, "default", sessionID)
	store := NewPostgreSQLStore(client)
	store.ProcessPolicy = runtimecontrol.DefaultProcessPolicy()
	store.RuntimeBindingTokenHMACKey = []byte("0123456789abcdef0123456789abcdef")
	return &developerMessageLoads{
		t: t, ctx: auth.ContextWithIdentity(ctx, auth.Identity{Role: roletoken.RoleRuntime, RuntimeID: runtimeID}),
		admin: admin, store: store, session: sessionID,
		binding: &agentcontrollerv1.RuntimeBindingRef{BindingId: binding.BindingID, BindingGeneration: binding.BindingGeneration, TargetRuntimeId: runtimeID, RuntimeProcessId: process.ID},
	}
}

func (l *developerMessageLoads) scope(thread string) *agentcontrollerv1.RuntimeScope {
	return &agentcontrollerv1.RuntimeScope{WorkspaceId: "default", SessionId: l.session, SessionThreadId: thread, Binding: l.binding}
}

func (l *developerMessageLoads) seed(thread, input, kind, status, body string) {
	l.t.Helper()
	var binding, target sql.NullString
	var generation sql.NullInt64
	if status == "delivering" || status == "accepted" {
		binding = sql.NullString{String: l.binding.GetBindingId(), Valid: true}
		target = sql.NullString{String: l.binding.GetTargetRuntimeId(), Valid: true}
		generation = sql.NullInt64{Int64: l.binding.GetBindingGeneration(), Valid: true}
	}
	if _, err := l.admin.ExecContext(l.ctx,
		`INSERT INTO session_runtime_inbox (workspace_id, session_id, session_thread_id, runtime_input_id, input_kind, content_json, status,
		        binding_id, binding_generation, target_runtime_id, created_at, updated_at)
		 VALUES ('default', $1, $2, $3, $4, $5, $6, $7, $8, $9, now(), now())`,
		l.session, thread, input, kind, body, status, binding, generation, target); err != nil {
		l.t.Fatalf("seed the input %s: %v", input, err)
	}
}

func (l *developerMessageLoads) load(thread string, budget int64) (*agentcontrollerv1.LoadContextResponse, error) {
	return l.store.LoadContext(l.ctx, &agentcontrollerv1.LoadContextRequest{Scope: l.scope(thread), DeveloperMessageBudgetBytes: budget})
}

func messageOfBytes(t *testing.T, label string, bytes int) string {
	t.Helper()
	empty := len(messageOf(label + " "))
	if bytes < empty {
		t.Fatalf("a message %q of %d bytes cannot be built: its frame holds %d", label, bytes, empty)
	}
	return messageOf(label + " " + strings.Repeat("x", bytes-empty))
}

type developerMessagesLoaded struct {
	Rows       []string
	HasEarlier bool
}

func developerMessagesOf(t *testing.T, bodies map[string]string, response *agentcontrollerv1.LoadContextResponse) developerMessagesLoaded {
	t.Helper()
	loaded := developerMessagesLoaded{HasEarlier: response.GetHasEarlierDeveloperMessages()}
	last := int64(0)
	for _, message := range response.GetRecentDeveloperMessages() {
		body := bodies[message.GetRuntimeInputId()]
		if message.GetContentJson() != body || message.GetStoredBytes() != int64(len(body)) || message.GetAcceptOrder() <= last {
			t.Fatalf("the load gives the developer message %s with %d stored bytes, a content of %d bytes and the order %d after %d; want its row's %d bytes whole, in the order of acceptance",
				message.GetRuntimeInputId(), message.GetStoredBytes(), len(message.GetContentJson()), message.GetAcceptOrder(), last, len(body))
		}
		last = message.GetAcceptOrder()
		loaded.Rows = append(loaded.Rows, message.GetRuntimeInputId())
	}
	return loaded
}

func TestALoadGivesTheNewestDeveloperMessagesOfTheSessionWholeWithinTheByteBudgetItWasAsked(t *testing.T) {
	t.Parallel()
	const mainThread, childThread = "sthr_developer_main", "sthr_developer_child"
	l := newDeveloperMessageLoads(t, "sesn_developer_messages", mainThread, childThread)
	bodies := map[string]string{}
	for _, row := range []struct {
		input, thread, kind, status string
		bytes                       int
	}{
		{"rin_a", mainThread, "messages", "committed", 400},
		{"rin_mail", childThread, "agent_mail", "queued", 0},
		{"rin_b", mainThread, "messages", "accepted", 400},
		{"rin_cancelled", mainThread, "messages", "cancelled", 400},
		{"rin_c", mainThread, "messages", "queued", 400},
	} {
		if row.kind == "agent_mail" {
			if _, err := l.admin.ExecContext(l.ctx,
				`INSERT INTO session_runtime_inbox (workspace_id, session_id, session_thread_id, runtime_input_id, input_kind, content_json, status,
				        mail_delivery_id, mail_source_thread_id, mail_cause, created_at, updated_at)
				 VALUES ('default', $1, $2, $3, 'agent_mail', $4, 'queued', 'mail_developer', $5, 'send_message', now(), now())`,
				l.session, row.thread, row.input, messageOf("a message from another thread"), mainThread); err != nil {
				t.Fatalf("seed the mail: %v", err)
			}
			continue
		}
		bodies[row.input] = messageOfBytes(t, row.input, row.bytes)
		l.seed(row.thread, row.input, row.kind, row.status, bodies[row.input])
	}
	for _, c := range []struct {
		name   string
		thread string
		budget int64
		want   developerMessagesLoaded
	}{
		{"no budget asks for no message", mainThread, 0, developerMessagesLoaded{}},
		{"a budget of every row", mainThread, 1200, developerMessagesLoaded{Rows: []string{"rin_a", "rin_b", "rin_c"}}},
		{"a budget one byte short of every row", mainThread, 1199, developerMessagesLoaded{Rows: []string{"rin_b", "rin_c"}, HasEarlier: true}},
		{"a budget of the two newest rows", mainThread, 800, developerMessagesLoaded{Rows: []string{"rin_b", "rin_c"}, HasEarlier: true}},
		{"a budget one byte short of the two newest rows", mainThread, 799, developerMessagesLoaded{Rows: []string{"rin_c"}, HasEarlier: true}},
		{"a budget smaller than the newest row keeps that row", mainThread, 1, developerMessagesLoaded{Rows: []string{"rin_c"}, HasEarlier: true}},
		{"a sub-agent thread is given the rows of the main thread", childThread, 1000, developerMessagesLoaded{Rows: []string{"rin_b", "rin_c"}, HasEarlier: true}},
	} {
		t.Run(c.name, func(t *testing.T) {
			response, err := l.load(c.thread, c.budget)
			if err != nil {
				t.Fatalf("LoadContext: %v", err)
			}
			if got := developerMessagesOf(t, bodies, response); !reflect.DeepEqual(got, c.want) {
				t.Fatalf("a budget of %d bytes loaded %+v; want %+v: whole rows from the newest back, the cancelled row and the mail left out", c.budget, got, c.want)
			}
		})
	}
	for _, budget := range []int64{-1, MaxDeveloperMessageBudgetBytes + 1} {
		if _, err := l.load(mainThread, budget); status.Code(err) != codes.InvalidArgument {
			t.Fatalf("a budget of %d bytes was answered %v; want it refused as an invalid argument", budget, err)
		}
	}
	if response, err := l.load(mainThread, MaxDeveloperMessageBudgetBytes); err != nil || len(response.GetRecentDeveloperMessages()) != 3 {
		t.Fatalf("the widest budget loaded %d messages, %v; want the three rows", len(response.GetRecentDeveloperMessages()), err)
	}
}

func TestALoadCarriesEveryDeveloperMessageInItsFirstAnswerAndLeavesOnlyItsOwnContentsToLaterPages(t *testing.T) {
	t.Parallel()
	const mainThread, childThread = "sthr_first_answer_main", "sthr_first_answer_child"
	l := newDeveloperMessageLoads(t, "sesn_first_answer", mainThread, childThread)
	bodies := map[string]string{
		"rin_committed": messageOfBytes(t, "rin_committed", 6000),
		"rin_accepted":  messageOfBytes(t, "rin_accepted", 6000),
	}
	l.seed(mainThread, "rin_committed", "messages", "committed", bodies["rin_committed"])
	l.seed(mainThread, "rin_accepted", "messages", "accepted", bodies["rin_accepted"])
	both := developerMessagesLoaded{Rows: []string{"rin_committed", "rin_accepted"}}
	whole := l.store.loadAnswerLimitBytes

	unpaged, err := l.load(mainThread, 16000)
	if err != nil {
		t.Fatalf("LoadContext: %v", err)
	}
	if got := developerMessagesOf(t, bodies, unpaged); !reflect.DeepEqual(got, both) || unpaged.GetContinuation() != "" || unpaged.GetInputs()[0].GetContentJson() != bodies["rin_accepted"] {
		t.Fatalf("a load that fits gives %+v with the continuation %q; want both rows, and the accepted row's content among the thread's inputs too", got, unpaged.GetContinuation())
	}

	l.store.loadAnswerLimitBytes = proto.Size(unpaged) - 1
	paged, err := l.load(mainThread, 16000)
	if err != nil {
		t.Fatalf("LoadContext one byte under the whole answer: %v", err)
	}
	if got := developerMessagesOf(t, bodies, paged); !reflect.DeepEqual(got, both) || paged.GetContinuation() == "" || paged.GetInputs()[0].ContentJson != nil || proto.Size(paged) > l.store.loadAnswerLimitBytes {
		t.Fatalf("an answer one byte too small gives %+v in %d bytes with the continuation %q; want both developer messages whole in the first answer and the thread's own input left to a later page", got, proto.Size(paged), paged.GetContinuation())
	}
	page, err := l.store.ReadInputContent(l.ctx, &agentcontrollerv1.ReadInputContentRequest{Scope: l.scope(mainThread), Continuation: paged.GetContinuation()})
	if err != nil || len(page.GetPage().GetContents()) != 1 || page.GetPage().GetContents()[0].GetContentJson() != bodies["rin_accepted"] {
		t.Fatalf("the later page holds %d contents, %v; want the accepted row's content", len(page.GetPage().GetContents()), err)
	}

	l.store.loadAnswerLimitBytes = whole
	child, err := l.load(childThread, 16000)
	if err != nil {
		t.Fatalf("LoadContext of the sub-agent thread: %v", err)
	}
	l.store.loadAnswerLimitBytes = proto.Size(child)
	atTheLimit, err := l.load(childThread, 16000)
	if err != nil {
		t.Fatalf("LoadContext of the sub-agent thread at the limit of an answer: %v", err)
	}
	if got := developerMessagesOf(t, bodies, atTheLimit); !reflect.DeepEqual(got, both) || atTheLimit.GetContinuation() != "" || len(atTheLimit.GetInputs()) != 0 {
		t.Fatalf("a sub-agent thread's load at the limit gives %+v with %d inputs and the continuation %q; want the main thread's rows whole, no input and no later page", got, len(atTheLimit.GetInputs()), atTheLimit.GetContinuation())
	}
	l.store.loadAnswerLimitBytes = proto.Size(child) - 1
	if answer, err := l.load(childThread, 16000); status.Code(err) != codes.ResourceExhausted || answer != nil {
		t.Fatalf("an answer one byte smaller than the developer messages need was %v, %v; want the whole load refused and nothing cut", answer, err)
	}
}

func TestASubAgentThreadsLoadAtTheLargestAnswerCarriesTheMainThreadsMessagesWholeAndLeavesSomeOfItsOwnInputsToLaterPagesThatGiveEachOfThemWhole(t *testing.T) {
	t.Parallel()
	const mainThread, childThread = "sthr_largest_answer_main", "sthr_largest_answer_child"
	const largestAnswer, ownInputs, ownBytes = 1 << 20, 5, 240 << 10
	l := newDeveloperMessageLoads(t, "sesn_largest_answer", mainThread, childThread)
	l.store.loadAnswerLimitBytes = largestAnswer
	ofTheMainThread := map[string]string{
		"rin_committed": messageOfBytes(t, "rin_committed", 16<<10),
		"rin_accepted":  messageOfBytes(t, "rin_accepted", 6000),
	}
	l.seed(mainThread, "rin_committed", "messages", "committed", ofTheMainThread["rin_committed"])
	l.seed(mainThread, "rin_accepted", "messages", "accepted", ofTheMainThread["rin_accepted"])
	own := map[string]string{}
	var seeded []string
	for i := range ownInputs {
		input := fmt.Sprintf("rin_own_%d", i)
		own[input] = messageOfBytes(t, input, ownBytes)
		l.seed(childThread, input, "messages", "accepted", own[input])
		seeded = append(seeded, input)
	}

	first, err := l.load(childThread, MaxDeveloperMessageBudgetBytes)
	if err != nil {
		t.Fatalf("LoadContext of the sub-agent thread: %v", err)
	}
	both := developerMessagesLoaded{Rows: []string{"rin_committed", "rin_accepted"}}
	if got := developerMessagesOf(t, ofTheMainThread, first); !reflect.DeepEqual(got, both) || first.GetContinuation() == "" || proto.Size(first) > largestAnswer {
		t.Fatalf("the first answer gives %+v in %d bytes with the continuation %q; want both rows of the main thread whole, at most %d bytes, and a later page", got, proto.Size(first), first.GetContinuation(), largestAnswer)
	}
	read := map[string]string{}
	var listed []string
	for _, input := range first.GetInputs() {
		listed = append(listed, input.GetRuntimeInputId())
		if input.ContentJson != nil {
			read[input.GetRuntimeInputId()] = input.GetContentJson()
		}
	}
	inTheFirstAnswer := len(read)
	pages, largestPage := 0, 0
	for continuation := first.GetContinuation(); continuation != ""; pages++ {
		if pages > ownInputs {
			t.Fatalf("the sub-agent thread's own inputs are not whole after %d pages", pages)
		}
		answer, err := l.store.ReadInputContent(l.ctx, &agentcontrollerv1.ReadInputContentRequest{Scope: l.scope(childThread), Continuation: continuation})
		if err != nil {
			t.Fatalf("ReadInputContent of page %d: %v", pages+1, err)
		}
		largestPage = max(largestPage, proto.Size(answer))
		for _, content := range answer.GetPage().GetContents() {
			if _, ofTheChild := own[content.GetRuntimeInputId()]; !ofTheChild {
				t.Fatalf("page %d holds the content of %s; want only the sub-agent thread's own inputs", pages+1, content.GetRuntimeInputId())
			}
			read[content.GetRuntimeInputId()] += content.GetContentJson()
		}
		continuation = answer.GetPage().GetContinuation()
	}
	whole := len(read) == len(own)
	for input, body := range own {
		whole = whole && read[input] == body
	}
	if !reflect.DeepEqual(listed, seeded) || !whole || inTheFirstAnswer == 0 || inTheFirstAnswer == ownInputs || pages == 0 || largestPage > largestAnswer {
		t.Fatalf("the load listed %q, carried %d of its %d own inputs in the first answer and gave %d contents whole=%t after %d pages of at most %d bytes; want %q, some but not all in the first answer, and each own input whole from pages of at most %d bytes",
			listed, inTheFirstAnswer, ownInputs, len(read), whole, pages, largestPage, seeded, largestAnswer)
	}
}

func TestALoadCountsTheStoredAutomaticDenialsOfTheRunItsThreadHasOpen(t *testing.T) {
	t.Parallel()
	const mainThread, childThread = "sthr_denials_main", "sthr_denials_child"
	l := newDeveloperMessageLoads(t, "sesn_denials", mainThread, childThread)
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := l.admin.ExecContext(l.ctx, query, args...); err != nil {
			t.Fatalf("%s: %v", query, err)
		}
	}
	request := func(thread, id, run string) {
		exec(`INSERT INTO session_model_requests (workspace_id, session_id, session_thread_id, model_request_id, request_kind, start_event_id, start_sequence, state, run_id, started_at)
		      VALUES ('default', $1, $2, $3, 'agent_provider_request', $4, 0, 'open', $5, now())`, l.session, thread, id, "evt_start_"+id, run)
	}
	const autoDeny, autoAllow, askedOfTheUser = `{"type":"auto","evaluated_permission":{"type":"deny","reason_code":"high_risk"}}`, `{"type":"auto","evaluated_permission":{"type":"allow"}}`, `{"type":"always_ask"}`
	call := func(thread, request, id, permission string, evaluation sql.NullString, decision sql.NullString, callStatus string) {
		var result sql.NullString
		if callStatus == "resolved" {
			result = sql.NullString{String: "evt_result_" + id, Valid: true}
		}
		exec(`INSERT INTO session_tool_calls (workspace_id, session_id, session_thread_id, tool_use_event_id, model_request_id, model_tool_call_id,
		        tool_name, route_capability, evaluated_permission, evaluation_json, decision, status, canonical_execution_input, result_event_id, created_at, updated_at)
		      VALUES ('default', $1, $2, $3, $4, $5, 'exec_command', 'machine_tool', $6, $7, $8, $9, '{}', $10, now(), now())`,
			l.session, thread, "evt_"+id, request, id, permission, evaluation, decision, callStatus, result)
	}
	text := func(value string) sql.NullString { return sql.NullString{String: value, Valid: true} }
	request(mainThread, "mreq_open_run", "run_open")
	request(mainThread, "mreq_open_run_later", "run_open")
	request(mainThread, "mreq_earlier_run", "run_earlier")
	request(childThread, "mreq_child", "run_open")

	if response, err := l.load(mainThread, 0); err != nil || response.GetCurrentRunAutoDenials() != 0 {
		t.Fatalf("a thread with no open run counts %d automatic denials, %v; want none", response.GetCurrentRunAutoDenials(), err)
	}
	exec(`UPDATE session_threads SET status = 'running', run_id = 'run_open' WHERE workspace_id = 'default' AND session_id = $1 AND id = $2`, l.session, mainThread)
	if response, err := l.load(mainThread, 0); err != nil || response.GetCurrentRunAutoDenials() != 0 {
		t.Fatalf("an open run with no call counts %d automatic denials, %v; want none", response.GetCurrentRunAutoDenials(), err)
	}

	call(mainThread, "mreq_open_run", "call_denied", "deny", text(autoDeny), text("deny"), "resolved")
	call(mainThread, "mreq_open_run_later", "call_denied_and_owed_its_result", "deny", text(autoDeny), text("deny"), "resolving")
	call(mainThread, "mreq_open_run", "call_allowed", "allow", text(autoAllow), text("allow"), "resolving")
	call(mainThread, "mreq_open_run", "call_denied_by_the_user", "ask", text(askedOfTheUser), text("deny"), "resolved")
	call(mainThread, "mreq_open_run", "call_refused_before_any_review", "deny", sql.NullString{}, text("deny"), "resolved")
	call(mainThread, "mreq_earlier_run", "call_denied_in_an_earlier_run", "deny", text(autoDeny), text("deny"), "resolved")
	call(childThread, "mreq_child", "call_denied_in_another_thread", "deny", text(autoDeny), text("deny"), "resolved")

	response, err := l.load(mainThread, 0)
	if err != nil || response.GetCurrentRunAutoDenials() != 2 {
		t.Fatalf("the open run counts %d automatic denials, %v; want 2: the denial with its result and the one that still owes it, and no denial of the user, of the front door, of an earlier run or of another thread", response.GetCurrentRunAutoDenials(), err)
	}
	budgeted, err := l.load(mainThread, 1000)
	if err != nil || budgeted.GetCurrentRunAutoDenials() != 2 {
		t.Fatalf("a load that asks for developer messages counts %d automatic denials, %v; want the same 2", budgeted.GetCurrentRunAutoDenials(), err)
	}
}
