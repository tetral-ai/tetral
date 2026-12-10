package httpapi_test

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"image"
	"image/png"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/integration/enginetest"
	"github.com/tetral-ai/tetral/internal/blob/blobtest"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/eventstream"
	"github.com/tetral-ai/tetral/internal/httpapi"
	"github.com/tetral-ai/tetral/internal/internalgrpc/auth"
	"github.com/tetral-ai/tetral/internal/roletoken"
	"github.com/tetral-ai/tetral/internal/runtimeapistore"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/sessionevent"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/runtimefixture"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/sessionfixture"
	"github.com/tetral-ai/tetral/internal/workspace"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

const customRuntime, customProcess = "runtime-1", "process-1"

type customToolBench struct {
	t       *testing.T
	ctx     context.Context
	caller  context.Context
	admin   *sql.DB
	client  *dbconnect.Client
	store   *runtimeapistore.PostgreSQLStore
	blobs   *blobtest.FakeBlobStore
	router  http.Handler
	process runtimecontrol.Process
	binding runtimecontrol.Binding
	session string
	main    string
	laptop  string
}

func newCustomToolBench(t *testing.T, name string) *customToolBench {
	t.Helper()
	runtimeDB, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	client := dbconnect.NewClientForTesting(runtimeDB)
	ctx, controller := runtimefixture.RegisterController(context.Background(), t, client)
	authority := runtimecontrol.AuthorityFrom(ctx)
	authority.Freshness = controller.Limit(time.Hour)
	ctx = runtimecontrol.ContextWithAuthority(ctx, authority)
	b := &customToolBench{t: t, ctx: ctx, admin: admin, client: client, session: "sesn_" + name, main: "sthr_" + name}
	b.process = runtimefixture.AcceptingProcess(ctx, t, client, runtimecontrol.ProcessIdentity{RuntimeID: customRuntime, ID: customProcess}, 16)
	b.store = runtimeapistore.NewPostgreSQLStore(client)
	b.store.RuntimeBindingTokenHMACKey = []byte("0123456789abcdef0123456789abcdef")
	b.caller = auth.ContextWithIdentity(ctx, auth.Identity{Role: roletoken.RoleRuntime, RuntimeID: customRuntime})
	sessionfixture.SeedRuntimeAPISession(t, admin, "default", b.session, b.main)
	b.laptop = sessionfixture.SeedPersistentComputer(t, admin, "default", b.session, "laptop", "prepared").ComputerID
	b.binding = runtimefixture.Bind(ctx, t, client, "default", b.session)
	b.blobs = blobtest.NewFakeBlobStore()
	reader := eventstream.NewPostgreSQLReader(client, eventstream.WithAttachments(b.blobs, time.Hour))
	events := sessionevent.NewService(sessionevent.NewPostgreSQLStore(client, sessionevent.WithAttachmentBlobs(b.blobs)))
	b.router = newRouter(t, httpapi.NewSessionHandler(fakeSessionService{}), admitTestKey(workspace.DefaultID, "ak_custom_tool"),
		httpapi.WithSessionEventHandler(httpapi.NewSessionEventHandler(events, httpapi.WithSessionEventPayloadRenderer(reader.RenderPayload))),
		httpapi.WithSessionEventListHandler(eventstream.NewListHandler(reader)))
	return b
}

func (b *customToolBench) reportsItsProcess() {
	b.t.Helper()
	identity := runtimecontrol.ProcessIdentity{RuntimeID: customRuntime, ID: customProcess}
	if _, _, err := runtimecontrol.ReportProcess(b.ctx, b.client, identity, b.process.RegistrationReceipt, runtimecontrol.ProcessAccepting, runtimecontrol.AuthorityFrom(b.ctx)); err != nil {
		b.t.Fatalf("the report of the Runtime process: %v", err)
	}
}

type scriptOnAThread struct {
	b         *customToolBench
	scope     *agentcontrollerv1.RuntimeScope
	execution string
	approval  string
	uses      map[string]string
}

func (b *customToolBench) scope(thread string) *agentcontrollerv1.RuntimeScope {
	return &agentcontrollerv1.RuntimeScope{WorkspaceId: "default", SessionId: b.session, SessionThreadId: thread,
		Binding: &agentcontrollerv1.RuntimeBindingRef{BindingId: b.binding.BindingID, BindingGeneration: b.binding.BindingGeneration, TargetRuntimeId: customRuntime, RuntimeProcessId: customProcess}}
}

func (b *customToolBench) write(scope *agentcontrollerv1.RuntimeScope, request *agentcontrollerv1.WriteEventRequest) string {
	b.t.Helper()
	b.reportsItsProcess()
	request.Scope = scope
	written, err := b.store.WriteEvent(b.caller, request)
	if err != nil || written.GetCommitted() == nil {
		b.t.Fatalf("the write %s: %v, %v", request.GetRuntimeWriteId(), written, err)
	}
	return written.GetCommitted().GetEventId()
}

func (b *customToolBench) scriptWaitsOn(thread string, asksApproval bool, tools ...string) *scriptOnAThread {
	b.t.Helper()
	scope := b.scope(thread)
	s := &scriptOnAThread{b: b, scope: scope, execution: "exec_" + thread, uses: map[string]string{}}
	run := b.write(scope, &agentcontrollerv1.WriteEventRequest{RuntimeWriteId: "run:" + thread, EventType: "session.status_running", PayloadJson: `{"type":"session.status_running"}`})
	request := "mreq_" + thread
	through := int64(0)
	b.write(scope, &agentcontrollerv1.WriteEventRequest{RuntimeWriteId: request + ":start", ModelRequestId: request, EventType: "span.model_request_start",
		PayloadJson: `{"type":"span.model_request_start"}`, ContextThroughMessageSequence: &through, RequestKind: "agent_provider_request"})
	allow, ask := `{"type":"always_allow"}`, `{"type":"always_ask"}`
	b.write(scope, &agentcontrollerv1.WriteEventRequest{RuntimeWriteId: request + ":execute", ModelRequestId: request, ToolDeclaration: &agentcontrollerv1.RuntimeToolDeclaration{
		EventKind: agentcontrollerv1.RuntimeToolEventKind_RUNTIME_TOOL_EVENT_KIND_TOOL, ModelToolCallId: "toolu_execute_" + thread, ToolName: runtimecontrol.ToolExecute,
		PublicExecutionInputJson: `{"code":"await tools.custom.lookup({})"}`, EvaluatedPermission: "allow", EvaluationJson: &allow, RouteCapability: runtimecontrol.RouteScript,
		ScriptExecutionId: &s.execution}})
	waiting := []string{}
	if asksApproval {
		s.approval = b.write(scope, &agentcontrollerv1.WriteEventRequest{RuntimeWriteId: request + ":approval", ModelRequestId: request, ToolDeclaration: &agentcontrollerv1.RuntimeToolDeclaration{
			EventKind: agentcontrollerv1.RuntimeToolEventKind_RUNTIME_TOOL_EVENT_KIND_TOOL, ModelToolCallId: "toolu_approval_" + thread, ToolName: "exec_command",
			PublicExecutionInputJson: `{"cmd":"make","computer_id":"` + b.laptop + `"}`, EvaluatedPermission: "ask", EvaluationJson: &ask, RouteCapability: "machine_tool"}})
		waiting = append(waiting, s.approval)
	}
	ended, err := b.store.WriteRequestEnd(b.caller, &agentcontrollerv1.WriteRequestEndRequest{Scope: scope, RuntimeWriteId: request + ":end", ModelRequestId: request,
		FinishReason: "tool_calls", Usage: &agentcontrollerv1.RequestUsage{InputTokens: 10, InputUncachedTokens: new(int64(10)), OutputTokens: 2, TotalTokens: new(int64(12)),
			ProviderUsageJson: new(`{"inputTokens":10,"outputTokens":2,"totalTokens":12}`)}})
	if err != nil || ended.GetCommitted() == nil {
		b.t.Fatalf("the end of the model request: %v, %v", ended, err)
	}
	for _, tool := range tools {
		s.uses[tool] = b.write(scope, &agentcontrollerv1.WriteEventRequest{RuntimeWriteId: s.execution + ":" + tool, ToolDeclaration: &agentcontrollerv1.RuntimeToolDeclaration{
			EventKind: agentcontrollerv1.RuntimeToolEventKind_RUNTIME_TOOL_EVENT_KIND_CUSTOM, ToolName: tool, PublicExecutionInputJson: `{"query":"` + tool + `"}`,
			EvaluatedPermission: "ask", RouteCapability: runtimecontrol.RouteCustomTool, ScriptExecutionId: &s.execution}})
		waiting = append(waiting, s.uses[tool])
	}
	idle, err := b.store.FinishIdle(b.caller, &agentcontrollerv1.FinishIdleRequest{Scope: scope, RunId: run, StopReason: &agentcontrollerv1.IdleStopReason{Type: "requires_action", EventIds: waiting}})
	if err != nil || idle.GetCommitted() == nil {
		b.t.Fatalf("the idle that waits on %q: %v, %v", waiting, idle, err)
	}
	return s
}

func (s *scriptOnAThread) ends() {
	s.b.t.Helper()
	s.b.reportsItsProcess()
	settled, err := s.b.store.SettleLostScript(s.b.caller, &agentcontrollerv1.SettleLostScriptRequest{Scope: s.scope, ExecutionId: s.execution,
		Cause: agentcontrollerv1.ScriptLossCause_SCRIPT_LOSS_CAUSE_TURN_END})
	if err != nil || settled.GetSettled() == nil {
		s.b.t.Fatalf("the end of the script %s: %v, %v", s.execution, settled, err)
	}
}

func (b *customToolBench) post(key, body string) *httptest.ResponseRecorder {
	b.t.Helper()
	return b.send(httptest.NewRequest(http.MethodPost, "/v1/sessions/"+b.session+"/events", strings.NewReader(body)), key)
}

func (b *customToolBench) postOutsideTheFile(body string) *httptest.ResponseRecorder {
	b.t.Helper()
	return b.send(enginetest.InvalidRequest(httptest.NewRequest(http.MethodPost, "/v1/sessions/"+b.session+"/events", strings.NewReader(body))), "")
}

func (b *customToolBench) send(request *http.Request, key string) *httptest.ResponseRecorder {
	b.t.Helper()
	setAuthHeader(request)
	request.Header.Set("Content-Type", "application/json")
	if key != "" {
		request.Header.Set("Idempotency-Key", key)
	}
	recorder := httptest.NewRecorder()
	b.router.ServeHTTP(recorder, request)
	return recorder
}

func (b *customToolBench) list(path string) []map[string]json.RawMessage {
	b.t.Helper()
	request := httptest.NewRequest(http.MethodGet, path+"?limit=100&order=asc", nil)
	setAuthHeader(request)
	recorder := httptest.NewRecorder()
	b.router.ServeHTTP(recorder, request)
	if recorder.Code != http.StatusOK {
		b.t.Fatalf("GET %s answered %d %s", path, recorder.Code, recorder.Body.String())
	}
	var page struct {
		Data []map[string]json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &page); err != nil {
		b.t.Fatal(err)
	}
	return page.Data
}

func answerTo(use string, content string, isError bool) string {
	return `{"type":"user.custom_tool_result","custom_tool_use_id":"` + use + `","content":` + content + `,"is_error":` + strconv.FormatBool(isError) + `}`
}

func eventsOf(events ...string) string {
	return `{"events":[` + strings.Join(events, ",") + `]}`
}

type answered struct {
	Status  int
	Kind    string
	Message string
	IDs     []string
}

func readAnswer(t *testing.T, recorder *httptest.ResponseRecorder) answered {
	t.Helper()
	var body struct {
		Data []struct {
			ID string `json:"id"`
		} `json:"data"`
		Error struct {
			Type    string `json:"type"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &body); err != nil {
		t.Fatalf("the answer %d %s is no JSON: %v", recorder.Code, recorder.Body.String(), err)
	}
	got := answered{Status: recorder.Code, Kind: body.Error.Type, Message: body.Error.Message}
	for _, event := range body.Data {
		got.IDs = append(got.IDs, event.ID)
	}
	return got
}

type customFacts struct {
	Calls       map[string]string
	Answers     int
	Inbox       []string
	Receipts    int
	Attachments int
	Uploads     int
	Blobs       int
}

func (b *customToolBench) facts(uses ...string) customFacts {
	b.t.Helper()
	facts := customFacts{Calls: map[string]string{}}
	for _, use := range uses {
		var status string
		var decision sql.NullString
		if err := b.admin.QueryRowContext(b.ctx, `SELECT status, decision FROM session_tool_calls WHERE session_id = $1 AND tool_use_event_id = $2`, b.session, use).Scan(&status, &decision); err != nil {
			b.t.Fatalf("the call row of %s: %v", use, err)
		}
		facts.Calls[use] = strings.TrimSpace(status + " " + decision.String)
	}
	for query, target := range map[string]*int{
		`SELECT count(*) FROM session_events WHERE session_id = $1 AND type = 'user.custom_tool_result'`: &facts.Answers,
		`SELECT count(*) FROM session_event_idempotency_keys WHERE session_id = $1`:                      &facts.Receipts,
		`SELECT count(*) FROM session_attachments WHERE session_id = $1`:                                 &facts.Attachments,
	} {
		if err := b.admin.QueryRowContext(b.ctx, query, b.session).Scan(target); err != nil {
			b.t.Fatal(err)
		}
	}
	if err := b.admin.QueryRowContext(b.ctx, `SELECT count(*) FROM session_attachment_uploads`).Scan(&facts.Uploads); err != nil {
		b.t.Fatal(err)
	}
	rows, err := b.admin.QueryContext(b.ctx, `SELECT session_thread_id || ' ' || input_kind || ' ' || status FROM session_runtime_inbox
		WHERE session_id = $1 AND input_kind = 'custom_tool_result' ORDER BY accept_order`, b.session)
	if err != nil {
		b.t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var row string
		if err := rows.Scan(&row); err != nil {
			b.t.Fatal(err)
		}
		facts.Inbox = append(facts.Inbox, row)
	}
	if err := rows.Err(); err != nil {
		b.t.Fatal(err)
	}
	facts.Blobs = b.blobs.Len()
	return facts
}

func TestACustomToolResultIsAdmittedOnlyForACustomToolCallThatStillWaitsAndAllOrNothing(t *testing.T) {
	t.Parallel()
	b := newCustomToolBench(t, "custom_admission")
	script := b.scriptWaitsOn(b.main, true, "lookup", "fetch")
	lookup, fetch, approval := script.uses["lookup"], script.uses["fetch"], script.approval
	waiting := customFacts{Calls: map[string]string{lookup: "pending", fetch: "pending", approval: "pending"}}
	text := `[{"type":"text","text":"found it"}]`

	steps := []struct {
		name    string
		body    string
		outside bool
		want    answered
		after   func(*customFacts)
	}{
		{name: "a confirmation that names a custom tool call", body: eventsOf(`{"type":"user.tool_confirmation","tool_use_id":"` + lookup + `","result":"allow"}`),
			want: answered{Status: 409, Kind: "invalid_request_error", Message: "pending approval not found"}},
		{name: "a custom tool result that names an approval", body: eventsOf(answerTo(approval, text, false)),
			want: answered{Status: 409, Kind: "invalid_request_error", Message: "pending custom tool call not found"}},
		{name: "a custom tool result that names no call", body: eventsOf(answerTo("sevt_unknown", text, false)),
			want: answered{Status: 409, Kind: "invalid_request_error", Message: "pending custom tool call not found"}},
		{name: "a request whose second event names no call", body: eventsOf(answerTo(lookup, text, false), answerTo("sevt_unknown", text, false)),
			want: answered{Status: 409, Kind: "invalid_request_error", Message: "pending custom tool call not found"}},
		{name: "a request that answers the waiting call twice", body: eventsOf(answerTo(lookup, text, false), answerTo(lookup, `[]`, false)),
			want: answered{Status: 409, Kind: "invalid_request_error", Message: "custom tool call is not pending"}},
		{name: "an answer whose search result names its citations as null", body: eventsOf(answerTo(lookup, `[{"type":"search_result","source":"https://example.com/a","title":"A","content":[{"type":"text","text":"the page"}],"citations":null}]`, false)),
			outside: true, want: answered{Status: 400, Kind: "invalid_request_error", Message: "search_result block citations must be an object with a boolean enabled"}},
		{name: "the answer to the waiting call", body: eventsOf(answerTo(lookup, text, false)), want: answered{Status: 200},
			after: func(f *customFacts) {
				f.Calls[lookup], f.Answers = "resolving", 1
				f.Inbox = []string{b.main + " custom_tool_result queued"}
			}},
		{name: "a second answer to the answered call", body: eventsOf(answerTo(lookup, `[]`, true)),
			want: answered{Status: 409, Kind: "invalid_request_error", Message: "custom tool call is not pending"}},
	}
	for _, step := range steps {
		sent := b.post
		if step.outside {
			sent = func(_, body string) *httptest.ResponseRecorder { return b.postOutsideTheFile(body) }
		}
		got := readAnswer(t, sent("", step.body))
		if step.want.Status == 200 && len(got.IDs) == 1 {
			step.want.IDs = got.IDs
		}
		if step.after != nil {
			step.after(&waiting)
		}
		if facts := b.facts(lookup, fetch, approval); !reflect.DeepEqual(got, step.want) || !reflect.DeepEqual(facts, waiting) {
			t.Fatalf("%s: answered %+v and left %+v; want %+v and %+v", step.name, got, facts, step.want, waiting)
		}
	}

	var payload, inboxContent, inboxEvents string
	if err := b.admin.QueryRowContext(b.ctx, `SELECT e.payload_json, i.content_json, i.event_ids_json FROM session_events e
		JOIN session_runtime_inbox i ON i.session_id = e.session_id AND i.input_kind = 'custom_tool_result'
		WHERE e.session_id = $1 AND e.type = 'user.custom_tool_result'`, b.session).Scan(&payload, &inboxContent, &inboxEvents); err != nil {
		t.Fatal(err)
	}
	var eventID string
	if err := b.admin.QueryRowContext(b.ctx, `SELECT event_id FROM session_events WHERE session_id = $1 AND type = 'user.custom_tool_result'`, b.session).Scan(&eventID); err != nil {
		t.Fatal(err)
	}
	wantPayload := `{"content":[{"text":"found it","type":"text"}],"custom_tool_use_id":"` + lookup + `","is_error":false}`
	wantInbox := `[{"content":[{"text":"found it","type":"text"}],"custom_tool_use_id":"` + lookup + `","is_error":false}]`
	if canonicalJSON(t, payload) != wantPayload || canonicalJSON(t, inboxContent) != wantInbox || inboxEvents != `["`+eventID+`"]` {
		t.Fatalf("the answer is stored as %s with the inbox row %s naming %s; want %s, %s and [%q]", payload, inboxContent, inboxEvents, wantPayload, wantInbox, eventID)
	}

	script.ends()
	got := readAnswer(t, b.post("", eventsOf(answerTo(fetch, text, false))))
	want := answered{Status: 409, Kind: "invalid_request_error", Message: "custom tool call is not pending"}
	if facts := b.facts(lookup, fetch, approval); !reflect.DeepEqual(got, want) || !reflect.DeepEqual(facts.Calls[fetch], "cancelled") || facts.Answers != 1 || len(facts.Inbox) != 1 {
		t.Fatalf("an answer to the call its ended script closed answered %+v and left %+v; want %+v and the call still cancelled", got, facts, want)
	}

	if _, err := b.admin.ExecContext(b.ctx, `UPDATE sessions SET lifecycle_state = 'deleted' WHERE id = $1`, b.session); err != nil {
		t.Fatal(err)
	}
	if got := readAnswer(t, b.post("", eventsOf(answerTo(fetch, text, false)))); got.Status != 404 || got.Kind != "not_found_error" {
		t.Fatalf("an answer to a deleted Session answered %+v; want 404 not_found_error", got)
	}
}

func canonicalJSON(t *testing.T, raw string) string {
	t.Helper()
	var value any
	if err := json.Unmarshal([]byte(raw), &value); err != nil {
		t.Fatalf("%s is no JSON: %v", raw, err)
	}
	encoded, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return string(encoded)
}

func aPicture(t *testing.T) string {
	t.Helper()
	var picture bytes.Buffer
	if err := png.Encode(&picture, image.NewRGBA(image.Rect(0, 0, 3, 2))); err != nil {
		t.Fatal(err)
	}
	return base64.StdEncoding.EncodeToString(picture.Bytes())
}

func aOnePagePDF() string {
	var body strings.Builder
	body.WriteString("%PDF-1.4\n")
	offsets := make([]int, 4)
	for number, value := range []string{"<< /Type /Catalog /Pages 2 0 R >>", "<< /Type /Pages /Kids [3 0 R] /Count 1 >>", "<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] >>"} {
		offsets[number+1] = body.Len()
		fmt.Fprintf(&body, "%d 0 obj\n%s\nendobj\n", number+1, value)
	}
	table := body.Len()
	fmt.Fprintf(&body, "xref\n0 4\n0000000000 65535 f \n")
	for number := 1; number < 4; number++ {
		fmt.Fprintf(&body, "%010d 00000 n \n", offsets[number])
	}
	fmt.Fprintf(&body, "trailer\n<< /Size 4 /Root 1 0 R >>\nstartxref\n%d\n%%%%EOF\n", table)
	return base64.StdEncoding.EncodeToString([]byte(body.String()))
}

func TestACustomToolResultUnderAnIdempotencyKeyStoresItsPictureAndPDFOnceAndReplaysItsFirstAnswerAfterTheScriptEnded(t *testing.T) {
	t.Parallel()
	b := newCustomToolBench(t, "custom_replay")
	script := b.scriptWaitsOn(b.main, false, "render", "spare")
	render := script.uses["render"]
	picture, pdf := aPicture(t), aOnePagePDF()
	content := `[{"type":"text","text":"rendered"},` +
		`{"type":"image","source":{"type":"base64","media_type":"image/png","data":"` + picture + `"}},` +
		`{"type":"document","source":{"type":"base64","media_type":"application/pdf","data":"` + pdf + `"}},` +
		`{"type":"search_result","source":"https://example.com/a","title":"A","content":[{"type":"text","text":"the page"}],"citations":{"enabled":true}}]`
	body := eventsOf(answerTo(render, content, true))

	first := b.post("key-render", body)
	admitted := readAnswer(t, first)
	if admitted.Status != 200 || len(admitted.IDs) != 1 {
		t.Fatalf("the answer with a picture and a PDF answered %+v %s; want 200 and one event", admitted, first.Body.String())
	}
	var served struct {
		Data []struct {
			Content []json.RawMessage `json:"content"`
			IsError bool              `json:"is_error"`
		} `json:"data"`
	}
	if err := json.Unmarshal(first.Body.Bytes(), &served); err != nil || len(served.Data) != 1 {
		t.Fatalf("the answer %s: %v", first.Body.String(), err)
	}
	if got := served.Data[0].Content; len(got) != 4 || !strings.Contains(string(got[1]), picture) || !strings.Contains(string(got[2]), pdf) || !served.Data[0].IsError ||
		canonicalJSON(t, string(got[3])) != `{"citations":{"enabled":true},"content":[{"text":"the page","type":"text"}],"source":"https://example.com/a","title":"A","type":"search_result"}` {
		t.Fatalf("the answer serves %s; want the text, the picture and the PDF as sent, the search result and is_error true", first.Body.String())
	}
	stored := b.facts(render)
	if stored.Attachments != 2 || stored.Blobs != 2 || stored.Uploads != 0 || stored.Answers != 1 || stored.Receipts != 1 || len(stored.Inbox) != 1 {
		t.Fatalf("the answer left %+v; want two attachments in two blobs, no upload left over, one answer, one receipt and one inbox row", stored)
	}
	attachments := map[string]string{}
	rows, err := b.admin.QueryContext(b.ctx, `SELECT attachment_id, media_type || ' ' || size_bytes FROM session_attachments WHERE session_id = $1`, b.session)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var attachment, kind string
		if err := rows.Scan(&attachment, &kind); err != nil {
			t.Fatal(err)
		}
		attachments[kind] = attachment
	}
	_ = rows.Close()
	pictureBytes, _ := base64.StdEncoding.DecodeString(picture)
	pdfBytes, _ := base64.StdEncoding.DecodeString(pdf)
	pictureRef, pdfRef := attachments["image/png "+strconv.Itoa(len(pictureBytes))], attachments["application/pdf "+strconv.Itoa(len(pdfBytes))]
	var payload, inbox string
	if err := b.admin.QueryRowContext(b.ctx, `SELECT e.payload_json, i.content_json FROM session_events e JOIN session_runtime_inbox i ON i.session_id = e.session_id
		WHERE e.session_id = $1 AND e.type = 'user.custom_tool_result'`, b.session).Scan(&payload, &inbox); err != nil {
		t.Fatal(err)
	}
	search := `{"citations":{"enabled":true},"content":[{"text":"the page","type":"text"}],"source":"https://example.com/a","title":"A","type":"search_result"}`
	wantInbox := `[{"content":[{"text":"rendered","type":"text"},` +
		`{"attachment_ref":"` + pictureRef + `","mimeType":"image/png","size_bytes":` + strconv.Itoa(len(pictureBytes)) + `,"type":"image"},` +
		`{"attachment_ref":"` + pdfRef + `","mimeType":"application/pdf","type":"document"},` + search + `],"custom_tool_use_id":"` + render + `","is_error":true}]`
	if pictureRef == "" || pdfRef == "" || canonicalJSON(t, inbox) != wantInbox || strings.Contains(payload, picture) || strings.Contains(payload, pdf) ||
		!strings.Contains(payload, pictureRef) || !strings.Contains(payload, pdfRef) {
		t.Fatalf("the attachments %v are stored in the event %s and the inbox row %s; want the event to name them without their bytes and the inbox row\n%s", attachments, payload, inbox, wantInbox)
	}

	script.ends()
	var result string
	if err := b.admin.QueryRowContext(b.ctx, `SELECT status || ' ' || result_json FROM session_tool_calls WHERE session_id = $1 AND tool_use_event_id = $2`, b.session, render).Scan(&result); err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(result, "resolved ") || !strings.Contains(result, pictureRef) {
		t.Fatalf("the ended script left the answered call %s; want it resolved with the answer", result)
	}

	replayed := readAnswer(t, b.post("key-render", body))
	if after := b.facts(render); !reflect.DeepEqual(replayed, admitted) || !reflect.DeepEqual(after, customFacts{Calls: map[string]string{render: "resolved"}, Answers: 1,
		Inbox: []string{b.main + " custom_tool_result cancelled"}, Receipts: 1, Attachments: 2, Blobs: 2}) {
		t.Fatalf("the same answer under the same key after the script ended answered %+v and left %+v; want %+v and nothing new", replayed, after, admitted)
	}

	refusals := []struct {
		name, key, body string
		want            answered
		uploads         int
	}{
		{name: "another body under the live key", key: "key-render", body: eventsOf(answerTo(render, `[{"type":"text","text":"other"}]`, false)),
			want: answered{Status: 409, Kind: "invalid_request_error", Message: "idempotency key was used with a different request"}},
		{name: "another body with a picture under the live key", key: "key-render", body: eventsOf(answerTo(render, content, false)),
			want: answered{Status: 409, Kind: "invalid_request_error", Message: "idempotency key was used with a different request"}},
		{name: "the same body under a new key", key: "key-render-again", body: body,
			want: answered{Status: 409, Kind: "invalid_request_error", Message: "custom tool call is not pending"}, uploads: 2},
	}
	for _, refusal := range refusals {
		got := readAnswer(t, b.post(refusal.key, refusal.body))
		after := b.facts(render)
		if !reflect.DeepEqual(got, refusal.want) || after.Answers != 1 || after.Receipts != 1 || after.Attachments != 2 || after.Uploads != refusal.uploads || len(after.Inbox) != 1 {
			t.Fatalf("%s answered %+v and left %+v; want %+v, nothing new and %d uploads left over", refusal.name, got, after, refusal.want, refusal.uploads)
		}
		if _, err := b.admin.ExecContext(b.ctx, `DELETE FROM session_attachment_uploads`); err != nil {
			t.Fatal(err)
		}
	}

	if _, err := b.admin.ExecContext(b.ctx, `UPDATE session_event_idempotency_keys SET created_at = created_at - interval '25 hours' WHERE session_id = $1`, b.session); err != nil {
		t.Fatal(err)
	}
	if got := readAnswer(t, b.post("key-render", body)); !reflect.DeepEqual(got, answered{Status: 409, Kind: "invalid_request_error", Message: "custom tool call is not pending"}) {
		t.Fatalf("the same answer under an expired key answered %+v; want it taken as a new answer and refused 409", got)
	}

	if _, err := b.admin.ExecContext(b.ctx, `UPDATE session_attachments SET created_at = created_at - interval '2 hours' WHERE session_id = $1`, b.session); err != nil {
		t.Fatal(err)
	}
	for _, event := range b.list("/v1/sessions/" + b.session + "/events") {
		if string(event["type"]) != `"user.custom_tool_result"` {
			continue
		}
		var content []json.RawMessage
		if err := json.Unmarshal(event["content"], &content); err != nil || len(content) != 4 ||
			canonicalJSON(t, string(content[1])) != `{"text":"[image expired]","type":"text"}` || canonicalJSON(t, string(content[2])) != `{"text":"[document expired]","type":"text"}` {
			t.Fatalf("the answer whose attachments expired reads %s; want [image expired] and [document expired]", event["content"])
		}
	}
}

func TestAFailedWriteOfTheInboxRowLeavesNoEventNoReceiptAndTheCustomToolCallWaiting(t *testing.T) {
	t.Parallel()
	b := newCustomToolBench(t, "custom_atomic")
	script := b.scriptWaitsOn(b.main, false, "lookup")
	lookup := script.uses["lookup"]
	for _, statement := range []string{
		`CREATE OR REPLACE FUNCTION refuse_the_custom_answer() RETURNS trigger LANGUAGE plpgsql AS $$
		 BEGIN
		   IF NEW.input_kind = 'custom_tool_result' THEN RAISE EXCEPTION 'the inbox row of this answer is refused'; END IF;
		   RETURN NEW;
		 END $$`,
		`CREATE TRIGGER refuse_the_custom_answer BEFORE INSERT ON session_runtime_inbox FOR EACH ROW EXECUTE FUNCTION refuse_the_custom_answer()`,
	} {
		if _, err := b.admin.ExecContext(b.ctx, statement); err != nil {
			t.Fatalf("the fault: %v", err)
		}
	}
	body := eventsOf(answerTo(lookup, `[{"type":"image","source":{"type":"base64","media_type":"image/png","data":"`+aPicture(t)+`"}}]`, false))
	got := readAnswer(t, b.post("key-atomic", body))
	waiting := customFacts{Calls: map[string]string{lookup: "pending"}, Uploads: 1, Blobs: 1}
	if facts := b.facts(lookup); !reflect.DeepEqual(got, answered{Status: 500, Kind: "api_error", Message: "internal error"}) || !reflect.DeepEqual(facts, waiting) {
		t.Fatalf("the answer whose inbox row fails answered %+v and left %+v; want 500 internal error and %+v", got, facts, waiting)
	}
	if _, err := b.admin.ExecContext(b.ctx, `DROP TRIGGER refuse_the_custom_answer ON session_runtime_inbox`); err != nil {
		t.Fatal(err)
	}
	if got := readAnswer(t, b.post("key-atomic", body)); got.Status != 200 || len(got.IDs) != 1 {
		t.Fatalf("the same answer under the same key after the fault answered %+v; want 200", got)
	}
	if facts := b.facts(lookup); facts.Calls[lookup] != "resolving" || facts.Answers != 1 || facts.Receipts != 1 || len(facts.Inbox) != 1 || facts.Attachments != 1 {
		t.Fatalf("the answer after the fault left %+v; want the call resolving with one answer, one receipt, one inbox row and one attachment", facts)
	}
}

func TestACustomToolCallOfASubAgentAndItsAnswerAreServedOnTheThreadAndOnTheSessionWithTheirThread(t *testing.T) {
	t.Parallel()
	b := newCustomToolBench(t, "custom_mirror")
	const worker = "sthr_custom_mirror_worker"
	sessionfixture.SeedRuntimeAPIChildThread(t, b.admin, "default", b.session, b.main, worker)
	child := b.scriptWaitsOn(worker, false, "lookup")
	use := child.uses["lookup"]
	got := readAnswer(t, b.post("", eventsOf(answerTo(use, `[{"type":"text","text":"found"}]`, false))))
	if got.Status != 200 || len(got.IDs) != 1 {
		t.Fatalf("the answer to the sub-agent's call answered %+v; want 200", got)
	}
	answer := got.IDs[0]
	if facts := b.facts(use); !reflect.DeepEqual(facts.Inbox, []string{worker + " custom_tool_result queued"}) {
		t.Fatalf("the answer to the sub-agent's call is owed as %q; want one row on the sub-agent's thread", facts.Inbox)
	}
	served := func(path string) []string {
		var lines []string
		for _, event := range b.list(path) {
			var id, kind string
			_ = json.Unmarshal(event["id"], &id)
			_ = json.Unmarshal(event["type"], &kind)
			if id != use && id != answer {
				continue
			}
			keys := make([]string, 0, len(event))
			for key := range event {
				keys = append(keys, key)
			}
			sort.Strings(keys)
			line := kind + " " + strings.Join(keys, ",")
			if thread, ok := event["session_thread_id"]; ok {
				line += " on " + strings.Trim(string(thread), `"`)
			}
			lines = append(lines, line)
		}
		return lines
	}
	onTheSession := []string{
		"agent.custom_tool_use id,input,name,processed_at,session_thread_id,type on " + worker,
		"user.custom_tool_result content,custom_tool_use_id,id,is_error,processed_at,session_thread_id,type on " + worker,
	}
	onTheThread := []string{
		"agent.custom_tool_use id,input,name,processed_at,type",
		"user.custom_tool_result content,custom_tool_use_id,id,is_error,processed_at,type",
	}
	if got := served("/v1/sessions/" + b.session + "/events"); !reflect.DeepEqual(got, onTheSession) {
		t.Errorf("the Session serves\n%q\nwant\n%q", got, onTheSession)
	}
	if got := served("/v1/sessions/" + b.session + "/threads/" + worker + "/events"); !reflect.DeepEqual(got, onTheThread) {
		t.Errorf("the sub-agent's thread serves\n%q\nwant\n%q", got, onTheThread)
	}
}
