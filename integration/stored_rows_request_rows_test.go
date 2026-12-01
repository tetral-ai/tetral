package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/tetral-ai/tetral/internal/auth"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/httpapi"
	"github.com/tetral-ai/tetral/internal/queue"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/sessionevent"
	"github.com/tetral-ai/tetral/internal/sessionrpc"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	"github.com/tetral-ai/tetral/internal/workspace"
	agentruntimev1 "github.com/tetral-ai/tetral/services/agent-runtime/gen/tetral/agent_runtime/v1"
	jobrunner "github.com/tetral-ai/tetral/services/job-runner"
)

const raisedEventBodyByteCap = 70_000_000

type requestRow struct {
	inputID  string
	bytes    int
	texts    []string
	eventIDs []string
}

func (s *rowsSession) raisedLimits(maxEvents int) sessionevent.Limits {
	s.t.Helper()
	limits := sessionevent.DefaultLimits()
	limits.MaxEventsPerRequest = maxEvents
	s.api = sessionevent.NewService(sessionevent.NewPostgreSQLStore(dbconnect.NewClientForTesting(storagetest.OpenRuntimeRoleDBWithTracer(s.t, s.workloads, nil))), sessionevent.WithLimits(limits))
	return limits
}

func (s *rowsSession) postMessages(limits sessionevent.Limits, texts []string) []string {
	s.t.Helper()
	events := httpapi.NewSessionEventHandler(s.api, httpapi.WithSessionEventBodyByteCap(raisedEventBodyByteCap), httpapi.WithSessionEventLimits(limits))
	authenticator := auth.AuthenticatorFunc(func(context.Context, string) (auth.Principal, error) {
		return auth.IndependentKeyPrincipal(workspace.Workspace{ID: workspace.DefaultID, Type: "workspace", Name: "Default"}, "ak_request_rows"), nil
	})
	router := httpapi.NewRouter(httpapi.NewSessionHandler(s.sessions), "", httpapi.WithAuthenticator(authenticator), httpapi.WithSessionEventHandler(events))
	var body bytes.Buffer
	body.WriteString(`{"events":[`)
	for index, text := range texts {
		if index > 0 {
			body.WriteByte(',')
		}
		fmt.Fprintf(&body, `{"type":"user.message","content":[{"type":"text","text":%q}]}`, text)
	}
	body.WriteString(`]}`)
	bodyBytes := body.Len()
	request := httptest.NewRequest(http.MethodPost, "/v1/sessions/"+s.sessionID+"/events?beta=true", &body)
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("x-api-key", "request-rows-key")
	recorder := httptest.NewRecorder()
	router.ServeHTTP(recorder, request)
	if recorder.Code != http.StatusOK {
		s.t.Fatalf("the API answers a request of %d messages and %d bytes with %d: %.512s", len(texts), bodyBytes, recorder.Code, recorder.Body.String())
	}
	var answer struct {
		Data []struct {
			ID string `json:"id"`
		} `json:"data"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &answer); err != nil || len(answer.Data) != len(texts) {
		s.t.Fatalf("the API's answer to %d messages = %d events, %v", len(texts), len(answer.Data), err)
	}
	s.t.Logf("the API admits a request of %d messages and %d bytes", len(texts), bodyBytes)
	eventIDs := make([]string, 0, len(answer.Data))
	for _, event := range answer.Data {
		eventIDs = append(eventIDs, event.ID)
	}
	return eventIDs
}

func (s *rowsSession) rowsOfEvents(eventIDs []string) []requestRow {
	s.t.Helper()
	rows, err := s.admin.QueryContext(s.ctx, `SELECT runtime_input_id, content_json, event_ids_json FROM session_runtime_inbox
		WHERE workspace_id='default' AND session_id=$1 AND EXISTS (
		  SELECT 1 FROM jsonb_array_elements_text(event_ids_json::jsonb) e WHERE e = ANY($2::text[]))
		ORDER BY accept_order`, s.sessionID, eventIDs)
	if err != nil {
		s.t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	var out []requestRow
	for rows.Next() {
		var row requestRow
		var content, events string
		if err := rows.Scan(&row.inputID, &content, &events); err != nil {
			s.t.Fatal(err)
		}
		var items []struct {
			Content []struct {
				Text string `json:"text"`
			} `json:"content"`
		}
		if err := json.Unmarshal([]byte(content), &items); err != nil {
			s.t.Fatalf("the content of %s: %v", row.inputID, err)
		}
		for _, item := range items {
			if len(item.Content) != 1 {
				s.t.Fatalf("a message of %s holds %d blocks", row.inputID, len(item.Content))
			}
			row.texts = append(row.texts, item.Content[0].Text)
		}
		if err := json.Unmarshal([]byte(events), &row.eventIDs); err != nil {
			s.t.Fatal(err)
		}
		row.bytes = len(content)
		out = append(out, row)
	}
	if err := rows.Err(); err != nil {
		s.t.Fatal(err)
	}
	return out
}

func (s *rowsSession) requireRowsOfOneRequest(rows []requestRow, eventIDs, texts []string, wantCounts []int) {
	s.t.Helper()
	var counts, sizes []int
	var gotEvents, gotTexts []string
	offset := 0
	for index, row := range rows {
		offset += len(row.texts)
		counts = append(counts, len(row.texts))
		sizes = append(sizes, row.bytes)
		if len(row.eventIDs) != len(row.texts) {
			s.t.Fatalf("the row %s names %d events for %d messages", row.inputID, len(row.eventIDs), len(row.texts))
		}
		if len(row.texts) > 1 && !s.rowCommand(row.texts, row.eventIDs).FitsOneDelivery() {
			s.t.Fatalf("the row %s of %d messages travels in a command above one delivery", row.inputID, len(row.texts))
		}
		if index < len(rows)-1 && offset%queue.MaxRuntimeInputEventRefsPerJob != 0 {
			withNext := append(append([]string(nil), row.texts...), rows[index+1].texts[0])
			if s.rowCommand(withNext, append(append([]string(nil), row.eventIDs...), rows[index+1].eventIDs[0])).FitsOneDelivery() {
				s.t.Fatalf("the row %s ends though the next message fits its command", row.inputID)
			}
		}
		dedupe := queue.FormatRuntimeInputDedupeKey(workspace.DefaultID, s.sessionID, row.inputID)
		if jobs := s.count(`SELECT count(*) FROM queue_jobs WHERE workspace_id='default' AND kind='runtime_input' AND payload_json::jsonb->>'session_id'=$1 AND dedupe_key=$2`, dedupe); jobs != 1 {
			s.t.Fatalf("the row %s has %d runtime_input jobs; want its own", row.inputID, jobs)
		}
		gotEvents = append(gotEvents, row.eventIDs...)
		gotTexts = append(gotTexts, row.texts...)
	}
	s.t.Logf("the request of %d messages makes %d rows of %v messages and %v bytes", len(texts), len(rows), counts, sizes)
	if fmt.Sprint(counts) != fmt.Sprint(wantCounts) {
		s.t.Fatalf("the request's rows hold %v messages; want %v", counts, wantCounts)
	}
	if fmt.Sprint(gotEvents) != fmt.Sprint(eventIDs) {
		s.t.Fatal("the request's rows name its events in another order than the API admitted them")
	}
	if len(gotTexts) != len(texts) {
		s.t.Fatalf("the request's rows hold %d messages; want %d", len(gotTexts), len(texts))
	}
	for index := range texts {
		if gotTexts[index] != texts[index] {
			s.t.Fatalf("the stored message %d differs from the accepted one", index)
		}
	}
}

func (s *rowsSession) rowCommand(texts, eventIDs []string) runtimecontrol.MessageCommandShape {
	s.t.Helper()
	items := make([]json.RawMessage, 0, len(texts))
	for _, text := range texts {
		items = append(items, mustMessagePayload(s.t, text))
	}
	messages, err := runtimecontrol.MessagesCommandJSON(items)
	if err != nil {
		s.t.Fatal(err)
	}
	last := s.count(`SELECT sequence FROM session_events WHERE workspace_id='default' AND session_id=$1 AND event_id=$2`, eventIDs[len(eventIDs)-1])
	shape := runtimecontrol.WidestUnboundMessageCommand("default", s.sessionID, s.mainID, int64(last))
	shape.MessagesJSONBytes = len(messages)
	return shape
}

func mustMessagePayload(t *testing.T, text string) json.RawMessage {
	t.Helper()
	payload, err := json.Marshal(struct {
		Content []sessionevent.ContentBlock `json:"content"`
	}{Content: []sessionevent.ContentBlock{{Type: "text", Text: text}}})
	if err != nil {
		t.Fatal(err)
	}
	return payload
}

func largeTexts(count int) []string {
	texts := make([]string, 0, count)
	for index := range count {
		texts = append(texts, largeText(index))
	}
	return texts
}

type runtimeCommand struct {
	inputID string
	kind    string
	bytes   int
	texts   []string
	request proto.Message
}

type fakeRuntime struct {
	agentruntimev1.UnimplementedAgentRuntimeServiceServer
	mu             sync.Mutex
	commands       []runtimeCommand
	refuseMessages bool
	beforeAnswer   func(*agentruntimev1.AcceptInputRequest)
	gate           func(kind string)
}

func (p *fakeRuntime) record(kind string, request interface {
	proto.Message
	GetRuntimeInputId() string
}) {
	p.recordAs(kind, request.GetRuntimeInputId(), request)
}

func (p *fakeRuntime) recordAs(kind, inputID string, request proto.Message) {
	p.mu.Lock()
	p.commands = append(p.commands, runtimeCommand{inputID: inputID, kind: kind, bytes: proto.Size(request), request: request})
	gate := p.gate
	p.mu.Unlock()
	if gate != nil {
		gate(kind)
	}
}

func (p *fakeRuntime) ApplyRuntimeConfig(_ context.Context, request *agentruntimev1.ApplyRuntimeConfigRequest) (*agentruntimev1.ApplyRuntimeConfigResponse, error) {
	p.recordAs("runtime_config", "", request)
	return &agentruntimev1.ApplyRuntimeConfigResponse{Outcome: &agentruntimev1.ApplyRuntimeConfigResponse_Applied{Applied: &agentruntimev1.ApplyRuntimeConfigApplied{}}}, nil
}

func (p *fakeRuntime) CleanupSession(_ context.Context, request *agentruntimev1.CleanupSessionRequest) (*agentruntimev1.CleanupSessionResponse, error) {
	p.recordAs("cleanup", "", request)
	return &agentruntimev1.CleanupSessionResponse{Outcome: &agentruntimev1.CleanupSessionResponse_Completed{Completed: &agentruntimev1.CleanupSessionCompleted{}}}, nil
}

func (p *fakeRuntime) AcceptInput(_ context.Context, request *agentruntimev1.AcceptInputRequest) (*agentruntimev1.AcceptInputResponse, error) {
	command := runtimeCommand{inputID: request.GetRuntimeInputId(), kind: "rejection", bytes: proto.Size(request), request: request}
	if request.GetRejection() == nil {
		command.kind = "messages"
		var delivery struct {
			Messages []struct {
				Parts []struct {
					Text string `json:"text"`
				} `json:"parts"`
			} `json:"messages"`
		}
		if err := json.Unmarshal([]byte(request.GetMessagesJson()), &delivery); err != nil {
			return nil, err
		}
		for _, message := range delivery.Messages {
			for _, part := range message.Parts {
				command.texts = append(command.texts, part.Text)
			}
		}
	}
	p.mu.Lock()
	p.commands = append(p.commands, command)
	refuse := p.refuseMessages && command.kind == "messages"
	beforeAnswer, gate := p.beforeAnswer, p.gate
	p.mu.Unlock()
	if beforeAnswer != nil {
		beforeAnswer(request)
	}
	if gate != nil {
		gate(command.kind)
	}
	if refuse {
		return nil, status.Error(codes.InvalidArgument, "invalid internal request")
	}
	return &agentruntimev1.AcceptInputResponse{Outcome: &agentruntimev1.AcceptInputResponse_Accepted{Accepted: &agentruntimev1.AcceptInputAccepted{}}}, nil
}

func (p *fakeRuntime) AcceptAgentMail(_ context.Context, request *agentruntimev1.AcceptAgentMailRequest) (*agentruntimev1.AcceptAgentMailResponse, error) {
	p.record("mail", request)
	return &agentruntimev1.AcceptAgentMailResponse{Outcome: &agentruntimev1.AcceptAgentMailResponse_Accepted{Accepted: &agentruntimev1.AcceptAgentMailAccepted{}}}, nil
}

func (p *fakeRuntime) AcceptTaskNotification(_ context.Context, request *agentruntimev1.AcceptTaskNotificationRequest) (*agentruntimev1.AcceptTaskNotificationResponse, error) {
	p.record("task_notification", request)
	return &agentruntimev1.AcceptTaskNotificationResponse{Outcome: &agentruntimev1.AcceptTaskNotificationResponse_Accepted{Accepted: &agentruntimev1.AcceptTaskNotificationAccepted{}}}, nil
}

func (p *fakeRuntime) AcceptNonStartingInput(_ context.Context, request *agentruntimev1.AcceptNonStartingInputRequest) (*agentruntimev1.AcceptNonStartingInputResponse, error) {
	p.record("non_starting", request)
	return &agentruntimev1.AcceptNonStartingInputResponse{Outcome: &agentruntimev1.AcceptNonStartingInputResponse_Accepted{Accepted: &agentruntimev1.AcceptNonStartingInputAccepted{}}}, nil
}

func (p *fakeRuntime) ResolveToolConfirmation(_ context.Context, request *agentruntimev1.ResolveToolConfirmationRequest) (*agentruntimev1.ResolveToolConfirmationResponse, error) {
	p.record("tool_confirmation", request)
	return &agentruntimev1.ResolveToolConfirmationResponse{Outcome: &agentruntimev1.ResolveToolConfirmationResponse_Accepted{Accepted: &agentruntimev1.ResolveToolConfirmationAccepted{}}}, nil
}

func (p *fakeRuntime) RecoverThread(_ context.Context, request *agentruntimev1.RecoverThreadRequest) (*agentruntimev1.RecoverThreadResponse, error) {
	p.mu.Lock()
	p.commands = append(p.commands, runtimeCommand{inputID: request.GetSessionThreadId(), kind: "recovery", bytes: proto.Size(request), request: request})
	p.mu.Unlock()
	return &agentruntimev1.RecoverThreadResponse{Outcome: &agentruntimev1.RecoverThreadResponse_Accepted{Accepted: &agentruntimev1.RecoverThreadAccepted{}}}, nil
}

func (p *fakeRuntime) received() []runtimeCommand {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]runtimeCommand(nil), p.commands...)
}

func (s *rowsSession) runtimeBehindTheCommandClient() (*fakeRuntime, jobrunner.RuntimeDirectDeliverer) {
	s.t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		s.t.Fatal(err)
	}
	runtime := &fakeRuntime{}
	server := grpc.NewServer(grpc.MaxRecvMsgSize(2 * sessionrpc.MaxRuntimeCommandGRPCMessageBytes))
	agentruntimev1.RegisterAgentRuntimeServiceServer(server, runtime)
	served := make(chan struct{})
	go func() { defer close(served); _ = server.Serve(listener) }()
	client := jobrunner.NewRuntimeCommandClient(signedJobRunnerCredentials(s.t), grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			var dialer net.Dialer
			return dialer.DialContext(ctx, "tcp", listener.Addr().String())
		}))
	s.t.Cleanup(func() { _ = client.Close(); server.Stop(); <-served })
	return runtime, jobrunner.RuntimeDirectDeliverer{Store: s.runner, Sender: client}
}

func (s *rowsSession) deliver(deliverer jobrunner.RuntimeDirectDeliverer, inputID string) jobrunner.RuntimeDeliveryResult {
	s.t.Helper()
	leased := s.leaseInput(inputID)
	result, err := deliverer.DeliverRuntimeJob(s.ctx, s.runtimeJob(leased))
	if err != nil {
		s.t.Fatalf("Job Runner's delivery of %s = %+v, %v", inputID, result, err)
	}
	if !result.QueueLeaseSettled {
		s.ack(leased)
	}
	return result
}

func (s *rowsSession) rowState(inputID string) string {
	s.t.Helper()
	return s.queryString(`SELECT input_kind || ' ' || status || ' ' || COALESCE(rejection_reason_code, '-') FROM session_runtime_inbox
		WHERE workspace_id='default' AND session_id=$1 AND runtime_input_id=$2`, inputID)
}

func (s *rowsSession) contentDigest(inputID string) string {
	s.t.Helper()
	return s.queryString(`SELECT md5(content_json) FROM session_runtime_inbox WHERE workspace_id='default' AND session_id=$1 AND runtime_input_id=$2`, inputID)
}

func (s *rowsSession) loadsEveryMessageOnce(when string, inputIDs, texts []string, kinds []string, status string) {
	s.t.Helper()
	reader, ctx := s.overGRPC()
	for attempt := range 2 {
		loaded := s.loadAllThrough(ctx, reader, s.scope(s.mainID), nil)
		s.t.Logf("%s, load %d answers %v", when, attempt+1, loaded.sizes)
		if fmt.Sprint(loaded.order) != fmt.Sprint(inputIDs) {
			s.t.Fatalf("%s, load %d holds the rows %v; want %v", when, attempt+1, loaded.order, inputIDs)
		}
		if len(loaded.texts) != len(texts) {
			s.t.Fatalf("%s, load %d holds %d messages; want %d", when, attempt+1, len(loaded.texts), len(texts))
		}
		for index := range texts {
			if loaded.texts[index] != texts[index] {
				s.t.Fatalf("%s, load %d: message %d differs from the accepted one", when, attempt+1, index)
			}
		}
		for index, inputID := range inputIDs {
			want := status
			if status == "queued" {
				want = s.waitingStatus(inputID)
			}
			if loaded.kinds[inputID] != kinds[index] || loaded.statuses[inputID] != want {
				s.t.Fatalf("%s, load %d: the row %s is %s %s; want %s %s", when, attempt+1, inputID, loaded.kinds[inputID], loaded.statuses[inputID], kinds[index], want)
			}
		}
	}
}

func rowsOfFour(messages int) []int {
	var counts []int
	for ; messages > 4; messages -= 4 {
		counts = append(counts, 4)
	}
	return append(counts, messages)
}

func TestARequestOfMessagesLargerThanOneAnswerIsStoredInRowsThatLoadWholeThroughGRPCBeforeAndAfterJobRunnerDeliversEachRow(t *testing.T) {
	for _, messages := range []int{67, 68} {
		t.Run(fmt.Sprintf("%d messages of 1,000,000 bytes", messages), func(t *testing.T) {
			s := newRowsSession(t)
			s.configure()
			limits := s.raisedLimits(messages)
			texts := largeTexts(messages)
			eventIDs := s.postMessages(limits, texts)
			rows := s.rowsOfEvents(eventIDs)
			s.requireRowsOfOneRequest(rows, eventIDs, texts, rowsOfFour(messages))
			var inputIDs, kinds []string
			digests := map[string]string{}
			for _, row := range rows {
				inputIDs = append(inputIDs, row.inputID)
				kinds = append(kinds, "messages")
				digests[row.inputID] = s.contentDigest(row.inputID)
			}
			s.loadsEveryMessageOnce("before any delivery", inputIDs, texts, kinds, "queued")

			runtime, deliverer := s.runtimeBehindTheCommandClient()
			for index, row := range rows {
				result := s.deliver(deliverer, row.inputID)
				received := runtime.received()
				command := received[len(received)-1]
				state := s.rowState(row.inputID)
				if len(received) != index+1 || command.inputID != row.inputID || command.kind != "messages" || fmt.Sprint(command.texts) != fmt.Sprint(row.texts) {
					t.Fatalf("the runtime received %d commands, the last a %s command of %s; want one command of %s with its %d messages in order", len(received), command.kind, command.inputID, row.inputID, len(row.texts))
				}
				if command.bytes > sessionrpc.MaxRuntimeCommandGRPCMessageBytes || state != "messages accepted -" || result.Status != jobrunner.RuntimeDeliveryAccepted {
					t.Fatalf("the row %s: a command of %d bytes, the row %s, delivery %s; want one delivery, accepted", row.inputID, command.bytes, state, result.Status)
				}
				if digest := s.contentDigest(row.inputID); digest != digests[row.inputID] {
					t.Fatalf("the row %s changed its content at its delivery", row.inputID)
				}
			}
			s.loadsEveryMessageOnce("after each row's delivery", inputIDs, texts, kinds, "accepted")

			s.running(s.mainID, inputIDs...)
			for _, inputID := range inputIDs {
				if committed := s.commit(s.mainID, inputID); committed.GetCommitted() == nil {
					t.Fatalf("the commit of %s = %v", inputID, committed)
				}
			}
			keys, stored := s.userInputEntries(s.mainID)
			var wantKeys []string
			for _, row := range rows {
				for index := range row.texts {
					wantKeys = append(wantKeys, fmt.Sprintf("%s:%d", row.inputID, index))
				}
			}
			if fmt.Sprint(keys) != fmt.Sprint(wantKeys) || fmt.Sprint(stored) != fmt.Sprint(texts) || len(s.rejectionEntries(s.mainID)) != 0 {
				t.Fatalf("the main thread's user entries have the keys %v; want every message of every row once, in order, and no rejection", keys)
			}
		})
	}
}

func TestTheMessagesAfterThe512thOfARequestStartTheirOwnRowAndReachTheHistoryWhenJobRunnerDeliversThem(t *testing.T) {
	const large, messages = 38, 513
	s := newRowsSession(t)
	s.configure()
	limits := s.raisedLimits(messages)
	texts := largeTexts(large)
	for index := large; index < messages-1; index++ {
		texts = append(texts, fmt.Sprintf("small message %03d", index))
	}
	texts = append(texts, "last-item")
	eventIDs := s.postMessages(limits, texts)
	rows := s.rowsOfEvents(eventIDs)
	var counts []int
	rowOf := map[string]requestRow{}
	startsAfterTheWindow := false
	for _, row := range rows {
		counts = append(counts, len(row.texts))
		rowOf[row.inputID] = row
		startsAfterTheWindow = startsAfterTheWindow || row.eventIDs[0] == eventIDs[queue.MaxRuntimeInputEventRefsPerJob]
	}
	t.Logf("the request of %d messages makes %d rows of %v messages", messages, len(rows), counts)
	if !startsAfterTheWindow {
		t.Fatalf("no row of the request starts at its event %d; the rows hold %v messages", queue.MaxRuntimeInputEventRefsPerJob+1, counts)
	}

	runtime, deliverer := s.runtimeBehindTheCommandClient()
	var inputIDs []string
	for _, row := range rows {
		s.deliver(deliverer, row.inputID)
		inputIDs = append(inputIDs, row.inputID)
	}
	var kinds []string
	for _, command := range runtime.received() {
		kinds = append(kinds, fmt.Sprintf("%s %d", command.kind, command.bytes))
	}
	t.Logf("the runtime received the commands %v", kinds)
	s.running(s.mainID, inputIDs...)
	for _, inputID := range inputIDs {
		if committed := s.commit(s.mainID, inputID); committed.GetCommitted() == nil {
			t.Fatalf("the commit of %s = %v", inputID, committed)
		}
	}
	keys, stored := s.userInputEntries(s.mainID)
	var reached []string
	for index, key := range keys {
		inputID, position, found := strings.Cut(key, ":")
		row, known := rowOf[inputID]
		var at int
		if _, err := fmt.Sscan(position, &at); err != nil || !found || !known || at >= len(row.eventIDs) || row.texts[at] != stored[index] {
			t.Fatalf("the user entry %s holds %d bytes that no message of the request's rows holds there", key, len(stored[index]))
		}
		reached = append(reached, row.eventIDs[at])
	}
	if fmt.Sprint(reached) != fmt.Sprint(eventIDs) || fmt.Sprint(stored) != fmt.Sprint(texts) || len(s.rejectionEntries(s.mainID)) != 0 {
		t.Fatalf("%d events reach the history as user entries; want each of the %d messages once, in order, and no rejection", len(reached), messages)
	}
}

func (s *rowsSession) rejectionEntries(threadID string) []string {
	s.t.Helper()
	rows, err := s.admin.QueryContext(s.ctx, `SELECT m.input_key FROM session_messages m WHERE m.workspace_id='default' AND m.session_id=$1 AND m.session_thread_id=$2
		AND m.kind='assistant' AND EXISTS (SELECT 1 FROM session_message_parts p WHERE p.workspace_id=m.workspace_id AND p.message_id=m.message_id AND p.data_json::jsonb->>'text'=$3)
		ORDER BY m.sequence`, s.sessionID, threadID, runtimecontrol.RejectedInputText)
	if err != nil {
		s.t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	var keys []string
	for rows.Next() {
		var key string
		if err := rows.Scan(&key); err != nil {
			s.t.Fatal(err)
		}
		keys = append(keys, key)
	}
	if err := rows.Err(); err != nil {
		s.t.Fatal(err)
	}
	return keys
}

func TestTheRowsOfOneRequestAreCancelledCommittedAndHandedBackInTheirAcceptOrder(t *testing.T) {
	const messages = 5
	t.Run("an interrupt cancels every row of the request below it", func(t *testing.T) {
		s := newRowsSession(t)
		s.raisedLimits(messages)
		rows := s.accept(textEvents(largeTexts(messages))...)
		if len(rows) != 2 {
			t.Fatalf("the request's rows = %v; want two", rows)
		}
		accepted, queued := rows[0], rows[1]
		_, deliverer := s.runtimeBehindTheCommandClient()
		s.deliver(deliverer, accepted)
		if got := s.rowState(accepted); got != "messages accepted -" {
			t.Fatalf("the first row after its delivery = %s", got)
		}
		interrupt := s.interrupt(s.mainID)
		after := s.message("after the interrupt")

		leased := s.leaseInput(interrupt)
		if _, found, err := s.runner.ReplayRuntimeDeliveryFinalization(s.ctx, s.runtimeJob(leased)); err != nil || found {
			t.Fatalf("Job Runner's replay of the interrupt's job = %t, %v", found, err)
		}
		if got := s.inputRows(queued, accepted); got != "[cancelled run=false job=cancelled][accepted run=false job=acknowledged]" {
			t.Fatalf("the rows after the Queue's cancellation = %s", got)
		}
		s.prepareInterrupt(leased)
		committed, err := s.bridge.CommitInputs(s.ctx, commitInterruptRequest(s, interrupt, interruptLease(leased)))
		if err != nil || committed.GetCommitted() == nil {
			t.Fatalf("the interrupt's commit = %v, %v", committed, err)
		}
		if got := s.mailbox(accepted); got != "cancelled" {
			t.Fatalf("the accepted row after the commit = %s; want cancelled", got)
		}
		if listed := committed.GetCommitted().GetInterrupt().GetCancelledRuntimeInputIds(); fmt.Sprint(listed) != fmt.Sprint([]string{accepted, queued}) {
			t.Fatalf("the commit's answer lists %v; want %s and %s", listed, accepted, queued)
		}
		if got := s.mailbox(after); got != "queued" {
			t.Fatalf("the message after the interrupt = %s; want it unchanged", got)
		}
	})

	t.Run("the commits give each row's messages with their keys", func(t *testing.T) {
		s := newRowsSession(t)
		s.configure()
		s.raisedLimits(messages)
		texts := largeTexts(messages)
		rows := s.accept(textEvents(texts)...)
		if len(rows) != 2 {
			t.Fatalf("the request's rows = %v; want two", rows)
		}
		for _, row := range rows {
			s.overwriteEvents(row, `{"type":"user.message","content":[{"type":"text","text":"overwritten"}]}`)
		}
		runtime, deliverer := s.runtimeBehindTheCommandClient()
		for _, row := range rows {
			s.deliver(deliverer, row)
		}
		received := runtime.received()
		if len(received) != 2 || received[0].kind != "messages" || received[1].kind != "messages" ||
			fmt.Sprint(received[0].texts) != fmt.Sprint(texts[:4]) || fmt.Sprint(received[1].texts) != fmt.Sprint(texts[4:]) {
			t.Fatalf("the runtime received %d commands; want each row's messages, in order, as stored", len(received))
		}
		s.running(s.mainID, rows...)
		for _, row := range rows {
			if committed := s.commit(s.mainID, row); committed.GetCommitted() == nil {
				t.Fatalf("the commit of %s = %v", row, committed)
			}
		}
		if committed := s.commit(s.mainID, rows[1]); committed.GetCommitted() == nil {
			t.Fatalf("the repeated commit of %s = %v", rows[1], committed)
		}
		keys, stored := s.userInputEntries(s.mainID)
		wantKeys := []string{rows[0] + ":0", rows[0] + ":1", rows[0] + ":2", rows[0] + ":3", rows[1] + ":0"}
		if fmt.Sprint(keys) != fmt.Sprint(wantKeys) || fmt.Sprint(stored) != fmt.Sprint(texts) {
			t.Fatalf("the main thread's user entries have the keys %v; want %v with the accepted texts", keys, wantKeys)
		}
	})

	t.Run("a runtime loss hands every row of the request back in its accept order", func(t *testing.T) {
		s := newRowsSession(t)
		s.raisedLimits(messages)
		rows := s.accept(textEvents(largeTexts(messages))...)
		if len(rows) != 2 {
			t.Fatalf("the request's rows = %v; want two", rows)
		}
		_, deliverer := s.runtimeBehindTheCommandClient()
		for _, row := range rows {
			s.deliver(deliverer, row)
		}
		if got := s.rowState(rows[0]) + " / " + s.rowState(rows[1]); got != "messages accepted - / messages accepted -" {
			t.Fatalf("the rows after their deliveries = %s", got)
		}
		s.repairTheRuntime()
		if got := s.inputRows(rows...); got != "[queued run=false job=acknowledged,pending][queued run=false job=acknowledged,pending]" {
			t.Fatalf("the rows after the hand-back = %s", got)
		}
		order := s.queryString(`SELECT string_agg(inbox.runtime_input_id, ',' ORDER BY job.queue_partition_sequence)
			FROM session_runtime_inbox inbox JOIN queue_jobs job ON job.workspace_id=inbox.workspace_id AND job.status='pending'
			 AND job.dedupe_key='runtime_input:' || inbox.workspace_id || ':' || inbox.session_id || ':' || inbox.runtime_input_id
			WHERE inbox.workspace_id='default' AND inbox.session_id=$1`)
		if order != strings.Join(rows, ",") {
			t.Fatalf("the jobs of the handed-back rows in Queue order = %s; want %s", order, strings.Join(rows, ","))
		}
	})
}

func textEvents(texts []string) []sessionevent.IncomingEvent {
	events := make([]sessionevent.IncomingEvent, 0, len(texts))
	for _, text := range texts {
		events = append(events, sessionevent.IncomingEvent{Type: sessionevent.EventTypeUserMessage, Content: []sessionevent.ContentBlock{{Type: "text", Text: text}}})
	}
	return events
}

func (s *rowsSession) userInputEntries(threadID string) (keys, texts []string) {
	s.t.Helper()
	rows, err := s.admin.QueryContext(s.ctx, `SELECT m.input_key, COALESCE((SELECT string_agg(p.data_json::jsonb->>'text', '' ORDER BY p.part_index)
		FROM session_message_parts p WHERE p.workspace_id = m.workspace_id AND p.message_id = m.message_id), '')
		FROM session_messages m WHERE m.workspace_id='default' AND m.session_id=$1 AND m.session_thread_id=$2 AND m.kind='user' ORDER BY m.sequence`, s.sessionID, threadID)
	if err != nil {
		s.t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var key, text string
		if err := rows.Scan(&key, &text); err != nil {
			s.t.Fatal(err)
		}
		keys = append(keys, key)
		texts = append(texts, text)
	}
	if err := rows.Err(); err != nil {
		s.t.Fatal(err)
	}
	return keys, texts
}
