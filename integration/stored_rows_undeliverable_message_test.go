package integration

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"github.com/tetral-ai/tetral/integration/enginetest"
	"github.com/tetral-ai/tetral/internal/auth"
	internaleventstream "github.com/tetral-ai/tetral/internal/eventstream"
	"github.com/tetral-ai/tetral/internal/httpapi"
	"github.com/tetral-ai/tetral/internal/queue"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/sessionevent"
	"github.com/tetral-ai/tetral/internal/sessionrpc"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/sessionfixture"
	"github.com/tetral-ai/tetral/internal/testvector"
	"github.com/tetral-ai/tetral/internal/workspace"
	agentruntimev1 "github.com/tetral-ai/tetral/services/agent-runtime/gen/tetral/agent_runtime/v1"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
	jobrunner "github.com/tetral-ai/tetral/services/job-runner"
)

const runtimeInputIDBytes = len("rin_0123456789abcdef")

type replayInput struct {
	Role           string `json:"role"`
	RuntimeInputID string `json:"runtime_input_id"`
}

type replayLoad struct {
	Context json.RawMessage   `json:"context"`
	Pages   []json.RawMessage `json:"pages,omitempty"`
}

type replayStep struct {
	Command     json.RawMessage `json:"command,omitempty"`
	Loads       []replayLoad    `json:"loads,omitempty"`
	Undelivered string          `json:"undelivered,omitempty"`
}

type replayVector struct {
	Inputs []replayInput `json:"inputs"`
	Steps  []replayStep  `json:"steps"`
}

type recordedLoad struct {
	context *bridgev1.LoadContextResponse
	pages   []*bridgev1.ReadInputContentResponse
}

type replayRecorder struct {
	s       *rowsSession
	mu      sync.Mutex
	loaded  map[string]bool
	loads   []recordedLoad
	vector  replayVector
	runtime *fakeRuntime
	sender  jobrunner.RuntimeDirectDeliverer
}

func (s *rowsSession) recordReplay() *replayRecorder {
	s.t.Helper()
	runtime, sender := s.runtimeBehindTheCommandClient()
	r := &replayRecorder{s: s, loaded: map[string]bool{}, runtime: runtime, sender: sender}
	runtime.beforeAnswer = r.loadOnFirstCommand
	return r
}

func (r *replayRecorder) loadOnFirstCommand(request *agentruntimev1.AcceptInputRequest) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.loaded[request.GetTargetRuntimeId()] {
		return
	}
	r.loaded[request.GetTargetRuntimeId()] = true
	r.loads = append(r.loads, r.s.loadWhole(sessionfixture.BridgeAPIScope(request.GetSessionId(), request.GetSessionThreadId(), request.GetBindingId(), request.GetBindingGeneration(), request.GetTargetRuntimeId())))
}

func (s *rowsSession) loadWhole(scope *bridgev1.RuntimeScope) recordedLoad {
	s.t.Helper()
	loaded, err := s.bridge.LoadContext(s.ctx, &bridgev1.LoadContextRequest{Scope: scope})
	if err != nil {
		s.t.Errorf("the load of %s: %v", scope.GetSessionThreadId(), err)
		return recordedLoad{}
	}
	out := recordedLoad{context: loaded}
	for continuation := loaded.GetContinuation(); continuation != ""; {
		page, err := s.bridge.ReadInputContent(s.ctx, &bridgev1.ReadInputContentRequest{Scope: scope, Continuation: continuation})
		if err != nil {
			s.t.Errorf("the content read of %s: %v", scope.GetSessionThreadId(), err)
			return out
		}
		out.pages = append(out.pages, page)
		continuation = page.GetPage().GetContinuation()
	}
	return out
}

func (l recordedLoad) rows() map[string]string {
	rows := map[string]string{}
	for _, input := range l.context.GetInputs() {
		rows[input.GetRuntimeInputId()] = input.GetStatus()
	}
	return rows
}

func (r *replayRecorder) name(role, inputID string) {
	r.vector.Inputs = append(r.vector.Inputs, replayInput{Role: role, RuntimeInputID: inputID})
}

func (r *replayRecorder) deliver(leased *queue.Job) (jobrunner.RuntimeDeliveryResult, *agentruntimev1.AcceptInputRequest) {
	r.s.t.Helper()
	before := len(r.runtime.received())
	r.mu.Lock()
	loadsBefore := len(r.loads)
	r.mu.Unlock()
	job := r.s.runtimeJob(leased)
	result, err := r.sender.DeliverRuntimeJob(r.s.ctx, job)
	if err != nil {
		r.s.t.Fatalf("Job Runner's delivery of %s = %+v, %v", job.RuntimeInputID, result, err)
	}
	if !result.QueueLeaseSettled {
		r.s.ack(leased)
	}
	received := r.runtime.received()[before:]
	r.mu.Lock()
	loads := r.loads[loadsBefore:]
	r.mu.Unlock()
	if len(received) == 0 {
		if len(loads) > 0 {
			r.s.t.Fatalf("the stand-in loaded during a delivery of %s that sent no command", job.RuntimeInputID)
		}
		return result, nil
	}
	request, ok := received[0].request.(*agentruntimev1.AcceptInputRequest)
	if len(received) != 1 || !ok {
		r.s.t.Fatalf("the delivery of %s sent %d commands; want one AcceptInput", job.RuntimeInputID, len(received))
	}
	step := replayStep{Command: vectorJSON(r.s.t, request)}
	for _, load := range loads {
		recorded := replayLoad{Context: vectorJSON(r.s.t, load.context)}
		for _, page := range load.pages {
			recorded.Pages = append(recorded.Pages, vectorJSON(r.s.t, page))
		}
		step.Loads = append(step.Loads, recorded)
	}
	r.vector.Steps = append(r.vector.Steps, step)
	return result, request
}

func (r *replayRecorder) lastLoad() recordedLoad {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.loads) == 0 {
		r.s.t.Fatal("the stand-in made no load")
	}
	return r.loads[len(r.loads)-1]
}

func (r *replayRecorder) pin(name string) {
	r.s.t.Helper()
	encoded, err := json.Marshal(r.vector)
	if err != nil {
		r.s.t.Fatal(err)
	}
	stable := numberTimes(stableContinuations(encoded))
	testvector.PinJSON(r.s.t, "services/agent-runtime/testdata/queued-input/"+name+".json", stable)
}

var (
	anyTime         = regexp.MustCompile(`\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d+)?Z`)
	anyContinuation = regexp.MustCompile(`"continuation":"[^"]+"`)
)

func numberTimes(value []byte) []byte {
	times := map[string]string{}
	return anyTime.ReplaceAllFunc(value, func(found []byte) []byte {
		if _, ok := times[string(found)]; !ok {
			times[string(found)] = fmt.Sprintf("2026-01-01T00:00:%02dZ", len(times)+1)
		}
		return []byte(times[string(found)])
	})
}

func stableContinuations(value []byte) []byte {
	count := 0
	return anyContinuation.ReplaceAllFunc(value, func([]byte) []byte {
		count++
		return []byte(fmt.Sprintf(`"continuation":"continuation-%d"`, count))
	})
}

func vectorJSON(t *testing.T, message proto.Message) json.RawMessage {
	t.Helper()
	if loaded, ok := message.(*bridgev1.LoadContextResponse); ok {
		loaded = proto.Clone(loaded).(*bridgev1.LoadContextResponse)
		loaded.RuntimeBindingToken = ""
		message = loaded
	}
	encoded, err := protojson.MarshalOptions{UseProtoNames: true}.Marshal(message)
	if err != nil {
		t.Fatal(err)
	}
	decoder := json.NewDecoder(bytes.NewReader(encoded))
	decoder.UseNumber()
	var tree any
	if err := decoder.Decode(&tree); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	encoder := json.NewEncoder(&out)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(fillRuns(tree)); err != nil {
		t.Fatal(err)
	}
	return bytes.TrimSpace(out.Bytes())
}

const (
	longVectorString = 4096
	longestFillUnit  = 64
	shortestFill     = 256
)

func fillRuns(value any) any {
	switch typed := value.(type) {
	case map[string]any:
		for key, field := range typed {
			typed[key] = fillRuns(field)
		}
		return typed
	case []any:
		for index, item := range typed {
			typed[index] = fillRuns(item)
		}
		return typed
	case string:
		if len(typed) <= longVectorString {
			return typed
		}
		digest := sha256.Sum256([]byte(typed))
		return map[string]any{"bytes": len(typed), "sha256": hex.EncodeToString(digest[:]), "runs": repeatedRuns(typed)}
	default:
		return value
	}
}

func repeatedRuns(text string) []any {
	var runs []any
	literal := 0
	for at := 0; at < len(text); {
		unit, count := 0, 0
		for period := 1; period <= longestFillUnit && at+2*period <= len(text); period++ {
			end := at + period
			for end < len(text) && text[end] == text[end-period] {
				end++
			}
			if repeats := (end - at) / period; repeats*period >= shortestFill && repeats*period > unit*count {
				unit, count = period, repeats
			}
		}
		if unit == 0 {
			at++
			continue
		}
		if literal < at {
			runs = append(runs, text[literal:at])
		}
		runs = append(runs, map[string]any{"repeat": text[at : at+unit], "count": count})
		at += unit * count
		literal = at
	}
	if literal < len(text) {
		runs = append(runs, text[literal:])
	}
	return runs
}

type message struct {
	text  string
	empty int
}

func (m message) body() []byte {
	var body bytes.Buffer
	body.WriteString(`{"type":"user.message","content":[`)
	encoded, _ := json.Marshal(m.text)
	fmt.Fprintf(&body, `{"type":"text","text":%s}`, encoded)
	for range m.empty {
		body.WriteString(`,{"type":"text","text":""}`)
	}
	body.WriteString(`]}`)
	return body.Bytes()
}

func (m message) payload(t *testing.T) json.RawMessage {
	t.Helper()
	blocks := []sessionevent.ContentBlock{{Type: "text", Text: m.text}}
	for range m.empty {
		blocks = append(blocks, sessionevent.ContentBlock{Type: "text"})
	}
	payload, err := json.Marshal(struct {
		Content []sessionevent.ContentBlock `json:"content"`
	}{Content: blocks})
	if err != nil {
		t.Fatal(err)
	}
	return payload
}

func texts(messages ...message) []string {
	out := make([]string, 0, len(messages))
	for _, m := range messages {
		out = append(out, m.text)
	}
	return out
}

type publicAPI struct {
	s       *rowsSession
	handler http.Handler
	answers []string
}

func (s *rowsSession) publicAPI() *publicAPI {
	s.t.Helper()
	authenticator := auth.AuthenticatorFunc(func(context.Context, string) (auth.Principal, error) {
		return auth.IndependentKeyPrincipal(workspace.Workspace{ID: workspace.DefaultID, Type: "workspace", Name: "Default"}, "ak_undeliverable"), nil
	})
	router := httpapi.NewRouter(httpapi.NewSessionHandler(s.sessions), "", httpapi.WithAuthenticator(authenticator),
		httpapi.WithSessionEventHandler(httpapi.NewSessionEventHandler(s.api)),
		httpapi.WithSessionEventListHandler(internaleventstream.NewListHandler(s.streamReader())))
	return &publicAPI{s: s, handler: enginetest.NewDeveloper(s.t).Handler(router)}
}

func (a *publicAPI) send(method, path string, body []byte) []byte {
	a.s.t.Helper()
	code, answer := a.do(method, path, body)
	if code != http.StatusOK {
		a.s.t.Fatalf("%s %s = %d: %.512s", method, path, code, answer)
	}
	return answer
}

func (a *publicAPI) do(method, path string, body []byte) (int, []byte) {
	a.s.t.Helper()
	separator := "?"
	if strings.Contains(path, "?") {
		separator = "&"
	}
	request := httptest.NewRequest(method, path+separator+"beta=true", bytes.NewReader(body))
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("x-api-key", "undeliverable-key")
	recorder := httptest.NewRecorder()
	a.handler.ServeHTTP(recorder, request)
	a.answers = append(a.answers, recorder.Body.String())
	return recorder.Code, recorder.Body.Bytes()
}

func (a *publicAPI) post(messages ...message) (eventIDs, inputIDs []string) {
	a.s.t.Helper()
	var body bytes.Buffer
	body.WriteString(`{"events":[`)
	for index, m := range messages {
		if index > 0 {
			body.WriteByte(',')
		}
		body.Write(m.body())
	}
	body.WriteString(`]}`)
	var answer struct {
		Data []struct {
			ID string `json:"id"`
		} `json:"data"`
	}
	if err := json.Unmarshal(a.send(http.MethodPost, "/v1/sessions/"+a.s.sessionID+"/events", body.Bytes()), &answer); err != nil || len(answer.Data) != len(messages) {
		a.s.t.Fatalf("the API's answer to %d messages = %d events, %v", len(messages), len(answer.Data), err)
	}
	for _, event := range answer.Data {
		eventIDs = append(eventIDs, event.ID)
	}
	rows, err := a.s.admin.QueryContext(a.s.ctx, `SELECT runtime_input_id FROM session_runtime_inbox
		WHERE workspace_id='default' AND session_id=$1 AND EXISTS (
		  SELECT 1 FROM jsonb_array_elements_text(event_ids_json::jsonb) e WHERE e = ANY($2::text[]))
		ORDER BY accept_order`, a.s.sessionID, eventIDs)
	if err != nil {
		a.s.t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var inputID string
		if err := rows.Scan(&inputID); err != nil {
			a.s.t.Fatal(err)
		}
		inputIDs = append(inputIDs, inputID)
	}
	if err := rows.Err(); err != nil {
		a.s.t.Fatal(err)
	}
	return eventIDs, inputIDs
}

func (s *rowsSession) rowEvents(inputID string) string {
	s.t.Helper()
	return s.queryString(`SELECT event_ids_json FROM session_runtime_inbox WHERE workspace_id='default' AND session_id=$1 AND runtime_input_id=$2`, inputID)
}

type listedMessage struct {
	ID             string  `json:"id"`
	Type           string  `json:"type"`
	ToolUseID      string  `json:"tool_use_id"`
	DenyMessage    *string `json:"deny_message"`
	ProcessedAt    *string `json:"processed_at"`
	DeliveryStatus *string `json:"delivery_status"`
	Content        []struct {
		Text string `json:"text"`
	} `json:"content"`
}

func (a *publicAPI) list() map[string]listedMessage {
	a.s.t.Helper()
	out := map[string]listedMessage{}
	for page := ""; ; {
		path := "/v1/sessions/" + a.s.sessionID + "/events?limit=100"
		if page != "" {
			path += "&page=" + page
		}
		var answer struct {
			Data     []listedMessage `json:"data"`
			NextPage *string         `json:"next_page"`
		}
		if err := json.Unmarshal(a.send(http.MethodGet, path, nil), &answer); err != nil {
			a.s.t.Fatal(err)
		}
		for _, event := range answer.Data {
			out[event.ID] = event
		}
		if answer.NextPage == nil || *answer.NextPage == "" {
			return out
		}
		page = *answer.NextPage
	}
}

func (a *publicAPI) requireNoInternalFact(frames []servedFrame) {
	a.s.t.Helper()
	texts := append([]string(nil), a.answers...)
	for _, frame := range frames {
		texts = append(texts, frame.raw)
	}
	for _, text := range texts {
		for _, internal := range []string{"4194304", "4,194,304", "payload_too_large", "dead_lettered", "runtime_command", "PAYLOAD_TOO_LARGE"} {
			if strings.Contains(text, internal) {
				a.s.t.Fatalf("a public answer or event holds %q", internal)
			}
		}
	}
}

func framesThrough(t *testing.T, frames <-chan servedFrame, last func(servedFrame) bool) []servedFrame {
	t.Helper()
	var out []servedFrame
	deadline := time.After(time.Minute)
	for {
		select {
		case frame, open := <-frames:
			if !open {
				t.Fatal("the stream closed")
			}
			out = append(out, frame)
			if last(frame) {
				return out
			}
		case <-deadline:
			t.Fatalf("the stream served %d frames and not the one awaited", len(out))
		}
	}
}

func processedFrameOf(eventID string) func(servedFrame) bool {
	return func(frame servedFrame) bool { return frame.ID == eventID && frame.ProcessedAt != nil }
}

func (s *rowsSession) commandSizedMessage(letter byte, target int) message {
	s.t.Helper()
	messagesBytes := func(m message) int {
		messages, err := runtimecontrol.MessagesCommandJSON([]json.RawMessage{m.payload(s.t)})
		if err != nil {
			s.t.Fatal(err)
		}
		return len(messages)
	}
	shape := runtimecontrol.MessageCommandShape{
		WorkspaceIDBytes: len(workspace.DefaultID), SessionIDBytes: len(s.sessionID), SessionThreadIDBytes: len(s.mainID),
		BindingIDBytes: len("bind_0123456789abcdef"), BindingGeneration: 1, TargetRuntimeIDBytes: len(s.nextRuntime),
		RuntimeProcessIDBytes: len("process_" + s.nextRuntime), RuntimeInputIDBytes: runtimeInputIDBytes, InputOrder: 1,
	}
	bare := messagesBytes(message{})
	perBlock := messagesBytes(message{empty: 1}) - bare
	shape.MessagesJSONBytes = bare
	envelope := shape.EncodedBytes() - bare
	m := message{empty: (target - envelope - bare - 900_000) / perBlock}
	base := messagesBytes(m)
	size := func(n int) int {
		shape.MessagesJSONBytes = base + n
		return shape.EncodedBytes()
	}
	n := target - size(0)
	for size(n) > target {
		n--
	}
	for size(n) < target {
		n++
	}
	m.text = strings.Repeat(string(letter), n)
	if shape.MessagesJSONBytes = messagesBytes(m); size(n) != target || shape.EncodedBytes() != target || n > sessionevent.EventTextByteLimit {
		s.t.Fatalf("no message of %d empty blocks gives a command of %d bytes", m.empty, target)
	}
	return m
}

func (s *rowsSession) requireEndedForItsSize(inputID, digest string) {
	s.t.Helper()
	if state := s.rowState(inputID); state != "messages dead_lettered runtime_command_payload_too_large" {
		s.t.Fatalf("B's row = %s; want it ended for the size of its command", state)
	}
	if rows := s.inputRows(inputID); rows != "[dead_lettered run=false job=acknowledged]" {
		s.t.Fatalf("B's row and job = %s; want the job settled", rows)
	}
	if s.contentDigest(inputID) != digest {
		s.t.Fatal("B's row changed its content at its end")
	}
	if errors := s.count(`SELECT count(*) FROM session_events WHERE workspace_id='default' AND session_id=$1 AND type='session.error'`); errors != 0 {
		s.t.Fatalf("the Session holds %d session.error events", errors)
	}
	if entries := s.count(`SELECT count(*) FROM session_messages WHERE workspace_id='default' AND session_id=$1 AND input_key LIKE $2`, inputID+"%"); entries != 0 {
		s.t.Fatalf("the history holds %d entries for B", entries)
	}
	if rejected := s.rejectionEntries(s.mainID); len(rejected) != 0 {
		s.t.Fatalf("the history holds rejection entries %v", rejected)
	}
}

func (s *rowsSession) runAndIdle(inputIDs ...string) {
	s.t.Helper()
	run := s.running(s.mainID, inputIDs...)
	for _, inputID := range inputIDs {
		if committed := s.commit(s.mainID, inputID); committed.GetCommitted() == nil {
			s.t.Fatalf("the commit of %s = %v", inputID, committed)
		}
	}
	if idle := s.idle(s.mainID, run, "end_turn"); idle.GetCommitted() == nil {
		s.t.Fatalf("the idle of %s = %v", run, idle)
	}
}

func (s *rowsSession) requireHistory(texts ...string) {
	s.t.Helper()
	if _, stored := s.userInputEntries(s.mainID); fmt.Sprint(stored) != fmt.Sprint(texts) {
		lengths := make([]int, 0, len(stored))
		for _, text := range stored {
			lengths = append(lengths, len(text))
		}
		s.t.Fatalf("the history holds user entries of %v bytes; want the %d messages once, in order", lengths, len(texts))
	}
}

func requireFieldOnlyOn(t *testing.T, listed map[string]listedMessage, undelivered string, eventIDs ...string) {
	t.Helper()
	for _, eventID := range eventIDs {
		event, ok := listed[eventID]
		if !ok {
			t.Fatalf("the list holds no event %s", eventID)
		}
		if (event.DeliveryStatus != nil) != (eventID == undelivered) || (event.DeliveryStatus != nil && *event.DeliveryStatus != "undelivered") {
			t.Fatalf("the listed event %s carries delivery_status %v", eventID, event.DeliveryStatus)
		}
	}
}

func TestAMessageWhoseCommandCannotFitOneDeliveryEndsUndeliveredAndTheMessagesAroundItArriveInOrder(t *testing.T) {
	limit := sessionrpc.MaxRuntimeCommandGRPCMessageBytes

	t.Run("in memory", func(t *testing.T) {
		s := newRowsSession(t)
		frames := subscribeToSessionStream(t, s)
		api := s.publicAPI()
		replay := s.recordReplay()

		five := []message{{text: strings.Repeat("a", 1_000_000)}, {text: strings.Repeat("b", 1_000_000)}, {text: strings.Repeat("c", 1_000_000)}, {text: strings.Repeat("d", 1_000_000)}, {text: strings.Repeat("e", 1_000_000)}}
		fiveEvents, fiveRows := api.post(five...)
		s.requireRowsOfOneRequest(s.rowsOfEvents(fiveEvents), fiveEvents, texts(five...), []int{4, 1})
		for index, inputID := range fiveRows {
			replay.name(fmt.Sprintf("five-%d", index+1), inputID)
			if result, request := replay.deliver(s.leaseInput(inputID)); request == nil || proto.Size(request) > limit || result.Status != jobrunner.RuntimeDeliveryAccepted {
				t.Fatalf("the delivery of the row %s = %s; want one command within one delivery", inputID, result.Status)
			}
		}
		s.runAndIdle(fiveRows...)
		s.requireHistory(texts(five...)...)

		large := message{text: strings.Repeat("l", 900_000), empty: 60_000}
		largeEvents, largeRows := api.post(large)
		replay.name("large", largeRows[0])
		if _, request := replay.deliver(s.leaseInput(largeRows[0])); request == nil || len(request.GetMessagesJson()) <= 2_097_152 || proto.Size(request) > limit {
			t.Fatalf("the large message's delivery sent %v; want one command whose messages exceed 2,097,152 bytes within one delivery", request != nil)
		}
		s.runAndIdle(largeRows[0])
		s.requireHistory(texts(append(five, large)...)...)
		if keys, _ := s.userInputEntries(s.mainID); keys[len(keys)-1] != largeRows[0]+":0" || s.rowEvents(largeRows[0]) != fmt.Sprintf(`[%q]`, largeEvents[0]) {
			t.Fatalf("the large message stands in the history under %s; want its row %s of its event", keys[len(keys)-1], largeRows[0])
		}

		b := s.commandSizedMessage('B', limit+1)
		events, rows := api.post(message{text: "message A"}, b, message{text: "message C"})
		if len(rows) != 3 || s.rowEvents(rows[1]) != fmt.Sprintf(`[%q]`, events[1]) {
			t.Fatalf("the request of A, B and C makes the rows %v; want three, B's its own", rows)
		}
		replay.name("A", rows[0])
		replay.name("B", rows[1])
		replay.name("C", rows[2])
		digest := s.contentDigest(rows[1])
		seenB := framesThrough(t, frames, func(frame servedFrame) bool { return frame.ID == events[1] })
		replay.deliver(s.leaseInput(rows[0]))
		if _, request := replay.deliver(s.leaseInput(rows[1])); request != nil {
			t.Fatal("a command for B reached the Runtime")
		}
		replay.vector.Steps = append(replay.vector.Steps, replayStep{Undelivered: rows[1]})
		s.requireEndedForItsSize(rows[1], digest)
		replay.deliver(s.leaseInput(rows[2]))
		s.runAndIdle(rows[0], rows[2])
		s.requireHistory(append(texts(append(five, large)...), "message A", "message C")...)

		served := append(seenB, framesThrough(t, frames, processedFrameOf(events[2]))...)
		listed := api.list()
		requireFieldOnlyOn(t, listed, events[1], append(append(append([]string(nil), fiveEvents...), largeEvents...), events...)...)
		requireListedContent(t, listed, events[1], b)
		requireUndeliveredFrames(t, served, events[1], b, append(append(append([]string(nil), fiveEvents...), largeEvents...), events[0], events[2])...)
		api.requireNoInternalFact(served)
		replay.pin("in-memory")
	})

	t.Run("held, one byte over", func(t *testing.T) {
		s := newRowsSession(t)
		frames := subscribeToSessionStream(t, s)
		api := s.publicAPI()
		replay := s.recordReplay()
		b := s.commandSizedMessage('B', limit+1)
		events, rows := api.post(message{text: "message A"}, b, message{text: "message C"})
		if len(rows) != 3 || s.rowEvents(rows[1]) != fmt.Sprintf(`[%q]`, events[1]) {
			t.Fatalf("the request of A, B and C makes the rows %v; want three, B's its own", rows)
		}
		replay.name("A", rows[0])
		replay.name("B", rows[1])
		replay.name("C", rows[2])
		digest := s.contentDigest(rows[1])
		seenB := framesThrough(t, frames, func(frame servedFrame) bool { return frame.ID == events[1] })

		replay.deliver(s.leaseInput(rows[0]))
		if loaded := replay.lastLoad().rows(); fmt.Sprint(loaded) != fmt.Sprint(map[string]string{rows[0]: "delivering", rows[1]: "queued", rows[2]: "queued"}) {
			t.Fatalf("the load during A's delivery holds the rows %v; want A delivering, B and C queued", loaded)
		}
		heldB := s.leaseInput(rows[1])
		if listed := api.list(); listed[events[1]].DeliveryStatus != nil || listed[events[1]].ProcessedAt != nil {
			t.Fatal("B's event carries a delivery status or a processing time before the end of its delivery")
		}
		if state := s.rowState(rows[2]); state != "messages queued -" {
			t.Fatalf("C while B's delivery is held = %s; want queued", state)
		}

		if result, request := replay.deliver(heldB); request != nil || !result.QueueLeaseSettled {
			t.Fatalf("the release of B's delivery = %+v, a command %t; want the job settled with no command", result, request != nil)
		}
		replay.vector.Steps = append(replay.vector.Steps, replayStep{Undelivered: rows[1]})
		s.requireEndedForItsSize(rows[1], digest)
		revision := s.count(`SELECT revision FROM session_events WHERE workspace_id='default' AND session_id=$1 AND event_id=$2`, events[1])
		changes := s.count(`SELECT count(*) FROM session_event_stream_changes WHERE workspace_id='default' AND session_id=$1 AND event_id=$2`, events[1])

		if _, err := replay.sender.DeliverRuntimeJob(s.ctx, s.runtimeJob(heldB)); err != nil {
			t.Fatalf("the repeat of B's delivery: %v", err)
		}
		if len(replay.runtime.received()) != 1 {
			t.Fatal("the repeat of B's delivery sent a command")
		}
		s.requireEndedForItsSize(rows[1], digest)
		if s.count(`SELECT revision FROM session_events WHERE workspace_id='default' AND session_id=$1 AND event_id=$2`, events[1]) != revision ||
			s.count(`SELECT count(*) FROM session_event_stream_changes WHERE workspace_id='default' AND session_id=$1 AND event_id=$2`, events[1]) != changes {
			t.Fatal("the repeat of B's delivery changed B's event")
		}
		if loaded := s.loadWhole(s.scope(s.mainID)).rows(); loaded[rows[1]] != "" {
			t.Fatalf("a load after the end of B's delivery holds B's row as %s", loaded[rows[1]])
		}

		replay.deliver(s.leaseInput(rows[2]))
		if state := s.rowState(rows[2]); state != "messages accepted -" {
			t.Fatalf("C after the end of B = %s; want accepted", state)
		}
		s.runAndIdle(rows[0], rows[2])
		s.requireHistory("message A", "message C")

		s.release()
		s.startNewRuntime()
		laterEvents, later := api.post(message{text: "message after the new binding"})
		replay.name("D", later[0])
		replay.deliver(s.leaseInput(later[0]))
		load := replay.lastLoad()
		if load.context.GetThread() == nil || load.rows()[rows[1]] != "" || load.rows()[later[0]] != "delivering" {
			t.Fatalf("the load under the new binding holds the rows %v; want D delivering and nothing of B", load.rows())
		}
		for _, entry := range load.context.GetEntries() {
			if strings.HasPrefix(entry.GetInputKey(), rows[1]) {
				t.Fatal("the load under the new binding holds an entry for B")
			}
		}

		served := append(seenB, framesThrough(t, frames, func(frame servedFrame) bool { return frame.ID == laterEvents[0] })...)
		listed := api.list()
		requireFieldOnlyOn(t, listed, events[1], append(append([]string(nil), events...), laterEvents...)...)
		requireListedContent(t, listed, events[1], b)
		requireUndeliveredFrames(t, served, events[1], b, events[0], events[2], laterEvents[0])
		api.requireNoInternalFact(served)
		replay.pin("held-one-byte-over")
	})

	t.Run("held, exactly one delivery", func(t *testing.T) {
		s := newRowsSession(t)
		frames := subscribeToSessionStream(t, s)
		api := s.publicAPI()
		replay := s.recordReplay()
		b := s.commandSizedMessage('B', limit)
		events, rows := api.post(message{text: "message A"}, b, message{text: "message C"})
		if len(rows) != 3 {
			t.Fatalf("the request of A, B and C makes the rows %v; want three", rows)
		}
		replay.name("A", rows[0])
		replay.name("B", rows[1])
		replay.name("C", rows[2])

		replay.deliver(s.leaseInput(rows[0]))
		if loaded := replay.lastLoad().rows(); fmt.Sprint(loaded) != fmt.Sprint(map[string]string{rows[0]: "delivering", rows[1]: "queued", rows[2]: "queued"}) {
			t.Fatalf("the load during A's delivery holds the rows %v; want A delivering, B and C queued", loaded)
		}
		_, request := replay.deliver(s.leaseInput(rows[1]))
		if request == nil || proto.Size(request) != limit {
			t.Fatalf("B's delivery sent a command %t; want one of exactly %d bytes", request != nil, limit)
		}
		widest := runtimecontrol.WidestUnboundMessageCommand(string(workspace.DefaultID), s.sessionID, s.mainID, request.GetInputOrder())
		widest.MessagesJSONBytes = len(request.GetMessagesJson())
		if widest.FitsOneDelivery() {
			t.Fatal("B's command measured with the unknown fields at their widest fits one delivery; want it above")
		}
		replay.deliver(s.leaseInput(rows[2]))
		s.runAndIdle(rows...)
		s.requireHistory("message A", b.text, "message C")

		served := framesThrough(t, frames, processedFrameOf(events[2]))
		requireFieldOnlyOn(t, api.list(), "", events...)
		for _, frame := range served {
			if frame.DeliveryStatus != nil {
				t.Fatalf("the stream served %s with delivery_status", frame.ID)
			}
		}
		api.requireNoInternalFact(served)
		replay.pin("held-exactly-one-delivery")
	})
}

func requireListedContent(t *testing.T, listed map[string]listedMessage, eventID string, b message) {
	t.Helper()
	if event := listed[eventID]; len(event.Content) != b.empty+1 || event.Content[0].Text != b.text || event.ProcessedAt == nil {
		t.Fatalf("the list serves B's event with %d blocks; want its %d blocks and a processing time", len(event.Content), b.empty+1)
	}
}

func requireUndeliveredFrames(t *testing.T, served []servedFrame, undelivered string, b message, others ...string) {
	t.Helper()
	var states []string
	for _, frame := range served {
		for _, other := range others {
			if frame.ID == other && frame.DeliveryStatus != nil {
				t.Fatalf("the stream served %s with delivery_status", other)
			}
		}
		if frame.ID != undelivered {
			continue
		}
		var event listedMessage
		if err := json.Unmarshal([]byte(frame.raw), &event); err != nil || len(event.Content) != b.empty+1 || event.Content[0].Text != b.text {
			t.Fatalf("the stream served B's event without its content: %v", err)
		}
		state := "pending"
		if frame.DeliveryStatus != nil {
			state = *frame.DeliveryStatus
		}
		states = append(states, fmt.Sprintf("%s processed=%t", state, frame.ProcessedAt != nil))
	}
	if fmt.Sprint(states) != "[pending processed=false undelivered processed=true]" {
		t.Fatalf("the stream served B's event as %v; want it pending, then once undelivered and processed", states)
	}
}

func (s *rowsSession) endedAt(eventID string) time.Time {
	s.t.Helper()
	var at time.Time
	if err := s.admin.QueryRowContext(s.ctx, `SELECT processed_at FROM session_events WHERE workspace_id='default' AND event_id=$1 AND delivery_status='undelivered'`, eventID).Scan(&at); err != nil {
		s.t.Fatalf("read the end of B's delivery: %v", err)
	}
	return at
}

func TestAMessageEndedForItsSizeLeavesTheSessionAsAnyOwedInputThatEnds(t *testing.T) {
	limit := sessionrpc.MaxRuntimeCommandGRPCMessageBytes
	for _, c := range []struct {
		name  string
		bound bool
		after bool
	}{
		{name: "the only owed input of a bound Session", bound: true},
		{name: "the only owed input of an unbound Session, whose delivery binds it"},
		{name: "an owed input with a message after it", bound: true, after: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			s := newRowsSession(t)
			runtime, deliverer := s.runtimeBehindTheCommandClient()
			s.runtime, s.sender = runtime, &deliverer
			if c.bound {
				s.bindWithAnEarlierTurn()
			}
			api := s.publicAPI()
			messages := []message{s.commandSizedMessage('B', limit+1)}
			if c.after {
				messages = append(messages, message{text: "message C"})
			}
			events, rows := api.post(messages...)
			if owed := s.cleanupAfter(); owed.Valid {
				t.Fatalf("with B accepted the due time is %v; want none while B is owed", owed.Time)
			}
			before := len(runtime.received())
			if result, err := deliverer.DeliverRuntimeJob(s.ctx, s.runtimeJob(s.leaseInput(rows[0]))); err != nil || len(runtime.received()) != before {
				t.Fatalf("the delivery of B = %+v, %v with %d requests; want no command", result, err, len(runtime.received())-before)
			}
			s.requireEndedForItsSize(rows[0], s.contentDigest(rows[0]))
			due := s.cleanupAfter()
			if c.after {
				if due.Valid || s.bindings() != 1 {
					t.Fatalf("with C owed the due time is %v and the bindings %d; want no due time and the binding kept", due, s.bindings())
				}
				return
			}
			if want := s.endedAt(events[0]).Add(s.runner.SessionIdleCleanup); !due.Valid || !due.Time.Equal(want) || s.bindings() != 1 {
				t.Fatalf("after B's end the due time is %v and the bindings %d; want %v, the end's transaction time plus the Session idle time, and one binding", due, s.bindings(), want)
			}
		})
	}
}
