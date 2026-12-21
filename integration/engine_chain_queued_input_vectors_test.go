package integration

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/sessionevent"
	"github.com/tetral-ai/tetral/internal/sessionrpc"
	"github.com/tetral-ai/tetral/internal/testvector"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
	agentruntimev1 "github.com/tetral-ai/tetral/services/agent-runtime/gen/tetral/agent_runtime/v1"
)

type sizedMessage struct {
	text          string
	oneByteBlocks int
}

func (m sizedMessage) event() map[string]any {
	type textBlock struct {
		Text string `json:"text"`
		Type string `json:"type"`
	}
	content := make([]textBlock, m.oneByteBlocks+1)
	content[0] = textBlock{Text: m.text, Type: "text"}
	for i := 1; i < len(content); i++ {
		content[i] = textBlock{Text: oneByteBlock, Type: "text"}
	}
	return map[string]any{"type": "user.message", "content": content}
}

func (m sizedMessage) payload(t *testing.T) json.RawMessage {
	t.Helper()
	blocks := make([]sessionevent.ContentBlock, m.oneByteBlocks+1)
	blocks[0] = sessionevent.ContentBlock{Type: "text", Text: m.text}
	for i := 1; i < len(blocks); i++ {
		blocks[i] = sessionevent.ContentBlock{Type: "text", Text: oneByteBlock}
	}
	payload, err := json.Marshal(struct {
		Content []sessionevent.ContentBlock `json:"content"`
	}{Content: blocks})
	if err != nil {
		t.Fatal(err)
	}
	return payload
}

const (
	vectorModel     = "openai/gpt-6.2-astra"
	vectorWorkspace = "default"
	oneByteBlock    = "a"
)

type queuedInputs struct {
	v         *conversation
	c         *engineChain
	key       string
	session   string
	toRuntime *relay
	doors     struct {
		sync.Mutex
		of      map[string]chan struct{}
		reached []string
	}
	commands int
	loads    int
	pages    int
	vector   replayVector
}

type deliveredCommand struct {
	request *agentruntimev1.AcceptInputRequest
	loads   []recordedLoad
	seen    string
}

type recordedLoad struct {
	context *agentcontrollerv1.LoadContextResponse
	pages   []*agentcontrollerv1.ReadInputContentResponse
}

func newQueuedInputs(t *testing.T) *queuedInputs {
	v := newRelayedConversation(t)
	q := &queuedInputs{v: v, c: v.c, key: v.c.createWorkspace(vectorWorkspace), toRuntime: v.reachTheRuntimeThroughARelay()}
	q.doors.of = map[string]chan struct{}{}
	q.toRuntime.passesWhenOpened("AcceptInput", func(request []byte) <-chan struct{} {
		var command agentruntimev1.AcceptInputRequest
		if err := proto.Unmarshal(request, &command); err != nil {
			t.Errorf("a command to the Runtime does not decode: %v", err)
		}
		row := command.GetRuntimeInputId()
		q.doors.Lock()
		defer q.doors.Unlock()
		if q.doors.of[row] == nil {
			q.doors.of[row] = make(chan struct{})
			q.doors.reached = append(q.doors.reached, row)
		}
		return q.doors.of[row]
	})
	q.session = v.c.createSession(q.key, v.c.createAgentOf(q.key, "agent", vectorModel))
	return q
}

func (q *queuedInputs) commandOf(row string) (relayedCall, bool) {
	var found relayedCall
	sent := false
	for _, call := range q.toRuntime.callsOf("AcceptInput") {
		var command agentruntimev1.AcceptInputRequest
		if proto.Unmarshal(call.request, &command) == nil && command.GetRuntimeInputId() == row {
			found, sent = call, true
		}
	}
	return found, sent
}

func (q *queuedInputs) arrived(role, row string) deliveredCommand {
	q.c.t.Helper()
	var reached string
	q.c.eventually("the command of "+role+" at the Runtime's door", time.Minute, func() (bool, string) {
		q.doors.Lock()
		defer q.doors.Unlock()
		if len(q.doors.reached) <= q.commands {
			return false, fmt.Sprintf("%d commands reached it", len(q.doors.reached))
		}
		reached = q.doors.reached[q.commands]
		return true, ""
	})
	if reached != row {
		q.c.t.Fatalf("the Runtime was sent %s; want %s, the row %s", reached, role, row)
	}
	call, _ := q.commandOf(row)
	command := deliveredCommand{request: decoded(q.c.t, call.request, &agentruntimev1.AcceptInputRequest{})}
	if err := q.c.admin.QueryRow(`SELECT COALESCE((SELECT earlier.status || ' ' || coalesce(earlier.rejection_reason_code, '-')
		  FROM session_runtime_inbox earlier JOIN session_runtime_inbox arrived
		    ON arrived.session_id = earlier.session_id AND arrived.accept_order > earlier.accept_order
		 WHERE arrived.session_id = $1 AND arrived.runtime_input_id = $2
		 ORDER BY earlier.accept_order DESC LIMIT 1), '')`, q.session, row).Scan(&command.seen); err != nil {
		q.c.t.Fatal(err)
	}
	q.carriesItsStoredBytes(role, command)
	return command
}

func (q *queuedInputs) taken(role string, command deliveredCommand, said string) deliveredCommand {
	q.c.t.Helper()
	row := command.request.GetRuntimeInputId()
	q.v.provider.expect(providerExpectation{ID: "the turn of " + role, Contains: said, Answer: textReply("read " + role)})
	q.doors.Lock()
	close(q.doors.of[row])
	q.doors.Unlock()
	q.commands++
	var call relayedCall
	q.c.eventually("the Runtime's answer to the command of "+role, time.Minute, func() (bool, string) {
		call, _ = q.commandOf(row)
		return call.ended && call.code == codes.OK, fmt.Sprint(call.code)
	})
	answer := &agentruntimev1.AcceptInputResponse{}
	if len(call.answers) != 1 || proto.Unmarshal(call.answers[0], answer) != nil || answer.GetAccepted() == nil {
		q.c.t.Fatalf("the Runtime answered the command of %s with %v; want accepted", role, answer)
	}
	loads, pages := q.v.controller.callsOf("LoadContext"), q.v.controller.callsOf("ReadInputContent")
	for _, load := range loads[q.loads:] {
		if len(load.answers) != 1 {
			q.c.t.Fatalf("a load beside the command of %s was answered %d times (%v)", role, len(load.answers), load.code)
		}
		command.loads = append(command.loads, recordedLoad{context: decoded(q.c.t, load.answers[0], &agentcontrollerv1.LoadContextResponse{})})
	}
	if len(pages) > q.pages && len(command.loads) != 1 {
		q.c.t.Fatalf("the Runtime read %d pages beside the command of %s under %d loads; want pages under one load", len(pages)-q.pages, role, len(command.loads))
	}
	for _, page := range pages[q.pages:] {
		if len(page.answers) != 1 {
			q.c.t.Fatalf("a page beside the command of %s was answered %d times (%v)", role, len(page.answers), page.code)
		}
		command.loads[0].pages = append(command.loads[0].pages, decoded(q.c.t, page.answers[0], &agentcontrollerv1.ReadInputContentResponse{}))
	}
	q.loads, q.pages = len(loads), len(pages)
	q.c.eventually("the turn of "+role+" rests idle", time.Minute, func() (bool, string) {
		var status, failures string
		if err := q.c.admin.QueryRow(`SELECT status, (SELECT coalesce(string_agg(left(payload_json::text, 600), ' '), '') FROM session_events WHERE session_id=$1 AND type='session.error') FROM sessions WHERE id=$1`, q.session).Scan(&status, &failures); err != nil {
			q.c.t.Fatal(err)
		}
		if failures != "" {
			q.c.t.Fatalf("the turn of %s left the session.error events %s", role, failures)
		}
		state := q.rowState(row)
		return status == "idle" && state == "messages committed -", fmt.Sprintf("the Session %s, the row %s", status, state)
	})
	q.vector.record(q.c.t, command)
	return command
}

func (q *queuedInputs) summarizedBefore(role string) {
	q.v.provider.expect(providerExpectation{ID: "the summary before the turn of " + role, Contains: "Do not continue the task or call tools.", Answer: textReply("## Objective\nRead the messages.")})
}

func (q *queuedInputs) delivered(role, row, said string) deliveredCommand {
	q.c.t.Helper()
	return q.taken(role, q.arrived(role, row), said)
}

func (q *queuedInputs) post(messages ...sizedMessage) (rows []string) {
	q.c.t.Helper()
	sent := make([]any, 0, len(messages))
	for _, message := range messages {
		sent = append(sent, message.event())
	}
	answer := q.c.call(http.MethodPost, "/v1/sessions/"+q.session+"/events", apiKey(q.key), map[string]any{"events": sent})
	var body struct {
		Data []struct {
			ID string `json:"id"`
		} `json:"data"`
	}
	if answer.status != http.StatusOK || json.Unmarshal(answer.body, &body) != nil || len(body.Data) != len(messages) {
		q.c.t.Fatalf("the API's answer to %d messages = %d: %.300s", len(messages), answer.status, answer.body)
	}
	events := make([]string, 0, len(body.Data))
	for _, event := range body.Data {
		events = append(events, event.ID)
	}
	found, err := q.c.admin.Query(`SELECT runtime_input_id FROM session_runtime_inbox
		WHERE session_id=$1 AND EXISTS (SELECT 1 FROM jsonb_array_elements_text(event_ids_json::jsonb) e WHERE e = ANY($2::text[]))
		ORDER BY accept_order`, q.session, "{"+strings.Join(events, ",")+"}")
	if err != nil {
		q.c.t.Fatal(err)
	}
	defer func() { _ = found.Close() }()
	for found.Next() {
		var row string
		if err := found.Scan(&row); err != nil {
			q.c.t.Fatal(err)
		}
		rows = append(rows, row)
	}
	return rows
}

func (q *queuedInputs) carriesItsStoredBytes(role string, command deliveredCommand) {
	q.c.t.Helper()
	var stored int64
	if err := q.c.admin.QueryRow(`SELECT octet_length(content_json) FROM session_runtime_inbox WHERE session_id=$1 AND runtime_input_id=$2`, q.session, command.request.GetRuntimeInputId()).Scan(&stored); err != nil {
		q.c.t.Fatal(err)
	}
	if stored == 0 || command.request.GetStoredContentBytes() != stored {
		q.c.t.Fatalf("the command of %s says its row stores %d bytes; the row stores %d", role, command.request.GetStoredContentBytes(), stored)
	}
}

func (q *queuedInputs) rowState(row string) string {
	q.c.t.Helper()
	var state string
	if err := q.c.admin.QueryRow(`SELECT input_kind || ' ' || status || ' ' || coalesce(rejection_reason_code, '-') FROM session_runtime_inbox WHERE session_id=$1 AND runtime_input_id=$2`, q.session, row).Scan(&state); err != nil {
		q.c.t.Fatal(err)
	}
	return state
}

func (q *queuedInputs) refused(messages ...sizedMessage) {
	q.c.t.Helper()
	sent := make([]any, 0, len(messages))
	for _, message := range messages {
		sent = append(sent, message.event())
	}
	var before, rows int
	if err := q.c.admin.QueryRow(`SELECT (SELECT count(*) FROM session_events WHERE session_id=$1), (SELECT count(*) FROM session_runtime_inbox WHERE session_id=$1)`, q.session).Scan(&before, &rows); err != nil {
		q.c.t.Fatal(err)
	}
	answer := q.c.call(http.MethodPost, "/v1/sessions/"+q.session+"/events", apiKey(q.key), map[string]any{"events": sent})
	var body struct {
		Error struct {
			Type    string `json:"type"`
			Message string `json:"message"`
		} `json:"error"`
	}
	const want = "the content of a user.message is too large once encoded as JSON; shorten its text"
	if json.Unmarshal(answer.body, &body) != nil || answer.status != http.StatusBadRequest || body.Error.Type != "invalid_request_error" || body.Error.Message != want {
		q.c.t.Fatalf("the API's answer to %d messages, one too large to deliver = %d: %.300s; want 400 invalid_request_error %q", len(messages), answer.status, answer.body, want)
	}
	var after, rowsAfter int
	if err := q.c.admin.QueryRow(`SELECT (SELECT count(*) FROM session_events WHERE session_id=$1), (SELECT count(*) FROM session_runtime_inbox WHERE session_id=$1)`, q.session).Scan(&after, &rowsAfter); err != nil {
		q.c.t.Fatal(err)
	}
	if after != before || rowsAfter != rows {
		q.c.t.Fatalf("the refused request left the Session %d events and %d inputs; want the %d events and %d inputs it had", after, rowsAfter, before, rows)
	}
}

func (q *queuedInputs) widestCommandSized(letter byte, target int) sizedMessage {
	t := q.c.t
	t.Helper()
	sizes := func(m sizedMessage) (int, int) {
		payload := m.payload(t)
		messages, err := runtimecontrol.MessagesCommandJSON([]json.RawMessage{payload})
		if err != nil {
			t.Fatal(err)
		}
		stored, err := runtimecontrol.InputContentJSON(payload)
		if err != nil {
			t.Fatal(err)
		}
		return len(messages), len(stored)
	}
	shape := runtimecontrol.WidestAdmittedMessageCommand(q.c.workspaceOf(q.session), q.session)
	// Measure the cost of one repeated block, then encode the full candidate once.
	one, oneStored := sizes(sizedMessage{text: oneByteBlock})
	two, twoStored := sizes(sizedMessage{text: oneByteBlock, oneByteBlocks: 1})
	// Keep the text field present in both samples (empty text is omitted).
	shape.MessagesJSONBytes = one - len(oneByteBlock)
	m := sizedMessage{oneByteBlocks: (target - shape.EncodedBytes() - 900_000) / (two - one)}
	base := shape.MessagesJSONBytes + m.oneByteBlocks*(two-one)
	baseStored := oneStored - len(oneByteBlock) + m.oneByteBlocks*(twoStored-oneStored)
	size := func(n int) int {
		shape.MessagesJSONBytes = base + n
		shape.StoredContentBytes = int64(baseStored + n)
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
	messages, stored := sizes(m)
	shape.MessagesJSONBytes, shape.StoredContentBytes = messages, int64(stored)
	if shape.EncodedBytes() != target || messages != base+n || stored != baseStored+n || n > sessionevent.EventTextByteLimit {
		t.Fatalf("no message of %d one-byte blocks gives a command of %d bytes", m.oneByteBlocks, target)
	}
	return m
}

func (q *queuedInputs) waitsForTheCommitOf(role, row string, over, atMost time.Duration) {
	q.c.t.Helper()
	asked := 0
	for _, call := range q.v.controller.callsOf("CommitInputs") {
		var request agentcontrollerv1.CommitInputsRequest
		if err := proto.Unmarshal(call.request, &request); err != nil {
			q.c.t.Fatalf("a CommitInputs does not decode: %v", err)
		}
		if request.GetRuntimeInputId() != row {
			continue
		}
		asked++
		if call.allowed <= over || call.allowed > atMost {
			q.c.t.Errorf("the Runtime waits %s for the commit of %s; want over %s and at most %s", call.allowed.Round(time.Millisecond), role, over, atMost)
		}
	}
	if asked == 0 {
		q.c.t.Errorf("no commit of %s reached the Agent Controller", role)
	}
}

func (q *queuedInputs) pin(name string) {
	q.c.t.Helper()
	encoded, err := json.Marshal(q.vector)
	if err != nil {
		q.c.t.Fatal(err)
	}
	testvector.PinJSON(q.c.t, "services/agent-runtime/testdata/queued-input/"+name+".json", numberTimes(numberContinuations(numberProcessesAndModelRequests(numberIDs(encoded, map[string]string{})))))
}

func TestTheLargestMessageTheEntryTakesFitsOneDeliveryAndOneByteMoreIsRefusedWithNothingStored(t *testing.T) {
	// Each case writes tens of thousands of parts in a single CommitInputs.
	// Keep other stacks off the database during that RPC's normal deadline.
	limit := sessionrpc.MaxRuntimeCommandGRPCMessageBytes
	run := func(letter string) string { return strings.Repeat(letter, 64) }

	t.Run("in memory", func(t *testing.T) {
		q := newQueuedInputs(t)
		five := []sizedMessage{{text: strings.Repeat("a", 1_000_000)}, {text: strings.Repeat("b", 1_000_000)}, {text: strings.Repeat("c", 1_000_000)}, {text: strings.Repeat("d", 1_000_000)}, {text: strings.Repeat("e", 1_000_000)}}
		fiveRows := q.post(five...)
		if len(fiveRows) != 2 {
			t.Fatalf("five messages of a megabyte make the rows %v; want two", fiveRows)
		}
		for index, row := range fiveRows {
			role := fmt.Sprintf("five-%d", index+1)
			q.vector.name(role, row)
			if index > 0 {
				q.summarizedBefore(role)
			}
			if command := q.delivered(role, row, run([]string{"a", "e"}[index])); proto.Size(command.request) > limit {
				t.Fatalf("the command of %s is %d bytes; want it within one delivery", role, proto.Size(command.request))
			}
		}

		largeRows := q.post(sizedMessage{text: strings.Repeat("l", 900_000), oneByteBlocks: 60_000})
		q.vector.name("large", largeRows[0])
		q.summarizedBefore("large")
		if command := q.delivered("large", largeRows[0], run("l")); len(command.request.GetMessagesJson()) <= 2_097_152 || proto.Size(command.request) > limit {
			t.Fatalf("the large message's command holds %d bytes of messages in %d; want over 2,097,152 within one delivery", len(command.request.GetMessagesJson()), proto.Size(command.request))
		}
		q.waitsForTheCommitOf("five-2", fiveRows[1], 9*time.Second, 9700*time.Millisecond)
		q.waitsForTheCommitOf("large", largeRows[0], 26*time.Second, 27100*time.Millisecond)

		q.refused(sizedMessage{text: "message A"}, q.widestCommandSized('B', limit+1), sizedMessage{text: "message C"})
		q.pin("in-memory")
	})

	t.Run("held, the largest message", func(t *testing.T) {
		q := newQueuedInputs(t)
		q.refused(q.widestCommandSized('B', limit+1))
		rows := q.post(sizedMessage{text: "message A " + strings.Repeat("a", 256)}, q.widestCommandSized('B', limit), sizedMessage{text: "message C " + strings.Repeat("c", 256)})
		if len(rows) != 3 {
			t.Fatalf("the request of A, B and C makes the rows %v; want three", rows)
		}
		q.vector.name("A", rows[0])
		q.vector.name("B", rows[1])
		q.vector.name("C", rows[2])
		q.delivered("A", rows[0], "message A")
		q.summarizedBefore("B")
		if command := q.delivered("B", rows[1], run("B")); proto.Size(command.request) > limit || limit-proto.Size(command.request) > 1024 {
			t.Fatalf("B's command is %d bytes; want at most %d and within 1024 bytes of it", proto.Size(command.request), limit)
		}
		q.summarizedBefore("C")
		q.delivered("C", rows[2], "message C")
		q.waitsForTheCommitOf("A", rows[0], 2*time.Second, 3100*time.Millisecond)
		q.waitsForTheCommitOf("B", rows[1], 29*time.Second, 30*time.Second)
		q.waitsForTheCommitOf("C", rows[2], 2*time.Second, 3100*time.Millisecond)
		q.pin("held-largest-message")
	})
}

type replayInput struct {
	Role           string `json:"role"`
	RuntimeInputID string `json:"runtime_input_id"`
}

type replayLoad struct {
	Context json.RawMessage   `json:"context"`
	Pages   []json.RawMessage `json:"pages,omitempty"`
}

type replayStep struct {
	Command json.RawMessage `json:"command,omitempty"`
	Loads   []replayLoad    `json:"loads,omitempty"`
}

type replayVector struct {
	Inputs []replayInput `json:"inputs"`
	Steps  []replayStep  `json:"steps"`
}

func (v *replayVector) name(role, input string) {
	v.Inputs = append(v.Inputs, replayInput{Role: role, RuntimeInputID: input})
}

func (v *replayVector) record(t *testing.T, command deliveredCommand) {
	t.Helper()
	step := replayStep{Command: vectorJSON(t, command.request)}
	for _, load := range command.loads {
		recorded := replayLoad{Context: vectorJSON(t, load.context)}
		for _, page := range load.pages {
			recorded.Pages = append(recorded.Pages, vectorJSON(t, page))
		}
		step.Loads = append(step.Loads, recorded)
	}
	v.Steps = append(v.Steps, step)
}

var (
	anyTime         = regexp.MustCompile(`\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d+)?Z`)
	anyContinuation = regexp.MustCompile(`"continuation":"[^"]+"`)
	anyProcess      = regexp.MustCompile(`\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b`)
	anyModelRequest = regexp.MustCompile(`\bmreq_[0-9a-f]{16}_`)
)

func numberProcessesAndModelRequests(value []byte) []byte {
	numbered := func(found *regexp.Regexp, form string) {
		given := map[string]string{}
		value = found.ReplaceAllFunc(value, func(id []byte) []byte {
			if _, ok := given[string(id)]; !ok {
				given[string(id)] = fmt.Sprintf(form, len(given)+1)
			}
			return []byte(given[string(id)])
		})
	}
	numbered(anyProcess, "00000000-0000-4000-8000-%012x")
	numbered(anyModelRequest, "mreq_%016x_")
	return value
}

func numberTimes(value []byte) []byte {
	times := map[string]string{}
	return anyTime.ReplaceAllFunc(value, func(found []byte) []byte {
		if _, ok := times[string(found)]; !ok {
			times[string(found)] = fmt.Sprintf("2026-01-01T00:00:%02dZ", len(times)+1)
		}
		return []byte(times[string(found)])
	})
}

func numberContinuations(value []byte) []byte {
	count := 0
	return anyContinuation.ReplaceAllFunc(value, func([]byte) []byte {
		count++
		return []byte(fmt.Sprintf(`"continuation":"continuation-%d"`, count))
	})
}

func vectorJSON(t *testing.T, message proto.Message) json.RawMessage {
	t.Helper()
	if loaded, ok := message.(*agentcontrollerv1.LoadContextResponse); ok {
		loaded = proto.Clone(loaded).(*agentcontrollerv1.LoadContextResponse)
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
