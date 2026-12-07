package integration

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/tetral-ai/tetral/internal/id"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/sessionevent"
	"github.com/tetral-ai/tetral/internal/sessionrpc"
	"github.com/tetral-ai/tetral/internal/testvector"
)

type sizedMessage struct {
	text  string
	empty int
}

func (m sizedMessage) event() map[string]any {
	content := []any{map[string]any{"type": "text", "text": m.text}}
	for range m.empty {
		content = append(content, map[string]any{"type": "text", "text": ""})
	}
	return map[string]any{"type": "user.message", "content": content}
}

func (m sizedMessage) payload(t *testing.T) json.RawMessage {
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

const vectorModel = "openai/gpt-6.2-astra"

type queuedInputs struct {
	c       *engineChain
	key     string
	session string
	runtime *playedRuntime
	vector  replayVector
	events  []string
}

func newQueuedInputs(t *testing.T) *queuedInputs {
	c := newEngineChain(t)
	c.init()
	key := c.createWorkspace("default")
	c.removeRuntime("runtime-1")
	c.start()
	runtime := c.playRuntime()
	return &queuedInputs{c: c, key: key, session: c.createSession(key, c.createAgentOf(key, "agent", vectorModel)), runtime: runtime}
}

func (q *queuedInputs) post(messages ...sizedMessage) (events, rows []string) {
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
	for _, event := range body.Data {
		events = append(events, event.ID)
	}
	q.events = append(q.events, events...)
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
	return events, rows
}

func (q *queuedInputs) delivered(role, row string) *recordedCommand {
	q.c.t.Helper()
	command := q.runtime.next("the command of " + role)
	if command.request.GetRuntimeInputId() != row {
		q.c.t.Fatalf("the played Runtime was sent %s; want %s, the row %s", command.request.GetRuntimeInputId(), role, row)
	}
	q.c.eventually("the acceptance of "+role+" stored", 30*time.Second, func() (bool, string) {
		state := q.rowState(row)
		return state == "messages accepted -", state
	})
	q.carriesItsStoredBytes(role, command)
	q.vector.record(q.c.t, command)
	return &command
}

func (q *queuedInputs) carriesItsStoredBytes(role string, command recordedCommand) {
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

func (q *queuedInputs) undelivered(row string) {
	q.c.t.Helper()
	if state := q.rowState(row); state != "messages dead_lettered runtime_command_payload_too_large" {
		q.c.t.Fatalf("the row of the message that cannot fit = %s; want it ended for the size of its command", state)
	}
	var failures, entries int
	if err := q.c.admin.QueryRow(`SELECT (SELECT count(*) FROM session_events WHERE session_id=$1 AND type='session.error'),
		(SELECT count(*) FROM session_messages WHERE session_id=$1 AND input_key LIKE $2)`, q.session, row+"%").Scan(&failures, &entries); err != nil {
		q.c.t.Fatal(err)
	}
	if failures != 0 || entries != 0 {
		q.c.t.Fatalf("the message that cannot fit left %d session.error events and %d history entries; want none", failures, entries)
	}
	q.vector.Steps = append(q.vector.Steps, replayStep{Undelivered: row})
}

func (q *queuedInputs) undeliveredBefore(tooLarge, before, after string) {
	q.c.t.Helper()
	q.delivered("A", before)
	command := q.runtime.next("the command of C")
	if command.request.GetRuntimeInputId() != after || command.seen != "dead_lettered runtime_command_payload_too_large" {
		q.c.t.Fatalf("after A the played Runtime was sent %s while the row of B was %q; want C, sent only after B ended for its size", command.request.GetRuntimeInputId(), command.seen)
	}
	q.carriesItsStoredBytes("C", command)
	q.undelivered(tooLarge)
	q.vector.record(q.c.t, command)
	q.c.eventually("the acceptance of C stored", 30*time.Second, func() (bool, string) {
		state := q.rowState(after)
		return state == "messages accepted -", state
	})
}

func (q *queuedInputs) commandSized(letter byte, target int) sizedMessage {
	t := q.c.t
	t.Helper()
	messagesBytes := func(m sizedMessage) int {
		messages, err := runtimecontrol.MessagesCommandJSON([]json.RawMessage{m.payload(t)})
		if err != nil {
			t.Fatal(err)
		}
		return len(messages)
	}
	storedBytes := func(m sizedMessage) int {
		stored, err := runtimecontrol.InputContentJSON(m.payload(t))
		if err != nil {
			t.Fatal(err)
		}
		return len(stored)
	}
	shape := runtimecontrol.MessageCommandShape{
		WorkspaceIDBytes: len(q.c.workspaceOf(q.session)), SessionIDBytes: len(q.session), SessionThreadIDBytes: len(q.c.mainThread(q.session)),
		BindingIDBytes: len(id.New("bind_")), BindingGeneration: 1, TargetRuntimeIDBytes: len(q.runtime.id),
		RuntimeProcessIDBytes: len(q.runtime.process), RuntimeInputIDBytes: len(id.New("rin_")), InputOrder: 1,
	}
	bare := messagesBytes(sizedMessage{})
	perBlock := messagesBytes(sizedMessage{empty: 1}) - bare
	shape.MessagesJSONBytes = bare
	envelope := shape.EncodedBytes() - bare
	m := sizedMessage{empty: (target - envelope - bare - 900_000) / perBlock}
	base, baseStored := messagesBytes(m), storedBytes(m)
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
	shape.MessagesJSONBytes, shape.StoredContentBytes = messagesBytes(m), int64(storedBytes(m))
	if shape.EncodedBytes() != target || size(n) != target || n > sessionevent.EventTextByteLimit {
		t.Fatalf("no message of %d empty blocks gives a command of %d bytes", m.empty, target)
	}
	return m
}

func (q *queuedInputs) onlyUndelivered(undelivered string) {
	q.c.t.Helper()
	listed := map[string]*string{}
	for page := ""; ; {
		path := "/v1/sessions/" + q.session + "/events?limit=100"
		if page != "" {
			path += "&page=" + page
		}
		answer := q.c.call(http.MethodGet, path, apiKey(q.key), nil)
		var body struct {
			Data []struct {
				ID             string  `json:"id"`
				DeliveryStatus *string `json:"delivery_status"`
			} `json:"data"`
			NextPage *string `json:"next_page"`
		}
		if answer.status != http.StatusOK || json.Unmarshal(answer.body, &body) != nil {
			q.c.t.Fatalf("list events = %d %.300s", answer.status, answer.body)
		}
		for _, event := range body.Data {
			listed[event.ID] = event.DeliveryStatus
		}
		for _, internal := range []string{"4194304", "payload_too_large", "dead_lettered", "runtime_command"} {
			if strings.Contains(string(answer.body), internal) {
				q.c.t.Fatalf("the event list holds %q", internal)
			}
		}
		if body.NextPage == nil || *body.NextPage == "" {
			break
		}
		page = *body.NextPage
	}
	for _, event := range q.events {
		status, found := listed[event]
		if !found || (status != nil) != (event == undelivered) || (status != nil && *status != "undelivered") {
			q.c.t.Fatalf("the listed event %s carries delivery_status %v (listed %v); want undelivered on %s alone", event, status, found, undelivered)
		}
	}
}

func (q *queuedInputs) pin(name string) {
	q.c.t.Helper()
	encoded, err := json.Marshal(q.vector)
	if err != nil {
		q.c.t.Fatal(err)
	}
	testvector.PinJSON(q.c.t, "services/agent-runtime/testdata/queued-input/"+name+".json", numberTimes(numberContinuations(numberIDs(encoded, map[string]string{}))))
}

func TestAMessageWhoseCommandCannotFitOneDeliveryEndsUndeliveredAndTheMessagesAroundItArriveInOrder(t *testing.T) {
	besideOtherTests(t)
	limit := sessionrpc.MaxRuntimeCommandGRPCMessageBytes

	t.Run("in memory", func(t *testing.T) {
		q := newQueuedInputs(t)
		five := []sizedMessage{{text: strings.Repeat("a", 1_000_000)}, {text: strings.Repeat("b", 1_000_000)}, {text: strings.Repeat("c", 1_000_000)}, {text: strings.Repeat("d", 1_000_000)}, {text: strings.Repeat("e", 1_000_000)}}
		_, fiveRows := q.post(five...)
		if len(fiveRows) != 2 {
			t.Fatalf("five messages of a megabyte make the rows %v; want two", fiveRows)
		}
		for index, row := range fiveRows {
			role := fmt.Sprintf("five-%d", index+1)
			q.vector.name(role, row)
			if command := q.delivered(role, row); proto.Size(command.request) > limit {
				t.Fatalf("the command of %s is %d bytes; want it within one delivery", role, proto.Size(command.request))
			}
		}
		q.runtime.runAndIdle(q.session, fiveRows...)

		_, largeRows := q.post(sizedMessage{text: strings.Repeat("l", 900_000), empty: 60_000})
		q.vector.name("large", largeRows[0])
		if command := q.delivered("large", largeRows[0]); len(command.request.GetMessagesJson()) <= 2_097_152 || proto.Size(command.request) > limit {
			t.Fatalf("the large message's command holds %d bytes of messages in %d; want over 2,097,152 within one delivery", len(command.request.GetMessagesJson()), proto.Size(command.request))
		}
		q.runtime.runAndIdle(q.session, largeRows[0])

		events, rows := q.post(sizedMessage{text: "message A"}, q.commandSized('B', limit+1), sizedMessage{text: "message C"})
		if len(rows) != 3 {
			t.Fatalf("the request of A, B and C makes the rows %v; want three", rows)
		}
		q.vector.name("A", rows[0])
		q.vector.name("B", rows[1])
		q.vector.name("C", rows[2])
		q.undeliveredBefore(rows[1], rows[0], rows[2])
		q.runtime.runAndIdle(q.session, rows[0], rows[2])
		q.onlyUndelivered(events[1])
		q.pin("in-memory")
	})

	t.Run("held, one byte over", func(t *testing.T) {
		q := newQueuedInputs(t)
		events, rows := q.post(sizedMessage{text: "message A"}, q.commandSized('B', limit+1), sizedMessage{text: "message C"})
		if len(rows) != 3 {
			t.Fatalf("the request of A, B and C makes the rows %v; want three", rows)
		}
		q.vector.name("A", rows[0])
		q.vector.name("B", rows[1])
		q.vector.name("C", rows[2])
		q.undeliveredBefore(rows[1], rows[0], rows[2])
		q.runtime.runAndIdle(q.session, rows[0], rows[2])

		q.runtime.drain()
		q.runtime.release(q.session)
		q.runtime = q.c.playRuntime()
		_, later := q.post(sizedMessage{text: "message after the new binding"})
		q.vector.name("D", later[0])
		command := q.delivered("D", later[0])
		if len(command.loads) != 1 {
			t.Fatalf("the new binding's first command came with %d loads; want one", len(command.loads))
		}
		for _, input := range command.loads[0].context.GetInputs() {
			if input.GetRuntimeInputId() == rows[1] {
				t.Fatal("the load under the new binding holds B's row")
			}
		}
		for _, entry := range command.loads[0].context.GetEntries() {
			if strings.HasPrefix(entry.GetInputKey(), rows[1]) {
				t.Fatal("the load under the new binding holds an entry for B")
			}
		}
		q.onlyUndelivered(events[1])
		q.pin("held-one-byte-over")
	})

	t.Run("held, exactly one delivery", func(t *testing.T) {
		q := newQueuedInputs(t)
		_, rows := q.post(sizedMessage{text: "message A"}, q.commandSized('B', limit), sizedMessage{text: "message C"})
		if len(rows) != 3 {
			t.Fatalf("the request of A, B and C makes the rows %v; want three", rows)
		}
		q.vector.name("A", rows[0])
		q.vector.name("B", rows[1])
		q.vector.name("C", rows[2])
		q.delivered("A", rows[0])
		if command := q.delivered("B", rows[1]); proto.Size(command.request) != limit {
			t.Fatalf("B's command is %d bytes; want exactly %d", proto.Size(command.request), limit)
		}
		q.delivered("C", rows[2])
		q.onlyUndelivered("")
		q.pin("held-exactly-one-delivery")
	})
}
