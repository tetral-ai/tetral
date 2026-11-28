package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/tetral-ai/tetral/internal/auth"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/httpapi"
	"github.com/tetral-ai/tetral/internal/queue"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/sessionevent"
	"github.com/tetral-ai/tetral/internal/workspace"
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
	s.api = sessionevent.NewService(sessionevent.NewPostgreSQLStore(dbconnect.NewClientForTesting(s.workloads.OpenWorkload(s.t, "api", nil))), sessionevent.WithLimits(limits))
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
	for index, row := range rows {
		counts = append(counts, len(row.texts))
		sizes = append(sizes, row.bytes)
		if len(row.eventIDs) != len(row.texts) {
			s.t.Fatalf("the row %s names %d events for %d messages", row.inputID, len(row.eventIDs), len(row.texts))
		}
		if row.bytes > runtimecontrol.InputContentRowTargetBytes {
			s.t.Fatalf("the row %s stores %d bytes; a row holds at most %d", row.inputID, row.bytes, runtimecontrol.InputContentRowTargetBytes)
		}
		if index < len(rows)-1 {
			next, err := runtimecontrol.StoredJSON(mustMessagePayload(s.t, rows[index+1].texts[0]))
			if err != nil {
				s.t.Fatal(err)
			}
			if row.bytes+1+len(next) <= runtimecontrol.InputContentRowTargetBytes {
				s.t.Fatalf("the row %s ends at %d bytes though the next message of %d bytes fits it", row.inputID, row.bytes, len(next))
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

func TestARequestOfMessagesLargerThanOneAnswerIsStoredInRowsInAcceptOrderAndLoadsWholeThroughGRPC(t *testing.T) {
	for _, c := range []struct {
		messages int
		rows     []int
	}{
		{67, []int{33, 33, 1}},
		{68, []int{33, 33, 2}},
	} {
		t.Run(fmt.Sprintf("%d messages of 1,000,000 bytes", c.messages), func(t *testing.T) {
			s := newRowsSession(t)
			s.configure()
			limits := s.raisedLimits(c.messages)
			texts := largeTexts(c.messages)
			eventIDs := s.postMessages(limits, texts)
			rows := s.rowsOfEvents(eventIDs)
			s.requireRowsOfOneRequest(rows, eventIDs, texts, c.rows)

			var inputIDs []string
			for _, row := range rows {
				s.acceptByTheRuntime(row.inputID)
				inputIDs = append(inputIDs, row.inputID)
			}
			reader, ctx := s.overGRPC()
			for attempt := range 2 {
				loaded := s.loadAllThrough(ctx, reader, s.scope(s.mainID), nil)
				t.Logf("load %d answers %v", attempt+1, loaded.sizes)
				if fmt.Sprint(loaded.order) != fmt.Sprint(inputIDs) {
					t.Fatalf("load %d holds the rows %v; want %v", attempt+1, loaded.order, inputIDs)
				}
				if len(loaded.texts) != len(texts) {
					t.Fatalf("load %d holds %d messages; want %d", attempt+1, len(loaded.texts), len(texts))
				}
				for index := range texts {
					if loaded.texts[index] != texts[index] {
						t.Fatalf("load %d: message %d differs from the accepted one", attempt+1, index)
					}
				}
				for _, inputID := range inputIDs {
					if loaded.statuses[inputID] != "accepted" {
						t.Fatalf("load %d: the row %s is %q; want accepted", attempt+1, inputID, loaded.statuses[inputID])
					}
				}
			}
		})
	}
}

func TestTheRowsOfOneRequestAreCancelledCommittedAndHandedBackInTheirAcceptOrder(t *testing.T) {
	const messages = 34
	t.Run("an interrupt cancels every row of the request below it", func(t *testing.T) {
		s := newRowsSession(t)
		s.raisedLimits(messages)
		texts := largeTexts(messages)
		rows := s.accept(textEvents(texts)...)
		if len(rows) != 2 {
			t.Fatalf("the request's rows = %v; want two", rows)
		}
		accepted, queued := rows[0], rows[1]
		s.acceptByTheRuntime(accepted)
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

	t.Run("the commits give one entry per message with its row's key in the accepted order", func(t *testing.T) {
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
		var delivered []string
		for _, row := range rows {
			plan := s.acceptByTheRuntime(row)
			var delivery struct {
				Messages []struct {
					Parts []struct {
						Text string `json:"text"`
					} `json:"parts"`
				} `json:"messages"`
			}
			if err := json.Unmarshal([]byte(plan.AcceptInput.GetMessagesJson()), &delivery); err != nil {
				t.Fatalf("the delivery of %s: %v", row, err)
			}
			for _, message := range delivery.Messages {
				if len(message.Parts) != 1 {
					t.Fatalf("a delivered message of %s holds %d parts", row, len(message.Parts))
				}
				delivered = append(delivered, message.Parts[0].Text)
			}
		}
		if len(delivered) != messages || strings.Join(delivered, "|") != strings.Join(texts, "|") {
			t.Fatalf("the deliveries pass on %d messages; want the %d accepted ones in their order", len(delivered), messages)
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
		var want []string
		for index := range texts {
			row, member := rows[0], index
			if index >= 33 {
				row, member = rows[1], index-33
			}
			want = append(want, fmt.Sprintf("%s:%d", row, member))
		}
		if fmt.Sprint(keys) != fmt.Sprint(want) {
			t.Fatalf("the main thread's user entries have the keys %v; want %v", keys, want)
		}
		for index := range texts {
			if stored[index] != texts[index] {
				t.Fatalf("the entry %s holds another text than the accepted message %d", keys[index], index)
			}
		}
	})

	t.Run("a pod loss hands every row of the request back in its accept order", func(t *testing.T) {
		s := newRowsSession(t)
		s.raisedLimits(messages)
		rows := s.accept(textEvents(largeTexts(messages))...)
		if len(rows) != 2 {
			t.Fatalf("the request's rows = %v; want two", rows)
		}
		for _, row := range rows {
			s.acceptByTheRuntime(row)
		}
		s.repairThePod()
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
