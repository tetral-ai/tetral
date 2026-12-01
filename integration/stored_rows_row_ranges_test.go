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
	"unicode/utf8"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/tetral-ai/tetral/internal/agent"
	"github.com/tetral-ai/tetral/internal/auth"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/httpapi"
	"github.com/tetral-ai/tetral/internal/session"
	"github.com/tetral-ai/tetral/internal/sessionevent"
	"github.com/tetral-ai/tetral/internal/sessionrpc"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	"github.com/tetral-ai/tetral/internal/workspace"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
)

func oneMessageOfManyBlocks(blocks int, text string, textLast bool) []byte {
	var body bytes.Buffer
	body.WriteString(`{"events":[{"type":"user.message","content":[`)
	textBlock, _ := json.Marshal(sessionevent.ContentBlock{Type: "text", Text: text})
	if !textLast {
		body.Write(textBlock)
	}
	for index := range blocks - 1 {
		if index > 0 || !textLast {
			body.WriteByte(',')
		}
		body.WriteString(`{"type":"text","text":""}`)
	}
	if textLast {
		body.WriteByte(',')
		body.Write(textBlock)
	}
	body.WriteString(`]}]}`)
	return body.Bytes()
}

type storedRow struct {
	inputID string
	content string
}

func (s *rowsSession) postUnderTheBodyCapOfItsBody(body []byte) storedRow {
	s.t.Helper()
	events := httpapi.NewSessionEventHandler(s.api, httpapi.WithSessionEventBodyByteCap(int64(len(body))), httpapi.WithSessionEventLimits(sessionevent.DefaultLimits()))
	authenticator := auth.AuthenticatorFunc(func(context.Context, string) (auth.Principal, error) {
		return auth.IndependentKeyPrincipal(workspace.Workspace{ID: workspace.DefaultID, Type: "workspace", Name: "Default"}, "ak_row_ranges"), nil
	})
	router := httpapi.NewRouter(httpapi.NewSessionHandler(s.sessions), "", httpapi.WithAuthenticator(authenticator), httpapi.WithSessionEventHandler(events))
	request := httptest.NewRequest(http.MethodPost, "/v1/sessions/"+s.sessionID+"/events?beta=true", bytes.NewReader(body))
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("x-api-key", "row-ranges-key")
	recorder := httptest.NewRecorder()
	router.ServeHTTP(recorder, request)
	if recorder.Code != http.StatusOK {
		s.t.Fatalf("the API answers a message of %d bytes under a body cap of %d bytes with %d: %.512s", len(body), len(body), recorder.Code, recorder.Body.String())
	}
	var answer struct {
		Data []struct {
			ID string `json:"id"`
		} `json:"data"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &answer); err != nil || len(answer.Data) != 1 {
		s.t.Fatalf("the API's answer = %d events, %v; want one", len(answer.Data), err)
	}
	var row storedRow
	if err := s.admin.QueryRowContext(s.ctx, `SELECT runtime_input_id, content_json FROM session_runtime_inbox
		WHERE workspace_id='default' AND session_id=$1 AND event_ids_json::jsonb ? $2`, s.sessionID, answer.Data[0].ID).Scan(&row.inputID, &row.content); err != nil {
		s.t.Fatalf("the mailbox row of %s: %v", answer.Data[0].ID, err)
	}
	s.t.Logf("the API admits one message of %d bytes under a body cap of %d bytes; its row %s stores %d bytes", len(body), len(body), row.inputID, len(row.content))
	return row
}

type rangedRead struct {
	offset int64
	whole  bool
	bytes  int
	answer int
}

type rangedLoad struct {
	order    []string
	states   map[string]string
	stated   map[string]int64
	contents map[string]string
	reads    map[string][]rangedRead
	answers  []int
}

func (s *rowsSession) loadInRanges(ctx context.Context, reader contextReader, scope *bridgev1.RuntimeScope, maxReads int) (rangedLoad, string) {
	s.t.Helper()
	limit := sessionrpc.MaxBridgeAPIGRPCMessageBytes
	loaded, err := reader.LoadContext(ctx, &bridgev1.LoadContextRequest{Scope: scope})
	if err != nil {
		s.t.Fatalf("the cold load: %v", err)
	}
	out := rangedLoad{states: map[string]string{}, stated: map[string]int64{}, contents: map[string]string{}, reads: map[string][]rangedRead{}}
	size := proto.Size(loaded)
	if size > limit {
		s.t.Fatalf("the LoadContext answer holds %d bytes; its method's largest message is %d", size, limit)
	}
	out.answers = append(out.answers, size)
	var owed []string
	for _, input := range loaded.GetInputs() {
		inputID := input.GetRuntimeInputId()
		out.order = append(out.order, inputID)
		out.states[inputID] = fmt.Sprintf("%s %s %s", input.GetInputKind(), input.GetStatus(), input.GetRejectionReasonCode())
		out.stated[inputID] = input.GetContentBytes()
		if input.ContentJson != nil {
			if len(owed) > 0 {
				s.t.Fatalf("the load holds the content of %s after leaving out the content of %s", inputID, owed[0])
			}
			out.contents[inputID] = input.GetContentJson()
			out.reads[inputID] = []rangedRead{{whole: true, bytes: len(input.GetContentJson()), answer: size}}
			continue
		}
		owed = append(owed, inputID)
	}
	continuation := loaded.GetContinuation()
	if (continuation == "") != (len(owed) == 0) {
		s.t.Fatalf("the load leaves out %d rows' content with continuation %t", len(owed), continuation != "")
	}
	for read := 1; continuation != ""; read++ {
		if maxReads > 0 && read > maxReads {
			return out, continuation
		}
		answer, err := reader.ReadInputContent(ctx, &bridgev1.ReadInputContentRequest{Scope: scope, Continuation: continuation})
		if err != nil {
			s.t.Fatalf("the content read %d: %v", read, err)
		}
		size := proto.Size(answer)
		if size > limit {
			s.t.Fatalf("the ReadInputContent answer %d holds %d bytes; its method's largest message is %d", read, size, limit)
		}
		out.answers = append(out.answers, size)
		page := answer.GetPage()
		if page == nil || len(page.GetEntries()) > 0 || len(page.GetContents()) == 0 {
			s.t.Fatalf("the content read %d = %v; want a page of rows", read, answer)
		}
		for index, content := range page.GetContents() {
			inputID := content.GetRuntimeInputId()
			if len(owed) == 0 || inputID != owed[0] {
				s.t.Fatalf("the content read %d holds %s; want the next owed row of %v", read, inputID, owed)
			}
			if !utf8.ValidString(content.GetContentJson()) {
				s.t.Fatalf("the content read %d holds a range of %s that is not valid UTF-8", read, inputID)
			}
			held := int64(len(out.contents[inputID]))
			if content.ContentOffset == nil {
				if held != 0 || int64(len(content.GetContentJson())) != out.stated[inputID] {
					s.t.Fatalf("the content read %d holds %s whole with %d bytes after %d of its %d bytes", read, inputID, len(content.GetContentJson()), held, out.stated[inputID])
				}
			} else if content.GetContentOffset() != held {
				s.t.Fatalf("the content read %d holds a range of %s at the offset %d; want %d, the bytes held so far", read, inputID, content.GetContentOffset(), held)
			}
			out.contents[inputID] += content.GetContentJson()
			out.reads[inputID] = append(out.reads[inputID], rangedRead{offset: content.GetContentOffset(), whole: content.ContentOffset == nil, bytes: len(content.GetContentJson()), answer: size})
			held = int64(len(out.contents[inputID]))
			switch {
			case held > out.stated[inputID]:
				s.t.Fatalf("the reads hold %d bytes of %s; LoadContext stated %d", held, inputID, out.stated[inputID])
			case held < out.stated[inputID]:
				if index != len(page.GetContents())-1 || page.GetContinuation() == "" {
					s.t.Fatalf("the content read %d goes on after %d of the %d bytes of %s", read, held, out.stated[inputID], inputID)
				}
			default:
				owed = owed[1:]
			}
		}
		continuation = page.GetContinuation()
	}
	if len(owed) > 0 {
		s.t.Fatalf("the load ends owing the content of %v", owed)
	}
	return out, ""
}

func (s *rowsSession) requireTheStoredContents(when string, loaded rangedLoad, order []string) {
	s.t.Helper()
	if fmt.Sprint(loaded.order) != fmt.Sprint(order) {
		s.t.Fatalf("%s: the load holds the rows %v; want %v", when, loaded.order, order)
	}
	for _, inputID := range order {
		stored := s.queryString(`SELECT content_json FROM session_runtime_inbox WHERE workspace_id='default' AND session_id=$1 AND runtime_input_id=$2`, inputID)
		if int64(len(stored)) != loaded.stated[inputID] || loaded.contents[inputID] != stored {
			s.t.Fatalf("%s: the content of %s read in %d answers holds %d bytes, stated %d; want the %d stored bytes, byte for byte", when, inputID, len(loaded.reads[inputID]), len(loaded.contents[inputID]), loaded.stated[inputID], len(stored))
		}
		var items []json.RawMessage
		if err := json.Unmarshal([]byte(loaded.contents[inputID]), &items); err != nil {
			s.t.Fatalf("%s: the assembled content of %s: %v", when, inputID, err)
		}
	}
}

func requireRanges(t *testing.T, when string, reads []rangedRead) {
	t.Helper()
	if len(reads) < 2 || reads[0].whole || reads[0].offset != 0 {
		t.Fatalf("%s: the row is read as %+v; want ranges from the offset 0", when, reads)
	}
	for _, read := range reads {
		if read.whole {
			t.Fatalf("%s: the row is read as %+v; want every read a range with its offset", when, reads)
		}
	}
}

func TestAMailboxRowLargerThanOneAnswerTravelsInRangesBetweenOrdinaryRowsUntilJobRunnerEndsItAndKeepsItsContent(t *testing.T) {
	s := newRowsSession(t)
	s.configure()
	before := s.message("the message before")
	large := s.postUnderTheBodyCapOfItsBody(oneMessageOfManyBlocks(2_542_649, strings.Repeat("a", 999_976), false))
	if limit := sessionrpc.MaxBridgeAPIGRPCMessageBytes; len(large.content) <= limit {
		t.Fatalf("the row stores %d bytes; want a row larger than the largest message of ReadInputContent, %d", len(large.content), limit)
	}
	after := s.message("the message after")
	reader, ctx := s.overGRPC()
	loads := func(when string, order, states []string) {
		t.Helper()
		for attempt := range 2 {
			loaded, _ := s.loadInRanges(ctx, reader, s.scope(s.mainID), 0)
			label := fmt.Sprintf("%s, load %d", when, attempt+1)
			s.requireTheStoredContents(label, loaded, order)
			for index, inputID := range order {
				if loaded.states[inputID] != states[index] {
					t.Fatalf("%s: the row %s is %q; want %q", label, inputID, loaded.states[inputID], states[index])
				}
			}
			if _, held := loaded.contents[large.inputID]; held {
				requireRanges(t, label, loaded.reads[large.inputID])
			}
			if !loaded.reads[before][0].whole || !loaded.reads[after][0].whole || len(loaded.reads[before])+len(loaded.reads[after]) != 2 {
				t.Fatalf("%s: the ordinary rows are read as %+v and %+v; want each whole", label, loaded.reads[before], loaded.reads[after])
			}
			t.Logf("%s answers %v; the rows %v are %v; the large row's reads %+v", label, loaded.answers, order, states, loaded.reads[large.inputID])
		}
	}
	s.observeBinding()
	loads("queued", []string{before, large.inputID, after},
		[]string{"messages " + s.waitingStatus(before) + " ", "messages " + s.waitingStatus(large.inputID) + " ", "messages " + s.waitingStatus(after) + " "})

	runtime, deliverer := s.runtimeBehindTheCommandClient()
	for _, inputID := range []string{before, large.inputID, after} {
		result := s.deliver(deliverer, inputID)
		t.Logf("Job Runner's delivery of %s: %s; the row is %s", inputID, result.Status, s.rowState(inputID))
	}
	var commands []string
	for _, command := range runtime.received() {
		commands = append(commands, command.kind+" "+command.inputID)
	}
	if fmt.Sprint(commands) != fmt.Sprint([]string{"messages " + before, "messages " + after}) {
		t.Fatalf("the runtime received %v; want the commands of the two ordinary rows and none of the large row", commands)
	}
	if state := s.rowState(large.inputID); state != "messages dead_lettered runtime_command_payload_too_large" {
		t.Fatalf("the large row after its delivery = %s; want it ended for the size of its command", state)
	}
	if stored := s.queryString(`SELECT content_json FROM session_runtime_inbox WHERE workspace_id='default' AND session_id=$1 AND runtime_input_id=$2`, large.inputID); stored != large.content {
		t.Fatal("the large row changed its content at its end")
	}
	loads("after Job Runner's deliveries", []string{before, after}, []string{"messages accepted ", "messages accepted "})
}

func (s *rowsSession) bindWithAnEarlierTurn() string {
	s.t.Helper()
	run, inputID := s.openRun(s.mainID, "an earlier turn")
	if idle := s.idle(s.mainID, run, "end_turn"); idle.GetCommitted() == nil {
		s.t.Fatalf("the earlier turn's idle = %v", idle)
	}
	return inputID
}

func TestAMailboxRowThatFitsOneAnswerExactlyTravelsWholeAndOneByteLargerInRangesFromTheOffsetZero(t *testing.T) {
	limit := sessionrpc.MaxBridgeAPIGRPCMessageBytes
	for _, c := range []struct {
		name   string
		text   int
		row    int
		ranges bool
	}{
		{"the row's one answer is exactly the limit", 999_990, 67_108_827, false},
		{"the row's one answer would be one byte above the limit", 999_991, 67_108_828, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			s := newRowsSession(t)
			s.configure()
			earlier := s.bindWithAnEarlierTurn()
			row := s.postUnderTheBodyCapOfItsBody(oneMessageOfManyBlocks(2_542_647, strings.Repeat("a", c.text), false))
			if len(row.content) != c.row {
				t.Fatalf("the row stores %d bytes; want %d", len(row.content), c.row)
			}
			reader, ctx := s.overGRPC()
			for attempt := range 2 {
				loaded, _ := s.loadInRanges(ctx, reader, s.scope(s.mainID), 0)
				label := fmt.Sprintf("load %d", attempt+1)
				s.requireTheStoredContents(label, loaded, []string{earlier, row.inputID})
				reads := loaded.reads[row.inputID]
				t.Logf("%s answers %v; the row's reads %+v", label, loaded.answers, reads)
				if c.ranges {
					requireRanges(t, label, reads)
					continue
				}
				if len(reads) != 1 || !reads[0].whole || reads[0].answer != limit {
					t.Fatalf("%s reads the row as %+v; want it whole, with no offset, in one answer of exactly %d bytes", label, reads, limit)
				}
			}
		})
	}
}

func TestEveryRangeOfAMailboxRowEndsBetweenTwoCharactersOfFourBytesAtEitherAlignment(t *testing.T) {
	limit := sessionrpc.MaxBridgeAPIGRPCMessageBytes
	for _, prefix := range []int{0, 2} {
		t.Run(fmt.Sprintf("%d bytes of ASCII before characters of four bytes", prefix), func(t *testing.T) {
			s := newRowsSession(t)
			s.configure()
			earlier := s.bindWithAnEarlierTurn()
			text := strings.Repeat("p", prefix) + strings.Repeat("\U0001F600", 249_997)
			row := s.postUnderTheBodyCapOfItsBody(oneMessageOfManyBlocks(2_542_700, text, true))
			reader, ctx := s.overGRPC()
			loaded, _ := s.loadInRanges(ctx, reader, s.scope(s.mainID), 0)
			s.requireTheStoredContents("the load", loaded, []string{earlier, row.inputID})
			reads := loaded.reads[row.inputID]
			requireRanges(t, "the load", reads)
			for _, read := range reads[:len(reads)-1] {
				end := int(read.offset) + read.bytes
				if !utf8.RuneStart(row.content[end]) {
					t.Fatalf("the range at %d ends at %d, inside a character of the stored content", read.offset, end)
				}
				character, width := utf8.DecodeRuneInString(row.content[end:])
				t.Logf("the range at %d of %d bytes ends before %q of %d bytes; its answer is %d bytes, %d short of the limit", read.offset, read.bytes, character, width, read.answer, limit-read.answer)
			}
		})
	}
}

func TestAReadBetweenTwoRangesOfAMailboxRowIsStaleForALostBindingAndRefusedForADeletedSession(t *testing.T) {
	s := newRowsSession(t)
	s.configure()
	s.bindWithAnEarlierTurn()
	row := s.postUnderTheBodyCapOfItsBody(oneMessageOfManyBlocks(2_542_647, strings.Repeat("a", 999_991), false))
	reader, ctx := s.overGRPC()
	scope := s.scope(s.mainID)
	loaded, pending := s.loadInRanges(ctx, reader, scope, 1)
	if reads := loaded.reads[row.inputID]; pending == "" || len(reads) != 1 || reads[0].whole || int64(reads[0].bytes) >= loaded.stated[row.inputID] {
		t.Fatalf("the first read holds %+v of %d bytes, continuation %t; want the first range and the rest owed", reads, loaded.stated[row.inputID], pending != "")
	}

	s.repairTheRuntime()
	stale, err := reader.ReadInputContent(ctx, &bridgev1.ReadInputContentRequest{Scope: scope, Continuation: pending})
	if err != nil || stale.GetStale() == nil {
		t.Fatalf("the lost binding's read of the next range = %v, %v; want stale", stale, err)
	}

	apiClient := dbconnect.NewClientForTesting(storagetest.OpenRuntimeRoleDBWithTracer(t, s.workloads, nil))
	sessions := session.NewService(agent.NewService(agent.NewPostgreSQLAgentStore(apiClient)), nil, session.NewPostgreSQLSessionStore(apiClient))
	if _, err := sessions.Delete(s.ctx, workspace.DefaultID, s.sessionID); err != nil {
		t.Fatalf("the API's deletion of the Session: %v", err)
	}
	if _, err := reader.ReadInputContent(ctx, &bridgev1.ReadInputContentRequest{Scope: scope, Continuation: pending}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("the read of the next range of the deleted Session: %v; want FailedPrecondition", err)
	}
}
