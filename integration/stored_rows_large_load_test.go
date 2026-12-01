package integration

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"github.com/tetral-ai/tetral/internal/agent"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/id"
	"github.com/tetral-ai/tetral/internal/queue"
	"github.com/tetral-ai/tetral/internal/session"
	"github.com/tetral-ai/tetral/internal/sessionevent"
	"github.com/tetral-ai/tetral/internal/sessionrpc"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	"github.com/tetral-ai/tetral/internal/workspace"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
)

type loadedContents struct {
	texts     []string
	statuses  map[string]string
	kinds     map[string]string
	runs      map[string]string
	order     []string
	entries   []string
	sequences []int64
	forks     []bool
	parts     [][]string
	answers   []int
	spans     []int
	sizes     []string
}

type contextReader interface {
	LoadContext(context.Context, *bridgev1.LoadContextRequest) (*bridgev1.LoadContextResponse, error)
	ReadInputContent(context.Context, *bridgev1.ReadInputContentRequest) (*bridgev1.ReadInputContentResponse, error)
}

type grpcContextReader struct {
	client bridgev1.AgentRuntimeBridgeServiceClient
}

func (r grpcContextReader) LoadContext(ctx context.Context, request *bridgev1.LoadContextRequest) (*bridgev1.LoadContextResponse, error) {
	return r.client.LoadContext(ctx, request)
}

func (r grpcContextReader) ReadInputContent(ctx context.Context, request *bridgev1.ReadInputContentRequest) (*bridgev1.ReadInputContentResponse, error) {
	return r.client.ReadInputContent(ctx, request)
}

func largeText(index int) string {
	return strings.Repeat(fmt.Sprintf("message %03d ", index), 1_000_000/12+1)[:1_000_000]
}

func (l *loadedContents) add(t *testing.T, inputID, contentJSON string) {
	t.Helper()
	var items []struct {
		Content []struct {
			Text string `json:"text"`
		} `json:"content"`
	}
	if err := json.Unmarshal([]byte(contentJSON), &items); err != nil {
		t.Fatalf("the content of %s: %v", inputID, err)
	}
	l.order = append(l.order, inputID)
	for _, item := range items {
		for _, block := range item.Content {
			l.texts = append(l.texts, block.Text)
		}
	}
}

func (l *loadedContents) addEntry(t *testing.T, sequence int64, forkCopy bool, contentBytes int64, parts []string) {
	t.Helper()
	var total int64
	for _, part := range parts {
		total += int64(len(part))
		var block struct {
			Text string `json:"text"`
		}
		if err := json.Unmarshal([]byte(part), &block); err != nil {
			t.Fatalf("a part of the entry %d: %v", sequence, err)
		}
		l.entries = append(l.entries, block.Text)
	}
	if total != contentBytes {
		t.Fatalf("the entry %d holds %d bytes of parts; its content_bytes is %d", sequence, total, contentBytes)
	}
	l.sequences = append(l.sequences, sequence)
	l.forks = append(l.forks, forkCopy)
	l.parts = append(l.parts, parts)
	l.answers = append(l.answers, len(l.sizes)-1)
}

func (l *loadedContents) checkAnswerSize(t *testing.T, method string, answer proto.Message) {
	t.Helper()
	size := proto.Size(answer)
	l.sizes = append(l.sizes, fmt.Sprintf("%s=%d", method, size))
	if size > sessionrpc.MaxBridgeAPIGRPCMessageBytes {
		t.Fatalf("the %s answer holds %d bytes; its method's largest message is %d", method, size, sessionrpc.MaxBridgeAPIGRPCMessageBytes)
	}
}

func (s *rowsSession) loadAll(scope *bridgev1.RuntimeScope, beforeEachPage func()) loadedContents {
	s.t.Helper()
	return s.loadAllThrough(s.ctx, s.bridge, scope, beforeEachPage)
}

func (s *rowsSession) loadAllThrough(ctx context.Context, reader contextReader, scope *bridgev1.RuntimeScope, beforeEachPage func()) loadedContents {
	s.t.Helper()
	loaded, err := reader.LoadContext(ctx, &bridgev1.LoadContextRequest{Scope: scope})
	if err != nil {
		s.t.Fatalf("the cold load: %v", err)
	}
	out := loadedContents{statuses: map[string]string{}, kinds: map[string]string{}, runs: map[string]string{}}
	out.checkAnswerSize(s.t, "LoadContext", loaded)
	type leftOut struct {
		entry    *bridgev1.LoadedEntry
		forkCopy bool
	}
	var pending []leftOut
	walk := func(entries []*bridgev1.LoadedEntry, forkCopy bool) {
		for _, entry := range entries {
			switch {
			case len(entry.GetPartsJson()) > 0 && len(pending) > 0:
				s.t.Fatalf("the load holds the parts of the entry %d (fork copy %t) after an entry whose content it left out", entry.GetSequence(), forkCopy)
			case len(entry.GetPartsJson()) > 0:
				out.addEntry(s.t, entry.GetSequence(), forkCopy, entry.GetContentBytes(), entry.GetPartsJson())
				out.spans = append(out.spans, 1)
			case entry.GetContentBytes() > 0:
				pending = append(pending, leftOut{entry: entry, forkCopy: forkCopy})
			}
		}
	}
	walk(loaded.GetForkCopy().GetEntries(), true)
	walk(loaded.GetEntries(), false)
	for _, input := range loaded.GetInputs() {
		out.statuses[input.GetRuntimeInputId()] = input.GetStatus()
		out.kinds[input.GetRuntimeInputId()] = input.GetInputKind()
		out.runs[input.GetRuntimeInputId()] = input.GetRunId()
		if input.ContentJson != nil {
			if len(pending) > 0 {
				s.t.Fatalf("the load holds the content of %s before the content of the entry %d", input.GetRuntimeInputId(), pending[0].entry.GetSequence())
			}
			out.add(s.t, input.GetRuntimeInputId(), input.GetContentJson())
		}
	}
	var partial []string
	partialFrom := 0
	for continuation := loaded.GetContinuation(); continuation != ""; {
		if beforeEachPage != nil {
			beforeEachPage()
		}
		read, err := reader.ReadInputContent(ctx, &bridgev1.ReadInputContentRequest{Scope: scope, Continuation: continuation})
		if err != nil {
			s.t.Fatalf("the content read: %v", err)
		}
		out.checkAnswerSize(s.t, "ReadInputContent", read)
		page := read.GetPage()
		if page == nil || len(page.GetEntries())+len(page.GetContents()) == 0 {
			s.t.Fatalf("the content read = %v; want a page", read)
		}
		for index, entry := range page.GetEntries() {
			if len(pending) == 0 || entry.GetSequence() != pending[0].entry.GetSequence() || entry.GetForkCopy() != pending[0].forkCopy {
				s.t.Fatalf("the page holds the entry %d (fork copy %t); want the next left-out entry of %d", entry.GetSequence(), entry.GetForkCopy(), len(pending))
			}
			if entry.GetFirstPartIndex() != int64(len(partial)) || len(entry.GetPartsJson()) == 0 {
				s.t.Fatalf("the page holds %d parts of the entry %d from its part %d; want parts from part %d", len(entry.GetPartsJson()), entry.GetSequence(), entry.GetFirstPartIndex(), len(partial))
			}
			if len(partial) == 0 {
				partialFrom = len(out.sizes) - 1
			}
			partial = append(partial, entry.GetPartsJson()...)
			var held int64
			for _, part := range partial {
				held += int64(len(part))
			}
			if held < pending[0].entry.GetContentBytes() {
				if index != len(page.GetEntries())-1 || len(page.GetContents()) > 0 || page.GetContinuation() == "" {
					s.t.Fatalf("the page goes on after %d of the %d bytes of the entry %d", held, pending[0].entry.GetContentBytes(), entry.GetSequence())
				}
				continue
			}
			out.addEntry(s.t, entry.GetSequence(), entry.GetForkCopy(), pending[0].entry.GetContentBytes(), partial)
			out.spans = append(out.spans, len(out.sizes)-partialFrom)
			partial = nil
			pending = pending[1:]
		}
		for _, content := range page.GetContents() {
			if len(pending) > 0 {
				s.t.Fatalf("the page holds the content of %s before the content of the entry %d", content.GetRuntimeInputId(), pending[0].entry.GetSequence())
			}
			out.add(s.t, content.GetRuntimeInputId(), content.GetContentJson())
		}
		continuation = page.GetContinuation()
	}
	if len(pending) > 0 {
		s.t.Fatalf("the load ended with the content of %d entries left out", len(pending))
	}
	return out
}

func (s *rowsSession) acceptInDeliverableRows(texts []string) []string {
	s.t.Helper()
	var rows []string
	for start := 0; start < len(texts); start += 3 {
		events := make([]sessionevent.IncomingEvent, 0, 3)
		for _, text := range texts[start:min(start+3, len(texts))] {
			events = append(events, sessionevent.IncomingEvent{Type: sessionevent.EventTypeUserMessage, Content: []sessionevent.ContentBlock{{Type: "text", Text: text}}})
		}
		accepted := s.accept(events...)
		if len(accepted) != 1 {
			s.t.Fatalf("the request of %d messages made the rows %v; want one", len(events), accepted)
		}
		rows = append(rows, accepted...)
	}
	return rows
}

func TestALargeColdLoadReturnsEachAcceptedMessageOnceInParts(t *testing.T) {
	s := newRowsSession(t)
	s.configure()
	var accepted []string
	var inputIDs []string
	for request := range 23 {
		events := make([]sessionevent.IncomingEvent, 0, 3)
		for message := range 3 {
			text := largeText(request*3 + message)
			accepted = append(accepted, text)
			events = append(events, sessionevent.IncomingEvent{Type: sessionevent.EventTypeUserMessage, Content: []sessionevent.ContentBlock{{Type: "text", Text: text}}})
		}
		rows := s.accept(events...)
		if len(rows) != 1 {
			t.Fatalf("the request %d made the rows %v; want one", request, rows)
		}
		inputIDs = append(inputIDs, rows...)
	}
	compare := func(name string, got loadedContents, want []string) {
		t.Helper()
		if len(got.texts) != len(want) {
			t.Fatalf("%s holds %d messages; want %d", name, len(got.texts), len(want))
		}
		for index := range want {
			if got.texts[index] != want[index] {
				t.Fatalf("%s: message %d differs from the accepted one", name, index)
			}
		}
		for _, inputID := range got.order {
			if stored := s.mailbox(inputID); got.statuses[inputID] != stored {
				t.Fatalf("%s: the row of %s is %q; want its stored status %q", name, inputID, got.statuses[inputID], stored)
			}
		}
	}

	first := s.scope(s.mainID)
	var later, laterID string
	firstLoad := s.loadAll(first, func() {
		if later == "" {
			later = largeText(69)
			laterID = s.accept(sessionevent.IncomingEvent{Type: sessionevent.EventTypeUserMessage, Content: []sessionevent.ContentBlock{{Type: "text", Text: later}}})[0]
		}
	})
	if later == "" {
		t.Fatal("the first load had no continuation")
	}
	compare("the first load", firstLoad, accepted)
	t.Logf("the first load answers: %v", firstLoad.sizes)

	all := append(append([]string{}, accepted...), later)
	allIDs := append(append([]string{}, inputIDs...), laterID)
	again, err := s.bridge.LoadContext(s.ctx, &bridgev1.LoadContextRequest{Scope: first})
	if err != nil || again.GetContinuation() == "" {
		t.Fatalf("the first client's second load = continuation %q, %v; want one", again.GetContinuation(), err)
	}
	if size := proto.Size(again); size > sessionrpc.MaxBridgeAPIGRPCMessageBytes {
		t.Fatalf("the LoadContext answer holds %d bytes; its method's largest message is %d", size, sessionrpc.MaxBridgeAPIGRPCMessageBytes)
	}

	s.unbind()
	s.startNewRuntime()
	firstJob := s.leaseInput(inputIDs[0])
	s.prepare(firstJob)
	second := s.scope(s.mainID)
	secondLoad := s.loadAll(second, nil)
	compare("the second client's load", secondLoad, all)

	stale, err := s.bridge.ReadInputContent(s.ctx, &bridgev1.ReadInputContentRequest{Scope: first, Continuation: again.GetContinuation()})
	if err != nil || stale.GetStale() == nil {
		t.Fatalf("the first client's next read = %v, %v; want stale", stale, err)
	}

	s.acceptLeasedByTheRuntime(inputIDs[0], firstJob)
	for _, inputID := range allIDs[1:] {
		s.acceptByTheRuntime(inputID)
	}
	var delivered []string
	for _, command := range s.runtime.received() {
		if command.kind != "messages" {
			t.Fatalf("the runtime received a %s command of %s; want the messages of every row", command.kind, command.inputID)
		}
		delivered = append(delivered, command.texts...)
	}
	if !reflect.DeepEqual(delivered, all) {
		t.Fatalf("the runtime received %d messages; want the %d accepted messages in order", len(delivered), len(all))
	}
	runID := s.running(s.mainID, allIDs...)
	for _, inputID := range allIDs {
		if committed := s.commit(s.mainID, inputID); committed.GetCommitted() == nil {
			t.Fatalf("the commit of %s = %v; want committed", inputID, committed)
		}
	}
	if requests, compactions := s.count(`SELECT count(*) FROM session_model_requests WHERE workspace_id='default' AND session_id=$1`),
		s.count(`SELECT count(*) FROM session_messages WHERE workspace_id='default' AND session_id=$1 AND kind='compaction'`); requests != 0 || compactions != 0 {
		t.Fatalf("the commits left %d model requests and %d compactions; want none", requests, compactions)
	}
	held, err := s.bridge.LoadContext(s.ctx, &bridgev1.LoadContextRequest{Scope: second})
	if err != nil || held.GetContinuation() == "" {
		t.Fatalf("the second client's load after the commits = continuation %q, %v; want one", held.GetContinuation(), err)
	}

	s.unbind()
	s.startNewRuntime()
	recovery := s.leaseRecovery()
	s.prepare(recovery)
	s.ack(recovery)
	fresh := s.scope(s.mainID)
	if fresh.GetBinding().GetBindingId() == second.GetBinding().GetBindingId() {
		t.Fatalf("the Session is still bound to %s", second.GetBinding().GetBindingId())
	}
	compareCommitted := func(name string, got loadedContents) {
		t.Helper()
		if len(got.entries) != len(all) {
			t.Fatalf("%s holds %d entries; want the %d committed messages", name, len(got.entries), len(all))
		}
		for index := range all {
			if got.entries[index] != all[index] {
				t.Fatalf("%s: the entry %d differs from the committed message", name, index)
			}
			if index > 0 && got.sequences[index] <= got.sequences[index-1] {
				t.Fatalf("%s: the entries arrive in the order %v; want each once in history order", name, got.sequences)
			}
		}
		for _, inputID := range allIDs {
			if got.statuses[inputID] != "committed" || got.runs[inputID] != runID {
				t.Fatalf("%s: the row of %s is %q in run %q; want committed in %s", name, inputID, got.statuses[inputID], got.runs[inputID], runID)
			}
		}
		if len(got.texts) != len(all) || !reflect.DeepEqual(got.order, allIDs) {
			t.Fatalf("%s holds %d row messages of the rows %v; want %d of %v", name, len(got.texts), got.order, len(all), allIDs)
		}
	}
	freshLoad := s.loadAll(fresh, nil)
	compareCommitted("the fresh binding's load", freshLoad)
	t.Logf("the fresh binding's load answers: %v", freshLoad.sizes)
	repeated := s.loadAll(fresh, nil)
	compareCommitted("the fresh binding's second load", repeated)
	t.Logf("the fresh binding's second load answers: %v", repeated.sizes)
	if !reflect.DeepEqual(repeated.entries, freshLoad.entries) || !reflect.DeepEqual(repeated.sequences, freshLoad.sequences) ||
		!reflect.DeepEqual(repeated.texts, freshLoad.texts) || !reflect.DeepEqual(repeated.statuses, freshLoad.statuses) || !reflect.DeepEqual(repeated.runs, freshLoad.runs) {
		t.Fatal("the fresh binding's second load differs from its first")
	}
	lost, err := s.bridge.ReadInputContent(s.ctx, &bridgev1.ReadInputContentRequest{Scope: second, Continuation: held.GetContinuation()})
	if err != nil || lost.GetStale() == nil {
		t.Fatalf("the lost binding's next read = %v, %v; want stale", lost, err)
	}

	childID := s.forkWith(freshLoad.sequences)
	reader, ctx := s.overGRPC()
	for attempt := range 2 {
		child := s.loadAllThrough(ctx, reader, s.scope(childID), nil)
		var inherited []string
		var sequences []int64
		for index, entry := range child.entries {
			if child.forks[index] {
				inherited = append(inherited, entry)
				sequences = append(sequences, child.sequences[index])
			}
		}
		if !reflect.DeepEqual(sequences, freshLoad.sequences) || !reflect.DeepEqual(inherited, all) {
			t.Fatalf("the child's load %d holds a fork copy of %d entries; want the %d committed messages in their order", attempt+1, len(inherited), len(all))
		}
		t.Logf("the child's load %d answers: %v", attempt+1, child.sizes)
	}

	if idle := s.idle(s.mainID, runID, "end_turn"); idle.GetCommitted() == nil {
		t.Fatalf("the idle of the run = %v", idle)
	}
	reload, err := s.bridge.LoadContext(s.ctx, &bridgev1.LoadContextRequest{Scope: fresh})
	if err != nil || reload.GetContinuation() == "" {
		t.Fatalf("the fresh binding's load for the deletion = %v, %v", reload.GetContinuation(), err)
	}
	pending := reload.GetContinuation()
	apiClient := dbconnect.NewClientForTesting(storagetest.OpenRuntimeRoleDBWithTracer(t, s.workloads, nil))
	sessions := session.NewService(agent.NewService(agent.NewPostgreSQLAgentStore(apiClient)), nil, session.NewPostgreSQLSessionStore(apiClient))
	if _, err := sessions.Delete(s.ctx, workspace.DefaultID, s.sessionID); err != nil {
		t.Fatalf("the API's deletion of the Session: %v", err)
	}
	if _, err := s.bridge.ReadInputContent(s.ctx, &bridgev1.ReadInputContentRequest{Scope: fresh, Continuation: pending}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("the read of the deleted Session: %v; want FailedPrecondition", err)
	}
}

type receiptReader struct {
	t     *testing.T
	s     *rowsSession
	ctx   context.Context
	grpc  bridgev1.AgentRuntimeBridgeServiceClient
	scope *bridgev1.RuntimeScope
}

func (s *rowsSession) receiptReaderOverGRPC(token string) *receiptReader {
	s.t.Helper()
	scope := s.scope(s.mainID)
	endpoint := serveContentBridge(s.t, s.store, map[string]string{token: scope.GetBinding().GetTargetRuntimeId()}, nil)
	return &receiptReader{t: s.t, s: s, ctx: metadata.AppendToOutgoingContext(s.ctx, "authorization", "Bearer "+token), grpc: endpoint.Client, scope: scope}
}

func (r *receiptReader) commit(interrupt string, lease *queue.Job) *bridgev1.CommitInputsCommitted {
	r.t.Helper()
	request := commitInterruptRequest(r.s, interrupt, interruptLease(lease))
	request.Scope = r.scope
	reply, err := r.grpc.CommitInputs(r.ctx, request)
	if err != nil || reply.GetCommitted() == nil {
		r.t.Fatalf("the interrupt's commit through gRPC = %v, %v; want committed", reply, err)
	}
	return reply.GetCommitted()
}

func (r *receiptReader) read(continuation string) (*bridgev1.CommitInputsCommitted, []int) {
	r.t.Helper()
	var joined []byte
	var sizes []int
	var total int64
	var digest []byte
	for continuation != "" {
		reply, err := r.grpc.ReadInputContent(r.ctx, &bridgev1.ReadInputContentRequest{Scope: r.scope, Continuation: continuation})
		if err != nil || reply.GetPage().GetReceipt() == nil {
			r.t.Fatalf("the receipt read %d = %v, %v; want a range", len(sizes)+1, reply, err)
		}
		sizes = append(sizes, proto.Size(reply))
		receipt := reply.GetPage().GetReceipt()
		if len(sizes) == 1 {
			total, digest = receipt.GetTotalBytes(), receipt.GetDigest()
		}
		if receipt.GetOffset() != int64(len(joined)) || receipt.GetTotalBytes() != total || !bytes.Equal(receipt.GetDigest(), digest) {
			r.t.Fatalf("the receipt range %d starts at %d of %d; want it at %d of %d under one digest", len(sizes), receipt.GetOffset(), receipt.GetTotalBytes(), len(joined), total)
		}
		joined = append(joined, receipt.GetData()...)
		continuation = reply.GetPage().GetContinuation()
	}
	if sum := sha256.Sum256(joined); int64(len(joined)) != total || !bytes.Equal(sum[:], digest) {
		r.t.Fatalf("the joined receipt holds %d of %d bytes or another digest", len(joined), total)
	}
	decoded := &bridgev1.CommitInputsCommitted{}
	if err := proto.Unmarshal(joined, decoded); err != nil {
		r.t.Fatal(err)
	}
	return decoded, sizes
}

func (s *rowsSession) storedReceipt(interrupt string) *bridgev1.CommitInputsCommitted {
	s.t.Helper()
	stored := &bridgev1.CommitInputsCommitted{}
	if err := protojson.Unmarshal([]byte(s.queryString(`SELECT receipt_json FROM session_bridge_operations WHERE workspace_id='default' AND session_id=$1 AND operation='commit_inputs' AND idempotency_key=$2`, interrupt)), stored); err != nil {
		s.t.Fatal(err)
	}
	return stored
}

type takenMessages struct {
	s         *rowsSession
	texts     []string
	rows      []string
	interrupt string
	leased    *queue.Job
	call      string
	cancelled string
}

type besideTheTaken int

const (
	takenAlone besideTheTaken = iota
	withACallAndAnUntakenRow
)

func (s *rowsSession) interruptTaking(large int, extra int, beside besideTheTaken) *takenMessages {
	s.t.Helper()
	taken := &takenMessages{s: s}
	accept := func(texts ...string) {
		events := make([]sessionevent.IncomingEvent, 0, len(texts))
		for _, text := range texts {
			taken.texts = append(taken.texts, text)
			events = append(events, sessionevent.IncomingEvent{Type: sessionevent.EventTypeUserMessage, Content: []sessionevent.ContentBlock{{Type: "text", Text: text}}})
		}
		taken.rows = append(taken.rows, s.accept(events...)...)
	}
	for start := 0; start < large; start += 3 {
		var texts []string
		for index := start; index < min(start+3, large); index++ {
			texts = append(texts, largeText(index))
		}
		accept(texts...)
	}
	if extra > 0 {
		accept(strings.Repeat("x", extra))
	}
	for _, row := range taken.rows {
		s.acceptByTheRuntime(row)
	}
	s.running(s.mainID, taken.rows...)
	if beside == withACallAndAnUntakenRow {
		request := id.New("mreq_")
		s.start(s.mainID, request, s.through(s.mainID))
		taken.call = s.call(s.mainID, request, id.New("call_"), "Read", `{"file_path":"notes"}`, "allow")
		taken.cancelled = s.message("a message no run took")
		s.acceptByTheRuntime(taken.cancelled)
	}
	taken.interrupt = s.interrupt(s.mainID)
	taken.leased = s.leaseInput(taken.interrupt)
	if plan, err := s.runner.PrepareRuntimeCommand(s.ctx, s.runtimeJob(taken.leased)); err != nil || plan.Interrupt == nil {
		s.t.Fatalf("the interrupt's preparation = %+v, %v", plan, err)
	}
	return taken
}

func (m *takenMessages) requireEachEffectOnce(later int) {
	s := m.s
	s.t.Helper()
	for _, row := range m.rows {
		if status, entries := s.mailbox(row), s.count(`SELECT count(*) FROM session_messages WHERE workspace_id='default' AND session_id=$1 AND input_key LIKE $2 || ':%'`, row); status != "committed" || entries == 0 {
			s.t.Fatalf("the taken row %s is %s with %d history entries; want it committed with its entries", row, status, entries)
		}
	}
	if entries := s.count(`SELECT count(*) FROM session_messages WHERE workspace_id='default' AND session_id=$1 AND kind='user' AND input_key IS NOT NULL`); entries != len(m.texts)+later {
		s.t.Fatalf("the history holds %d user entries; want each of the %d taken messages once and %d later", entries, len(m.texts), later)
	}
}

func (m *takenMessages) requireEntriesOfTheTakenMessages(committed *bridgev1.CommitInputsCommitted) {
	m.s.t.Helper()
	entries := committed.GetInterrupt().GetCommittedEntries()
	if len(entries) != len(m.texts) {
		m.s.t.Fatalf("the receipt holds %d entries; want the %d taken messages", len(entries), len(m.texts))
	}
	for index, entry := range entries {
		var block struct {
			Text string `json:"text"`
		}
		if len(entry.GetPartsJson()) != 1 || json.Unmarshal([]byte(entry.GetPartsJson()[0]), &block) != nil || block.Text != m.texts[index] {
			m.s.t.Fatalf("the receipt's entry %d is not the message taken in its place", index)
		}
	}
}

func (r *receiptReader) answered(committed *bridgev1.CommitInputsCommitted, stored *bridgev1.CommitInputsCommitted) (string, *bridgev1.CommitInputsCommitted) {
	r.t.Helper()
	if continuation := committed.GetReceiptContinuation(); continuation != "" {
		decoded, sizes := r.read(continuation)
		over := 0
		for _, size := range sizes {
			if size > sessionrpc.MaxBridgeAPIGRPCMessageBytes {
				over++
			}
		}
		r.t.Logf("the receipt took %d reads of %v bytes", len(sizes), sizes)
		return fmt.Sprintf("by reads, %d over the limit, equal=%t", over, proto.Equal(decoded, stored)), decoded
	}
	return fmt.Sprintf("in one answer, equal=%t", proto.Equal(committed, stored)), committed
}

func TestAnInterruptsCommitThatDoesNotFitOneAnswerIsCompletedFromItsStoredReceiptOnTheCommitAndItsRepeat(t *testing.T) {
	limit := sessionrpc.MaxBridgeAPIGRPCMessageBytes
	const probe = 100_000
	wholeAnswer := func(stored *bridgev1.CommitInputsCommitted) int {
		return proto.Size(&bridgev1.CommitInputsResponse{Outcome: &bridgev1.CommitInputsResponse_Committed{Committed: stored}})
	}
	beyondTheProbe := func(t *testing.T, over int) int {
		t.Helper()
		s := newRowsSession(t)
		s.configure()
		taken := s.interruptTaking(67, probe, takenAlone)
		s.receiptReaderOverGRPC("receipt-runtime-probe").commit(taken.interrupt, taken.leased)
		return probe + limit + over - wholeAnswer(s.storedReceipt(taken.interrupt))
	}
	const inOneAnswer, byReads = "in one answer, equal=true", "by reads, 0 over the limit, equal=true"
	for _, c := range []struct {
		name  string
		large int
		extra func(*testing.T) int
		whole int
		want  string
	}{
		{"67 messages", 67, func(*testing.T) int { return 0 }, 0, inOneAnswer},
		{"67 messages and one that makes the answer exactly the largest message", 67, func(t *testing.T) int { return beyondTheProbe(t, 0) }, limit, inOneAnswer},
		{"67 messages and one that makes the answer a byte larger", 67, func(t *testing.T) int { return beyondTheProbe(t, 1) }, limit + 1, byReads},
		{"68 messages", 68, func(*testing.T) int { return 0 }, 0, byReads},
	} {
		t.Run(c.name, func(t *testing.T) {
			extra := c.extra(t)
			s := newRowsSession(t)
			s.configure()
			beside := takenAlone
			if c.large == 68 {
				beside = withACallAndAnUntakenRow
			}
			taken := s.interruptTaking(c.large, extra, beside)
			reader := s.receiptReaderOverGRPC("receipt-runtime-a")
			first := reader.commit(taken.interrupt, taken.leased)
			s.ack(taken.leased)
			stored := s.storedReceipt(taken.interrupt)
			whole := wholeAnswer(stored)
			firstAnswer, firstApplied := reader.answered(first, stored)
			if runID, _ := s.openRun(s.mainID, "a message after the commit"); runID == "" {
				t.Fatal("no run took the later message")
			}
			againAnswer, _ := reader.answered(reader.commit(taken.interrupt, taken.leased), stored)
			if got := firstAnswer + " | " + againAnswer; got != c.want+" | "+c.want {
				t.Fatalf("the commit and its repeat of an answer of %d bytes answered %s; want %s on both", whole, got, c.want)
			}
			if c.whole != 0 && whole != c.whole {
				t.Fatalf("the whole answer holds %d bytes; want exactly %d", whole, c.whole)
			}
			taken.requireEntriesOfTheTakenMessages(firstApplied)
			if beside == withACallAndAnUntakenRow {
				var closed []string
				for _, result := range firstApplied.GetInterrupt().GetInterruptToolResults() {
					closed = append(closed, result.GetToolUseEventId())
				}
				got := fmt.Sprintf("closed %v cancelled %v", closed, firstApplied.GetInterrupt().GetCancelledRuntimeInputIds())
				if want := fmt.Sprintf("closed [%s] cancelled [%s]", taken.call, taken.cancelled); got != want {
					t.Fatalf("the joined receipt holds %s; want %s beside the taken entries", got, want)
				}
				if status := s.mailbox(taken.cancelled); status != "cancelled" {
					t.Fatalf("the untaken row is %s; want cancelled", status)
				}
			}
			if c.large == 68 {
				continuation := first.GetReceiptContinuation()
				s.unbind()
				s.startNewRuntime()
				recovery := s.leaseRecovery()
				s.prepare(recovery)
				s.ack(recovery)
				runtimeB := s.receiptReaderOverGRPC("receipt-runtime-b")
				stale, staleErr := reader.grpc.ReadInputContent(reader.ctx, &bridgev1.ReadInputContentRequest{Scope: reader.scope, Continuation: continuation})
				_, foreignErr := runtimeB.grpc.ReadInputContent(runtimeB.ctx, &bridgev1.ReadInputContentRequest{Scope: runtimeB.scope, Continuation: continuation})
				repeated := runtimeB.commit(taken.interrupt, taken.leased)
				ownFirst := int64(-1)
				if own := repeated.GetReceiptContinuation(); own != "" {
					read, err := runtimeB.grpc.ReadInputContent(runtimeB.ctx, &bridgev1.ReadInputContentRequest{Scope: runtimeB.scope, Continuation: own})
					if err != nil {
						t.Fatalf("runtime B's read of its own continuation: %v", err)
					}
					ownFirst = read.GetPage().GetReceipt().GetOffset()
				}
				repeatedAnswer, _ := runtimeB.answered(repeated, stored)
				got := fmt.Sprintf("A stale=%t %v; B with A's continuation %v; B's repeat %s from byte %d", stale.GetStale() != nil, staleErr, status.Code(foreignErr), repeatedAnswer, ownFirst)
				if want := "A stale=true <nil>; B with A's continuation FailedPrecondition; B's repeat by reads, 0 over the limit, equal=true from byte 0"; got != want {
					t.Fatalf("after the Session moved from runtime A to runtime B: %s; want %s", got, want)
				}
			}
			taken.requireEachEffectOnce(1)
		})
	}
}
