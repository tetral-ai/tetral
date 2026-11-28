package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/tetral-ai/tetral/internal/id"
	"github.com/tetral-ai/tetral/internal/sessionrpc"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
)

func (s *rowsSession) overGRPC() (contextReader, context.Context) {
	s.t.Helper()
	endpoint := serveContentBridge(s.t, s.store, map[string]string{"rows-runtime-token": s.scope(s.mainID).GetBinding().GetTargetPodUid()}, nil)
	return grpcContextReader{client: endpoint.Client}, metadata.AppendToOutgoingContext(s.ctx, "authorization", "Bearer rows-runtime-token")
}

func (s *rowsSession) openAssistantRequest() string {
	s.t.Helper()
	opener := s.message("hello")
	s.acceptByTheRuntime(opener)
	s.running(s.mainID, opener)
	if committed := s.commit(s.mainID, opener); committed.GetCommitted() == nil {
		s.t.Fatalf("the opener's commit = %v", committed)
	}
	requestID := id.New("mreq_")
	s.start(s.mainID, requestID, s.through(s.mainID))
	return requestID
}

func (s *rowsSession) assistantEntry(loaded loadedContents, requestID string) (int64, []string) {
	s.t.Helper()
	var sequence int64
	if err := s.admin.QueryRowContext(s.ctx, `SELECT sequence FROM session_messages WHERE workspace_id='default' AND session_id=$1 AND model_request_id=$2`,
		s.sessionID, requestID).Scan(&sequence); err != nil {
		s.t.Fatal(err)
	}
	for index, loadedSequence := range loaded.sequences {
		if loadedSequence == sequence && !loaded.forks[index] {
			return sequence, loaded.parts[index]
		}
	}
	s.t.Fatalf("the load holds no entry %d of %s: %v", sequence, requestID, loaded.sequences)
	return 0, nil
}

func (s *rowsSession) storedParts(sequence int64) []string {
	s.t.Helper()
	var partsJSON string
	if err := s.admin.QueryRowContext(s.ctx, `SELECT COALESCE(json_agg(p.data_json ORDER BY p.part_index), '[]')::text
		FROM session_messages m JOIN session_message_parts p ON p.workspace_id = m.workspace_id AND p.message_id = m.message_id
		WHERE m.workspace_id='default' AND m.session_id=$1 AND m.session_thread_id=$2 AND m.sequence=$3`, s.sessionID, s.mainID, sequence).Scan(&partsJSON); err != nil {
		s.t.Fatal(err)
	}
	var parts []string
	if err := json.Unmarshal([]byte(partsJSON), &parts); err != nil {
		s.t.Fatal(err)
	}
	return parts
}

func grownText(index int) string {
	return strings.Repeat(fmt.Sprintf("part %02d ", index), 15_000_000/8+1)[:15_000_000]
}

func TestAnAssistantEntryGrownPastOneAnswerTravelsInItsStoredPartsOverConsecutiveAnswersThroughGRPC(t *testing.T) {
	for _, c := range []struct {
		name   string
		writes int
		spans  bool
	}{
		{"an entry that fits one answer", 3, false},
		{"an entry grown past one answer", 5, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			s := newRowsSession(t)
			s.configure()
			requestID := s.openAssistantRequest()
			texts := make([]string, 0, c.writes)
			for write := range c.writes {
				texts = append(texts, grownText(write))
				s.answer(s.mainID, requestID, texts[write])
			}
			reader, ctx := s.overGRPC()
			check := func(when string) {
				t.Helper()
				for attempt := range 2 {
					loaded := s.loadAllThrough(ctx, reader, s.scope(s.mainID), nil)
					sequence, parts := s.assistantEntry(loaded, requestID)
					if !reflect.DeepEqual(parts, s.storedParts(sequence)) {
						t.Fatalf("%s, load %d: the entry %d's parts differ from its stored parts", when, attempt+1, sequence)
					}
					var got []string
					for _, part := range parts {
						var block struct {
							Text string `json:"text"`
						}
						if err := json.Unmarshal([]byte(part), &block); err != nil {
							t.Fatal(err)
						}
						got = append(got, block.Text)
					}
					if !reflect.DeepEqual(got, texts) {
						t.Fatalf("%s, load %d: the entry %d holds %d texts; want the %d written, in order, byte for byte", when, attempt+1, sequence, len(got), len(texts))
					}
					span := 0
					for index, loadedSequence := range loaded.sequences {
						if loadedSequence == sequence {
							span = loaded.spans[index]
						}
					}
					if spans := span > 1; spans != c.spans {
						t.Fatalf("%s, load %d: the entry %d travels in %d answers (%v); want more than one %t", when, attempt+1, sequence, span, loaded.sizes, c.spans)
					}
				}
			}
			check("while its request is open")
			if response := s.end(s.mainID, &bridgev1.WriteRequestEndRequest{ModelRequestId: requestID, FinishReason: "end_turn"}); response.GetCommitted() == nil {
				t.Fatalf("the request's end = %v", response)
			}
			check("after its request's end")

			own := s.loadAllThrough(ctx, reader, s.scope(s.mainID), nil)
			sequence, _ := s.assistantEntry(own, requestID)
			childID := s.forkWith(own.sequences)
			for attempt := range 2 {
				loaded := s.loadAllThrough(ctx, reader, s.scope(childID), nil)
				found := false
				for index, loadedSequence := range loaded.sequences {
					if loadedSequence != sequence || !loaded.forks[index] {
						continue
					}
					found = true
					if !reflect.DeepEqual(loaded.parts[index], s.storedParts(sequence)) {
						t.Fatalf("the child's load %d: the fork copy's entry %d differs from the parent's stored parts", attempt+1, sequence)
					}
					if spans := loaded.spans[index] > 1; spans != c.spans {
						t.Fatalf("the child's load %d: the fork copy's entry %d travels in %d answers; want more than one %t", attempt+1, sequence, loaded.spans[index], c.spans)
					}
				}
				if !found {
					t.Fatalf("the child's load %d holds no fork copy entry %d: %v", attempt+1, sequence, loaded.sequences)
				}
			}
		})
	}
}

func TestAContinuationThatOwesTheRestOfAGrownEntryIsRefusedWhenTheEntryChangesAndStaleWhenThePodLosesTheSession(t *testing.T) {
	for _, c := range []struct {
		name          string
		writes        int
		answersBefore int
		settles       bool
	}{
		{"a settlement appends a part after the first of the entry's two answers", 5, 1, true},
		{"a settlement appends a part after the first of the entry's three answers", 9, 1, true},
		{"a settlement appends a part after the second of the entry's three answers", 9, 2, true},
		{"the pod loses the binding after the entry's first answer", 5, 1, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			s := newRowsSession(t)
			s.configure()
			requestID := s.openAssistantRequest()
			for write := range c.writes {
				s.answer(s.mainID, requestID, grownText(write))
			}
			call := s.call(s.mainID, requestID, "call_read", "Read", `{"path":"/tmp/example"}`, "allow")
			var sequence int64
			if err := s.admin.QueryRowContext(s.ctx, `SELECT sequence FROM session_messages WHERE workspace_id='default' AND session_id=$1 AND model_request_id=$2`,
				s.sessionID, requestID).Scan(&sequence); err != nil {
				t.Fatal(err)
			}
			reader, ctx := s.overGRPC()
			scope := s.scope(s.mainID)
			loaded, err := reader.LoadContext(ctx, &bridgev1.LoadContextRequest{Scope: scope})
			if err != nil || loaded.GetContinuation() == "" {
				t.Fatalf("the cold load = continuation %q, %v; want one", loaded.GetContinuation(), err)
			}
			var stated int64
			for _, entry := range loaded.GetEntries() {
				if entry.GetSequence() == sequence && len(entry.GetPartsJson()) == 0 {
					stated = entry.GetContentBytes()
				}
			}
			if stated == 0 {
				t.Fatalf("the cold load states no left-out entry %d", sequence)
			}
			continuation := loaded.GetContinuation()
			selected := s.storedParts(sequence)
			var held int64
			var parts int64
			for answer := range c.answersBefore {
				read, err := reader.ReadInputContent(ctx, &bridgev1.ReadInputContentRequest{Scope: scope, Continuation: continuation})
				entries := read.GetPage().GetEntries()
				if err != nil || len(entries) != 1 || len(read.GetPage().GetContents()) != 0 {
					t.Fatalf("answer %d of the entry = %d entries, %d contents, %v; want only parts of the grown entry", answer+1, len(entries), len(read.GetPage().GetContents()), err)
				}
				entry := entries[0]
				if entry.GetSequence() != sequence || entry.GetForkCopy() || entry.GetFirstPartIndex() != parts || len(entry.GetPartsJson()) == 0 {
					t.Fatalf("answer %d of the entry = entry %d (fork copy %t) from part %d with %d parts; want own entry %d from part %d",
						answer+1, entry.GetSequence(), entry.GetForkCopy(), entry.GetFirstPartIndex(), len(entry.GetPartsJson()), sequence, parts)
				}
				parts += int64(len(entry.GetPartsJson()))
				for _, part := range entry.GetPartsJson() {
					held += int64(len(part))
				}
				if held >= stated || read.GetPage().GetContinuation() == "" {
					t.Fatalf("after answer %d the entry holds %d of its %d stated bytes, continuation %t; want less and a continuation",
						answer+1, held, stated, read.GetPage().GetContinuation() != "")
				}
				continuation = read.GetPage().GetContinuation()
			}
			if c.settles {
				s.settle(s.mainID, call, "a terminal result")
				if changed := s.storedParts(sequence); len(changed) != len(selected)+1 || !reflect.DeepEqual(changed[:len(selected)], selected) {
					t.Fatalf("the settlement leaves the entry %d with %d parts; want the %d selected ones and one appended", sequence, len(changed), len(selected))
				}
				answered := refusedAtTheLatestInPlaceOfTheChangedContent(ctx, t, reader, scope, continuation, sequence, selected, parts)
				t.Run("on this code the refusal comes at the first read after the settlement", func(t *testing.T) {
					if answered != 0 {
						t.Fatalf("%d answers came after the settlement before the refusal; this code refuses the first read", answered)
					}
				})
				return
			}
			s.repairThePod()
			stale, err := reader.ReadInputContent(ctx, &bridgev1.ReadInputContentRequest{Scope: scope, Continuation: continuation})
			if err != nil || stale.GetStale() == nil {
				t.Fatalf("the lost binding's next read of the grown entry = %v, %v; want stale", stale, err)
			}
		})
	}
}

func refusedAtTheLatestInPlaceOfTheChangedContent(ctx context.Context, t *testing.T, reader contextReader, scope *bridgev1.RuntimeScope, continuation string, sequence int64, selected []string, fromPart int64) int {
	t.Helper()
	for answered := 0; ; answered++ {
		read, err := reader.ReadInputContent(ctx, &bridgev1.ReadInputContentRequest{Scope: scope, Continuation: continuation})
		if err != nil {
			if status.Code(err) != codes.FailedPrecondition || !strings.Contains(status.Convert(err).Message(), "names entries that changed") {
				t.Fatalf("read %d after the settlement = %v; want FailedPrecondition naming entries that changed", answered+1, err)
			}
			t.Logf("the read %d after the settlement is refused, after %d answers of unchanged parts", answered+1, answered)
			return answered
		}
		page := read.GetPage()
		if page == nil {
			t.Fatalf("read %d after the settlement answers no page; want parts of the entry %d or the refusal", answered+1, sequence)
		}
		for _, entry := range page.GetEntries() {
			if entry.GetSequence() != sequence || entry.GetForkCopy() || entry.GetFirstPartIndex() != fromPart {
				t.Fatalf("read %d after the settlement holds the entry %d (fork copy %t) from part %d; want the entry %d from part %d",
					answered+1, entry.GetSequence(), entry.GetForkCopy(), entry.GetFirstPartIndex(), sequence, fromPart)
			}
			for _, part := range entry.GetPartsJson() {
				if fromPart >= int64(len(selected)) || part != selected[fromPart] {
					t.Fatalf("read %d after the settlement answers the part %d of the changed entry %d; want the refusal at the latest in its place", answered+1, fromPart, sequence)
				}
				fromPart++
			}
		}
		if len(page.GetContents()) != 0 {
			t.Fatalf("read %d after the settlement answers %d rows after the changed entry %d; want the refusal at the latest in place of its changed content", answered+1, len(page.GetContents()), sequence)
		}
		if page.GetContinuation() == "" {
			t.Fatalf("the load goes to its end at read %d after the settlement with the changed entry %d; want the refusal", answered+1, sequence)
		}
		continuation = page.GetContinuation()
	}
}

func TestAContentAnswerIsBoundAsTheMessageTheClientReceives(t *testing.T) {
	limit := sessionrpc.MaxBridgeAPIGRPCMessageBytes
	answerSize := func(sequence int64, parts []string) int {
		return proto.Size(&bridgev1.ReadInputContentResponse{Outcome: &bridgev1.ReadInputContentResponse_Page{Page: &bridgev1.InputContentPage{
			Entries: []*bridgev1.EntryContent{{Sequence: sequence, PartsJson: parts}},
		}}})
	}
	partsOf := func(texts []string) []string {
		parts := make([]string, 0, len(texts))
		for _, text := range texts {
			encoded, err := json.Marshal(map[string]any{"type": "text", "text": text})
			if err != nil {
				t.Fatal(err)
			}
			parts = append(parts, string(encoded))
		}
		return parts
	}
	textsFor := func(size int) []string {
		texts := []string{strings.Repeat("a", 15_000_000), strings.Repeat("b", 15_000_000), strings.Repeat("c", 15_000_000), strings.Repeat("d", 15_000_000), ""}
		length := size - answerSize(1, partsOf(texts))
		for range 8 {
			texts[4] = strings.Repeat("e", length)
			got := answerSize(1, partsOf(texts))
			if got == size {
				return texts
			}
			length += size - got
		}
		t.Fatalf("no texts make an answer of %d bytes", size)
		return nil
	}
	for _, c := range []struct {
		name      string
		answer    int
		delivered bool
	}{
		{"five parts whose answer is exactly the method's largest message", limit, true},
		{"five parts whose answer is one byte larger", limit + 1, false},
		{"five parts whose page is exactly the method's largest message", limit + 5, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			s := newRowsSession(t)
			s.configure()
			opener := s.message("hello")
			s.acceptByTheRuntime(opener)
			s.running(s.mainID, opener)
			if committed := s.commit(s.mainID, opener); committed.GetCommitted() == nil {
				t.Fatalf("the opener's commit = %v", committed)
			}
			s.compactSaying(id.New("mreq_"), "a summary")
			requestID := id.New("mreq_")
			s.start(s.mainID, requestID, s.through(s.mainID))
			texts := textsFor(c.answer)
			for _, text := range texts {
				s.answer(s.mainID, requestID, text)
			}

			var sequence int64
			if err := s.admin.QueryRowContext(s.ctx, `SELECT sequence FROM session_messages WHERE workspace_id='default' AND session_id=$1 AND model_request_id=$2`,
				s.sessionID, requestID).Scan(&sequence); err != nil {
				t.Fatal(err)
			}
			stored := s.storedParts(sequence)
			if !reflect.DeepEqual(stored, partsOf(texts)) || answerSize(sequence, stored) != c.answer {
				t.Fatalf("the stored entry %d = %d parts; want the five parts whose answer is %d bytes", sequence, len(stored), c.answer)
			}

			reader, ctx := s.overGRPC()
			loaded, err := reader.LoadContext(ctx, &bridgev1.LoadContextRequest{Scope: s.scope(s.mainID)})
			if err != nil || loaded.GetContinuation() == "" {
				t.Fatalf("the cold load = continuation %q, %v; want the entry's content left out", loaded.GetContinuation(), err)
			}
			continuation := loaded.GetContinuation()
			var received []string
			var answers []int
			for continuation != "" {
				read, err := reader.ReadInputContent(ctx, &bridgev1.ReadInputContentRequest{Scope: s.scope(s.mainID), Continuation: continuation})
				if err != nil {
					t.Fatalf("read %d of the entry: %v", len(answers)+1, err)
				}
				entries := read.GetPage().GetEntries()
				if len(entries) != 1 || entries[0].GetSequence() != sequence || entries[0].GetFirstPartIndex() != int64(len(received)) {
					t.Fatalf("read %d = %d entries; want the entry %d from part %d", len(answers)+1, len(entries), sequence, len(received))
				}
				received = append(received, entries[0].GetPartsJson()...)
				answers = append(answers, proto.Size(read))
				continuation = read.GetPage().GetContinuation()
			}
			if !reflect.DeepEqual(received, stored) {
				t.Fatalf("the reads hold %d parts; want the five stored parts in order", len(received))
			}
			if c.delivered {
				if len(answers) != 1 || answers[0] != c.answer {
					t.Fatalf("the answers = %v; want one of %d bytes", answers, c.answer)
				}
				return
			}
			if len(answers) != 2 || answers[0] > limit || answers[1] > limit {
				t.Fatalf("the answers = %v; want two, each at most %d bytes, the last part carried to the second", answers, limit)
			}
		})
	}
}
