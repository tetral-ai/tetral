package integration

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/url"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/blob"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	internaleventstream "github.com/tetral-ai/tetral/internal/eventstream"
	"github.com/tetral-ai/tetral/internal/sessionevent"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	"github.com/tetral-ai/tetral/internal/workspace"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
)

type backlogPictures struct {
	encoded []string
	keys    []string
}

func objectKeyOf(file []byte) string {
	sum := sha256.Sum256(file)
	return "attachments/" + string(workspace.DefaultID) + "/" + hex.EncodeToString(sum[:])
}

func (p backlogPictures) carried(payloads ...string) []int {
	var out []int
	for _, payload := range payloads {
		for index, encoded := range p.encoded {
			if strings.Contains(payload, encoded) {
				out = append(out, index)
			}
		}
	}
	return out
}

func (p backlogPictures) assertReads(t *testing.T, label string, returned []int, reads []string) {
	t.Helper()
	var want []string
	for _, index := range returned {
		want = append(want, p.keys[index])
	}
	next := len(p.keys)
	if len(returned) > 0 {
		next = returned[len(returned)-1] + 1
	}
	if reflect.DeepEqual(reads, want) || (next < len(p.keys) && reflect.DeepEqual(reads, append(want, p.keys[next]))) {
		return
	}
	t.Fatalf("%s returned the pictures %v and read the objects %v; want the objects of the pictures it returned, then at most the next picture's", label, returned, p.readNames(reads))
}

func (p backlogPictures) readNames(reads []string) []int {
	names := make([]int, 0, len(reads))
	for _, read := range reads {
		name := -1
		for index, key := range p.keys {
			if key == read {
				name = index
			}
		}
		names = append(names, name)
	}
	return names
}

func TestAPageOrABatchReadsTheObjectsOfTheEventsItReturnsAndAtMostTheNextEventsObjects(t *testing.T) {
	const bound = 300_000
	e := startAttachmentEdgeWith(t, publicEdgeSettings{env: publicEdgeEnv{"TETRAL_SESSION_EVENT_BODY_BYTE_CAP": strconv.Itoa(bound)}, renderedBytes: bound})
	var pictures backlogPictures
	for index := range 6 {
		picture := pngFile(t, 10+index, 10, 100_000)
		pictures.encoded = append(pictures.encoded, base64.StdEncoding.EncodeToString(picture))
		pictures.keys = append(pictures.keys, objectKeyOf(picture))
		e.d.request(t, http.MethodPost, e.eventsPath(), e.message(imageBlock("image/png", picture)))
	}
	e.objects.takeReads()

	listed := func(query, page string) ([]int, *string) {
		t.Helper()
		path := e.eventsPath() + query
		if page != "" {
			path += "&page=" + url.QueryEscape(page)
		}
		status, body := e.d.raw(t, http.MethodGet, path, nil, nil)
		var decoded publicProjectionPage
		if err := json.Unmarshal(body, &decoded); err != nil || status != http.StatusOK {
			t.Fatalf("list %s = %d %s", path, status, body)
		}
		var payloads []string
		for _, event := range decoded.Data {
			encoded, _ := json.Marshal(event)
			payloads = append(payloads, string(encoded))
		}
		return pictures.carried(payloads...), decoded.Next
	}

	var all []int
	pages := 0
	for page := ""; ; pages++ {
		returned, next := listed("&limit=20", page)
		pictures.assertReads(t, "list page "+strconv.Itoa(pages+1), returned, e.objects.takeReads())
		all = append(all, returned...)
		if next == nil {
			break
		}
		page = *next
	}
	if !reflect.DeepEqual(all, []int{0, 1, 2, 3, 4, 5}) || pages < 2 {
		t.Fatalf("the list pages carried the pictures %v over %d pages; want all six over at least three pages", all, pages+1)
	}

	first, next := listed("&limit=1&types[]=user.message", "")
	if reads := e.objects.takeReads(); !reflect.DeepEqual(first, []int{0}) || next == nil || !reflect.DeepEqual(reads, pictures.keys[:1]) {
		t.Fatalf("a page of one message returned the pictures %v and read the objects %v; want the first picture and only its object", first, pictures.readNames(reads))
	}
	second, _ := listed("&limit=1&types[]=user.message", *next)
	if reads := e.objects.takeReads(); !reflect.DeepEqual(second, []int{1}) || !reflect.DeepEqual(reads, pictures.keys[1:2]) {
		t.Fatalf("the next page of one message returned the pictures %v and read the objects %v; want the second picture and only its object", second, pictures.readNames(reads))
	}

	all = nil
	after, batches := int64(0), 0
	for ; ; batches++ {
		changes, err := e.stream.ListSessionEventChanges(context.Background(), workspace.DefaultID, e.session, after, internaleventstream.MaxStreamBatchSize)
		if err != nil {
			t.Fatal(err)
		}
		if len(changes) == 0 {
			break
		}
		var payloads []string
		for _, change := range changes {
			payloads = append(payloads, string(change.Event.Payload))
			after = change.StreamPosition
		}
		returned := pictures.carried(payloads...)
		pictures.assertReads(t, "stream batch "+strconv.Itoa(batches+1), returned, e.objects.takeReads())
		all = append(all, returned...)
	}
	if !reflect.DeepEqual(all, []int{0, 1, 2, 3, 4, 5}) || batches < 3 {
		t.Fatalf("the stream batches carried the pictures %v in %d batches; want all six in at least three", all, batches)
	}
}

type heldStreamReader struct {
	*internaleventstream.PostgreSQLReader
	objects *attachmentObjects
	gate    sync.RWMutex
	mu      sync.Mutex
	passes  [][]string
}

func (r *heldStreamReader) ListSessionEventChanges(ctx context.Context, ws workspace.ID, sessionID string, after int64, limit int) ([]internaleventstream.StreamChange, error) {
	r.gate.RLock()
	defer r.gate.RUnlock()
	changes, err := r.PostgreSQLReader.ListSessionEventChanges(ctx, ws, sessionID, after, limit)
	if reads := r.objects.takeReads(); len(reads) > 0 {
		r.mu.Lock()
		r.passes = append(r.passes, reads)
		r.mu.Unlock()
	}
	return changes, err
}

func TestAStreamReadsAPictureBehindModelRequestEndsAtMostOnceForEachEndAndOnceForItsFrame(t *testing.T) {
	s := newRowsSession(t)
	objects := &attachmentObjects{FakeBlobStore: blob.NewFakeBlobStore()}
	s.api = sessionevent.NewService(sessionevent.NewPostgreSQLStore(dbconnect.NewClientForTesting(storagetest.OpenRuntimeRoleDBWithTracer(t, s.workloads, nil)),
		sessionevent.WithAttachmentBlobs(objects)))
	reader := &heldStreamReader{PostgreSQLReader: s.streamReader(internaleventstream.WithAttachments(objects, time.Hour)), objects: objects}
	frames := subscribeToSessionStreamOf(t, s, reader)

	reader.gate.Lock()
	s.openRun(s.mainID, "hello")
	const ends = 2
	for index := range ends {
		request := "mreq_" + strconv.Itoa(index)
		s.start(s.mainID, request, s.through(s.mainID))
		s.answer(s.mainID, request, "answer "+strconv.Itoa(index))
		s.end(s.mainID, &bridgev1.WriteRequestEndRequest{ModelRequestId: request, FinishReason: "end_turn"})
	}
	picture := pngFile(t, 10, 10, 1_000)
	pictureEvent := s.queryString(`SELECT event_ids_json::jsonb->>0 FROM session_runtime_inbox WHERE workspace_id='default' AND session_id=$1 AND runtime_input_id=$2`,
		s.accept(sessionevent.IncomingEvent{Type: sessionevent.EventTypeUserMessage, Content: []sessionevent.ContentBlock{
			{Type: sessionevent.ContentBlockTypeImage, Source: &sessionevent.ContentSource{Type: "base64", MediaType: "image/png", Data: base64.StdEncoding.EncodeToString(picture)}},
		}})[0])
	objects.takeReads()
	reader.gate.Unlock()

	if _, served := nextFrameOf(t, frames, pictureEvent, 30*time.Second); !served {
		t.Fatalf("the stream did not serve the picture's message %s", pictureEvent)
	}
	reader.mu.Lock()
	passes := reader.passes
	reader.mu.Unlock()
	total := 0
	for _, reads := range passes {
		if !reflect.DeepEqual(reads, []string{objectKeyOf(picture)}) {
			t.Fatalf("a stream read pass read the objects %v; want only the picture's, once", reads)
		}
		total++
	}
	if total < 1 || total > ends+1 {
		t.Fatalf("the stream read the picture's object %d times before its frame; want at least once and at most once for each of the %d End groups ahead of it and once for its frame", total, ends)
	}
}
