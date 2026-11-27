package integration

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"image"
	"image/color"
	"image/gif"
	"image/jpeg"
	"image/png"
	"io"
	"net/http"
	"net/url"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pdfcpu/pdfcpu/pkg/api"
	"github.com/pdfcpu/pdfcpu/pkg/pdfcpu/model"

	"github.com/tetral-ai/tetral/internal/auth"
	"github.com/tetral-ai/tetral/internal/blob"
	internaleventstream "github.com/tetral-ai/tetral/internal/eventstream"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	"github.com/tetral-ai/tetral/internal/workspace"
	eventstream "github.com/tetral-ai/tetral/services/event-stream"
)

type attachmentEdge struct {
	d       *publicDeveloper
	admin   *sql.DB
	objects *attachmentObjects
	session string
	stream  *internaleventstream.PostgreSQLReader
}

type attachmentObjects struct {
	*blob.FakeBlobStore
	unreachable    atomic.Bool
	writesRefused  atomic.Bool
	writesReceived atomic.Int64
	readsMu        sync.Mutex
	reads          []string
}

func (o *attachmentObjects) takeReads() []string {
	o.readsMu.Lock()
	defer o.readsMu.Unlock()
	reads := o.reads
	o.reads = nil
	return reads
}

func (o *attachmentObjects) Put(ctx context.Context, key string, content io.Reader, size int64) error {
	o.writesReceived.Add(1)
	if o.writesRefused.Load() {
		return errors.New("the object store refuses writes")
	}
	return o.FakeBlobStore.Put(ctx, key, content, size)
}

func (o *attachmentObjects) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	o.readsMu.Lock()
	o.reads = append(o.reads, key)
	o.readsMu.Unlock()
	if o.unreachable.Load() {
		return nil, errors.New("the object store is unreachable")
	}
	return o.FakeBlobStore.Get(ctx, key)
}

func startAttachmentEdge(t *testing.T, env publicEdgeEnv) attachmentEdge {
	t.Helper()
	return startAttachmentEdgeWith(t, publicEdgeSettings{env: env})
}

func startAttachmentEdgeWith(t *testing.T, settings publicEdgeSettings) attachmentEdge {
	t.Helper()
	_, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	objects := &attachmentObjects{FakeBlobStore: blob.NewFakeBlobStore()}
	settings.attachmentLifetime = time.Minute
	var stream *internaleventstream.PostgreSQLReader
	events := openEventsRouter(t)
	base, key := startConfiguredPublicEdge(t, storagetest.OpenWorkloadDB(t, admin, "auth"), objects, settings,
		func(reader *internaleventstream.PostgreSQLReader, verifier *auth.InternalPrincipalVerifier, publicKey string) http.Handler {
			stream = reader
			return events(reader, verifier, publicKey)
		})
	d := newPublicDeveloper(t, base, key)
	environment, _ := d.object(t, http.MethodPost, "/v1/environments?beta=true", map[string]any{"name": "attachments",
		"config": map[string]any{"type": "cloud", "networking": map[string]any{"type": "blocked"}}})["id"].(string)
	var provisioned struct {
		Session struct {
			ID string `json:"id"`
		} `json:"session"`
	}
	if err := json.Unmarshal(d.provision(t, environment, map[string]any{"name": "attachments", "model": "anthropic/claude-opus-5-5"}), &provisioned); err != nil {
		t.Fatal(err)
	}
	return attachmentEdge{d: d, admin: admin, objects: objects, session: provisioned.Session.ID, stream: stream}
}

func openEventsRouter(t *testing.T) func(*internaleventstream.PostgreSQLReader, *auth.InternalPrincipalVerifier, string) http.Handler {
	return func(reader *internaleventstream.PostgreSQLReader, verifier *auth.InternalPrincipalVerifier, _ string) http.Handler {
		idle := eventstream.NewIdleCoalescer(reader, time.Millisecond, nil)
		t.Cleanup(idle.Close)
		return eventstream.NewRouter(reader, verifier, eventstream.WithIdleCoalescer(idle))
	}
}

func (e attachmentEdge) eventsPath() string {
	return "/v1/sessions/" + e.session + "/events?beta=true"
}

func (e attachmentEdge) message(blocks ...map[string]any) map[string]any {
	content := make([]any, 0, len(blocks))
	for _, block := range blocks {
		content = append(content, block)
	}
	return map[string]any{"events": []any{map[string]any{"type": "user.message", "content": content}}}
}

func (e attachmentEdge) attachmentRows(t *testing.T) int {
	t.Helper()
	var count int
	if err := e.admin.QueryRowContext(context.Background(), `SELECT count(*) FROM session_attachments WHERE session_id=$1`, e.session).Scan(&count); err != nil {
		t.Fatal(err)
	}
	return count
}

func (e attachmentEdge) events(t *testing.T) int {
	t.Helper()
	var count int
	if err := e.admin.QueryRowContext(context.Background(), `SELECT count(*) FROM session_events WHERE session_id=$1`, e.session).Scan(&count); err != nil {
		t.Fatal(err)
	}
	return count
}

func imageBlock(mediaType string, data []byte) map[string]any {
	return map[string]any{"type": "image", "source": map[string]any{"type": "base64", "media_type": mediaType, "data": base64.StdEncoding.EncodeToString(data)}}
}

func pdfBlock(data []byte) map[string]any {
	return map[string]any{"type": "document", "source": map[string]any{"type": "base64", "media_type": "application/pdf", "data": base64.StdEncoding.EncodeToString(data)}}
}

func plainTextBlock(text string) map[string]any {
	return map[string]any{"type": "document", "source": map[string]any{"type": "text", "media_type": "text/plain", "data": text}}
}

func textBlock(text string) map[string]any {
	return map[string]any{"type": "text", "text": text}
}

func TestTheAPIAdmitsOnlyContentThatAModelCanBeSent(t *testing.T) {
	e := startAttachmentEdge(t, nil)
	d := e.d

	first := pngFile(t, 1000, 1000, 0)
	d.request(t, http.MethodPost, e.eventsPath(), e.message(imageBlock("image/png", first)))
	rows, blobs := e.attachmentRows(t), e.objects.Len()
	d.request(t, http.MethodPost, e.eventsPath(), e.message(imageBlock("image/png", first)))
	if got := e.attachmentRows(t); got != rows+1 {
		t.Fatalf("attachment rows after the second posting = %d; want %d", got, rows+1)
	}
	if got := e.objects.Len(); got != blobs {
		t.Fatalf("blobs after the second posting = %d; want %d", got, blobs)
	}

	largest := pngFile(t, 1000, 1000, 7_500_000)
	if encoded := base64.StdEncoding.EncodedLen(len(largest)); encoded != 10_000_000 {
		t.Fatalf("the largest admitted PNG has %d bytes of base64; want 10000000", encoded)
	}
	d.request(t, http.MethodPost, e.eventsPath(), e.message(imageBlock("image/png", largest)))
	d.request(t, http.MethodPost, e.eventsPath(), e.message(pdfBlock(pdfFile(t, 10_485_760))))
	d.request(t, http.MethodPost, e.eventsPath(), e.message(textBlock(strings.Repeat("a", 500_000)), plainTextBlock(strings.Repeat("b", 500_000))))
	d.request(t, http.MethodPost, e.eventsPath(), e.message(plainTextBlock("")))

	var animation bytes.Buffer
	if err := gif.Encode(&animation, image.NewPaletted(image.Rect(0, 0, 4, 4), color.Palette{color.Black, color.White}), nil); err != nil {
		t.Fatal(err)
	}
	photo := jpegFile(t)
	scan := bytes.Index(photo, []byte{0xff, 0xda})
	refused := []struct {
		name    string
		blocks  []map[string]any
		outside bool
		names   string
	}{
		{name: "a PNG of 7500001 bytes", blocks: []map[string]any{imageBlock("image/png", pngFile(t, 1000, 1000, 7_500_001))}, outside: true, names: "the limit is 10000000 bytes"},
		{name: "an 8001x10 PNG", blocks: []map[string]any{imageBlock("image/png", pngFile(t, 8001, 10, 0))}, names: "limited to 8000 pixels"},
		{name: "a 6000x6000 PNG", blocks: []map[string]any{imageBlock("image/png", pngFile(t, 6000, 6000, 0))}, names: "the limit is 30000 patches"},
		{name: "a url source", blocks: []map[string]any{{"type": "image", "source": map[string]any{"type": "url", "url": "https://example.com/a.png"}}}, outside: true, names: "must be base64"},
		{name: "a GIF declared as PNG", blocks: []map[string]any{imageBlock("image/png", animation.Bytes())}, names: "is image/gif, not image/png"},
		{name: "an encrypted PDF", blocks: []map[string]any{pdfBlock(encryptedPDF(t))}, names: "without encryption"},
		{name: "a PDF of 10485761 bytes", blocks: []map[string]any{pdfBlock(pdfFile(t, 10_485_761))}, names: "the limit of a PDF is 10485760 bytes"},
		{name: "a PNG cut short after its header", blocks: []map[string]any{imageBlock("image/png", first[:len(first)-20])}, names: "not a readable image"},
		{name: "a JPEG cut short after its scan header", blocks: []map[string]any{imageBlock("image/jpeg", photo[:scan+64])}, names: "not a readable image"},
		{name: "a text document whose data is null", blocks: []map[string]any{{"type": "document", "source": map[string]any{"type": "text", "media_type": "text/plain", "data": nil}}}, outside: true, names: "source.data must be a string"},
		{name: "an image whose media type is null", blocks: []map[string]any{{"type": "image", "source": map[string]any{"type": "base64", "media_type": nil, "data": base64.StdEncoding.EncodeToString(first)}}}, outside: true, names: "source.media_type must be a string"},
		{name: "text of 1000001 bytes", blocks: []map[string]any{textBlock(strings.Repeat("a", 500_000)), plainTextBlock(strings.Repeat("b", 500_001))}, names: "the limit is 1000000 bytes"},
	}
	for _, row := range refused {
		rows, blobs, events := e.attachmentRows(t), e.objects.Len(), e.events(t)
		errorType, message := d.refusal(t, http.MethodPost, e.eventsPath(), e.message(row.blocks...), row.outside, http.StatusBadRequest)
		if errorType != "invalid_request_error" || !strings.Contains(message, row.names) {
			t.Fatalf("%s: refused as %s %q; want invalid_request_error naming %q", row.name, errorType, message, row.names)
		}
		if e.attachmentRows(t) != rows || e.objects.Len() != blobs {
			t.Fatalf("%s: the refusal stored an attachment", row.name)
		}
		if e.events(t) != events {
			t.Fatalf("%s: the refusal stored an event", row.name)
		}
	}

	capped := startAttachmentEdge(t, publicEdgeEnv{"TETRAL_SESSION_EVENT_BODY_BYTE_CAP": "1000000"})
	frame := `{"events":[{"type":"user.message","content":[{"type":"text","text":""}]}]}`
	body := strings.Replace(frame, `"text":""`, `"text":"`+strings.Repeat("a", 1_000_001-len(frame))+`"`, 1)
	if len(body) != 1_000_001 {
		t.Fatalf("the body has %d bytes; want 1000001", len(body))
	}
	status, answer := capped.d.raw(t, http.MethodPost, capped.eventsPath(), []byte(body), nil)
	var tooLarge struct {
		Error struct {
			Type    string `json:"type"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal(answer, &tooLarge); err != nil || status != http.StatusRequestEntityTooLarge ||
		tooLarge.Error.Type != "request_too_large" || !strings.Contains(tooLarge.Error.Message, "1000000 bytes") {
		t.Fatalf("a body of 1000001 bytes over a cap of 1000000 = %d %s; want 413 request_too_large naming 1000000 bytes", status, answer)
	}
}

func TestAStoredMessageHoldsAttachmentReferencesAndNoBytes(t *testing.T) {
	e := startAttachmentEdge(t, nil)
	picture, document, text := pngFile(t, 100, 100, 0), pdfFile(t, 2000), "the note that rides along"
	body, err := json.Marshal(e.message(imageBlock("image/png", picture), pdfBlock(document), plainTextBlock(text)))
	if err != nil {
		t.Fatal(err)
	}
	keyed := http.Header{"Idempotency-Key": {"attachments-once"}}
	for attempt := range 2 {
		if status, answer := e.d.raw(t, http.MethodPost, e.eventsPath(), body, keyed); status != http.StatusOK {
			t.Fatalf("keyed posting %d = %d %s", attempt+1, status, answer)
		}
	}

	type reference struct {
		ID        string
		MediaType string
		Size      int64
	}
	var listed []reference
	rows, err := e.admin.QueryContext(context.Background(), `SELECT attachment_id, media_type, size_bytes FROM session_attachments WHERE session_id=$1`, e.session)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var row reference
		if err := rows.Scan(&row.ID, &row.MediaType, &row.Size); err != nil {
			t.Fatal(err)
		}
		listed = append(listed, row)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	stored := map[string]reference{}
	for _, row := range listed {
		stored[row.MediaType] = row
	}
	want := []reference{
		{MediaType: "image/png", Size: int64(len(picture))},
		{MediaType: "application/pdf", Size: int64(len(document))},
		{MediaType: "text/plain", Size: int64(len(text))},
	}
	if len(listed) != len(want) || len(stored) != len(want) {
		t.Fatalf("attachment rows = %v; want one of each of %v", listed, want)
	}
	if blobs := e.objects.Len(); blobs != len(want) {
		t.Fatalf("the object store holds %d objects; want one for each attachment, %d", blobs, len(want))
	}
	var messages int
	if err := e.admin.QueryRowContext(context.Background(), `SELECT count(*) FROM session_events WHERE session_id=$1 AND type='user.message'`, e.session).Scan(&messages); err != nil || messages != 1 {
		t.Fatalf("the two keyed postings stored %d messages, %v; want one", messages, err)
	}
	expected := make([]any, 0, len(want))
	for _, item := range want {
		row := stored[item.MediaType]
		if row.Size != item.Size {
			t.Fatalf("the %s row has %d bytes; want %d", item.MediaType, row.Size, item.Size)
		}
		expected = append(expected, map[string]any{"type": "attachment", "attachment_id": row.ID, "media_type": row.MediaType, "size_bytes": float64(row.Size)})
	}

	var payload, receipt string
	if err := e.admin.QueryRowContext(context.Background(), `SELECT payload_json FROM session_events WHERE session_id=$1 AND type='user.message'`, e.session).Scan(&payload); err != nil {
		t.Fatal(err)
	}
	if err := e.admin.QueryRowContext(context.Background(), `SELECT response_events_json FROM session_event_idempotency_keys WHERE session_id=$1`, e.session).Scan(&receipt); err != nil {
		t.Fatal(err)
	}
	var receiptEvents []map[string]any
	if err := json.Unmarshal([]byte(receipt), &receiptEvents); err != nil || len(receiptEvents) != 1 {
		t.Fatalf("the stored answer %s holds no one event: %v", receipt, err)
	}
	var payloadEvent map[string]any
	if err := json.Unmarshal([]byte(payload), &payloadEvent); err != nil {
		t.Fatal(err)
	}
	receiptPayload, _ := receiptEvents[0]["payload_json"].(map[string]any)
	for label, event := range map[string]map[string]any{"the stored payload": payloadEvent, "the stored answer": receiptPayload} {
		content, _ := event["content"].([]any)
		sources := make([]any, 0, len(content))
		for _, block := range content {
			entry, _ := block.(map[string]any)
			sources = append(sources, entry["source"])
		}
		if !reflect.DeepEqual(sources, expected) {
			t.Fatalf("%s holds the sources %v; want %v", label, sources, expected)
		}
	}
	for label, raw := range map[string]string{"the stored payload": payload, "the stored answer": receipt} {
		for _, content := range []string{base64.StdEncoding.EncodeToString(picture)[:64], base64.StdEncoding.EncodeToString(document)[:64], text} {
			if strings.Contains(raw, content) {
				t.Fatalf("%s holds %q", label, content)
			}
		}
	}
}

func TestAKeyedRepeatOfAnAttachmentPostIsAnsweredFromItsReceiptWithNoUpload(t *testing.T) {
	e := startAttachmentEdge(t, nil)
	body, err := json.Marshal(e.message(imageBlock("image/png", pngFile(t, 40, 40, 0)), pdfBlock(pdfFile(t, 1000))))
	if err != nil {
		t.Fatal(err)
	}
	keyed := http.Header{"Idempotency-Key": {"attachments-repeated"}}
	staged := func() int {
		var count int
		if err := e.admin.QueryRowContext(context.Background(), `SELECT count(*) FROM session_attachment_uploads`).Scan(&count); err != nil {
			t.Fatal(err)
		}
		return count
	}
	messages := func() int {
		var count int
		if err := e.admin.QueryRowContext(context.Background(), `SELECT count(*) FROM session_events WHERE session_id=$1 AND type='user.message'`, e.session).Scan(&count); err != nil {
			t.Fatal(err)
		}
		return count
	}
	status, first := e.d.raw(t, http.MethodPost, e.eventsPath(), body, keyed)
	if status != http.StatusOK {
		t.Fatalf("the first keyed post = %d %s", status, first)
	}
	writes, uploads := e.objects.writesReceived.Load(), staged()
	e.objects.writesRefused.Store(true)
	for attempt := range 2 {
		status, repeated := e.d.raw(t, http.MethodPost, e.eventsPath(), body, keyed)
		if status != http.StatusOK || !bytes.Equal(repeated, first) {
			t.Fatalf("keyed repeat %d while the store refuses writes = %d %s; want the first answer %s", attempt+1, status, repeated, first)
		}
	}
	if got := e.objects.writesReceived.Load(); got != writes {
		t.Fatalf("the object store received %d writes after the first post's %d; want none more", got, writes)
	}
	if got := staged(); got != uploads {
		t.Fatalf("%d staged uploads after the repeats; want the first post's %d", got, uploads)
	}
	if got, rows := messages(), e.attachmentRows(t); got != 1 || rows != 2 {
		t.Fatalf("the Session has %d messages and %d attachment rows; want 1 and 2", got, rows)
	}
}

func TestListedAndStreamedMessagesCarryLiveBytesAndExpiryNotes(t *testing.T) {
	e := startAttachmentEdge(t, publicEdgeEnv{"TETRAL_API_ATTACHMENT_LIFETIME_SECONDS": "60"})
	d := e.d
	picture, document, text := pngFile(t, 100, 100, 0), pdfFile(t, 2000), "the note that rides along"
	message := e.message(textBlock("look"), imageBlock("image/png", picture), pdfBlock(document), plainTextBlock(text))
	live := []any{
		textBlock("look"),
		map[string]any{"type": "image", "source": map[string]any{"type": "base64", "media_type": "image/png", "data": base64.StdEncoding.EncodeToString(picture)}},
		map[string]any{"type": "document", "source": map[string]any{"type": "base64", "media_type": "application/pdf", "data": base64.StdEncoding.EncodeToString(document)}},
		map[string]any{"type": "document", "source": map[string]any{"type": "text", "media_type": "text/plain", "data": text}},
	}
	expired := []any{textBlock("look"), textBlock("[image expired]"), textBlock("[document expired]"), textBlock("[document expired]")}

	d.open(t, "live", e.session, nil, "")
	d.request(t, http.MethodPost, e.eventsPath(), message)
	e.assertListed(t, "a just-stored message", live)
	e.assertStreamed(t, "live", "a just-stored message", live)

	if _, err := e.admin.ExecContext(context.Background(), `UPDATE session_attachments SET created_at = created_at - interval '2 minutes' WHERE session_id=$1`, e.session); err != nil {
		t.Fatal(err)
	}
	e.assertListed(t, "a message whose attachments were stored two minutes ago", expired)

	if _, err := e.admin.ExecContext(context.Background(), `ALTER TABLE session_attachments ALTER COLUMN created_at SET DEFAULT clock_timestamp() - interval '2 minutes'`); err != nil {
		t.Fatal(err)
	}
	d.open(t, "expired", e.session, nil, "")
	d.request(t, http.MethodPost, e.eventsPath(), message)
	e.assertStreamed(t, "expired", "a message whose attachments are stored two minutes back", expired)
}

func TestPagesAndStreamBatchesOfLargeAttachmentsCarryEachEventOnceWithinTheBodyCap(t *testing.T) {
	const bodyCap = 400_000
	e := startAttachmentEdgeWith(t, publicEdgeSettings{env: publicEdgeEnv{"TETRAL_SESSION_EVENT_BODY_BYTE_CAP": strconv.Itoa(bodyCap)}, renderedBytes: bodyCap})
	e.d.open(t, "live", e.session, nil, "")
	var pictures []string
	for index := range 6 {
		picture := pngFile(t, 10+index, 10, 100_000)
		pictures = append(pictures, base64.StdEncoding.EncodeToString(picture))
		e.d.request(t, http.MethodPost, e.eventsPath(), e.message(imageBlock("image/png", picture)))
	}
	which := func(payload string) int {
		for index, picture := range pictures {
			if strings.Contains(payload, picture) {
				return index
			}
		}
		return -1
	}
	carried := func(events []map[string]any) []int {
		var out []int
		for _, event := range events {
			if publicEventType(event) == "user.message" {
				encoded, _ := json.Marshal(event["content"])
				out = append(out, which(string(encoded)))
			}
		}
		return out
	}
	inOrder := []int{0, 1, 2, 3, 4, 5}

	var listed []int
	seen := map[string]bool{}
	page, pages := "", 0
	for {
		path := e.eventsPath() + "&limit=20"
		if page != "" {
			path += "&page=" + url.QueryEscape(page)
		}
		status, body := e.d.raw(t, http.MethodGet, path, nil, nil)
		if status != http.StatusOK {
			t.Fatalf("list page %d = %d %s", pages+1, status, body)
		}
		if len(body) > bodyCap+16_384 {
			t.Fatalf("list page %d has %d bytes; want at most the cap of %d and the page's envelope", pages+1, len(body), bodyCap)
		}
		var decoded publicProjectionPage
		if err := json.Unmarshal(body, &decoded); err != nil {
			t.Fatal(err)
		}
		for _, event := range decoded.Data {
			eventID, _ := event["id"].(string)
			if seen[eventID] {
				t.Fatalf("event %s is listed twice", eventID)
			}
			seen[eventID] = true
		}
		listed = append(listed, carried(decoded.Data)...)
		pages++
		if decoded.Next == nil {
			break
		}
		page = *decoded.Next
	}
	if !reflect.DeepEqual(listed, inOrder) || pages < 3 {
		t.Fatalf("the list carried the pictures %v over %d pages; want %v over at least 3", listed, pages, inOrder)
	}

	snapshot := e.d.waitEvent(t, "live", "user.message", len(pictures))
	e.d.closeViewer(t, "live")
	if streamed := carried(snapshot.Events); !reflect.DeepEqual(streamed, inOrder) {
		t.Fatalf("the stream carried the pictures %v; want %v", streamed, inOrder)
	}

	var batched []int
	after, batches := int64(0), 0
	for {
		changes, err := e.stream.ListSessionEventChanges(context.Background(), workspace.DefaultID, e.session, after, internaleventstream.MaxStreamBatchSize)
		if err != nil {
			t.Fatal(err)
		}
		if len(changes) == 0 {
			break
		}
		size := 0
		for _, change := range changes {
			size += len(change.Event.Payload)
			if change.Event.Type == "user.message" {
				batched = append(batched, which(string(change.Event.Payload)))
			}
			after = change.StreamPosition
		}
		if len(changes) > 1 && size > bodyCap {
			t.Fatalf("stream batch %d renders %d bytes in %d rows; want at most the cap of %d", batches+1, size, len(changes), bodyCap)
		}
		batches++
	}
	if !reflect.DeepEqual(batched, inOrder) || batches < 3 {
		t.Fatalf("the stream's batches carried the pictures %v in %d batches; want %v in at least 3", batched, batches, inOrder)
	}
}

func TestAListPageRendersOnlyItsOwnEventsAndItsCursorNamesTheNext(t *testing.T) {
	e := startAttachmentEdge(t, nil)
	picture := pngFile(t, 100, 100, 0)
	e.d.request(t, http.MethodPost, e.eventsPath(), e.message(textBlock("first")))
	e.d.request(t, http.MethodPost, e.eventsPath(), e.message(imageBlock("image/png", picture)))
	var mainThread string
	if err := e.admin.QueryRowContext(context.Background(), `SELECT main_thread_id FROM sessions WHERE id=$1`, e.session).Scan(&mainThread); err != nil {
		t.Fatal(err)
	}
	for _, list := range []string{"/v1/sessions/" + e.session + "/events", "/v1/sessions/" + e.session + "/threads/" + mainThread + "/events"} {
		query := "?beta=true&limit=1&types[]=user.message"
		e.objects.unreachable.Store(true)
		status, body := e.d.raw(t, http.MethodGet, list+query, nil, nil)
		var first publicProjectionPage
		if err := json.Unmarshal(body, &first); err != nil || status != http.StatusOK || len(first.Data) != 1 || publicText(first.Data[0]) != "first" || first.Next == nil {
			t.Fatalf("%s: the first page while the store is unreachable = %d %s; want the text message and a cursor", list, status, body)
		}
		next := list + query + "&page=" + url.QueryEscape(*first.Next)
		if status, body := e.d.raw(t, http.MethodGet, next, nil, nil); status == http.StatusOK {
			t.Fatalf("%s: the page of the picture while the store is unreachable = %d %s; want a read failure", list, status, body)
		}
		e.objects.unreachable.Store(false)
		status, body = e.d.raw(t, http.MethodGet, next, nil, nil)
		var second publicProjectionPage
		if err := json.Unmarshal(body, &second); err != nil || status != http.StatusOK || len(second.Data) != 1 ||
			!strings.Contains(string(body), base64.StdEncoding.EncodeToString(picture)) {
			t.Fatalf("%s: the page the cursor names = %d %s; want the picture's message", list, status, body)
		}
	}
}

func TestTheFirstAnswerOfAnAttachmentPostReadsNoObjectBack(t *testing.T) {
	e := startAttachmentEdge(t, nil)
	picture, text := pngFile(t, 100, 100, 0), "the note that rides along"
	body, err := json.Marshal(e.message(textBlock("look"), imageBlock("image/png", picture), plainTextBlock(text)))
	if err != nil {
		t.Fatal(err)
	}
	live := []any{
		textBlock("look"),
		map[string]any{"type": "image", "source": map[string]any{"type": "base64", "media_type": "image/png", "data": base64.StdEncoding.EncodeToString(picture)}},
		map[string]any{"type": "document", "source": map[string]any{"type": "text", "media_type": "text/plain", "data": text}},
	}
	e.objects.unreachable.Store(true)
	status, answer := e.d.raw(t, http.MethodPost, e.eventsPath(), body, nil)
	var acknowledged publicProjectionPage
	if err := json.Unmarshal(answer, &acknowledged); err != nil || status != http.StatusOK || len(acknowledged.Data) != 1 ||
		!reflect.DeepEqual(acknowledged.Data[0]["content"], live) {
		t.Fatalf("the answer while the object store is unreachable = %d %s; want 200 with the message's content", status, answer)
	}
	var messages int
	if err := e.admin.QueryRowContext(context.Background(), `SELECT count(*) FROM session_events WHERE session_id=$1 AND type='user.message'`, e.session).Scan(&messages); err != nil {
		t.Fatal(err)
	}
	if messages != 1 {
		t.Fatalf("stored messages = %d; want 1", messages)
	}
	e.objects.unreachable.Store(false)
	e.assertListed(t, "the acknowledged message once the store is reachable", live)
}

func TestALiveAttachmentWhoseBytesCannotBeReadIsAReadFailureAndNeverExpired(t *testing.T) {
	for _, failure := range []string{"the store is unreachable", "the object is missing while its row is live"} {
		t.Run(failure, func(t *testing.T) {
			e := startAttachmentEdge(t, nil)
			picture := pngFile(t, 100, 100, 0)
			key := ""
			e.d.open(t, "viewer", e.session, nil, "")
			if failure == "the store is unreachable" {
				e.objects.unreachable.Store(true)
			} else {
				e.objects.SetPutHook(func(_ context.Context, missing string) error {
					key = missing
					return &blob.DuplicateKeyError{Key: missing}
				})
			}
			e.d.request(t, http.MethodPost, e.eventsPath(), e.message(textBlock("look"), imageBlock("image/png", picture)))

			deadline := time.Now().Add(30 * time.Second)
			snapshot := e.d.snapshot(t, "viewer")
			for ; !snapshot.Ended; snapshot = e.d.snapshot(t, "viewer") {
				if time.Now().After(deadline) {
					t.Fatalf("the stream carried %v and did not end", snapshot.Events)
				}
				time.Sleep(2 * time.Millisecond)
			}
			for _, event := range snapshot.Events {
				if encoded, _ := json.Marshal(event); publicEventType(event) == "user.message" || strings.Contains(string(encoded), "expired") {
					t.Fatalf("the stream carried %s; want it to end before the unreadable message", encoded)
				}
			}
			page := e.eventsPath() + "&limit=20"
			for pages := 0; ; pages++ {
				status, body := e.d.raw(t, http.MethodGet, page, nil, nil)
				if strings.Contains(string(body), "expired") || strings.Contains(string(body), `"type":"user.message"`) {
					t.Fatalf("list page %d = %d %s; want no expiry note and no unreadable message", pages, status, body)
				}
				if status != http.StatusOK {
					if pages == 0 || status != http.StatusInternalServerError {
						t.Fatalf("list page %d = %d %s; want the pages before the unreadable message answered and its own page failed", pages, status, body)
					}
					break
				}
				var listed publicProjectionPage
				if err := json.Unmarshal(body, &listed); err != nil || listed.Next == nil || pages == 20 {
					t.Fatalf("list page %d = %d %s; want the pages to end at a read failure", pages, status, body)
				}
				page = e.eventsPath() + "&limit=20&page=" + url.QueryEscape(*listed.Next)
			}

			if failure == "the store is unreachable" {
				e.objects.unreachable.Store(false)
			} else {
				e.objects.SetPutHook(nil)
				if err := e.objects.Put(context.Background(), key, bytes.NewReader(picture), int64(len(picture))); err != nil {
					t.Fatal(err)
				}
			}
			status, body := e.d.raw(t, http.MethodGet, page, nil, nil)
			if status != http.StatusOK || !strings.Contains(string(body), `"type":"user.message"`) {
				t.Fatalf("the failed page asked again once the bytes are readable = %d %s; want the message", status, body)
			}
			e.assertListed(t, "the message once its bytes are readable again", []any{textBlock("look"),
				map[string]any{"type": "image", "source": map[string]any{"type": "base64", "media_type": "image/png", "data": base64.StdEncoding.EncodeToString(picture)}}})
		})
	}
}

func (e attachmentEdge) assertListed(t *testing.T, label string, want []any) {
	t.Helper()
	var content any
	for _, event := range e.d.list(t, e.session, "", 20, "", "").Data {
		if publicEventType(event) == "user.message" {
			content = event["content"]
		}
	}
	if !reflect.DeepEqual(content, want) {
		t.Fatalf("%s: the listed message holds %v; want %v", label, content, want)
	}
}

func (e attachmentEdge) assertStreamed(t *testing.T, viewer, label string, want []any) {
	t.Helper()
	snapshot := e.d.waitEvent(t, viewer, "user.message", 1)
	e.d.closeViewer(t, viewer)
	for _, event := range snapshot.Events {
		if publicEventType(event) == "user.message" && !reflect.DeepEqual(event["content"], want) {
			t.Fatalf("%s: the streamed message holds %v; want %v", label, event["content"], want)
		}
	}
}

func (d *publicDeveloper) raw(t *testing.T, method, path string, body []byte, header http.Header) (int, []byte) {
	t.Helper()
	if header == nil {
		header = http.Header{}
	}
	header.Set("Content-Type", "application/json")
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	response, err := d.client.Do(ctx, method, path, header, body)
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}
	return response.Status, response.Body
}

func pngFile(t *testing.T, width, height, size int) []byte {
	t.Helper()
	var encoded bytes.Buffer
	if err := png.Encode(&encoded, image.NewGray(image.Rect(0, 0, width, height))); err != nil {
		t.Fatal(err)
	}
	file := encoded.Bytes()
	if size == 0 {
		return file
	}
	const chunkFrame, trailer = 12, 12
	filler := size - len(file) - chunkFrame
	if filler < 0 {
		t.Fatalf("a %dx%d PNG has %d bytes, more than %d", width, height, len(file), size)
	}
	chunk := make([]byte, 0, chunkFrame+filler)
	chunk = binary.BigEndian.AppendUint32(chunk, uint32(filler))
	chunk = append(chunk, "fiLl"...)
	chunk = append(chunk, make([]byte, filler)...)
	chunk = binary.BigEndian.AppendUint32(chunk, crc32.ChecksumIEEE(chunk[4:]))
	padded := make([]byte, 0, size)
	padded = append(padded, file[:len(file)-trailer]...)
	padded = append(padded, chunk...)
	return append(padded, file[len(file)-trailer:]...)
}

func jpegFile(t *testing.T) []byte {
	t.Helper()
	picture := image.NewRGBA(image.Rect(0, 0, 64, 64))
	for x := range 64 {
		for y := range 64 {
			picture.Set(x, y, color.RGBA{R: uint8(x * 4), G: uint8(y * 4), B: uint8(x ^ y), A: 255})
		}
	}
	var encoded bytes.Buffer
	if err := jpeg.Encode(&encoded, picture, nil); err != nil {
		t.Fatal(err)
	}
	return encoded.Bytes()
}

func pdfFile(t *testing.T, size int) []byte {
	t.Helper()
	filler := 0
	for range 8 {
		file := pdfWithFiller(filler)
		if len(file) == size {
			return file
		}
		filler += size - len(file)
		if filler < 0 {
			break
		}
	}
	t.Fatalf("no PDF of %d bytes", size)
	return nil
}

func pdfWithFiller(filler int) []byte {
	var body strings.Builder
	body.WriteString("%PDF-1.4\n")
	offsets := make([]int, 5)
	object := func(number int, value string) {
		offsets[number] = body.Len()
		fmt.Fprintf(&body, "%d 0 obj\n%s\nendobj\n", number, value)
	}
	object(1, "<< /Type /Catalog /Pages 2 0 R >>")
	object(2, "<< /Type /Pages /Kids [3 0 R] /Count 1 >>")
	object(3, "<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] >>")
	object(4, fmt.Sprintf("<< /Length %d >>\nstream\n%s\nendstream", filler, strings.Repeat("0", filler)))
	xref := body.Len()
	fmt.Fprintf(&body, "xref\n0 %d\n0000000000 65535 f \n", len(offsets))
	for number := 1; number < len(offsets); number++ {
		fmt.Fprintf(&body, "%010d 00000 n \n", offsets[number])
	}
	fmt.Fprintf(&body, "trailer\n<< /Size %d /Root 1 0 R >>\nstartxref\n%d\n%%%%EOF\n", len(offsets), xref)
	return []byte(body.String())
}

func encryptedPDF(t *testing.T) []byte {
	t.Helper()
	config := model.NewDefaultConfiguration()
	config.UserPW = ""
	config.OwnerPW = "owner-password"
	var encrypted bytes.Buffer
	if err := api.Encrypt(bytes.NewReader(pdfWithFiller(10)), &encrypted, config); err != nil {
		t.Fatal(err)
	}
	return encrypted.Bytes()
}
