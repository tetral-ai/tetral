package integration

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/eventwire"
	"github.com/tetral-ai/tetral/internal/testinfra"
	"github.com/tetral-ai/tetral/internal/workspace"
	eventstream "github.com/tetral-ai/tetral/services/event-stream"
)

// Only this adapter controls frame delivery, immediately before the real hub.
// Its ledger distinguishes broker deliveries from application deliveries. A
// broker frame enters the ledger only after the hub received its deliveries,
// so a wait that sees the frame also sees the hub's queued bytes for it.
type publicFrameTap struct {
	transport  eventstream.PreviewTransport
	mu         sync.Mutex
	frames     []eventwire.PreviewFrame
	deliveries int
	transform  func(eventwire.PreviewFrame, string, []byte) [][]byte
}

func (p *publicFrameTap) Subscribe(ctx context.Context, subject string, receive func(string, []byte), lost func(string)) (eventstream.PreviewSubscription, error) {
	return p.transport.Subscribe(ctx, subject, func(subject string, data []byte) {
		frame, err := eventwire.DecodePreviewFrame(subject, data)
		p.mu.Lock()
		batches := [][]byte{data}
		if p.transform != nil && err == nil {
			batches = p.transform(frame, subject, data)
		}
		p.deliveries += len(batches)
		p.mu.Unlock()
		for _, body := range batches {
			receive(subject, body)
		}
		p.mu.Lock()
		if err == nil && len(p.frames) < 8192 {
			p.frames = append(p.frames, frame)
		}
		p.mu.Unlock()
	}, lost)
}
func (p *publicFrameTap) snapshot() []eventwire.PreviewFrame {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]eventwire.PreviewFrame(nil), p.frames...)
}
func (p *publicFrameTap) count() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.frames)
}

// publicReadObserver records the highest cursor any formal change read
// started from and counts End-group pages. Formal reads run only when a viewer
// is woken, so a read from cursor P proves that some viewer consumed position
// P and ran its loop, including the preview slice, again.
type publicReadObserver struct {
	eventstream.Reader
	finals atomic.Int64
	cursor atomic.Int64
}

func (r *publicReadObserver) observe(after int64) {
	for {
		current := r.cursor.Load()
		if after <= current || r.cursor.CompareAndSwap(current, after) {
			return
		}
	}
}
func (r *publicReadObserver) ListSessionEventChanges(ctx context.Context, ws workspace.ID, session string, after int64, limit int) ([]eventstream.StreamChange, error) {
	r.observe(after)
	return r.Reader.ListSessionEventChanges(ctx, ws, session, after, limit)
}
func (r *publicReadObserver) ListThreadEventChanges(ctx context.Context, ws workspace.ID, session, thread string, after int64, limit int) ([]eventstream.StreamChange, error) {
	r.observe(after)
	return r.Reader.ListThreadEventChanges(ctx, ws, session, thread, after, limit)
}

// waitFormalReadPast waits until a formal read started from a cursor at or
// past the newest committed change, in the harness Session, of the event with
// eventID, or of any event of eventType when eventID is empty.
func (h *publicStreamingHarness) waitFormalReadPast(t *testing.T, eventType, eventID string) {
	t.Helper()
	var position int64
	if err := h.db.QueryRow(`SELECT COALESCE(max(c.stream_position), 0) FROM session_event_stream_changes c
		JOIN session_events e ON e.workspace_id = c.workspace_id AND e.event_id = c.event_id
		WHERE c.session_id = $1 AND e.type = $2 AND ($3 = '' OR e.event_id = $3)`, h.session, eventType, eventID).Scan(&position); err != nil || position == 0 {
		t.Fatalf("committed %s position = %d", eventType, position)
	}
	publicWait(t, "formal read past committed "+eventType, func() bool { return h.reader.cursor.Load() >= position })
}
func (r *publicReadObserver) ListRequestFinalMessages(ctx context.Context, scope eventstream.ReadScope, end string, after int64, limit int) ([]eventstream.RequestFinalMessage, error) {
	r.finals.Add(1)
	// A page of one is the required production final-body bound.
	return r.Reader.ListRequestFinalMessages(ctx, scope, end, after, limit)
}

type publicStreamingHarness struct {
	*contentE2E
	client  *publicDeveloper
	broker  testinfra.NATSFixture
	tap     *publicFrameTap
	metrics *eventstream.PreviewMetrics
	reader  *publicReadObserver
	config  eventstream.StreamConfig
}

func publicPublisherConfig(b testinfra.NATSFixture) map[string]any {
	result := map[string]any{"servers": b.Servers, "userPath": b.Publisher.UserPath, "passwordPath": b.Publisher.PasswordPath, "policy": map[string]any{"queueBytes": 4 * 1024 * 1024, "queueFrames": 1024, "batchBytes": 256 * 1024, "batchFrames": 64, "connectTimeoutMs": 1000, "flushTimeoutMs": 1000, "retryMaxMs": 5000, "credentialPollMs": 250, "pingIntervalMs": 1000, "maxPingOut": 1}}
	if b.Publisher.TLS.CAPath != "" {
		result["tls"] = map[string]any{"caPath": b.Publisher.TLS.CAPath, "certPath": b.Publisher.TLS.CertPath, "keyPath": b.Publisher.TLS.KeyPath}
	}
	return result
}
func (h *publicStreamingHarness) open(t *testing.T, name string, deltas []string, thread string) {
	t.Helper()
	h.client.open(t, name, h.session, deltas, thread)
}
func (h *publicStreamingHarness) snapshot(t *testing.T, name string) publicSnapshot {
	t.Helper()
	return h.client.snapshot(t, name)
}
func (h *publicStreamingHarness) waitEvent(t *testing.T, name, eventType string, count int) publicSnapshot {
	t.Helper()
	return h.client.waitEvent(t, name, eventType, count)
}
func (h *publicStreamingHarness) releaseFragments(t *testing.T, count int) {
	t.Helper()
	for i := 0; i < count; i++ {
		h.gateway.control(t, map[string]any{"kind": "release_fragment"}, "released_fragment")
	}
}
func (h *publicStreamingHarness) finish(t *testing.T) {
	t.Helper()
	h.gateway.control(t, map[string]any{"kind": "release_finish"}, "released_finish")
}
func publicWait(t *testing.T, description string, predicate func() bool) {
	t.Helper()
	deadline := time.NewTimer(30 * time.Second)
	defer deadline.Stop()
	tick := time.NewTicker(5 * time.Millisecond)
	defer tick.Stop()
	for {
		if predicate() {
			return
		}
		select {
		case <-deadline.C:
			t.Fatalf("deadline awaiting %s", description)
		case <-tick.C:
		}
	}
}
func (h *publicStreamingHarness) thread(t *testing.T) string {
	t.Helper()
	var value string
	if err := h.db.QueryRow(`SELECT main_thread_id FROM sessions WHERE id=$1`, h.session).Scan(&value); err != nil {
		t.Fatal(err)
	}
	return value
}
func (h *publicStreamingHarness) metric(t *testing.T, name string) float64 {
	t.Helper()
	values, err := h.metrics.Collector()(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	for _, value := range values {
		if value.Name == name {
			return value.Value
		}
	}
	t.Fatalf("missing instrument %s", name)
	return 0
}
func publicEventID(event map[string]any) string   { id, _ := event["id"].(string); return id }
func publicEventType(event map[string]any) string { kind, _ := event["type"].(string); return kind }
func publicText(event map[string]any) string {
	content, _ := event["content"].([]any)
	var text strings.Builder
	for _, raw := range content {
		part, _ := raw.(map[string]any)
		if part["type"] == "text" {
			value, _ := part["text"].(string)
			text.WriteString(value)
		}
	}
	return text.String()
}
func publicLogAssertion(t *testing.T, name string) {
	t.Helper()
	t.Logf("public_streaming_assertion=%s passed=true", name)
}
func (h *publicStreamingHarness) assertFormal(t *testing.T, snapshot publicSnapshot, expected []string) {
	t.Helper()
	var texts []string
	var messageIDs []string
	endIndex := -1
	lastMessage := -1
	for index, event := range snapshot.Events {
		switch publicEventType(event) {
		case "agent.message":
			texts = append(texts, publicText(event))
			messageIDs = append(messageIDs, publicEventID(event))
			lastMessage = index
		case "span.model_request_end":
			endIndex = index
		}
	}
	if fmt.Sprint(texts) != fmt.Sprint(expected) || endIndex <= lastMessage || endIndex < 0 {
		t.Fatalf("formal message/End order differs: texts=%q expected=%q end=%d last=%d", texts, expected, endIndex, lastMessage)
	}
	for _, id := range messageIDs {
		var count int
		if err := h.db.QueryRow(`SELECT count(*) FROM session_events WHERE session_id=$1 AND event_id=$2 AND type='agent.message'`, h.session, id).Scan(&count); err != nil || count != 1 {
			t.Fatal("formal identity lacks one original SQL event")
		}
	}
	publicLogAssertion(t, "formal-original-identities-content-end-order")
}
