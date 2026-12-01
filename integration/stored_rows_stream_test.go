package integration

import (
	"bufio"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/auth"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	internaleventstream "github.com/tetral-ai/tetral/internal/eventstream"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	"github.com/tetral-ai/tetral/internal/workspace"
	eventstream "github.com/tetral-ai/tetral/services/event-stream"
)

type servedFrame struct {
	ID             string  `json:"id"`
	Type           string  `json:"type"`
	ProcessedAt    *string `json:"processed_at"`
	DeliveryStatus *string `json:"delivery_status"`
	raw            string
}

func subscribeToSessionStream(t *testing.T, s *rowsSession) <-chan servedFrame {
	t.Helper()
	return subscribeToSessionStreamOf(t, s, s.streamReader())
}

func (s *rowsSession) streamReader(options ...internaleventstream.ReaderOption) *internaleventstream.PostgreSQLReader {
	s.t.Helper()
	options = append([]internaleventstream.ReaderOption{internaleventstream.WithPageTokenSecret([]byte("stored-rows-stream-page-secret!!"))}, options...)
	return internaleventstream.NewPostgreSQLReader(dbconnect.NewClientForTesting(storagetest.OpenRuntimeRoleDBWithTracer(s.t, s.workloads, nil)), options...)
}

type streamSource interface {
	eventstream.Reader
	eventstream.SessionSignalReader
}

func subscribeToSessionStreamOf(t *testing.T, s *rowsSession, reader streamSource) <-chan servedFrame {
	t.Helper()
	publicKey, privateKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	signer, err := auth.NewInternalPrincipalSigner(privateKey)
	if err != nil {
		t.Fatal(err)
	}
	verifier, err := auth.NewInternalPrincipalVerifier(publicKey)
	if err != nil {
		t.Fatal(err)
	}
	idle := eventstream.NewIdleCoalescer(reader, time.Millisecond, nil)
	t.Cleanup(idle.Close)
	server := httptest.NewServer(eventstream.NewRouter(reader, verifier, eventstream.WithIdleCoalescer(idle)))
	t.Cleanup(server.Close)

	path := "/v1/sessions/" + s.sessionID + "/events/stream"
	token, err := signer.Mint(auth.IndependentKeyPrincipal(workspace.Workspace{ID: workspace.DefaultID}, "key_stored_rows_stream"), http.MethodGet, path, "req_stored_rows_stream", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, server.URL+path+"?beta=true", nil)
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("X-Tetral-Internal-Principal", token)
	response, err := server.Client().Do(request)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = response.Body.Close() })
	if response.StatusCode != http.StatusOK || !strings.HasPrefix(response.Header.Get("Content-Type"), "text/event-stream") {
		t.Fatalf("the stream answers %d %q", response.StatusCode, response.Header.Get("Content-Type"))
	}
	frames := make(chan servedFrame, 64)
	go func() {
		defer close(frames)
		scanner := bufio.NewScanner(response.Body)
		scanner.Buffer(make([]byte, 64*1024), 16*1024*1024)
		for scanner.Scan() {
			data, ok := strings.CutPrefix(scanner.Text(), "data: ")
			if !ok {
				continue
			}
			frame := servedFrame{raw: data}
			if json.Unmarshal([]byte(data), &frame) == nil && frame.ID != "" {
				frames <- frame
			}
		}
	}()
	return frames
}

func nextFrameOf(t *testing.T, frames <-chan servedFrame, eventID string, wait time.Duration) (servedFrame, bool) {
	t.Helper()
	deadline := time.After(wait)
	for {
		select {
		case frame, open := <-frames:
			if !open {
				t.Fatal("the stream closed")
			}
			if frame.ID == eventID {
				return frame, true
			}
		case <-deadline:
			return servedFrame{}, false
		}
	}
}

func TestACommittedMessageIsServedAgainWithItsProcessingTime(t *testing.T) {
	s := newRowsSession(t)
	frames := subscribeToSessionStream(t, s)

	inputID := s.message("hello")
	var eventID string
	if err := s.admin.QueryRowContext(s.ctx, `SELECT event_ids_json::jsonb->>0 FROM session_runtime_inbox WHERE workspace_id='default' AND runtime_input_id=$1`, inputID).Scan(&eventID); err != nil {
		t.Fatal(err)
	}
	accepted, ok := nextFrameOf(t, frames, eventID, 30*time.Second)
	if !ok || accepted.Type != "user.message" || accepted.ProcessedAt != nil {
		t.Fatalf("the stream after the acceptance served %+v, %v; want the message without a processing time", accepted, ok)
	}

	s.acceptByTheRuntime(inputID)
	s.running(s.mainID, inputID)
	for range 2 {
		if committed := s.commit(s.mainID, inputID); committed.GetCommitted() == nil {
			t.Fatalf("the commit = %v", committed)
		}
	}
	processed, ok := nextFrameOf(t, frames, eventID, 30*time.Second)
	if !ok || processed.ProcessedAt == nil || *processed.ProcessedAt == "" {
		t.Fatalf("the stream after both commits served %+v, %v; want the same event once more with its processing time", processed, ok)
	}
	if again, ok := nextFrameOf(t, frames, eventID, 2*time.Second); ok {
		t.Fatalf("the stream served the message a third time: %+v", again)
	}

	var versions int
	if err := s.admin.QueryRowContext(s.ctx, `SELECT count(*) FROM session_event_stream_changes WHERE workspace_id='default' AND event_id=$1`, eventID).Scan(&versions); err != nil {
		t.Fatal(err)
	}
	if versions != 2 {
		t.Fatalf("the message has %d stream positions; want its acceptance and one processing", versions)
	}
	reader := internaleventstream.NewPostgreSQLReader(dbconnect.NewClientForTesting(storagetest.OpenRuntimeRoleDBWithTracer(t, s.workloads, nil)), internaleventstream.WithPageTokenSecret([]byte("stored-rows-stream-page-secret!!")))
	listed, err := reader.ListSessionEvents(s.ctx, workspace.DefaultID, s.sessionID, internaleventstream.ListOptions{Limit: 100})
	if err != nil {
		t.Fatal(err)
	}
	var copies []*string
	for _, event := range listed.Data {
		if event.ID == eventID {
			copies = append(copies, event.ProcessedAt)
		}
	}
	if len(copies) != 1 || copies[0] == nil || *copies[0] != *processed.ProcessedAt {
		t.Fatalf("the list read after the processing holds the message's processing times %v; want one copy, first read with the processing time %s", copies, *processed.ProcessedAt)
	}
}
