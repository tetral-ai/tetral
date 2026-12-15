package computerhub

import (
	"bufio"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/auth"
	"github.com/tetral-ai/tetral/internal/workspace"
)

func servedEvents(t *testing.T, events *workspaceEvents, ws workspace.ID, heartbeat, writeTimeout time.Duration) (address string, returned chan struct{}) {
	t.Helper()
	returned = make(chan struct{}, 8)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		events.serve(w, r.WithContext(auth.WithPrincipal(r.Context(), auth.Principal{Workspace: workspace.Workspace{ID: ws}})), heartbeat, writeTimeout, "the test closed the streams")
		returned <- struct{}{}
	}))
	t.Cleanup(server.Close)
	return server.Listener.Addr().String(), returned
}

func askForEvents(t *testing.T, address string) (net.Conn, *bufio.Reader) {
	t.Helper()
	conn, err := net.Dial("tcp", address)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	_ = conn.SetDeadline(time.Now().Add(30 * time.Second))
	if _, err := io.WriteString(conn, "GET /v1/instances/stream HTTP/1.1\r\nHost: engine\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	return conn, bufio.NewReader(conn)
}

func (e *workspaceEvents) queued(ws workspace.ID) (streams, waiting int) {
	e.mu.Lock()
	defer e.mu.Unlock()
	for subscriber := range e.subscribers[ws] {
		streams++
		waiting += len(subscriber.events)
	}
	return streams, waiting
}

func TestAWorkspaceStreamWithNoEventCarriesAHeartbeatBetweenItsEventsAndEndsWhenItsReaderGoes(t *testing.T) {
	t.Parallel()
	events := newWorkspaceEvents()
	const ws = workspace.ID("ws_beats")
	address, returned := servedEvents(t, &events, ws, 20*time.Millisecond, time.Second)
	conn, stream := askForEvents(t, address)
	nextLine := func() string {
		t.Helper()
		for {
			line, err := stream.ReadString('\n')
			if err != nil {
				t.Fatalf("read the stream: %v", err)
			}
			if line = strings.TrimRight(line, "\r\n"); strings.HasPrefix(line, ":") || strings.HasPrefix(line, "event:") || strings.HasPrefix(line, "data:") {
				return line
			}
		}
	}
	for beat := range 2 {
		if line := nextLine(); line != ": heartbeat" {
			t.Fatalf("with no event the stream's line %d is %q; want a heartbeat", beat, line)
		}
	}
	events.offer(ws, instanceEvent{name: "instance.updated", data: []byte(`{"id":"inst_1"}`)})
	events.offer("ws_other", instanceEvent{name: "instance.updated", data: []byte(`{"id":"inst_of_another_workspace"}`)})
	var lines []string
	for len(lines) < 3 {
		if line := nextLine(); line != ": heartbeat" || len(lines) == 2 {
			lines = append(lines, line)
		}
	}
	if want := []string{"event: instance.updated", `data: {"id":"inst_1"}`, ": heartbeat"}; strings.Join(lines, "\n") != strings.Join(want, "\n") {
		t.Fatalf("after one event of the workspace and one of another the stream carried %q; want %q", lines, want)
	}
	_ = conn.Close()
	select {
	case <-returned:
	case <-time.After(20 * time.Second):
		t.Fatal("the stream's handler did not end after its reader went")
	}
	if streams, _ := events.queued(ws); streams != 0 {
		t.Fatalf("after the reader went the workspace still has %d streams", streams)
	}
}

func TestAWorkspaceStreamWhoseReaderStopsReadingIsEndedByItsWriteTimeAndNoLaterEventWaitsForIt(t *testing.T) {
	t.Parallel()
	events := newWorkspaceEvents()
	const ws = workspace.ID("ws_stalled")
	address, returned := servedEvents(t, &events, ws, time.Hour, 300*time.Millisecond)
	askForEvents(t, address)
	response, err := http.Get("http://" + address + "/v1/instances/stream") //nolint:gosec,noctx
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = response.Body.Close() })
	reading := bufio.NewReader(response.Body)
	for {
		if streams, _ := events.queued(ws); streams == 2 {
			break
		}
		runtime.Gosched()
	}
	large := instanceEvent{name: "instance.updated", data: []byte(strings.Repeat("x", 256<<10))}
	read := make(chan int)
	go func() {
		taken := 0
		for {
			line, err := reading.ReadString('\n')
			if err != nil {
				read <- taken
				return
			}
			if strings.HasPrefix(line, "event:") {
				taken++
			}
		}
	}()
	sent, deadline := 0, time.Now().Add(25*time.Second)
	for stalledEnded := false; !stalledEnded; {
		if time.Now().After(deadline) {
			t.Fatalf("after %d events the stream whose reader stopped reading was not ended", sent)
		}
		if streams, waiting := events.queued(ws); waiting < streams*(subscriberBuffer/2) {
			events.offer(ws, large)
			sent++
		}
		select {
		case <-returned:
			stalledEnded = true
		default:
			runtime.Gosched()
		}
	}
	if streams, _ := events.queued(ws); streams != 1 {
		t.Fatalf("after the stalled stream ended the workspace has %d streams; want the one that reads", streams)
	}
	for {
		if _, waiting := events.queued(ws); waiting == 0 {
			break
		}
		runtime.Gosched()
	}
	events.closeAll()
	if taken := <-read; taken != sent {
		t.Fatalf("the stream that reads took %d of the %d events sent while the other stalled", taken, sent)
	}
}
