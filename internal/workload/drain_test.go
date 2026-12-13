package workload_test

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/workload"
)

func TestWorkloadRunDrainsInFlightRequestBeforeReturning(t *testing.T) {
	handlerStarted := make(chan struct{})
	releaseHandler := make(chan struct{})
	handlerFinished := make(chan struct{})

	handler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		close(handlerStarted)
		<-releaseHandler
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("drained"))
		close(handlerFinished)
	})

	listener := newWorkloadTestListener(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	metrics := workload.NewOperationMetrics("entry")
	runDone := make(chan error, 1)
	go func() {
		runDone <- workload.Run(ctx, workload.Config{
			Metrics:         metrics,
			ServiceName:     "entry",
			Listener:        listener,
			Handler:         handler,
			ShutdownTimeout: 5 * time.Second,
		})
	}()

	responseBody := make(chan string, 1)
	requestErr := make(chan error, 1)
	go func() {
		resp, err := http.Get("http://" + listener.Addr().String() + "/slow")
		if err != nil {
			requestErr <- err
			return
		}
		defer func() { _ = resp.Body.Close() }()
		body, readErr := io.ReadAll(resp.Body)
		if readErr != nil {
			requestErr <- readErr
			return
		}
		if resp.StatusCode != http.StatusOK {
			requestErr <- err
			return
		}
		responseBody <- string(body)
	}()

	select {
	case <-handlerStarted:
	case err := <-requestErr:
		t.Fatalf("request failed before handler started: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("handler did not start")
	}

	cancel()
	close(releaseHandler)

	select {
	case <-handlerFinished:
	case <-time.After(5 * time.Second):
		t.Fatal("in-flight handler did not finish during graceful drain")
	}

	select {
	case body := <-responseBody:
		if body != "drained" {
			t.Fatalf("in-flight response body = %q; want \"drained\"", body)
		}
	case err := <-requestErr:
		t.Fatalf("in-flight request did not complete during drain: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("in-flight request did not return")
	}

	select {
	case err := <-runDone:
		if err != nil {
			t.Fatalf("Run returned error after clean drain: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return after drain completed")
	}
	response := httptest.NewRecorder()
	workload.HealthRouter(workload.NewReadiness(), workload.WithMetricsCollector("operations", metrics.Collector())).ServeHTTP(response, httptest.NewRequest("GET", "/metrics", nil))
	if !strings.Contains(response.Body.String(), `tetral_long_operation_duration_seconds_count{operation="shutdown_http_drain",outcome="ok",service="entry"} 1`) {
		t.Fatalf("missing actual drain outcome: %s", response.Body.String())
	}
}

func TestWorkloadRunSurfacesDrainTimeoutError(t *testing.T) {
	handlerStarted := make(chan struct{})
	releaseHandler := make(chan struct{})
	handlerCancelled := make(chan struct{})

	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(handlerStarted)
		<-r.Context().Done()
		close(handlerCancelled)
		<-releaseHandler
		w.WriteHeader(http.StatusOK)
	})

	listener := newWorkloadTestListener(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	metrics := workload.NewOperationMetrics("entry")
	runDone := make(chan error, 1)
	go func() {
		runDone <- workload.Run(ctx, workload.Config{
			Metrics:         metrics,
			ServiceName:     "entry",
			Listener:        listener,
			Handler:         handler,
			ShutdownTimeout: 100 * time.Millisecond,
		})
	}()

	go func() {
		resp, err := http.Get("http://" + listener.Addr().String() + "/slow")
		if err == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
		}
	}()

	select {
	case <-handlerStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("handler did not start")
	}

	cancel()
	select {
	case <-handlerCancelled:
	case <-time.After(5 * time.Second):
		close(releaseHandler)
		t.Fatal("request context did not cancel at forced shutdown")
	}
	select {
	case err := <-runDone:
		close(releaseHandler)
		t.Fatalf("Run returned before handler cleanup joined: %v", err)
	default:
	}
	close(releaseHandler)

	select {
	case err := <-runDone:
		if err == nil {
			t.Fatal("Run returned nil despite a drain that outlived ShutdownTimeout")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return after drain timeout")
	}
	response := httptest.NewRecorder()
	workload.HealthRouter(workload.NewReadiness(), workload.WithMetricsCollector("operations", metrics.Collector())).ServeHTTP(response, httptest.NewRequest("GET", "/metrics", nil))
	if !strings.Contains(response.Body.String(), `tetral_long_operation_duration_seconds_count{operation="shutdown_http_drain",outcome="timeout",service="entry"} 1`) {
		t.Fatalf("missing actual drain outcome: %s", response.Body.String())
	}
}

type closeNotingListener struct {
	net.Listener
	closed chan struct{}
	once   sync.Once
}

func (l *closeNotingListener) Close() error {
	l.once.Do(func() { close(l.closed) })
	return l.Listener.Close()
}

type drainAnswer struct {
	status int
	header http.Header
	body   []byte
	parsed struct {
		Type  string `json:"type"`
		Error struct {
			Type    string `json:"type"`
			Message string `json:"message"`
		} `json:"error"`
		RequestID string `json:"request_id"`
	}
}

func readDrainAnswer(t *testing.T, conn net.Conn) drainAnswer {
	t.Helper()
	response, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatalf("the connection gave no answer: %v", err)
	}
	answer := drainAnswer{status: response.StatusCode, header: response.Header}
	answer.body, _ = io.ReadAll(response.Body)
	_ = json.Unmarshal(answer.body, &answer.parsed)
	return answer
}

func TestARequestThatArrivesWhileTheWorkloadStopsIsRefusedAsJSONAndTheOneInFlightEndsAsItBegan(t *testing.T) {
	t.Parallel()
	started, release := make(chan struct{}), make(chan struct{})
	var streams, probes atomic.Int64
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/stream" {
			probes.Add(1)
			w.WriteHeader(http.StatusNoContent)
			return
		}
		streams.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "event: first\n\n")
		w.(http.Flusher).Flush()
		close(started)
		<-release
		_, _ = io.WriteString(w, "event: last\n\n")
	})
	listener := &closeNotingListener{Listener: newWorkloadTestListener(t), closed: make(chan struct{})}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	runDone := make(chan error, 1)
	go func() {
		runDone <- workload.Run(ctx, workload.Config{Metrics: workload.NewOperationMetrics("entry"), ServiceName: "entry", Listener: listener, Handler: handler, ShutdownTimeout: 20 * time.Second})
	}()
	dial := func() net.Conn {
		conn, err := net.Dial("tcp", listener.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = conn.Close() })
		_ = conn.SetDeadline(time.Now().Add(15 * time.Second))
		return conn
	}
	send := func(conn net.Conn, text string) {
		t.Helper()
		if _, err := io.WriteString(conn, text); err != nil {
			t.Fatal(err)
		}
	}
	open, halfSent := dial(), dial()
	send(open, "GET /v1/stream HTTP/1.1\r\nHost: engine\r\n\r\n")
	send(halfSent, "POST /v1/sessions HTTP/1.1\r\nHost: engine\r\n")
	stream := bufio.NewReader(open)
	opened, err := http.ReadResponse(stream, nil)
	if err != nil || opened.StatusCode != http.StatusOK {
		t.Fatalf("the stream opened with %v, %v; want 200", opened, err)
	}
	<-started
	cancel()
	var refused drainAnswer
	for deadline := time.Now().Add(10 * time.Second); ; {
		conn := dial()
		send(conn, "GET /v1/probe HTTP/1.1\r\nHost: engine\r\n\r\n")
		if refused = readDrainAnswer(t, conn); refused.status != http.StatusNoContent {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the workload was told to stop and still takes new requests")
		}
	}
	taken := probes.Load()
	send(halfSent, "Content-Length: 0\r\n\r\n")
	for name, answer := range map[string]drainAnswer{"a new connection": refused, "a request whose headers ended after the stop": readDrainAnswer(t, halfSent)} {
		seconds, err := strconv.Atoi(answer.header.Get("Retry-After"))
		if answer.status != http.StatusServiceUnavailable || answer.header.Get("Content-Type") != "application/json" || answer.parsed.Type != "error" || answer.parsed.Error.Type != "api_error" ||
			answer.parsed.Error.Message == "" || !strings.HasPrefix(answer.parsed.RequestID, "req_") || answer.header.Get("Request-Id") != answer.parsed.RequestID || err != nil || seconds < 1 {
			t.Fatalf("%s was answered %d %v %s; want 503 application/json, an api_error whose request_id is its Request-Id header, and Retry-After in whole seconds",
				name, answer.status, answer.header, answer.body)
		}
		for _, word := range []string{"drain", "workload", "shutdown", "admission", "restart"} {
			if strings.Contains(strings.ToLower(string(answer.body)), word) {
				t.Errorf("the refusal %s speaks of %q", answer.body, word)
			}
		}
	}
	select {
	case <-listener.closed:
		t.Fatal("the workload closed its listener while a request was still in flight")
	case err := <-runDone:
		t.Fatalf("Run returned %v while a request was still in flight", err)
	default:
	}
	close(release)
	rest, err := io.ReadAll(opened.Body)
	if err != nil || string(rest) != "event: first\n\nevent: last\n\n" {
		t.Fatalf("the stream open before the stop read %q, %v; want its two events and nothing else", rest, err)
	}
	select {
	case err := <-runDone:
		if err != nil {
			t.Fatalf("Run returned %v after a clean stop", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Run did not return")
	}
	select {
	case <-listener.closed:
	default:
		t.Fatal("Run returned with its listener open")
	}
	if streams.Load() != 1 || probes.Load() != taken {
		t.Fatalf("the handler served %d streams and %d probes; want the one stream and the %d probes taken before the stop", streams.Load(), probes.Load(), taken)
	}
}

func TestReadinessShutdownCannotBeOverwrittenByLateStartup(t *testing.T) {
	ready := workload.NewReadiness()
	ready.BeginShutdown()
	ready.MarkReady()
	if ready.Ready() {
		t.Fatal("late listener startup reopened shutdown readiness")
	}
}
