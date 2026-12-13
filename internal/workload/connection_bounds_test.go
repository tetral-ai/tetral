package workload_test

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/workload"
)

func TestAWorkloadServerServesNoMoreConnectionsAtOnceThanItsLimitAndClosesOneLeftIdleForItsIdleTime(t *testing.T) {
	t.Parallel()
	listener := newWorkloadTestListener(t)
	ctx, cancel := context.WithCancel(context.Background())
	started := make(chan string, 8)
	release := map[string]chan struct{}{"/a": make(chan struct{}), "/b": make(chan struct{}), "/c": make(chan struct{})}
	done := make(chan error, 1)
	go func() {
		done <- workload.Run(ctx, workload.Config{
			ServiceName: "entry", Listener: listener, ShutdownTimeout: 2 * time.Second,
			MaxConnections: 2, IdleTimeout: 200 * time.Millisecond,
			Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				started <- r.URL.Path
				<-release[r.URL.Path]
				_, _ = io.WriteString(w, "served")
			}),
		})
	}()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("Run: %v", err)
		}
	})
	ask := func(path string) (net.Conn, *bufio.Reader) {
		t.Helper()
		conn, err := net.Dial("tcp", listener.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = conn.Close() })
		_ = conn.SetDeadline(time.Now().Add(20 * time.Second))
		if _, err := io.WriteString(conn, "GET "+path+" HTTP/1.1\r\nHost: engine\r\n\r\n"); err != nil {
			t.Fatal(err)
		}
		return conn, bufio.NewReader(conn)
	}
	answered := func(path string, stream *bufio.Reader) {
		t.Helper()
		response, err := http.ReadResponse(stream, nil)
		if err != nil {
			t.Fatalf("the answer of %s: %v", path, err)
		}
		body, _ := io.ReadAll(response.Body)
		if response.StatusCode != http.StatusOK || string(body) != "served" {
			t.Fatalf("%s = %d %s; want it served", path, response.StatusCode, body)
		}
	}
	first, firstStream := ask("/a")
	_, secondStream := ask("/b")
	if got := []string{<-started, <-started}; got[0] == got[1] || got[0] == "/c" || got[1] == "/c" {
		t.Fatalf("the first two connections started %q; want the two requests", got)
	}
	third, thirdStream := ask("/c")
	select {
	case path := <-started:
		t.Fatalf("with two connections open a third one's request %s was started; want it to wait for a place", path)
	case <-time.After(300 * time.Millisecond):
	}
	close(release["/a"])
	answered("/a", firstStream)
	_ = first.Close()
	if path := <-started; path != "/c" {
		t.Fatalf("after one connection closed the server started %s; want the request that waited", path)
	}
	close(release["/c"])
	answered("/c", thirdStream)
	closedAt := time.Now()
	if _, err := thirdStream.ReadByte(); !errors.Is(err, io.EOF) {
		t.Fatalf("the connection left idle ended with %v after %v; want the server to close it", err, time.Since(closedAt))
	}
	_ = third.Close()
	close(release["/b"])
	answered("/b", secondStream)
}
