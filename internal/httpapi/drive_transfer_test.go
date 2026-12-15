package httpapi

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/tetral-ai/tetral/internal/workload"
)

type endlessZeros struct{}

func (endlessZeros) Read(p []byte) (int, error) {
	clear(p)
	return len(p), nil
}

type failsAfter struct {
	held io.Reader
}

func (f failsAfter) Read(p []byte) (int, error) {
	n, err := f.held.Read(p)
	if err == io.EOF {
		return n, errors.New("the storage connection was reset")
	}
	return n, err
}

func TestADownloadBrokenAfterItsHeadersIsCountedAsFailedOrAsLeftByItsClientAndIsSentNoSecondAnswer(t *testing.T) {
	t.Parallel()
	content := bytes.Repeat([]byte("0123456789abcdef"), 1<<16)
	whole, part := int64(len(content)), int64(4096)
	for _, row := range []struct {
		name       string
		source     func() io.Reader
		size, read int64
		leaves     bool
		outcome    string
		counted    int
		cause      string
	}{
		{name: "whole", source: func() io.Reader { return bytes.NewReader(content) }, size: whole, read: whole, counted: http.StatusOK},
		{name: "a source that fails", source: func() io.Reader { return failsAfter{bytes.NewReader(content[:part])} }, size: whole, read: part,
			outcome: "transfer_failed", counted: http.StatusInternalServerError, cause: "the content's source failed after 4096 of 1048576 bytes: the storage connection was reset"},
		{name: "a source that ends early", source: func() io.Reader { return bytes.NewReader(content[:part]) }, size: whole, read: part,
			outcome: "transfer_failed", counted: http.StatusInternalServerError, cause: "the content's source ended after 4096 of 1048576 bytes"},
		{name: "a client that leaves", source: func() io.Reader { return io.LimitReader(endlessZeros{}, 1<<30) }, size: 1 << 30, leaves: true,
			outcome: "client_closed", counted: 499},
	} {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()
			var buffer bytes.Buffer
			metrics := &recordingRequestMetrics{}
			router := chi.NewRouter()
			router.Use(RequestIDMiddleware)
			router.Use(RequestLogMiddleware(workload.NewLogger(&buffer, "entry", "test", "unit"), WithRequestLogMetrics(metrics)))
			router.Get("/v1/drives/{drive_id}/files/content", func(w http.ResponseWriter, r *http.Request) {
				writeDriveContent(w, r, row.source(), row.size)
			})
			served := make(chan struct{}, 1)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				router.ServeHTTP(w, r)
				served <- struct{}{}
			}))
			t.Cleanup(server.Close)

			conn, err := net.Dial("tcp", server.Listener.Addr().String())
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = conn.Close() }()
			_ = conn.SetDeadline(time.Now().Add(30 * time.Second))
			if _, err := io.WriteString(conn, "GET /v1/drives/drive_1/files/content?path=a.bin HTTP/1.1\r\nHost: engine\r\n\r\n"); err != nil {
				t.Fatal(err)
			}
			reader := bufio.NewReader(conn)
			response, err := http.ReadResponse(reader, nil)
			if err != nil {
				t.Fatal(err)
			}
			if response.StatusCode != http.StatusOK || response.Header.Get("Content-Length") != strconv.FormatInt(row.size, 10) || response.Header.Get("Content-Type") != "application/octet-stream" {
				t.Fatalf("the download began with %d %v; want 200 and the content's length %d", response.StatusCode, response.Header, row.size)
			}
			if row.leaves {
				_ = conn.Close()
			} else {
				received, err := io.ReadAll(response.Body)
				if int64(len(received)) != row.read || !bytes.Equal(received, content[:row.read]) {
					t.Fatalf("the client received %d bytes; want the first %d bytes of the content and nothing after them", len(received), row.read)
				}
				if cut := errors.Is(err, io.ErrUnexpectedEOF); (row.read == row.size && err != nil) || (row.read != row.size && !cut) {
					t.Fatalf("the download of %d of %d bytes ended with %v; want it whole, or cut short with nothing sent after it", row.read, row.size, err)
				}
			}
			select {
			case <-served:
			case <-time.After(30 * time.Second):
				t.Fatal("the download's handler did not end within 30s")
			}

			records := decodeHTTPLogLines(t, buffer.String())
			if len(records) == 0 || records[0]["msg"] != "http.request.completed" || records[0]["http.response.status_code"] != float64(http.StatusOK) ||
				records[0]["http.route"] != "/v1/drives/{drive_id}/files/content" {
				t.Fatalf("the records of the download = %v; want first its completed record with the status 200 the client was sent", records)
			}
			if got, _ := records[0]["request.outcome"].(string); got != row.outcome {
				t.Fatalf("the completed record has the outcome %q; want %q", got, row.outcome)
			}
			var failures []string
			for _, record := range records[1:] {
				cause, _ := record["error.message"].(string)
				failures = append(failures, record["msg"].(string)+": "+cause)
			}
			switch {
			case row.cause == "" && len(failures) != 0:
				t.Fatalf("the download wrote the failures %q; want none", failures)
			case row.cause != "" && (len(failures) != 1 || failures[0] != "http.request.failed: "+row.cause):
				t.Fatalf("the download wrote the failures %q; want the one failure %q", failures, row.cause)
			}
			if metrics.calls != 1 || metrics.statusCode != row.counted || metrics.route != "/v1/drives/{drive_id}/files/content" {
				t.Fatalf("the download was counted as %+v; want once, as %d", metrics, row.counted)
			}
			if strings.Contains(buffer.String(), "a.bin") {
				t.Fatalf("a record carries the request's query: %s", buffer.String())
			}
		})
	}
}
