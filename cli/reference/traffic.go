package reference

import (
	"bufio"
	"errors"
	"io"
	"net"
	"net/http"
	"slices"
	"sync"
	"time"
)

type trafficEntry struct {
	Seq           int     `json:"seq"`
	Method        string  `json:"method"`
	Path          string  `json:"path"`
	ArrivedUnixNs int64   `json:"arrived_unix_ns"`
	EndedUnixNs   int64   `json:"ended_unix_ns,omitempty"`
	Outcome       outcome `json:"outcome,omitempty"`
	Status        int     `json:"status,omitempty"`
}

type outcome string

const (
	endedAnswered      outcome = "answered"
	endedClientGone    outcome = "client_gone"
	endedClientUnknown outcome = "client_unknown"
	endedCut           outcome = "cut"
)

type traffic struct {
	mu      sync.Mutex
	entries []trafficEntry
}

func (log *traffic) arrived(request *http.Request) int {
	log.mu.Lock()
	defer log.mu.Unlock()
	path := request.URL.Path
	if request.URL.RawQuery != "" {
		path += "?" + request.URL.RawQuery
	}
	log.entries = append(log.entries, trafficEntry{
		Seq: len(log.entries) + 1, Method: request.Method, Path: path, ArrivedUnixNs: time.Now().UnixNano(),
	})
	return len(log.entries) - 1
}

func (log *traffic) ended(index int, how outcome, status int) {
	log.mu.Lock()
	defer log.mu.Unlock()
	entry := &log.entries[index]
	entry.EndedUnixNs, entry.Outcome, entry.Status = time.Now().UnixNano(), how, status
}

func (log *traffic) snapshot() []trafficEntry {
	log.mu.Lock()
	defer log.mu.Unlock()
	return slices.Clone(log.entries)
}

func (log *traffic) recorded(handler http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		index := log.arrived(request)
		writer := &trafficWriter{ResponseWriter: w}
		body := &trafficBody{ReadCloser: request.Body, ended: request.Body == http.NoBody}
		request.Body = body
		returned := false
		defer func() {
			status := writer.status
			if status == 0 && !writer.hijacked {
				status = http.StatusOK
			}
			switch {
			case writer.hijacked || !returned:
				log.ended(index, endedCut, 0)
			case request.Context().Err() != nil:
				log.ended(index, endedClientGone, writer.status)
			case !body.ended:
				log.ended(index, endedClientUnknown, status)
			default:
				log.ended(index, endedAnswered, status)
			}
		}()
		handler.ServeHTTP(writer, request)
		returned = true
	})
}

type trafficBody struct {
	io.ReadCloser
	ended bool
}

func (body *trafficBody) Read(bytes []byte) (int, error) {
	read, err := body.ReadCloser.Read(bytes)
	if err == io.EOF {
		body.ended = true
	}
	return read, err
}

type trafficWriter struct {
	http.ResponseWriter
	status   int
	hijacked bool
}

func (writer *trafficWriter) WriteHeader(status int) {
	if writer.status == 0 {
		writer.status = status
	}
	writer.ResponseWriter.WriteHeader(status)
}

func (writer *trafficWriter) Write(bytes []byte) (int, error) {
	if writer.status == 0 {
		writer.status = http.StatusOK
	}
	return writer.ResponseWriter.Write(bytes)
}

func (writer *trafficWriter) Flush() {
	if flusher, ok := writer.ResponseWriter.(http.Flusher); ok {
		flusher.Flush()
	}
}

func (writer *trafficWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	if hijacker, ok := writer.ResponseWriter.(http.Hijacker); ok {
		connection, buffered, err := hijacker.Hijack()
		writer.hijacked = writer.hijacked || err == nil
		return connection, buffered, err
	}
	return nil, nil, errors.New("the response writer cannot be hijacked")
}

func (writer *trafficWriter) Unwrap() http.ResponseWriter {
	return writer.ResponseWriter
}
