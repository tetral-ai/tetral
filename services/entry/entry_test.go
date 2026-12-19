package entry

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/diskguard"
	"github.com/tetral-ai/tetral/internal/workload"
)

func recordingPart(name string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"part": name, "path": r.URL.Path, "escaped": r.URL.EscapedPath(), "query": r.URL.RawQuery,
			"credentials": r.Header.Get("Authorization") != "" || r.Header.Get("X-Api-Key") != "",
		})
	})
}

type wireAnswer struct {
	status int
	header http.Header
	body   []byte
}

func overTheWire(t *testing.T, address, method, target string) wireAnswer {
	t.Helper()
	conn, err := net.Dial("tcp", address)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
	if _, err := io.WriteString(conn, method+" "+target+" HTTP/1.1\r\nHost: engine\r\nAuthorization: Bearer token\r\nX-Api-Key: key\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	response, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatalf("%s %s: %v", method, target, err)
	}
	body, _ := io.ReadAll(response.Body)
	return wireAnswer{status: response.StatusCode, header: response.Header, body: body}
}

func TestTheEntryNormalizesAPathBeforeItChoosesThePartThatServesIt(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(NewHandler(Parts{Auth: recordingPart("auth"), API: recordingPart("api"), EventStream: recordingPart("stream"), ComputerHub: recordingPart("hub")}))
	t.Cleanup(server.Close)
	address := server.Listener.Addr().String()
	for _, row := range []struct {
		method, target, part, path, escaped string
		credentials                         bool
	}{
		{"GET", "/v1/agents", "api", "/v1/agents", "/v1/agents", true},
		{"GET", "/v1/agents/../models", "api", "/v1/models", "/v1/models", true},
		{"GET", "/v1/./models", "api", "/v1/models", "/v1/models", true},
		{"GET", "/v1/agents/..", "api", "/v1/", "/v1/", true},
		{"GET", "/v1/agents/.", "api", "/v1/agents/", "/v1/agents/", true},
		{"GET", "/../../v1/agents", "api", "/v1/agents", "/v1/agents", true},
		{"GET", "/v1//agents///agent_1", "api", "/v1/agents/agent_1", "/v1/agents/agent_1", true},
		{"GET", "/v1/%61gents/%2E%2E/%6Dodels", "api", "/v1/models", "/v1/models", true},
		{"GET", "/v1/models/openai/gpt-6.2-astra", "api", "/v1/models/openai/gpt-6.2-astra", "/v1/models/openai/gpt-6.2-astra", true},
		{"GET", "/v1/models/openai/./gpt-6.2-astra", "api", "/v1/models/openai/gpt-6.2-astra", "/v1/models/openai/gpt-6.2-astra", true},
		{"GET", "/v1/models/openai/x/../gpt-6.2-astra?limit=1", "api", "/v1/models/openai/gpt-6.2-astra", "/v1/models/openai/gpt-6.2-astra", true},
		{"GET", "/v1/drives/d/files/content?path=a%2Fb/../c", "api", "/v1/drives/d/files/content", "/v1/drives/d/files/content", true},
		{"GET", "/v1/agents/%E4%B8%AD%20x", "api", "/v1/agents/中 x", "/v1/agents/%E4%B8%AD%20x", true},
		{"GET", "/v1/agents/a%3Fb", "api", "/v1/agents/a?b", "/v1/agents/a%3Fb", true},
		{"GET", "/v1/sessions/s1/events/stream", "stream", "/v1/sessions/s1/events/stream", "/v1/sessions/s1/events/stream", true},
		{"GET", "/v1/sessions/s1/threads/../events/stream", "stream", "/v1/sessions/s1/events/stream", "/v1/sessions/s1/events/stream", true},
		{"GET", "/v1/sessions/s1/threads/t1/stream", "stream", "/v1/sessions/s1/threads/t1/stream", "/v1/sessions/s1/threads/t1/stream", true},
		{"GET", "/v1/sessions/s1/events/stream/..", "api", "/v1/sessions/s1/events/", "/v1/sessions/s1/events/", true},
		{"GET", "/v1/api_keys", "auth", "/v1/api_keys", "/v1/api_keys", true},
		{"POST", "/v1/workspaces/ws_1", "auth", "/v1/workspaces/ws_1", "/v1/workspaces/ws_1", true},
		{"POST", "/v1/oauth/token", "auth", "/v1/oauth/token", "/v1/oauth/token", false},
		{"POST", "/v1/oauth/./token", "auth", "/v1/oauth/token", "/v1/oauth/token", false},
		{"GET", "/v1/oauth/token", "auth", "/v1/oauth/token", "/v1/oauth/token", true},
		{"GET", "/v1/instances/inst_1", "hub", "/v1/instances/inst_1", "/v1/instances/inst_1", true},
		{"POST", "/v1/instance_requests/r1/claim", "hub", "/v1/instance_requests/r1/claim", "/v1/instance_requests/r1/claim", true},
		{"POST", "/v1/client/ready", "hub", "/v1/client/ready", "/v1/client/ready", true},
		{"POST", "/v1/agents/../client/ready", "hub", "/v1/client/ready", "/v1/client/ready", true},
		{"GET", "/v1/client/../agents", "api", "/v1/agents", "/v1/agents", true},
		{"GET", "/v1/instancesx", "api", "/v1/instancesx", "/v1/instancesx", true},
		{"GET", "/v1", "api", "/v1", "/v1", true},
	} {
		answer := overTheWire(t, address, row.method, row.target)
		var served struct {
			Part, Path, Escaped, Query string
			Credentials                bool
		}
		if err := json.Unmarshal(answer.body, &served); err != nil || answer.status != http.StatusOK {
			t.Errorf("%s %s = %d %s; want it served by %s", row.method, row.target, answer.status, answer.body, row.part)
			continue
		}
		_, query, _ := strings.Cut(row.target, "?")
		if served.Part != row.part || served.Path != row.path || served.Escaped != row.escaped || served.Query != query || served.Credentials != row.credentials {
			t.Errorf("%s %s was served by %s as %q (%q) with the query %q and credentials %t; want %s, %q (%q), %q and %t", row.method, row.target,
				served.Part, served.Path, served.Escaped, served.Query, served.Credentials, row.part, row.path, row.escaped, query, row.credentials)
		}
	}
	for target, want := range map[string]struct {
		status int
		kind   string
	}{
		"/v1/agents/a%2Fb":     {http.StatusBadRequest, "invalid_request_error"},
		"/v1/agents/a%2fb/..":  {http.StatusBadRequest, "invalid_request_error"},
		"/v1/agents/a%5Cb":     {http.StatusBadRequest, "invalid_request_error"},
		"/v1/agents/a%5cb":     {http.StatusBadRequest, "invalid_request_error"},
		"/v1/client/a%2Fready": {http.StatusBadRequest, "invalid_request_error"},
		"/nothing":             {http.StatusNotFound, "not_found_error"},
		"/":                    {http.StatusNotFound, "not_found_error"},
		"/v1/../health":        {http.StatusNotFound, "not_found_error"},
		"/v1x/agents":          {http.StatusNotFound, "not_found_error"},
	} {
		answer := overTheWire(t, address, "GET", target)
		var refused struct {
			Type  string `json:"type"`
			Error struct {
				Type    string `json:"type"`
				Message string `json:"message"`
			} `json:"error"`
			RequestID string `json:"request_id"`
		}
		_ = json.Unmarshal(answer.body, &refused)
		if answer.status != want.status || answer.header.Get("Content-Type") != "application/json" || refused.Type != "error" || refused.Error.Type != want.kind || refused.Error.Message == "" ||
			!strings.HasPrefix(refused.RequestID, "req_") || answer.header.Get("Request-Id") != refused.RequestID {
			t.Errorf("GET %s = %d %v %s; want %d application/json %s whose request_id is its Request-Id header", target, answer.status, answer.header, answer.body, want.status, want.kind)
		}
	}
	for _, target := range []string{"/v1/agents/%zz", "/v1/agents/%4", "/v1/agents/%"} {
		answer := overTheWire(t, address, "GET", target)
		if answer.status != http.StatusBadRequest || answer.header.Get("Content-Type") != "text/plain; charset=utf-8" || answer.header.Get("Request-Id") != "" || strings.Contains(string(answer.body), "{") {
			t.Errorf("GET %s = %d %v %s; want the HTTP server's own 400 in plain text, before any part or request ID", target, answer.status, answer.header, answer.body)
		}
	}
}

func TestWhileADiskIsBelowItsFloorTheEntryRefusesWhatGrowsServesTheRestAndSaysSoInItsMetricsUntilTheSpaceIsWellBack(t *testing.T) {
	t.Parallel()
	var free atomic.Uint64
	free.Store(500)
	guard := diskguard.New(diskguard.Config{Paths: []string{"/data"}, WarnUsedPercent: 80, WarnFreeBytes: 100, StopFreeBytes: 20}, func(string) (diskguard.Space, error) {
		return diskguard.Space{TotalBytes: 1000, FreeBytes: free.Load()}, nil
	}, slog.New(slog.DiscardHandler))
	server := httptest.NewServer(NewHandler(Parts{Auth: recordingPart("auth"), API: recordingPart("api"), EventStream: recordingPart("stream"), ComputerHub: recordingPart("hub"), Disk: guard}))
	t.Cleanup(server.Close)
	address := server.Listener.Addr().String()
	metrics := httptest.NewServer(metricsRouter(workload.NewReadiness(), guard, nil))
	t.Cleanup(metrics.Close)
	rows := []struct {
		method, target string
		grows          bool
	}{
		{"POST", "/v1/agents", true},
		{"POST", "/v1/agents/agent_1", true},
		{"POST", "/v1/sessions", true},
		{"POST", "/v1/sessions/s1/drives", true},
		{"POST", "/v1/vaults/v1/credentials", true},
		{"POST", "/v1/drives", true},
		{"PUT", "/v1/drives/d1/files/content?path=a", true},
		{"PATCH", "/v1/drives/d1", true},
		{"POST", "/v1/api_keys", true},
		{"POST", "/v1/instances", true},
		{"POST", "/v1/agents/../sessions", true},
		{"POST", "/v1/sessions/s1/events", false},
		{"POST", "/v1/sessions/s1/archive", false},
		{"POST", "/v1/agents/agent_1/archive", false},
		{"POST", "/v1/instance_requests/r1/claim", false},
		{"POST", "/v1/instance_requests/r1/fail", false},
		{"POST", "/v1/instance_requests/r1/release", false},
		{"POST", "/v1/oauth/token", false},
		{"POST", "/v1/client/ready", false},
		{"GET", "/v1/sessions/s1", false},
		{"GET", "/v1/sessions/s1/events/stream", false},
		{"DELETE", "/v1/sessions/s1", false},
		{"DELETE", "/v1/api_keys/ak_1", false},
	}
	for _, step := range []struct {
		free    uint64
		stopped bool
	}{{500, false}, {19, true}, {29, true}, {30, false}} {
		free.Store(step.free)
		guard.Check(context.Background())
		response, err := http.Get(metrics.URL + "/metrics") //nolint:noctx
		if err != nil {
			t.Fatal(err)
		}
		exported, _ := io.ReadAll(response.Body)
		_ = response.Body.Close()
		var gauge string
		for _, line := range strings.Split(string(exported), "\n") {
			if strings.HasPrefix(line, "tetral_disk_growth_stopped ") {
				gauge = line
			}
		}
		if want := map[bool]string{false: "tetral_disk_growth_stopped 0", true: "tetral_disk_growth_stopped 1"}[step.stopped]; gauge != want {
			t.Errorf("with %d bytes free the Entry's /metrics export %q; want %q", step.free, gauge, want)
		}
		for _, row := range rows {
			answer := overTheWire(t, address, row.method, row.target)
			if step.stopped && row.grows {
				var refused struct {
					Type  string `json:"type"`
					Error struct {
						Type string `json:"type"`
					} `json:"error"`
				}
				if err := json.Unmarshal(answer.body, &refused); err != nil || answer.status != http.StatusServiceUnavailable || refused.Type != "error" || refused.Error.Type != "api_error" || answer.header.Get("Retry-After") != "60" {
					t.Errorf("with %d bytes free %s %s = %d %s with Retry-After %q; want 503 api_error with Retry-After 60", step.free, row.method, row.target, answer.status, answer.body, answer.header.Get("Retry-After"))
				}
				continue
			}
			var served struct{ Part string }
			if err := json.Unmarshal(answer.body, &served); err != nil || answer.status != http.StatusOK || served.Part == "" {
				t.Errorf("with %d bytes free %s %s = %d %s; want it served", step.free, row.method, row.target, answer.status, answer.body)
			}
		}
	}
}
