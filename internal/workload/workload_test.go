package workload_test

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/workload"
)

func TestWorkloadHealthAndReadinessLifecycle(t *testing.T) {
	readiness := workload.NewReadiness()
	handler := workload.HealthRouter(readiness)

	assertWorkloadResponse(t, handler, "/health", http.StatusOK, "ok")
	assertWorkloadResponse(t, handler, "/ready", http.StatusServiceUnavailable, "not ready")

	readiness.MarkReady()
	assertWorkloadResponse(t, handler, "/ready", http.StatusOK, "ready")

	readiness.BeginShutdown()
	assertWorkloadResponse(t, handler, "/ready", http.StatusServiceUnavailable, "shutting down")
}

func TestWorkloadHealthRouterServesRuntimeMetrics(t *testing.T) {
	handler := workload.HealthRouter(workload.NewReadiness())
	request, err := http.NewRequest(http.MethodGet, "/metrics", nil)
	if err != nil {
		t.Fatalf("new metrics request: %v", err)
	}
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)
	if recorder.Code != http.StatusOK {
		t.Fatalf("/metrics status = %d; want 200", recorder.Code)
	}
	if contentType := recorder.Header().Get("Content-Type"); !strings.Contains(contentType, "text/plain") {
		t.Fatalf("/metrics content-type = %q; want text/plain", contentType)
	}
	body := recorder.Body.String()
	for _, metric := range []string{"go_goroutines", "go_sched_gomaxprocs_threads", "go_heap_alloc_bytes", "go_gc_cycles_total"} {
		if !strings.Contains(body, metric) {
			t.Fatalf("/metrics body missing %q:\n%s", metric, body)
		}
	}
}

func TestWorkloadHealthRouterObservesNoHealthOrMetricsRequest(t *testing.T) {
	metrics := workload.NewHTTPMetrics("entry")
	handler := workload.HealthRouter(workload.NewReadiness(), workload.WithMetricsCollector("http", metrics.Collector()))
	handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/health", nil))
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if body := recorder.Body.String(); strings.Contains(body, "http_server_request_duration_seconds_count") {
		t.Fatalf("/metrics observed a health or metrics request:\n%s", body)
	}
}

func TestWorkloadInvalidConfigPreventsServing(t *testing.T) {
	listener := newWorkloadTestListener(t)
	closed := make(chan struct{})
	go func() {
		_, err := listener.Accept()
		if err != nil {
			close(closed)
		}
	}()

	err := workload.Run(context.Background(), workload.Config{
		Listener: listener,
		Handler:  http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}),
	})
	if err == nil {
		t.Fatal("Run accepted config without service name")
	}
	select {
	case <-closed:
		t.Fatal("invalid workload config closed or served listener")
	case <-time.After(50 * time.Millisecond):
	}
}

func TestWorkloadServerEndsNoRequestByItsTotalTime(t *testing.T) {
	listener := newWorkloadTestListener(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	built := make(chan *http.Server, 1)
	done := make(chan error, 1)
	go func() {
		done <- workload.Run(ctx, workload.Config{
			ServiceName: "entry",
			Listener:    listener,
			Handler: http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
				server, _ := r.Context().Value(http.ServerContextKey).(*http.Server)
				select {
				case built <- server:
				default:
				}
			}),
			ShutdownTimeout: 2 * time.Second,
		})
	}()
	waitForWorkloadReady(t, listener.Addr().String())
	server := <-built
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run: %v", err)
	}
	if server == nil {
		t.Fatal("the request carried no server")
	}
	if server.ReadTimeout != 0 || server.WriteTimeout != 0 {
		t.Fatalf("the server Run built has ReadTimeout %v and WriteTimeout %v; want neither", server.ReadTimeout, server.WriteTimeout)
	}
}

func TestWorkloadReadinessFlipsFalseDuringShutdown(t *testing.T) {
	readiness := workload.NewReadiness()
	readiness.MarkReady()
	listener := newWorkloadTestListener(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := make(chan error, 1)
	go func() {
		done <- workload.Run(ctx, workload.Config{
			ServiceName:     "entry",
			Listener:        listener,
			Handler:         workload.HealthRouter(readiness),
			Readiness:       readiness,
			ShutdownTimeout: 2 * time.Second,
		})
	}()

	waitForWorkloadReady(t, listener.Addr().String())
	cancel()

	deadline := time.After(2 * time.Second)
	for {
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("Run returned error: %v", err)
			}
			if readiness.Ready() {
				t.Fatal("readiness remained true after shutdown")
			}
			return
		case <-deadline:
			t.Fatal("workload did not stop after cancellation")
		}
	}
}

func TestWorkloadDoesNotImportPublicAPIDomainPackages(t *testing.T) {
	for _, forbidden := range workload.ForbiddenImportPrefixes() {
		if strings.Contains(forbidden, "workload") {
			t.Fatalf("forbidden import guard is malformed: %q", forbidden)
		}
	}
	if err := workload.AssertNoForbiddenImports("."); err != nil {
		t.Fatalf("workload import guard failed: %v", err)
	}
}

func TestForbiddenImportPrefixesCoversContractScopedSet(t *testing.T) {
	const importPrefix = "github.com/tetral-ai/tetral/internal/"

	domain := []string{
		"agent", "auth", "blob", "drive", "eventstream",
		"session", "sessionevent", "vault", "httpapi", "workspace", "encryption",
	}

	workloadSpecific := []string{
		"internalgrpc",
	}
	serviceSpecific := []string{
		"github.com/tetral-ai/tetral/services/entry/api",
		"github.com/tetral-ai/tetral/services/agent-controller/runtimeapi",
		"github.com/tetral-ai/tetral/services/entry/eventstream",
	}

	covered := make(map[string]bool)
	for _, forbidden := range workload.ForbiddenImportPrefixes() {
		covered[forbidden] = true
	}

	for _, group := range [][]string{domain, workloadSpecific} {
		for _, pkg := range group {
			prefix := importPrefix + pkg
			if !covered[prefix] {
				t.Errorf("ForbiddenImportPrefixes() does not cover contract-scoped package %q", prefix)
			}
		}
	}
	for _, prefix := range serviceSpecific {
		if !covered[prefix] {
			t.Errorf("ForbiddenImportPrefixes() does not cover service package %q", prefix)
		}
	}
}

func TestForbiddenImportPrefixesRetainsPreExistingExtras(t *testing.T) {
	const dbconnect = "github.com/tetral-ai/tetral/internal/dbconnect"
	for _, forbidden := range workload.ForbiddenImportPrefixes() {
		if forbidden == dbconnect {
			return
		}
	}
	t.Fatalf("ForbiddenImportPrefixes() dropped pre-existing guard %q", dbconnect)
}

func TestAssertNoForbiddenImportsRejectsNewlyGuardedDomainPackages(t *testing.T) {
	cases := []struct {
		name       string
		importPath string
	}{
		{name: "workspace", importPath: "github.com/tetral-ai/tetral/internal/workspace"},
		{name: "encryption", importPath: "github.com/tetral-ai/tetral/internal/encryption"},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			dir := t.TempDir()
			source := "package syntheticleaf\n\nimport _ \"" + testCase.importPath + "\"\n"
			path := dir + "/synthetic.go"
			if err := os.WriteFile(path, []byte(source), 0o600); err != nil {
				t.Fatalf("write synthetic source: %v", err)
			}
			if err := workload.AssertNoForbiddenImports(dir); err == nil {
				t.Fatalf("AssertNoForbiddenImports accepted a file importing %q", testCase.importPath)
			}
		})
	}
}

func assertWorkloadResponse(t *testing.T, handler http.Handler, path string, wantStatus int, wantBody string) {
	t.Helper()
	server := httptestLikeHandler{handler: handler}
	status, body := server.request(t, path)
	if status != wantStatus || body != wantBody {
		t.Fatalf("%s response = %d %q; want %d %q", path, status, body, wantStatus, wantBody)
	}
}

type httptestLikeHandler struct {
	handler http.Handler
}

func (h httptestLikeHandler) request(t *testing.T, path string) (int, string) {
	t.Helper()
	request, err := http.NewRequest(http.MethodGet, "http://example.invalid"+path, nil)
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	recorder := &workloadResponseRecorder{headers: http.Header{}}
	h.handler.ServeHTTP(recorder, request)
	return recorder.status, strings.TrimSpace(recorder.body.String())
}

type workloadResponseRecorder struct {
	headers http.Header
	status  int
	body    strings.Builder
}

func (r *workloadResponseRecorder) Header() http.Header { return r.headers }

func (r *workloadResponseRecorder) Write(data []byte) (int, error) {
	if r.status == 0 {
		r.status = http.StatusOK
	}
	return r.body.Write(data)
}

func (r *workloadResponseRecorder) WriteHeader(status int) { r.status = status }

func newWorkloadTestListener(t *testing.T) net.Listener {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	return listener
}

func waitForWorkloadReady(t *testing.T, address string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		resp, err := http.Get("http://" + address + "/health")
		if err == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("workload server did not start")
}
