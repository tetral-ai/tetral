package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/tetral-ai/tetral/internal/auth"
	"github.com/tetral-ai/tetral/internal/workload"
	"github.com/tetral-ai/tetral/internal/workload/workloadtest"
)

func newTestLogger(t *testing.T, buffer *bytes.Buffer) *slog.Logger {
	return workloadtest.Logger(t, buffer, "entry", "../../services/entry/observability/observability.json")
}

func TestRequestIDMiddlewareInjectsUniquePrefixedIDs(t *testing.T) {
	t.Parallel()
	var ids []string
	handler := RequestIDMiddleware(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		ids = append(ids, RequestIDFromContext(r.Context()))
	}))

	first := httptest.NewRecorder()
	second := httptest.NewRecorder()
	handler.ServeHTTP(first, httptest.NewRequest(http.MethodGet, "/", nil))
	handler.ServeHTTP(second, httptest.NewRequest(http.MethodGet, "/", nil))

	if len(ids) != 2 || ids[0] == "" || ids[1] == "" || ids[0] == ids[1] {
		t.Fatalf("request ids = %#v; want two unique ids", ids)
	}
	for _, id := range ids {
		if !strings.HasPrefix(id, "req_") {
			t.Fatalf("request id %q missing req_ prefix", id)
		}
	}
	if got := first.Header().Get("request-id"); got != ids[0] {
		t.Fatalf("first response request-id = %q; want %q", got, ids[0])
	}
	if got := second.Header().Get("request-id"); got != ids[1] {
		t.Fatalf("second response request-id = %q; want %q", got, ids[1])
	}
}

func newRecordedRouter(t *testing.T, buffer *bytes.Buffer, metrics RequestMetricsRecorder, options ...RequestLogOption) (*chi.Mux, *tracetest.InMemoryExporter) {
	t.Helper()
	exporter := tracetest.NewInMemoryExporter()
	t.Cleanup(workload.InstallTelemetry(workload.NewTelemetry(workload.TelemetryOptions{Service: "entry", SyncExporter: exporter, SampleRatio: 1})))
	router := chi.NewRouter()
	router.Use(RequestIDMiddleware)
	router.Use(RequestLogMiddleware(workload.NewLogger(buffer, "entry", "test", "unit"), append([]RequestLogOption{WithRequestLogMetrics(metrics)}, options...)...))
	return router, exporter
}

func decodeHTTPLogLines(t *testing.T, output string) []map[string]any {
	t.Helper()
	var records []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(output), "\n") {
		if line != "" {
			records = append(records, decodeHTTPLogLine(t, line))
		}
	}
	return records
}

func TestRequestBoundaryWritesOneCompletedRecordPerRequestWithItsRoutePattern(t *testing.T) {
	for _, test := range []struct {
		name, method, path, wantRoute, wantMethod string
		status                                    int
	}{
		{name: "ok", method: http.MethodGet, path: "/v1/sessions/sesn_1", wantRoute: "/v1/sessions/{session_id}", wantMethod: "GET", status: http.StatusOK},
		{name: "not found", method: http.MethodGet, path: "/v1/sessions/sesn_missing", wantRoute: "/v1/sessions/{session_id}", wantMethod: "GET", status: http.StatusNotFound},
		{name: "server error", method: http.MethodPost, path: "/v1/sessions/sesn_1", wantRoute: "/v1/sessions/{session_id}", wantMethod: "POST", status: http.StatusInternalServerError},
		{name: "unmatched inside a mounted router", method: http.MethodGet, path: "/v1/nowhere/sesn_1", wantRoute: "unmatched", wantMethod: "GET", status: http.StatusNotFound},
		{name: "unmatched outside every mount", method: http.MethodGet, path: "/nowhere", wantRoute: "unmatched", wantMethod: "GET", status: http.StatusNotFound},
		{name: "nonstandard method", method: "PROPFIND", path: "/v1/sessions/sesn_1", wantRoute: "unmatched", wantMethod: "_OTHER", status: http.StatusMethodNotAllowed},
	} {
		t.Run(test.name, func(t *testing.T) {
			var buffer bytes.Buffer
			metrics := &recordingRequestMetrics{}
			router, _ := newRecordedRouter(t, &buffer, metrics)
			router.Route("/v1", func(r chi.Router) {
				r.HandleFunc("/sessions/{session_id}", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(test.status) })
			})
			recorder := httptest.NewRecorder()
			router.ServeHTTP(recorder, httptest.NewRequest(test.method, test.path, nil))
			records := decodeHTTPLogLines(t, buffer.String())
			wantRecords := 1
			if test.status >= 500 {
				wantRecords = 2
			}
			if len(records) != wantRecords {
				t.Fatalf("records = %v; want %d", records, wantRecords)
			}
			completed := records[0]
			if completed["msg"] != "http.request.completed" || completed["level"] != "INFO" || completed["http.route"] != test.wantRoute || completed["http.request.method"] != test.wantMethod || completed["http.response.status_code"] != float64(test.status) {
				t.Fatalf("completed record = %v", completed)
			}
			if _, ok := completed["duration_ms"]; !ok {
				t.Fatalf("completed record has no duration_ms: %v", completed)
			}
			if completed["request.id"] != recorder.Header().Get("request-id") || !strings.HasPrefix(recorder.Header().Get("request-id"), "req_") {
				t.Fatalf("request.id %v differs from the response request-id %q", completed["request.id"], recorder.Header().Get("request-id"))
			}
			if strings.Contains(buffer.String(), test.path) {
				t.Fatalf("a record carries the request path: %s", buffer.String())
			}
			if test.status >= 500 {
				failed := records[1]
				if failed["msg"] != "http.request.failed" || failed["level"] != "ERROR" || failed["error.class"] != "http_error" || failed["error.code"] != "server_error" || failed["error.message_safe"] != "HTTP request failed" ||
					failed["error.message"] != "the handler answered 500 without naming an error" {
					t.Fatalf("failure record = %v", failed)
				}
			}
			for _, field := range []string{"error.class", "error.code", "error.message_safe"} {
				if _, ok := completed[field]; ok {
					t.Fatalf("completed record carries %s: %v", field, completed)
				}
			}
			if metrics.calls != 1 || metrics.route != test.wantRoute || metrics.method != test.method || metrics.statusCode != test.status || metrics.long {
				t.Fatalf("observation = %+v", metrics)
			}
		})
	}
}

func TestRequestBoundaryLeavesHealthChecksAndMetricsUnrecordedAndUntraced(t *testing.T) {
	for _, path := range []string{"/health", "/ready", "/metrics"} {
		var buffer bytes.Buffer
		metrics := &recordingRequestMetrics{}
		router, exporter := newRecordedRouter(t, &buffer, metrics)
		router.Get(path, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
		router.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, path, nil))
		if buffer.Len() != 0 || metrics.calls != 0 || len(exporter.GetSpans()) != 0 {
			t.Fatalf("%s recorded: records=%q observations=%d spans=%d", path, buffer.String(), metrics.calls, len(exporter.GetSpans()))
		}
	}
}

func TestRequestBoundaryTurnsAnIncomingTraceparentIntoALinkOfANewTrace(t *testing.T) {
	var buffer bytes.Buffer
	router, exporter := newRecordedRouter(t, &buffer, &recordingRequestMetrics{})
	router.Post("/v1/sessions/{session_id}/events", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	const sent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	request := httptest.NewRequest(http.MethodPost, "/v1/sessions/sesn_1/events", nil)
	request.Header.Set("traceparent", sent)
	router.ServeHTTP(httptest.NewRecorder(), request)
	spans := exporter.GetSpans()
	if len(spans) != 1 {
		t.Fatalf("spans = %d; want 1", len(spans))
	}
	span := spans[0]
	if span.SpanContext.TraceID().String() == "4bf92f3577b34da6a3ce929d0e0e4736" || span.Parent.IsValid() {
		t.Fatalf("the sent traceparent became the request's parent: trace %s parent %v", span.SpanContext.TraceID(), span.Parent)
	}
	if len(span.Links) != 1 || span.Links[0].SpanContext.TraceID().String() != "4bf92f3577b34da6a3ce929d0e0e4736" || span.Links[0].SpanContext.SpanID().String() != "00f067aa0ba902b7" {
		t.Fatalf("links = %+v; want the sent traceparent as the only link", span.Links)
	}
	record := decodeHTTPLogLines(t, buffer.String())[0]
	if record["trace_id"] != span.SpanContext.TraceID().String() {
		t.Fatalf("record trace_id %v differs from the request's trace %s", record["trace_id"], span.SpanContext.TraceID())
	}
}

func TestRequestBoundarySpanCarriesTheRouteAndNeverThePathOrQuery(t *testing.T) {
	var buffer bytes.Buffer
	router, exporter := newRecordedRouter(t, &buffer, &recordingRequestMetrics{})
	router.Get("/v1/drives/{drive_id}/files/*", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	router.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/v1/drives/drv_1/files/private/notes.txt?version=ver_1", nil))
	spans := exporter.GetSpans()
	if len(spans) != 1 {
		t.Fatalf("spans = %d; want 1", len(spans))
	}
	attributes := map[string]string{}
	for _, attribute := range spans[0].Attributes {
		attributes[string(attribute.Key)] = attribute.Value.String()
	}
	if attributes["http.route"] != "/v1/drives/{drive_id}/files/*" || attributes["http.request.method"] != "GET" || attributes["http.response.status_code"] != "200" {
		t.Fatalf("span attributes = %v", attributes)
	}
	for _, forbidden := range []string{"url.path", "url.query", "client.address", "user_agent.original"} {
		if _, ok := attributes[forbidden]; ok {
			t.Fatalf("span carries %s: %v", forbidden, attributes)
		}
	}
	for _, value := range attributes {
		if strings.Contains(value, "notes.txt") || strings.Contains(value, "ver_1") {
			t.Fatalf("span attribute carries the path or query: %v", attributes)
		}
	}
}

func TestRequestBoundaryObservesALongRouteInTheStreamHistogramOnly(t *testing.T) {
	var buffer bytes.Buffer
	metrics := workload.NewHTTPMetrics("entry")
	router, _ := newRecordedRouter(t, &buffer, metrics, WithLongRoutes("GET /v1/sessions/{session_id}/stream"))
	router.Get("/v1/sessions/{session_id}/stream", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	router.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/v1/sessions/sesn_1/stream", nil))
	samples, _ := metrics.Collector()(context.Background())
	var stream, request int
	for _, sample := range samples {
		switch sample.Name {
		case "http_server_stream_duration_seconds_count":
			stream += int(sample.Value)
		case "http_server_request_duration_seconds_count":
			request += int(sample.Value)
		}
	}
	if stream != 1 || request != 0 {
		t.Fatalf("stream samples = %d, request samples = %d; want 1 and 0", stream, request)
	}
}

func TestRequestLoggingRedactsSensitiveHTTPBoundaryInputs(t *testing.T) {
	t.Parallel()
	databaseDSNSentinel := "postgres://user:pass@db.internal/tetral" //nolint:gosec
	for _, test := range []struct {
		name        string
		body        string
		path        string
		headerName  string
		headerValue string
		err         string
		forbidden   []string
	}{
		{name: "prompt body", body: `{"prompt":"prompt-secret-sentinel","content":"memory content sentinel"}`, path: "/v1/sessions/sesn_secret/events", forbidden: []string{"prompt-secret-sentinel", "memory content sentinel"}},
		{name: "file content", body: "file-content-secret-sentinel", path: "/v1/drives/drive_secret/files", forbidden: []string{"file-content-secret-sentinel"}},
		{name: "provider body", body: "provider error raw body bearer-token-secret", path: "/v1/sessions", forbidden: []string{"provider error raw body", "bearer-token-secret"}},
		{name: "api key and bearer", body: `{"api_key":"tetral_sk_boundarysentinel1234567890"}`, path: "/v1/sessions?api_key=tetral_sk_querysentinel1234567890", headerName: "Authorization", headerValue: "Bearer bearer-boundary-sentinel", forbidden: []string{"tetral_sk_boundarysentinel", "tetral_sk_querysentinel", "bearer-boundary-sentinel"}},
		{name: "api key path", path: "/v1/api_keys/tetral_sk_pathsentinel1234567890", forbidden: []string{"tetral_sk_pathsentinel"}},
		{name: "credential and database dsn", body: `{"credential":"client_secret=credential-boundary-sentinel","dsn":"` + databaseDSNSentinel + `"}`, path: "/v1/vaults", forbidden: []string{"credential-boundary-sentinel", databaseDSNSentinel}},
		{name: "secret object and mcp auth", body: `{"kind":"Secret","data":{"token":"secret-boundary-sentinel"},"mcp_auth":"raw-mcp-auth-fragment"}`, path: "/v1/sessions", err: "provider call failed: connection reset by peer", forbidden: []string{"secret-boundary-sentinel", "raw-mcp-auth-fragment"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			var buffer bytes.Buffer
			logger := newTestLogger(t, &buffer)
			handler := RequestIDMiddleware(RequestLogMiddleware(logger)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if test.err != "" {
					writeError(w, r, errors.New(test.err))
					return
				}
				w.WriteHeader(http.StatusInternalServerError)
			})))

			recorder := httptest.NewRecorder()
			request := httptest.NewRequest(http.MethodPost, test.path, strings.NewReader(test.body))
			if test.headerName != "" {
				request.Header.Set(test.headerName, test.headerValue)
			}
			handler.ServeHTTP(recorder, request)

			logOutput := buffer.String()
			for _, forbidden := range test.forbidden {
				if strings.Contains(logOutput, forbidden) || strings.Contains(recorder.Body.String(), forbidden) {
					t.Fatalf("request boundary leaked %q: log=%s body=%s", forbidden, logOutput, recorder.Body.String())
				}
			}
			if test.err != "" && strings.Contains(recorder.Body.String(), test.err) {
				t.Fatalf("the handler's error reached the answer: %s", recorder.Body.String())
			}
			records := decodeHTTPLogLines(t, logOutput)
			fields := records[0]
			if fields["msg"] != "http.request.completed" || fields["http.response.status_code"].(float64) != 500 {
				t.Fatalf("request log fields = %#v", fields)
			}
			cause := "the handler answered 500 without naming an error"
			if test.err != "" {
				cause = test.err
			}
			if len(records) != 2 || records[1]["msg"] != "http.request.failed" || records[1]["error.message"] != cause {
				t.Fatalf("records = %#v; want the failure record with the cause %q", records, cause)
			}
			if fields["http.route"] != "unmatched" ||
				!strings.HasPrefix(fields["request.id"].(string), "req_") ||
				fields["http.request.method"] != http.MethodPost {
				t.Fatalf("request log missing safe request fields: %#v", fields)
			}
		})
	}
}

func TestAdmissionRecordsFailuresWithoutSecretMaterial(t *testing.T) {
	t.Parallel()
	const secret = "tetral_sk_admissionsentinel000000000000000000000000000" //nolint:gosec
	for _, test := range []struct {
		name, header, value, record, code string
		admission                         auth.Admitter
		status                            int
	}{
		{"malformed credential", "Authorization", "Basic " + secret, "auth.admission.invalid", "auth_admission_invalid", &auth.RequestAuthenticator{Resolver: auth.NewAuthorityResolver(nil, nil)}, http.StatusUnauthorized},
		{"no resolver", "X-Api-Key", secret, "auth.admission.unavailable", "auth_store_unavailable", &auth.RequestAuthenticator{}, http.StatusInternalServerError},
	} {
		t.Run(test.name, func(t *testing.T) {
			var buffer bytes.Buffer
			router := NewRouter(nil, WithAdmission(test.admission), WithLogger(newTestLogger(t, &buffer)))
			recorder := httptest.NewRecorder()
			request := httptest.NewRequest(http.MethodDelete, "/v1/sessions/"+secret, nil)
			request.Header.Set(test.header, test.value)
			router.ServeHTTP(recorder, request)

			if recorder.Code != test.status {
				t.Fatalf("status = %d; want %d body=%s", recorder.Code, test.status, recorder.Body.String())
			}
			if strings.Contains(buffer.String(), "admissionsentinel") || strings.Contains(recorder.Body.String(), "admissionsentinel") {
				t.Fatalf("admission leaked the credential; log=%s body=%s", buffer.String(), recorder.Body.String())
			}
			for _, fields := range decodeHTTPLogLines(t, buffer.String()) {
				if fields["msg"] == test.record {
					if fields["auth.stage"] != "admission" || fields["error.code"] != test.code {
						t.Fatalf("admission record = %#v; want stage admission and code %s", fields, test.code)
					}
					return
				}
			}
			t.Fatalf("records = %s; want one %s", buffer.String(), test.record)
		})
	}
}

func TestASecretInAPanicOrInAHandlersWrappedOrOverlongErrorReachesNeitherTheRecordsNorTheAnswerWhileTheCodeAndTheRequestDo(t *testing.T) {
	t.Parallel()
	const canary = "CANARY4be88e63ed7ff1a3f62025bb"
	secrets := "map[Authorization:[Bearer " + canary + "] X-Api-Key:[tetral_sk_" + canary + "]] access_token=" + canary + " sk-ant-api03-" + canary
	for _, row := range []struct {
		name   string
		fail   func(http.ResponseWriter, *http.Request)
		record string
	}{
		{"a panic", func(http.ResponseWriter, *http.Request) { panic("call failed with " + secrets) }, "http.panic"},
		{"a wrapped error", func(w http.ResponseWriter, r *http.Request) {
			err := fmt.Errorf("refresh the credential: %w", fmt.Errorf("the issuer answered: %w", errors.New(secrets)))
			NoteRequestFailure(r, err)
			WriteError(w, r, err)
		}, "http.request.failed"},
		{"an error the limit cuts inside a secret", func(w http.ResponseWriter, r *http.Request) {
			err := errors.New(strings.Repeat("x", 1000) + " Bearer " + canary + canary + " " + secrets)
			NoteRequestFailure(r, err)
			WriteError(w, r, err)
		}, "http.request.failed"},
	} {
		var buffer bytes.Buffer
		logger := newTestLogger(t, &buffer)
		handler := RequestIDMiddleware(RequestLogMiddleware(logger)(recoveryMiddleware(logger)(http.HandlerFunc(row.fail))))
		recorder := httptest.NewRecorder()
		handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, "/v1/sessions", nil))
		var response errorResponse
		if err := json.Unmarshal(recorder.Body.Bytes(), &response); err != nil || recorder.Code != http.StatusInternalServerError || response.Error.Message != "internal error" || response.RequestID == "" {
			t.Fatalf("%s: answered %d %s; want 500 internal error with a request id", row.name, recorder.Code, recorder.Body.String())
		}
		if strings.Contains(buffer.String()+recorder.Body.String(), "CANARY") {
			t.Fatalf("%s: a secret reached the records or the answer: %s %s", row.name, buffer.String(), recorder.Body.String())
		}
		var found map[string]any
		for _, fields := range decodeHTTPLogLines(t, buffer.String()) {
			if fields["msg"] == row.record {
				found = fields
			}
		}
		message, _ := found["error.message"].(string)
		if found == nil || found["error.code"] == nil || found["request.id"] != response.RequestID || found["service.version"] == nil || !strings.Contains(message, "[REDACTED]") {
			t.Fatalf("%s: the %s record is %v; want its code, the request %s, the release and a cause that shows where a secret stood", row.name, row.record, found, response.RequestID)
		}
	}
}

func TestRecoveryMiddlewareReturnsStandardErrorAndLogsSafePanic(t *testing.T) {
	t.Parallel()
	const panicValue = "index out of range [3] with length 2"
	var buffer bytes.Buffer
	logger := newTestLogger(t, &buffer)
	handler := RequestIDMiddleware(RequestLogMiddleware(logger)(recoveryMiddleware(logger)(http.HandlerFunc(func(_ http.ResponseWriter, _ *http.Request) {
		panic(panicValue)
	}))))

	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/", nil))

	if recorder.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d; want 500 body=%s", recorder.Code, recorder.Body.String())
	}
	var response errorResponse
	if err := json.Unmarshal(recorder.Body.Bytes(), &response); err != nil {
		t.Fatalf("invalid JSON: %v", err)
	}
	if response.Error.Type != "api_error" || response.Error.Message != "internal error" || response.RequestID == "" {
		t.Fatalf("panic response = %+v; want safe api_error with request_id", response)
	}
	if strings.Contains(recorder.Body.String(), panicValue) {
		t.Fatalf("panic recovery answered the recovered value: %s", recorder.Body.String())
	}
	records := decodeHTTPLogLines(t, buffer.String())
	if len(records) != 3 || records[1]["msg"] != "http.request.completed" {
		t.Fatalf("records = %v; want http.panic, http.request.completed, http.request.failed", records)
	}
	if failed := records[2]; failed["msg"] != "http.request.failed" || failed["error.message"] != "the handler panicked" {
		t.Fatalf("request failure record = %v; want the cause to say that the handler panicked", failed)
	}
	fields := records[0]
	if fields["msg"] != "http.panic" || fields["request.id"] != response.RequestID || fields["error.message"] != "panic: "+panicValue {
		t.Fatalf("panic log fields = %#v response=%+v", fields, response)
	}
	if fields["operation"] != "http.request" ||
		fields["event.kind"] != "panic" ||
		fields["component"] != "http-api" ||
		fields["error.class"] != "panic" ||
		fields["error.code"] != "internal_error" ||
		fields["error.message_safe"] != "internal error" {
		t.Fatalf("panic log missing shared contract fields: %#v", fields)
	}
}

func TestStatusTrackingWriterForwardsFlushThroughResponseController(t *testing.T) {
	t.Parallel()
	var buffer bytes.Buffer
	logger := newTestLogger(t, &buffer)
	flushErr := errors.New("flush not reached")
	handler := RequestIDMiddleware(RequestLogMiddleware(logger)(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte("partial"))
		flushErr = http.NewResponseController(w).Flush()
	})))

	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/v1/sessions", nil))

	if flushErr != nil {
		t.Fatalf("ResponseController.Flush through wrapper = %v; want nil (Unwrap must forward)", flushErr)
	}
	if !recorder.Flushed {
		t.Fatal("underlying recorder was not flushed through the wrapper")
	}
	if recorder.Body.String() != "partial" {
		t.Fatalf("body = %q; want partial", recorder.Body.String())
	}
	fields := decodeHTTPLogLines(t, buffer.String())[0]
	if fields["msg"] != "http.request.completed" || fields["http.response.status_code"].(float64) != 500 {
		t.Fatalf("status tracking drifted after Unwrap: %#v", fields)
	}
}

func decodeHTTPLogLine(t *testing.T, line string) map[string]any {
	t.Helper()
	var fields map[string]any
	if err := json.Unmarshal([]byte(line), &fields); err != nil {
		t.Fatalf("decode log JSON %q: %v", line, err)
	}
	return fields
}

func TestARequestWhoseClientLeftBeforeItsFailedAnswerIsCountedAsLeftByItsClientAndIsNoFailure(t *testing.T) {
	t.Parallel()
	for _, row := range []struct {
		name     string
		leaves   bool
		outcome  string
		counted  int
		failures int
	}{
		{name: "a client that stays", counted: http.StatusInternalServerError, failures: 1},
		{name: "a client that leaves", leaves: true, outcome: "client_closed", counted: 499},
	} {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()
			var buffer bytes.Buffer
			metrics := &recordingRequestMetrics{}
			router := chi.NewRouter()
			router.Use(RequestIDMiddleware)
			router.Use(RequestLogMiddleware(workload.NewLogger(&buffer, "entry", "test", "unit"), WithRequestLogMetrics(metrics)))
			router.Post("/v1/client/session-status", func(w http.ResponseWriter, r *http.Request) {
				if row.leaves {
					<-r.Context().Done()
				}
				http.Error(w, "internal error", http.StatusInternalServerError)
			})
			ctx, leave := context.WithCancel(context.Background())
			if row.leaves {
				leave()
			}
			defer leave()
			router.ServeHTTP(httptest.NewRecorder(), httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/client/session-status", nil))

			records := decodeHTTPLogLines(t, buffer.String())
			if len(records) == 0 || records[0]["msg"] != "http.request.completed" || records[0]["http.response.status_code"] != float64(http.StatusInternalServerError) {
				t.Fatalf("the records of the request = %v; want first its completed record with the status 500 its handler answered", records)
			}
			if got, _ := records[0]["request.outcome"].(string); got != row.outcome {
				t.Fatalf("the completed record has the outcome %q; want %q", got, row.outcome)
			}
			if failures := len(records) - 1; failures != row.failures {
				t.Fatalf("the request wrote %d failure records, %v; want %d", failures, records[1:], row.failures)
			}
			if metrics.calls != 1 || metrics.statusCode != row.counted {
				t.Fatalf("the request was counted as %+v; want once, as %d", metrics, row.counted)
			}
		})
	}
}

type recordingRequestMetrics struct {
	calls      int
	route      string
	method     string
	statusCode int
	long       bool
}

func (m *recordingRequestMetrics) ObserveHTTPRoute(route, method string, statusCode int, _ time.Duration, long bool) {
	m.calls++
	m.route, m.method, m.statusCode, m.long = route, method, statusCode, long
}
