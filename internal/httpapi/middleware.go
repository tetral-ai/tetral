package httpapi

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/tetral-ai/tetral/internal/auth"
	"github.com/tetral-ai/tetral/internal/id"
	"github.com/tetral-ai/tetral/internal/workload"
)

func RequestIDFromContext(ctx context.Context) string {
	id, _ := ctx.Value(requestIDKey).(string)
	return id
}

type contextKey string

const requestIDKey contextKey = "request_id"

func RequestIDMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requestID := id.New("req_")
		w.Header().Set("request-id", requestID)
		ctx := context.WithValue(r.Context(), requestIDKey, requestID)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

type RequestMetricsRecorder interface {
	ObserveHTTPRoute(route, method string, statusCode int, duration time.Duration, long bool)
}

type requestLogOptions struct {
	metrics  RequestMetricsRecorder
	quiet    map[string]bool
	untraced map[string]bool
	long     map[string]bool
}

type RequestLogOption func(*requestLogOptions)

func WithRequestLogMetrics(metrics RequestMetricsRecorder) RequestLogOption {
	return func(opts *requestLogOptions) {
		opts.metrics = metrics
	}
}

func WithQuietRequests(requests ...string) RequestLogOption {
	return func(opts *requestLogOptions) {
		for _, request := range requests {
			opts.quiet[request] = true
		}
	}
}

func WithUntracedRequests(requests ...string) RequestLogOption {
	return func(opts *requestLogOptions) {
		for _, request := range requests {
			opts.untraced[request] = true
		}
	}
}

func WithLongRoutes(routes ...string) RequestLogOption {
	return func(opts *requestLogOptions) {
		for _, route := range routes {
			opts.long[route] = true
		}
	}
}

func RequestLogMiddleware(logger *slog.Logger, options ...RequestLogOption) func(http.Handler) http.Handler {
	opts := requestLogOptions{quiet: map[string]bool{}, untraced: map[string]bool{}, long: map[string]bool{}}
	for _, option := range options {
		if option != nil {
			option(&opts)
		}
	}
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			request := r.Method + " " + r.URL.Path
			quiet := opts.quiet[request] || quietPath(r.URL.Path)
			tracker := &statusTrackingWriter{ResponseWriter: w, status: http.StatusOK}
			start := time.Now()
			failure := &requestFailure{}
			ctx := context.WithValue(r.Context(), requestFailureKey{}, failure)
			ctx = auth.WithAdmittedWorkspaceRecorder(ctx)
			ctx = auth.WithAuditRecorder(ctx, authLogRecorder{logger: logger})
			method := workload.HTTPMethodLabel(r.Method)
			var span *workload.Span
			if !quiet && !opts.untraced[request] {
				ctx, span = workload.StartRequestSpan(ctx, method, r.Header.Get("traceparent"))
				span.SetString("http.request.method", method)
			}
			next.ServeHTTP(tracker, r.WithContext(ctx))
			if quiet && tracker.status < http.StatusInternalServerError {
				return
			}
			duration := time.Since(start)
			route := matchedRoute(r)
			outcome, counted := failure.transferOutcome(), tracker.status
			if outcome == "" && tracker.status >= http.StatusInternalServerError && errors.Is(r.Context().Err(), context.Canceled) {
				outcome = transferClientClosed
			}
			switch outcome {
			case transferFailed:
				counted = http.StatusInternalServerError
			case transferClientClosed:
				counted = statusClientClosedRequest
			}
			if opts.metrics != nil && !quiet {
				opts.metrics.ObserveHTTPRoute(route, r.Method, counted, duration, opts.long[r.Method+" "+route])
			}
			attrs := []slog.Attr{
				slog.String("http.request.method", method),
				slog.String("http.route", route),
				slog.Int("http.response.status_code", tracker.status),
				slog.Int64("duration_ms", duration.Milliseconds()),
				slog.String("request.id", RequestIDFromContext(r.Context())),
			}
			if workspaceID := auth.AdmittedWorkspaceIDFromContext(ctx); workspaceID != "" {
				attrs = append(attrs, slog.String("workspace.id", workspaceID))
			}
			if outcome != "" {
				attrs = append(attrs, slog.String("request.outcome", outcome))
			}
			if !quiet {
				logger.LogAttrs(ctx, slog.LevelInfo, "http.request.completed", attrs...)
			}
			failed := counted >= http.StatusInternalServerError && !failure.refusedOnPurpose()
			if failed {
				fields := make([]any, len(attrs))
				for i, attr := range attrs {
					fields[i] = attr
				}
				workload.WriteFailure(ctx, logger, "http.request.failed", "server_error", workload.CauseOf(failure.cause(tracker.status)), fields...)
				var sessionID, threadID string
				if routed := chi.RouteContext(r.Context()); routed != nil {
					sessionID, threadID = routed.URLParam("session_id"), routed.URLParam("thread_id")
				}
				workload.RecordInternalError(ctx, "request_failed", failure.cause(tracker.status), auth.AdmittedWorkspaceIDFromContext(ctx), sessionID, threadID,
					slog.String("request.id", RequestIDFromContext(r.Context())), slog.String("http.route", route))
			}
			span.SetName(method + " " + route)
			span.SetString("http.route", route)
			span.SetInt("http.response.status_code", int64(tracker.status))
			if failed {
				span.SetFailure("http_error", "server_error")
			}
			span.End()
		})
	}
}

type requestFailureKey struct{}

const (
	transferFailed            = "transfer_failed"
	transferClientClosed      = "client_closed"
	statusClientClosedRequest = 499
)

type requestFailure struct {
	mu       sync.Mutex
	err      error
	transfer string
	refused  bool
}

func (f *requestFailure) transferOutcome() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.transfer
}

func (f *requestFailure) refusedOnPurpose() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.refused
}

func noteRefusal(r *http.Request) {
	failure, _ := r.Context().Value(requestFailureKey{}).(*requestFailure)
	if failure == nil {
		return
	}
	failure.mu.Lock()
	defer failure.mu.Unlock()
	failure.refused = true
}

func noteBrokenTransfer(r *http.Request, outcome string, err error) {
	failure, _ := r.Context().Value(requestFailureKey{}).(*requestFailure)
	if failure == nil {
		return
	}
	failure.mu.Lock()
	defer failure.mu.Unlock()
	if failure.transfer == "" {
		failure.transfer = outcome
	}
	if failure.err == nil && outcome == transferFailed {
		failure.err = err
	}
}

func (f *requestFailure) cause(status int) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return f.err
	}
	return fmt.Errorf("the handler answered %d without naming an error", status)
}

func NoteRequestFailure(r *http.Request, err error) {
	failure, _ := r.Context().Value(requestFailureKey{}).(*requestFailure)
	if failure == nil || err == nil {
		return
	}
	failure.mu.Lock()
	defer failure.mu.Unlock()
	if failure.err == nil {
		failure.err = err
	}
}

func quietPath(path string) bool {
	switch path {
	case "/health", "/ready", "/metrics", "/metrics/":
		return true
	default:
		return false
	}
}

type statusTrackingWriter struct {
	http.ResponseWriter
	status int
}

func (w *statusTrackingWriter) WriteHeader(status int) {
	w.status = status
	w.ResponseWriter.WriteHeader(status)
}

func (w *statusTrackingWriter) Write(data []byte) (int, error) {
	if w.status == 0 {
		w.status = http.StatusOK
	}
	return w.ResponseWriter.Write(data)
}

func (w *statusTrackingWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

type authLogRecorder struct {
	logger *slog.Logger
}

func recoveryMiddleware(logger *slog.Logger) func(http.Handler) http.Handler {
	return PublicRecoveryMiddleware(logger)
}

func PublicRecoveryMiddleware(logger *slog.Logger) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			defer func() {
				if recovered := recover(); recovered != nil {
					requestID := RequestIDFromContext(r.Context())
					workload.WriteFailure(r.Context(), logger, "http.panic", "internal_error", workload.CauseOf(fmt.Errorf("panic: %v", recovered)),
						slog.String("operation", "http.request"),
						slog.String("event.kind", "panic"),
						slog.String("component", "http-api"),
						slog.String("request.id", requestID),
					)
					NoteRequestFailure(r, errors.New("the handler panicked"))
					WriteError(w, r, errors.New("internal error"))
				}
			}()
			next.ServeHTTP(w, r)
		})
	}
}

func (r authLogRecorder) RecordAuthEvent(ctx context.Context, event auth.AuditEvent) {
	if r.logger == nil {
		return
	}
	attrs := []any{slog.String("operation", "auth."+event.Stage), slog.String("component", "auth"), slog.String("auth.stage", event.Stage), slog.String("auth.result", event.Result), slog.String("request.id", RequestIDFromContext(ctx))}
	if event.Operation != "" {
		attrs = append(attrs, slog.String("auth.operation", string(event.Operation)))
	}
	if event.IdentityKind != "" {
		attrs = append(attrs, slog.String("auth.identity.kind", event.IdentityKind))
	}
	for key, value := range map[string]int64{"auth.rule.revision": event.RuleRevision, "auth.identity.revision": event.IdentityRevision, "auth.grant.revision": event.GrantRevision} {
		if value > 0 {
			attrs = append(attrs, slog.Int64(key, value))
		}
	}
	if event.Result == "success" {
		if event.Stage == "grant" {
			r.logger.Info("auth.exchange.success", attrs...)
		} else {
			r.logger.Debug("auth."+event.Stage+".success", attrs...)
		}
		return
	}
	workload.WriteFailure(ctx, r.logger, "auth."+event.Stage+"."+event.Result, event.Code, workload.CauseOf(event.Failure()), attrs...)
}

func matchedRoute(r *http.Request) string {
	routeContext := chi.RouteContext(r.Context())
	if routeContext == nil || routeContext.RoutePattern() == "" {
		return "unmatched"
	}
	path := r.URL.RawPath
	if path == "" {
		path = r.URL.Path
	}
	if routeContext.Routes != nil && routeContext.Routes.Find(chi.NewRouteContext(), r.Method, path) == "" {
		return "unmatched"
	}
	return routeContext.RoutePattern()
}
