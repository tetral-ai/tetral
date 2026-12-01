package entry

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"log/slog"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"regexp"
	"strings"

	corev3 "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"
	authv3 "github.com/envoyproxy/go-control-plane/envoy/service/auth/v3"
	"google.golang.org/grpc/codes"

	"github.com/tetral-ai/tetral/internal/workload"
)

const tokenExchangePath = "/v1/oauth/token" //nolint:gosec

var (
	streamPaths       = []*regexp.Regexp{regexp.MustCompile(`^/v1/sessions/[^/]+/events/stream$`), regexp.MustCompile(`^/v1/sessions/[^/]+/threads/[^/]+/stream$`)}
	computerHubPrefix = []string{"/v1/client", "/v1/instance_requests", "/v1/instances"}
	droppedHeaders    = []string{"X-Forwarded-For", "Forwarded", "X-Real-Ip"}
	repeatedSlashes   = regexp.MustCompile(`/{2,}`)
)

type Handler struct {
	checks  authv3.AuthorizationClient
	proxies map[*url.URL]*httputil.ReverseProxy
	routes  Upstreams
	logger  *slog.Logger
}

func NewHandler(checks authv3.AuthorizationClient, routes Upstreams, logger *slog.Logger) *Handler {
	h := &Handler{checks: checks, routes: routes, logger: logger, proxies: map[*url.URL]*httputil.ReverseProxy{}}
	for _, target := range []*url.URL{routes.Auth, routes.API, routes.EventStream, routes.ComputerHub} {
		h.proxies[target] = h.proxy(target)
	}
	return h
}

func (h *Handler) proxy(target *url.URL) *httputil.ReverseProxy {
	return &httputil.ReverseProxy{
		Rewrite: func(r *httputil.ProxyRequest) {
			r.SetURL(target)
			r.Out.Header["X-Forwarded-For"] = r.In.Header["X-Forwarded-For"]
		},
		FlushInterval: -1,
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
			if r.Context().Err() == nil {
				workload.WriteFailure(r.Context(), h.logger, "entry.upstream_failed", "upstream_unreachable", workload.CauseOf(err),
					slog.String("operation", "entry.forward"), slog.String("event.kind", "upstream_failed"), slog.String("component", ServiceName),
					slog.Bool("retryable", true), slog.Bool("terminal", false))
			}
			unreachable(w, r.Header.Get("X-Request-Id"))
		},
	}
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	requestID := newRequestID()
	for _, name := range droppedHeaders {
		r.Header.Del(name)
	}
	for name := range r.Header {
		lower := strings.ToLower(name)
		if strings.HasPrefix(lower, "x-tetral-") || strings.HasPrefix(lower, "x-original-") {
			delete(r.Header, name)
		}
	}
	r.Header.Set("X-Request-Id", requestID)
	if host, _, err := net.SplitHostPort(r.RemoteAddr); err == nil {
		r.Header.Set("X-Forwarded-For", host)
	}
	raw := strings.ToLower(r.URL.EscapedPath())
	if strings.Contains(raw, "%2f") || strings.Contains(raw, "%5c") || !strings.HasPrefix(r.URL.Path, "/") {
		refuse(w, requestID, http.StatusBadRequest, "invalid_request_error", "the request or its path is not valid")
		return
	}
	r.URL.Path = repeatedSlashes.ReplaceAllString(r.URL.Path, "/")
	if r.URL.RawPath != "" {
		r.URL.RawPath = repeatedSlashes.ReplaceAllString(r.URL.RawPath, "/")
	}
	if r.Method == http.MethodPost && r.URL.Path == tokenExchangePath {
		r.Header.Del("Authorization")
		r.Header.Del("X-Api-Key")
		h.proxies[h.routes.Auth].ServeHTTP(w, r)
		return
	}
	target := h.route(r.URL.Path)
	if target == nil {
		w.Header().Set("Request-Id", requestID)
		w.WriteHeader(http.StatusNotFound)
		return
	}
	if !h.admit(w, r, requestID) {
		return
	}
	h.proxies[target].ServeHTTP(w, r)
}

func (h *Handler) route(path string) *url.URL {
	for _, stream := range streamPaths {
		if stream.MatchString(path) {
			return h.routes.EventStream
		}
	}
	if underPrefix(path, "/v1/api_keys") {
		return h.routes.Auth
	}
	for _, prefix := range computerHubPrefix {
		if underPrefix(path, prefix) {
			return h.routes.ComputerHub
		}
	}
	if underPrefix(path, "/v1") {
		return h.routes.API
	}
	return nil
}

func underPrefix(path, prefix string) bool {
	return path == prefix || strings.HasPrefix(path, prefix+"/")
}

func (h *Handler) admit(w http.ResponseWriter, r *http.Request, requestID string) bool {
	ctx, cancel := context.WithTimeout(r.Context(), CheckTimeout)
	defer cancel()
	response, err := h.checks.Check(ctx, checkRequest(r))
	if err != nil {
		if r.Context().Err() == nil {
			workload.WriteFailure(r.Context(), h.logger, "entry.check_failed", "check_unavailable", workload.CauseOf(err),
				slog.String("operation", "entry.check"), slog.String("event.kind", "check_failed"), slog.String("component", ServiceName),
				slog.Bool("retryable", true), slog.Bool("terminal", false))
		}
		unreachable(w, requestID)
		return false
	}
	if codes.Code(response.GetStatus().GetCode()) != codes.OK {
		denied := response.GetDeniedResponse()
		for _, header := range denied.GetHeaders() {
			w.Header().Set(header.GetHeader().GetKey(), header.GetHeader().GetValue())
		}
		status := int(denied.GetStatus().GetCode())
		if status == 0 {
			status = http.StatusForbidden
		}
		w.WriteHeader(status)
		_, _ = w.Write([]byte(denied.GetBody())) //nolint:gosec
		return false
	}
	ok := response.GetOkResponse()
	for _, name := range ok.GetHeadersToRemove() {
		r.Header.Del(name)
	}
	for _, header := range ok.GetHeaders() {
		r.Header.Set(header.GetHeader().GetKey(), header.GetHeader().GetValue())
	}
	return true
}

func checkRequest(r *http.Request) *authv3.CheckRequest {
	headers := &corev3.HeaderMap{}
	for name, values := range r.Header {
		for _, value := range values {
			headers.Headers = append(headers.Headers, &corev3.HeaderValue{Key: strings.ToLower(name), RawValue: []byte(value)})
		}
	}
	if r.Host != "" {
		headers.Headers = append(headers.Headers, &corev3.HeaderValue{Key: ":authority", RawValue: []byte(r.Host)})
	}
	return &authv3.CheckRequest{Attributes: &authv3.AttributeContext{Request: &authv3.AttributeContext_Request{Http: &authv3.AttributeContext_HttpRequest{
		Method:    r.Method,
		Path:      r.URL.RequestURI(),
		Host:      r.Host,
		Scheme:    "http",
		Protocol:  r.Proto,
		HeaderMap: headers,
	}}}}
}

func unreachable(w http.ResponseWriter, requestID string) {
	refuse(w, requestID, http.StatusServiceUnavailable, "api_error", "a service behind the edge could not be reached")
}

func refuse(w http.ResponseWriter, requestID string, status int, kind, message string) {
	body, _ := json.Marshal(struct {
		Type  string `json:"type"`
		Error struct {
			Type    string `json:"type"`
			Message string `json:"message"`
		} `json:"error"`
		RequestID string `json:"request_id"`
	}{Type: "error", Error: struct {
		Type    string `json:"type"`
		Message string `json:"message"`
	}{kind, message}, RequestID: requestID})
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Request-Id", requestID)
	w.WriteHeader(status)
	_, _ = w.Write(append(body, '\n'))
}

func newRequestID() string {
	var bytes [16]byte
	_, _ = rand.Read(bytes[:])
	bytes[6] = bytes[6]&0x0f | 0x40
	bytes[8] = bytes[8]&0x3f | 0x80
	text := hex.EncodeToString(bytes[:])
	return text[0:8] + "-" + text[8:12] + "-" + text[12:16] + "-" + text[16:20] + "-" + text[20:]
}
