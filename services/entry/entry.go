package entry

import (
	"encoding/json"
	"net/http"
	"regexp"
	"strings"

	"github.com/tetral-ai/tetral/internal/id"
)

const tokenExchangePath = "/v1/oauth/token" //nolint:gosec

var (
	streamPaths       = []*regexp.Regexp{regexp.MustCompile(`^/v1/sessions/[^/]+/events/stream$`), regexp.MustCompile(`^/v1/sessions/[^/]+/threads/[^/]+/stream$`)}
	computerHubPrefix = []string{"/v1/client", "/v1/instance_requests", "/v1/instances"}
	repeatedSlashes   = regexp.MustCompile(`/{2,}`)
)

type Parts struct {
	Auth        http.Handler
	API         http.Handler
	EventStream http.Handler
	ComputerHub http.Handler
}

type Handler struct{ parts Parts }

func NewHandler(parts Parts) *Handler { return &Handler{parts: parts} }

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	raw := strings.ToLower(r.URL.EscapedPath())
	if strings.Contains(raw, "%2f") || strings.Contains(raw, "%5c") || !strings.HasPrefix(r.URL.Path, "/") {
		refuse(w, http.StatusBadRequest, "invalid_request_error", "the request or its path is not valid")
		return
	}
	r.URL.Path = repeatedSlashes.ReplaceAllString(r.URL.Path, "/")
	if r.URL.RawPath != "" {
		r.URL.RawPath = repeatedSlashes.ReplaceAllString(r.URL.RawPath, "/")
	}
	if r.Method == http.MethodPost && r.URL.Path == tokenExchangePath {
		r.Header.Del("Authorization")
		r.Header.Del("X-Api-Key")
	}
	part := h.route(r.URL.Path)
	if part == nil {
		w.Header().Set("Request-Id", id.New("req_"))
		w.WriteHeader(http.StatusNotFound)
		return
	}
	part.ServeHTTP(w, r)
}

func (h *Handler) route(path string) http.Handler {
	for _, stream := range streamPaths {
		if stream.MatchString(path) {
			return h.parts.EventStream
		}
	}
	if underPrefix(path, "/v1/api_keys") || underPrefix(path, "/v1/workspaces") || path == tokenExchangePath {
		return h.parts.Auth
	}
	for _, prefix := range computerHubPrefix {
		if underPrefix(path, prefix) {
			return h.parts.ComputerHub
		}
	}
	if underPrefix(path, "/v1") {
		return h.parts.API
	}
	return nil
}

func underPrefix(path, prefix string) bool {
	return path == prefix || strings.HasPrefix(path, prefix+"/")
}

func refuse(w http.ResponseWriter, status int, kind, message string) {
	requestID := id.New("req_")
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
