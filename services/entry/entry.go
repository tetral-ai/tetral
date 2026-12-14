package entry

import (
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"

	"github.com/tetral-ai/tetral/internal/auth"
	"github.com/tetral-ai/tetral/internal/diskguard"
	"github.com/tetral-ai/tetral/internal/httpapi"
	"github.com/tetral-ai/tetral/internal/quota"
	"github.com/tetral-ai/tetral/internal/ratelimit"
	"github.com/tetral-ai/tetral/internal/workload"
	"github.com/tetral-ai/tetral/internal/workspace"
)

const tokenExchangePath = "/v1/oauth/token" //nolint:gosec

var (
	streamPaths       = []*regexp.Regexp{regexp.MustCompile(`^/v1/sessions/[^/]+/events/stream$`), regexp.MustCompile(`^/v1/sessions/[^/]+/threads/[^/]+/stream$`)}
	computerHubPrefix = []string{"/v1/client", "/v1/instance_requests", "/v1/instances"}
	sessionEventsPath = regexp.MustCompile(`^/v1/sessions/[^/]+/events$`)
	notGrowing        = []string{"/archive", "/claim", "/fail", "/release", "/redact"}
)

const streamRetryAfterSeconds = 5

type Parts struct {
	Auth        http.Handler
	API         http.Handler
	EventStream http.Handler
	ComputerHub http.Handler
	Streams     *ratelimit.Limiter
	Disk        *diskguard.Guard
	Quotas      quota.Limits
}

type Handler struct{ parts Parts }

func NewHandler(parts Parts) *Handler { return &Handler{parts: parts} }

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	normalized, refused := normalizedPath(r.URL.EscapedPath())
	if !refused {
		parsed, err := url.Parse(normalized)
		refused = err != nil || !strings.HasPrefix(parsed.Path, "/")
		if !refused {
			r.URL.Path, r.URL.RawPath = parsed.Path, parsed.RawPath
		}
	}
	if refused {
		workload.RefuseHTTP(w, http.StatusBadRequest, "invalid_request_error", "the request or its path is not valid")
		return
	}
	if r.Method == http.MethodPost && r.URL.Path == tokenExchangePath {
		r.Header.Del("Authorization")
		r.Header.Del("X-Api-Key")
	}
	part := h.route(r.URL.Path)
	if part == nil {
		workload.RefuseHTTP(w, http.StatusNotFound, "not_found_error", "not found")
		return
	}
	r = r.WithContext(quota.WithLimits(r.Context(), h.parts.Quotas))
	machine := underPrefix(r.URL.Path, "/v1/client")
	if h.parts.Disk.GrowthStopped() && grows(r.Method, r.URL.Path) {
		if !machine && !sessionEventsPath.MatchString(r.URL.Path) {
			httpapi.RefuseGrowth(w, r)
			return
		}
		r = r.WithContext(httpapi.WithGrowthStopped(r.Context()))
	}
	if h.parts.Streams != nil && !machine && r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/stream") {
		r = r.WithContext(auth.WithAdmittedGate(r.Context(), h.takeStream))
	}
	part.ServeHTTP(w, r)
}

func (h *Handler) takeStream(ws workspace.ID) (func(), error) {
	release, admitted := h.parts.Streams.Acquire(string(ws))
	if !admitted {
		return nil, &auth.LimitError{Message: "the workspace or the server has its limit of open streams; close one and open this one again", RetryAfterSeconds: streamRetryAfterSeconds}
	}
	return release, nil
}

func grows(method, path string) bool {
	if method != http.MethodPost && method != http.MethodPut && method != http.MethodPatch || path == tokenExchangePath {
		return false
	}
	for _, suffix := range notGrowing {
		if strings.HasSuffix(path, suffix) {
			return false
		}
	}
	return true
}

func normalizedPath(escaped string) (string, bool) {
	var decoded strings.Builder
	for i := 0; i < len(escaped); i++ {
		if escaped[i] != '%' {
			decoded.WriteByte(escaped[i])
			continue
		}
		if i+2 >= len(escaped) {
			return "", true
		}
		value, err := strconv.ParseUint(escaped[i+1:i+3], 16, 8)
		switch {
		case err != nil || value == '/' || value == '\\':
			return "", true
		case unreserved(byte(value)):
			decoded.WriteByte(byte(value))
		default:
			decoded.WriteString(escaped[i : i+3])
		}
		i += 2
	}
	in, out := strings.Split(decoded.String(), "/"), []string{""}
	for i, segment := range in[1:] {
		last := i == len(in)-2
		switch segment {
		case ".":
		case "..":
			if len(out) > 1 {
				out = out[:len(out)-1]
			}
		case "":
			if !last {
				continue
			}
		default:
			out = append(out, segment)
			continue
		}
		if last {
			out = append(out, "")
		}
	}
	if len(out) == 1 {
		return "/", false
	}
	return strings.Join(out, "/"), false
}

func unreserved(c byte) bool {
	return 'a' <= c && c <= 'z' || 'A' <= c && c <= 'Z' || '0' <= c && c <= '9' || strings.IndexByte("-._~", c) >= 0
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
