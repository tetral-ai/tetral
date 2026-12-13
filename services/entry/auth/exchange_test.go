package tetralauth

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestEveryAnswerOfTheTokenExchangeIsNeverStoredAndAnOversizedBodyOrAQueryIsRefused(t *testing.T) {
	t.Parallel()
	limits := DefaultExchangeLimits()
	limits.RequestsPerMinute = 6
	router := NewRouter(RouterConfig{ExchangeLimits: limits})
	const valid = `{"grant_type":"urn:ietf:params:oauth:grant-type:jwt-bearer","assertion":"a","federation_rule_id":"rule_1","organization_id":"org_1"}`
	for _, row := range []struct {
		name, target, media, body string
		status                    int
		kind, message             string
	}{
		{"another content type", "/v1/oauth/token", "text/plain", valid, 400, "invalid_request_error", "token exchange requires application/json"},
		{"a body that is no exchange", "/v1/oauth/token", "application/json", `{"assertion":"a"}`, 400, "invalid_request_error", "invalid token exchange request"},
		{"a body over the limit", "/v1/oauth/token", "application/json", `{"assertion":"` + strings.Repeat("a", limits.BodyBytes) + `"}`, 413, "request_too_large", "request body too large"},
		{"a query parameter", "/v1/oauth/token?beta=true", "application/json", valid, 400, "invalid_request_error", "the token exchange takes no query parameter"},
		{"an empty query", "/v1/oauth/token?", "application/json", valid, 500, "api_error", "internal error"},
		{"an exchange with nothing to check it", "/v1/oauth/token", "application/json", valid, 500, "api_error", "internal error"},
		{"one exchange more than the minute allows", "/v1/oauth/token", "application/json", valid, 429, "rate_limit_error", "token exchange rate exceeded"},
	} {
		request := httptest.NewRequest(http.MethodPost, row.target, strings.NewReader(row.body))
		request.Header.Set("Content-Type", row.media)
		response := httptest.NewRecorder()
		router.ServeHTTP(response, request)
		var answer struct {
			Type  string
			Error struct{ Type, Message string }
		}
		_ = json.Unmarshal(response.Body.Bytes(), &answer)
		if response.Code != row.status || answer.Type != "error" || answer.Error.Type != row.kind || answer.Error.Message != row.message {
			t.Errorf("%s: %d %s; want %d %s %q", row.name, response.Code, response.Body.String(), row.status, row.kind, row.message)
		}
		if response.Header().Get("Cache-Control") != "no-store" || response.Header().Get("Pragma") != "no-cache" {
			t.Errorf("%s: answer %d has Cache-Control %q and Pragma %q; want no-store and no-cache", row.name, response.Code, response.Header().Get("Cache-Control"), response.Header().Get("Pragma"))
		}
		if row.status == http.StatusTooManyRequests && response.Header().Get("Retry-After") != "60" {
			t.Errorf("%s: Retry-After %q; want 60", row.name, response.Header().Get("Retry-After"))
		}
	}
}
