package httpapi

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestListQueriesAcceptOnlyAnEmptyPage(t *testing.T) {
	for _, test := range []struct {
		name  string
		parse func(*http.Request) (any, error)
	}{
		{"agents", func(r *http.Request) (any, error) { return parseAgentListOptions(r) }},
		{"agent versions", func(r *http.Request) (any, error) { return parseAgentVersionListOptions(r) }},
		{"sessions", func(r *http.Request) (any, error) { return parseSessionListOptions(r) }},
		{"session threads", func(r *http.Request) (any, error) { return parseSessionThreadListOptions(r) }},
		{"environments", func(r *http.Request) (any, error) { return parseEnvironmentListOptions(r) }},
		{"vaults and credentials", func(r *http.Request) (any, error) { return parseVaultListOptions(r) }},
	} {
		t.Run(test.name, func(t *testing.T) {
			if _, err := test.parse(httptest.NewRequest(http.MethodGet, "/v1/list?beta=true&page=", nil)); err != nil {
				t.Fatalf("page= rejected: %v; want the first page", err)
			}
		})
	}

	if _, err := parseSessionListOptions(httptest.NewRequest(http.MethodGet, "/v1/list?beta=true&agent_id=", nil)); err == nil {
		t.Fatal("agent_id= accepted; want 400")
	}
}
