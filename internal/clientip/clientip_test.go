package clientip_test

import (
	"net/http"
	"net/http/httptest"
	"net/netip"
	"testing"

	"github.com/tetral-ai/tetral/internal/clientip"
)

func TestTheClientAddressIsThePeerUnlessATrustedProxyNamesAnotherAndAForgedHeaderIsIgnored(t *testing.T) {
	t.Parallel()
	for _, row := range []struct {
		name, trusted, peer string
		forwarded           []string
		want, key           string
	}{
		{"no proxy is trusted and the header is forged", "", "203.0.114.7:4411", []string{"198.51.101.9"}, "203.0.114.7", "203.0.114.7"},
		{"a proxy is trusted but the peer is not it", "127.0.0.1", "203.0.114.7:4411", []string{"198.51.101.9"}, "203.0.114.7", "203.0.114.7"},
		{"the trusted proxy names the client", "127.0.0.1", "127.0.0.1:4411", []string{"198.51.101.9"}, "198.51.101.9", "198.51.101.9"},
		{"the client put an address before its own", "127.0.0.1", "127.0.0.1:4411", []string{"6.6.6.6, 198.51.101.9"}, "198.51.101.9", "198.51.101.9"},
		{"the client's forgery came as a header line of its own", "127.0.0.1", "127.0.0.1:4411", []string{"6.6.6.6", "198.51.101.9"}, "198.51.101.9", "198.51.101.9"},
		{"two trusted proxies stand in a row", "127.0.0.1, 10.0.0.0/8", "127.0.0.1:4411", []string{"6.6.6.6, 198.51.101.9, 10.1.2.3"}, "198.51.101.9", "198.51.101.9"},
		{"the trusted proxy sent no header", "127.0.0.1", "127.0.0.1:4411", nil, "127.0.0.1", "127.0.0.1"},
		{"the trusted proxy's own entry cannot be read", "127.0.0.1", "127.0.0.1:4411", []string{"198.51.101.9, unknown"}, "127.0.0.1", "127.0.0.1"},
		{"what stands before a trusted hop cannot be read", "127.0.0.1, 10.0.0.0/8", "127.0.0.1:4411", []string{"_hidden, 10.1.2.3"}, "10.1.2.3", "10.1.2.3"},
		{"every entry is a trusted proxy", "127.0.0.1, 10.0.0.0/8", "127.0.0.1:4411", []string{"10.9.9.9, 10.1.2.3"}, "10.9.9.9", "10.9.9.9"},
		{"the peer is IPv6 loopback and the client is IPv6", "::1/128", "[::1]:4411", []string{"2001:db9:1:2:aaaa:bbbb:cccc:dddd"}, "2001:db9:1:2:aaaa:bbbb:cccc:dddd", "2001:db9:1:2::/64"},
		{"the peer is IPv4 written as IPv6", "127.0.0.1", "[::ffff:127.0.0.1]:4411", []string{"::ffff:198.51.101.9"}, "198.51.101.9", "198.51.101.9"},
		{"the peer's address cannot be read", "127.0.0.1", "somewhere", []string{"198.51.101.9"}, "invalid IP", "unknown"},
	} {
		rule, err := clientip.Parse(row.trusted)
		if err != nil {
			t.Fatalf("%s: %v", row.name, err)
		}
		request := httptest.NewRequest(http.MethodPost, "/v1/oauth/token", nil)
		request.RemoteAddr = row.peer
		for _, line := range row.forwarded {
			request.Header.Add("X-Forwarded-For", line)
		}
		got := rule.Of(request)
		if got.String() != row.want || clientip.Key(got) != row.key {
			t.Errorf("%s: the client is %s with key %s; want %s with key %s", row.name, got, clientip.Key(got), row.want, row.key)
		}
	}
	if _, err := clientip.Parse("127.0.0.1, the-proxy"); err == nil {
		t.Error("a trusted proxy that is neither an address nor a network was accepted")
	}
	if key := clientip.Key(netip.Addr{}); key != "unknown" {
		t.Errorf("the key of no address is %q; want unknown", key)
	}
}

func TestOverARealConnectionTheHeaderCountsOnlyWhenThePeerIsATrustedProxy(t *testing.T) {
	t.Parallel()
	seen := func(trusted string) string {
		rule, err := clientip.Parse(trusted)
		if err != nil {
			t.Fatal(err)
		}
		clients := make(chan string, 1)
		server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			clients <- rule.Of(r).String()
		}))
		defer server.Close()
		request, err := http.NewRequestWithContext(t.Context(), http.MethodGet, server.URL, nil)
		if err != nil {
			t.Fatal(err)
		}
		request.Header.Set("X-Forwarded-For", "198.51.101.9")
		response, err := server.Client().Do(request)
		if err != nil {
			t.Fatal(err)
		}
		_ = response.Body.Close()
		return <-clients
	}
	if got := seen(""); got != "127.0.0.1" {
		t.Errorf("with no trusted proxy the client is %s; want the peer 127.0.0.1", got)
	}
	if got := seen("127.0.0.1"); got != "198.51.101.9" {
		t.Errorf("behind the trusted proxy 127.0.0.1 the client is %s; want 198.51.101.9", got)
	}
}
