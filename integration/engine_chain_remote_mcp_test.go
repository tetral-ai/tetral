package integration

import (
	"crypto/sha256"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

const (
	remoteMcpGitHub       = "github"
	remoteMcpSlack        = "slack"
	remoteMcpExa          = "exa"
	remoteMcpGitHubURL    = "https://api.githubcopilot.com/mcp/"
	remoteMcpSlackURL     = "https://mcp.slack.com/mcp"
	remoteMcpExaURL       = "https://mcp.exa.ai/mcp"
	remoteMcpGitHubIssuer = "https://github.com/login/oauth/access_token"
	remoteMcpAddressFile  = "mcp-addresses"
)

type fakeMcp struct {
	p           *fakeProvider
	credentials map[string][2]string
}

type mcpToolAnnotations struct {
	Title           string `json:"title,omitempty"`
	ReadOnlyHint    *bool  `json:"readOnlyHint,omitempty"`
	DestructiveHint *bool  `json:"destructiveHint,omitempty"`
	IdempotentHint  *bool  `json:"idempotentHint,omitempty"`
	OpenWorldHint   *bool  `json:"openWorldHint,omitempty"`
}

type mcpTool struct {
	Name         string              `json:"name"`
	Title        string              `json:"title,omitempty"`
	Description  string              `json:"description,omitempty"`
	InputSchema  any                 `json:"inputSchema"`
	OutputSchema any                 `json:"outputSchema,omitempty"`
	Annotations  *mcpToolAnnotations `json:"annotations,omitempty"`
	Execution    map[string]any      `json:"execution,omitempty"`
}

type mcpAnswer struct {
	Kind      string         `json:"kind"`
	Result    map[string]any `json:"result,omitempty"`
	JSONBytes int            `json:"json_bytes,omitempty"`
	Code      int            `json:"code,omitempty"`
	Message   string         `json:"message,omitempty"`
	Status    int            `json:"status,omitempty"`
}

type mcpResult struct {
	ID     string    `json:"id"`
	Tool   string    `json:"tool"`
	Held   bool      `json:"held,omitempty"`
	Every  bool      `json:"every,omitempty"`
	Answer mcpAnswer `json:"answer"`
}

type mcpRecord struct {
	Sequence        int               `json:"sequence"`
	At              int64             `json:"at"`
	HTTPMethod      string            `json:"http_method"`
	Method          string            `json:"method"`
	Session         string            `json:"session"`
	ProtocolVersion string            `json:"protocol_version"`
	Credential      string            `json:"credential"`
	AskedURL        string            `json:"asked_url"`
	Headers         map[string]string `json:"headers"`
	Params          map[string]any    `json:"params"`
	Script          string            `json:"script"`
	Answered        bool              `json:"answered"`
	Disconnected    bool              `json:"disconnected"`
	HTTPStatus      int               `json:"http_status"`
	RPCError        int               `json:"rpc_error"`
	AnsweredVersion string            `json:"answered_version"`
	Media           []string          `json:"media"`
}

func (p *fakeProvider) withRemoteMcp() *fakeMcp {
	p.c.t.Helper()
	var addresses map[string]string
	status, body := p.control(http.MethodGet, "/mcp/addresses", nil, &addresses)
	if status != http.StatusOK {
		p.c.t.Fatalf("the fake MCP servers' addresses: %d %s", status, body)
	}
	if len(addresses) != 5 || addresses[remoteMcpGitHubURL] == "" || addresses[remoteMcpSlackURL] == "" || addresses[remoteMcpExaURL] == "" || addresses[remoteMcpGitHubIssuer] != addresses[remoteMcpGitHubURL] {
		p.c.t.Fatalf("the fake MCP servers' addresses = %v; want one for each catalogue endpoint and its issuer", addresses)
	}
	if err := os.WriteFile(filepath.Join(p.c.bin, remoteMcpAddressFile), []byte(body), 0o600); err != nil {
		p.c.t.Fatal(err)
	}
	return &fakeMcp{p: p}
}

func (m *fakeMcp) ok(what, method, path string, body, into any) {
	m.p.c.t.Helper()
	if status, answer := m.p.control(method, "/mcp"+path, body, into); status != http.StatusOK {
		m.p.c.t.Fatalf("%s: %d %s", what, status, answer)
	}
}

func (m *fakeMcp) setTools(server, title string, tools []mcpTool) {
	m.p.c.t.Helper()
	body := map[string]any{"tools": tools}
	if title != "" {
		body["server_title"] = title
	}
	m.ok("set the tools of the fake MCP server "+server, http.MethodPut, "/"+server+"/tools", body, nil)
}

func (m *fakeMcp) setToolPages(server string, pageSize int, tools []mcpTool) {
	m.p.c.t.Helper()
	m.ok("set the tools of the fake MCP server "+server+" in pages", http.MethodPut, "/"+server+"/tools", map[string]any{"tools": tools, "page_size": pageSize}, nil)
}

func (m *fakeMcp) holdList(server, cursor string, tellChanged bool) {
	m.p.c.t.Helper()
	m.ok("hold a page of the tool list of the fake MCP server "+server, http.MethodPost, "/"+server+"/lists/hold", map[string]any{"cursor": cursor, "tell_changed": tellChanged}, nil)
}

func (m *fakeMcp) failLists(server string, status, times int) {
	m.p.c.t.Helper()
	m.ok(fmt.Sprintf("answer the next %d tool lists of the fake MCP server %s with the HTTP status %d", times, server, status), http.MethodPost, "/"+server+"/lists/fail", map[string]any{"status": status, "times": times}, nil)
}

func (m *fakeMcp) refuseListPage(server, cursor string, code int, message string, times int) {
	m.p.c.t.Helper()
	failure := map[string]any{"code": code, "cursor": cursor, "times": times}
	if message != "" {
		failure["message"] = message
	}
	m.ok(fmt.Sprintf("answer the next %d reads of the page %q of the tool list of the fake MCP server %s with the JSON-RPC error %d", times, cursor, server, code), http.MethodPost, "/"+server+"/lists/fail", failure, nil)
}

func (m *fakeMcp) failHandshakes(server, version string, times int) {
	m.p.c.t.Helper()
	m.ok(fmt.Sprintf("answer the next %d handshakes of the fake MCP server %s with the protocol version %s", times, server, version), http.MethodPost, "/"+server+"/handshakes/fail", map[string]any{"version": version, "times": times}, nil)
}

func (m *fakeMcp) handshakes(server string) []string {
	m.p.c.t.Helper()
	handshakes := []string{}
	for _, made := range m.record(server) {
		if made.Method == "initialize" {
			handshakes = append(handshakes, made.Credential+" "+made.AnsweredVersion)
		}
	}
	return handshakes
}

func (m *fakeMcp) releaseLists(server string) int {
	m.p.c.t.Helper()
	var answer struct {
		Released int `json:"released"`
	}
	m.ok("release the held tool lists of the fake MCP server "+server, http.MethodPost, "/"+server+"/lists/release", nil, &answer)
	return answer.Released
}

func (m *fakeMcp) releaseOldestList(server string) int {
	m.p.c.t.Helper()
	var answer struct {
		Released int `json:"released"`
	}
	m.ok("release the oldest held tool list of the fake MCP server "+server, http.MethodPost, "/"+server+"/lists/release?oldest=true", nil, &answer)
	return answer.Released
}

func (m *fakeMcp) lists(server string) []string {
	m.p.c.t.Helper()
	var lists []string
	for _, made := range m.record(server) {
		if made.Method != "tools/list" {
			continue
		}
		cursor, _ := made.Params["cursor"].(string)
		if made.HTTPStatus != http.StatusOK {
			lists = append(lists, fmt.Sprintf("%q status=%d", cursor, made.HTTPStatus))
			continue
		}
		if made.RPCError != 0 {
			lists = append(lists, fmt.Sprintf("%q error=%d", cursor, made.RPCError))
			continue
		}
		lists = append(lists, fmt.Sprintf("%q answered=%t", cursor, made.Answered))
	}
	return lists
}

func (m *fakeMcp) listChanged(server string) int {
	m.p.c.t.Helper()
	var answer struct {
		Streams int `json:"streams"`
	}
	m.ok("send list_changed from the fake MCP server "+server, http.MethodPost, "/"+server+"/list-changed", nil, &answer)
	return answer.Streams
}

func (m *fakeMcp) awaitStreams(server string, atLeast int, within time.Duration) int {
	m.p.c.t.Helper()
	var answer struct {
		Open int `json:"open"`
	}
	query := url.Values{"at_least": {strconv.Itoa(atLeast)}, "within_ms": {strconv.FormatInt(within.Milliseconds(), 10)}}
	m.ok(fmt.Sprintf("wait for %d notification streams of the fake MCP server %s", atLeast, server), http.MethodGet, "/"+server+"/streams?"+query.Encode(), nil, &answer)
	return answer.Open
}

func (m *fakeMcp) script(server string, result mcpResult) {
	m.p.c.t.Helper()
	m.ok("script result "+result.ID+" of the fake MCP server "+server, http.MethodPost, "/"+server+"/results", result, nil)
}

func (m *fakeMcp) release(server, id string) {
	m.p.c.t.Helper()
	m.ok("release result "+id+" of the fake MCP server "+server, http.MethodPost, "/"+server+"/results/"+url.PathEscape(id)+"/release", nil, nil)
}

func (m *fakeMcp) reached(server, id, reached string, within time.Duration) mcpRecord {
	m.p.c.t.Helper()
	var record mcpRecord
	query := url.Values{"reached": {reached}, "within_ms": {strconv.FormatInt(within.Milliseconds(), 10)}}
	m.ok(fmt.Sprintf("the call of result %s of the fake MCP server %s has %s within %s", id, server, reached, within), http.MethodGet, "/"+server+"/results/"+url.PathEscape(id)+"/arrival?"+query.Encode(), nil, &record)
	return record
}

func (m *fakeMcp) refuse(server string) {
	m.p.c.t.Helper()
	m.ok("make the fake MCP server "+server+" refuse connections", http.MethodPost, "/"+server+"/refuse", nil, nil)
}

func (m *fakeMcp) accept(server string) {
	m.p.c.t.Helper()
	m.ok("make the fake MCP server "+server+" accept connections again", http.MethodPost, "/"+server+"/accept", nil, nil)
}

func (m *fakeMcp) record(server string) []mcpRecord {
	m.p.c.t.Helper()
	var answer struct {
		Requests []mcpRecord `json:"requests"`
	}
	m.ok("the record of the fake MCP server "+server, http.MethodGet, "/"+server+"/record", nil, &answer)
	return answer.Requests
}

func (m *fakeMcp) renewals(server string) []mcpRecord {
	m.p.c.t.Helper()
	var renewals []mcpRecord
	for _, record := range m.record(server) {
		if record.Method == "oauth/token" {
			renewals = append(renewals, record)
		}
	}
	return renewals
}

func remoteMcpSignIn(serverURL, access, refresh string, expires time.Time) map[string]any {
	return map[string]any{"type": "mcp_oauth", "mcp_server_url": serverURL, "access_token": access, "expires_at": expires.UTC().Format(time.RFC3339),
		"refresh": map[string]any{"refresh_token": refresh, "client_id": "tetral-test", "token_endpoint": remoteMcpGitHubIssuer, "token_endpoint_auth": map[string]any{"type": "none"}}}
}

func (c *engineChain) remoteMcpSignInVault(key, serverURL, access, refresh string) (vault, credential string) {
	c.t.Helper()
	vault = c.remoteMcpID(objectOf(c.t, "create the vault of the remote MCP sign-in", c.call(http.MethodPost, "/v1/vaults", apiKey(key), map[string]any{"display_name": "remote MCP"}), http.StatusOK))
	answer := c.call(http.MethodPost, "/v1/vaults/"+vault+"/credentials", apiKey(key), map[string]any{"auth": remoteMcpSignIn(serverURL, access, refresh, time.Now().Add(24*time.Hour))})
	if strings.Contains(string(answer.body), access) || strings.Contains(string(answer.body), refresh) {
		c.t.Fatalf("storing the remote MCP sign-in answered with its tokens: %s", answer.body)
	}
	return vault, c.remoteMcpID(objectOf(c.t, "store the remote MCP sign-in", answer, http.StatusOK))
}

func (m *fakeMcp) calls(server string) []mcpRecord {
	m.p.c.t.Helper()
	var calls []mcpRecord
	for _, record := range m.record(server) {
		if record.Method == "tools/call" {
			calls = append(calls, record)
		}
	}
	return calls
}

func (m *fakeMcp) received(server string) []string {
	m.p.c.t.Helper()
	received := []string{}
	for _, call := range m.calls(server) {
		input := call.Params["arguments"]
		if given, isObject := input.(map[string]any); isObject {
			shown := map[string]any{}
			for name, value := range given {
				if text, isText := value.(string); isText && len(text) > 256 {
					value = longText(text)
				}
				shown[name] = value
			}
			input = shown
		}
		received = append(received, fmt.Sprintf("%v %v", call.Params["name"], input))
	}
	return received
}

func longText(text string) string {
	return fmt.Sprintf("%d bytes of the digest %x", len(text), sha256.Sum256([]byte(text)))
}

func (m *fakeMcp) replaceCredential(key, server, token string) {
	m.p.c.t.Helper()
	held := m.credentials[server]
	answer := m.p.c.call(http.MethodPost, "/v1/vaults/"+held[0]+"/credentials/"+held[1], apiKey(key), map[string]any{
		"auth": map[string]any{"type": "static_bearer", "token": token},
	})
	if strings.Contains(string(answer.body), token) {
		m.p.c.t.Fatalf("replacing the remote MCP credential answered with its token: %s", answer.body)
	}
	objectOf(m.p.c.t, "replace the credential of the remote MCP server "+server, answer, http.StatusOK)
}

func mcpTools(prefix string, count int) []mcpTool {
	tools := make([]mcpTool, count)
	for i := range tools {
		tools[i] = mcpTool{Name: fmt.Sprintf("%s%d", prefix, i), Description: fmt.Sprintf("The tool %s%d.", prefix, i), InputSchema: map[string]any{"type": "object", "properties": map[string]any{"query": map[string]any{"type": "string"}}}}
	}
	return tools
}

func mcpCyclicSchema() map[string]any {
	return map[string]any{
		"type":       "object",
		"$defs":      map[string]any{"node": map[string]any{"type": "object", "properties": map[string]any{"child": map[string]any{"$ref": "#/$defs/node"}}}},
		"properties": map[string]any{"root": map[string]any{"$ref": "#/$defs/node"}},
	}
}

func mcpTextResult(texts ...string) mcpAnswer {
	content := make([]any, len(texts))
	for i, text := range texts {
		content[i] = mcpText(text)
	}
	return mcpAnswer{Kind: "result", Result: map[string]any{"content": content}}
}

func mcpContentResult(isError bool, content ...any) mcpAnswer {
	result := map[string]any{"content": content}
	if isError {
		result["isError"] = true
	}
	return mcpAnswer{Kind: "result", Result: result}
}

func mcpText(text string) map[string]any {
	return map[string]any{"type": "text", "text": text}
}

func mcpGeneratedPNG(width, height, bytes int) map[string]any {
	generate := map[string]any{"width": width, "height": height}
	if bytes > 0 {
		generate["bytes"] = bytes
	}
	return map[string]any{"type": "image", "mimeType": "image/png", "generate": generate}
}

func mcpGeneratedBinary(kind, mimeType string, bytes int, prefix string) map[string]any {
	return map[string]any{"type": kind, "mimeType": mimeType, "generate": map[string]any{"bytes": bytes, "prefix": prefix}}
}

func mcpGeneratedBlob(uri, mimeType string, bytes int, prefix string) map[string]any {
	return map[string]any{"type": "resource", "resource": map[string]any{"uri": uri, "mimeType": mimeType, "generate": map[string]any{"bytes": bytes, "prefix": prefix}}}
}

func mcpGeneratedPNGBlob(uri string, width, height int) map[string]any {
	return map[string]any{"type": "resource", "resource": map[string]any{"uri": uri, "mimeType": "image/png", "generate": map[string]any{"width": width, "height": height}}}
}

func (c *engineChain) remoteMcpVault(key, serverURL, token string) (vault, credential string) {
	c.t.Helper()
	vault = c.remoteMcpID(objectOf(c.t, "create the vault of the remote MCP credential", c.call(http.MethodPost, "/v1/vaults", apiKey(key), map[string]any{"display_name": "remote MCP"}), http.StatusOK))
	credential = c.remoteMcpCredential(key, vault, serverURL, token)
	return vault, credential
}

func (c *engineChain) remoteMcpCredential(key, vault, serverURL, token string) string {
	c.t.Helper()
	answer := c.call(http.MethodPost, "/v1/vaults/"+vault+"/credentials", apiKey(key), map[string]any{
		"auth": map[string]any{"type": "static_bearer", "mcp_server_url": serverURL, "token": token},
	})
	if strings.Contains(string(answer.body), token) {
		c.t.Fatalf("storing the remote MCP credential answered with its token: %s", answer.body)
	}
	return c.remoteMcpID(objectOf(c.t, "store the remote MCP credential", answer, http.StatusOK))
}

func (c *engineChain) remoteMcpID(object map[string]any) string {
	c.t.Helper()
	id, _ := object["id"].(string)
	if id == "" {
		c.t.Fatalf("the answer holds no id: %v", object)
	}
	return id
}

func (c *engineChain) createSessionWithVaults(key, agent string, vaults ...string) string {
	c.t.Helper()
	if vaults == nil {
		vaults = []string{}
	}
	return c.remoteMcpID(objectOf(c.t, "create the Session with its vaults", c.call(http.MethodPost, "/v1/sessions", apiKey(key), map[string]any{"agent": agent, "vault_ids": vaults}), http.StatusOK))
}
