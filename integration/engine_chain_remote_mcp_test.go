package integration

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"

	internalgrpcauth "github.com/tetral-ai/tetral/internal/internalgrpc/auth"
	"github.com/tetral-ai/tetral/internal/launcher"
	"github.com/tetral-ai/tetral/internal/roletoken"
	providergatewayv1 "github.com/tetral-ai/tetral/services/gateway/gen/tetral/provider_gateway/v1"
)

const (
	remoteMcpGitHub      = "github"
	remoteMcpSlack       = "slack"
	remoteMcpGitHubURL   = "https://api.githubcopilot.com/mcp/"
	remoteMcpSlackURL    = "https://mcp.slack.com/mcp"
	mcpConnectorOffset   = 14
	remoteMcpAddressFile = "mcp-addresses"
)

type fakeMcp struct {
	p *fakeProvider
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
}

type mcpAnswer struct {
	Kind      string         `json:"kind"`
	Result    map[string]any `json:"result,omitempty"`
	JSONBytes int            `json:"json_bytes,omitempty"`
	Code      int            `json:"code,omitempty"`
	Message   string         `json:"message,omitempty"`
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
}

func (p *fakeProvider) withRemoteMcp() *fakeMcp {
	p.c.t.Helper()
	var addresses map[string]string
	status, body := p.control(http.MethodGet, "/mcp/addresses", nil, &addresses)
	if status != http.StatusOK {
		p.c.t.Fatalf("the fake MCP servers' addresses: %d %s", status, body)
	}
	if len(addresses) != 2 || addresses[remoteMcpGitHubURL] == "" || addresses[remoteMcpSlackURL] == "" {
		p.c.t.Fatalf("the fake MCP servers' addresses = %v; want one for each catalogue endpoint", addresses)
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

func remoteMcpServers(names ...string) (servers, toolsets []any) {
	for _, name := range names {
		endpoint := remoteMcpGitHubURL
		if name == remoteMcpSlack {
			endpoint = remoteMcpSlackURL
		}
		servers = append(servers, map[string]any{"type": "url", "name": name, "url": endpoint})
		toolsets = append(toolsets, map[string]any{"type": "mcp_toolset", "mcp_server_name": name, "default_config": map[string]any{"permission_policy": map[string]any{"type": "always_allow"}}})
	}
	return servers, toolsets
}

func (c *engineChain) createRemoteMcpAgent(key, name string, extra map[string]any, servers ...string) string {
	c.t.Helper()
	mcpServers, toolsets := remoteMcpServers(servers...)
	agent := map[string]any{"name": name, "model": anthropicModel, "mcp_servers": mcpServers, "tools": toolsets}
	for field, value := range extra {
		agent[field] = value
	}
	return c.createAgentAs(key, agent)
}

func (c *engineChain) createSessionWithVaults(key, agent string, vaults ...string) string {
	c.t.Helper()
	if vaults == nil {
		vaults = []string{}
	}
	return c.remoteMcpID(objectOf(c.t, "create the Session with its vaults", c.call(http.MethodPost, "/v1/sessions", apiKey(key), map[string]any{"agent": agent, "vault_ids": vaults}), http.StatusOK))
}

func (c *engineChain) mcpConnector() providergatewayv1.McpConnectorServiceClient {
	c.t.Helper()
	conn, err := grpc.NewClient(net.JoinHostPort("127.0.0.1", strconv.Itoa(c.portBase+mcpConnectorOffset)), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		c.t.Fatal(err)
	}
	c.t.Cleanup(func() { _ = conn.Close() })
	return providergatewayv1.NewMcpConnectorServiceClient(conn)
}

func (c *engineChain) asRuntime(ctx context.Context, runtimeID string) context.Context {
	c.t.Helper()
	secrets, err := launcher.Home{Dir: c.home}.ReadSecrets()
	if err != nil {
		c.t.Fatal(err)
	}
	token, err := roletoken.Sign(secrets.RolePrivateKey, roletoken.RoleRuntime)
	if err != nil {
		c.t.Fatal(err)
	}
	return metadata.AppendToOutgoingContext(ctx, "authorization", "bearer "+token, internalgrpcauth.RuntimeIDMetadataKey, runtimeID)
}
