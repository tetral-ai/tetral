package launcher

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"

	"github.com/tetral-ai/tetral/internal/roletoken"
)

const (
	portEntry = iota
	portAuthHTTP
	portAuthGRPC
	portAuthMetrics
	portAPIHTTP
	portAPIMetrics
	portEventStreamHTTP
	portEventStreamMetrics
	portHubHTTP
	portHubMetrics
	portBridgeGRPC
	portBridgeHTTP
	portQueueGRPC
	portQueueHTTP
	portJobRunnerHTTP
	portGatewayGRPC
	portGatewayHTTP
	portMCPGRPC
	portMCPHTTP
	portCleanupHTTP
	portRuntimeGRPC = 40
	portRuntimeHTTP = 41
)

type program struct {
	name    string
	role    roletoken.Role
	command []string
	env     map[string]string
	ready   string
}

type plan struct {
	home     Home
	settings Settings
	secrets  Secrets
	binDir   string
	bun      string
}

func (p plan) addr(offset int) string { return loopback(p.settings.PortBase + offset) }

func (p plan) url(offset int) string { return "http://" + p.addr(offset) }

func (p plan) binary(name string) []string { return []string{filepath.Join(p.binDir, name)} }

func (p plan) script(name string) []string {
	return []string{p.bun, filepath.Join(p.binDir, name+".js")}
}

func (p plan) programs(runtimes []RuntimeFile) []program {
	s := p.secrets
	programs := []program{
		{name: "auth", role: roletoken.RoleAuth, command: p.binary("tetral-auth"), ready: p.url(portAuthMetrics) + "/ready", env: map[string]string{
			"TETRAL_AUTH_HTTP_ADDR":                          p.addr(portAuthHTTP),
			"TETRAL_AUTH_GRPC_ADDR":                          p.addr(portAuthGRPC),
			"TETRAL_AUTH_METRICS_ADDR":                       p.addr(portAuthMetrics),
			"TETRAL_AUTH_INTERNAL_PRINCIPAL_PRIVATE_KEY_B64": s.PrincipalPrivateKey,
		}},
		{name: "api", role: roletoken.RoleAPI, command: p.binary("tetral-api"), ready: p.url(portAPIMetrics) + "/ready", env: map[string]string{
			"TETRAL_API_HTTP_ADDR":                          p.addr(portAPIHTTP),
			"TETRAL_API_METRICS_ADDR":                       p.addr(portAPIMetrics),
			"ENGINE_VAULT_KEY":                              s.VaultKey,
			"TETRAL_AUTH_INTERNAL_PRINCIPAL_PUBLIC_KEY_B64": s.PrincipalPublicKey,
			"ENGINE_DATA_DIR":                               p.home.path("data"),
		}},
		{name: "event-stream", role: roletoken.RoleEventStream, command: p.binary("tetral-event-stream"), ready: p.url(portEventStreamMetrics) + "/ready", env: map[string]string{
			"TETRAL_EVENT_STREAM_HTTP_ADDR":                 p.addr(portEventStreamHTTP),
			"TETRAL_EVENT_STREAM_METRICS_ADDR":              p.addr(portEventStreamMetrics),
			"TETRAL_EVENT_STREAM_DATABASE_URL":              p.settings.DatabaseURL,
			"TETRAL_AUTH_INTERNAL_PRINCIPAL_PUBLIC_KEY_B64": s.PrincipalPublicKey,
		}},
		{name: "computer-hub", role: roletoken.RoleComputerHub, command: p.binary("tetral-computer-hub"), ready: p.url(portHubMetrics) + "/ready", env: map[string]string{
			"TETRAL_COMPUTER_HUB_HTTP_ADDR":                 p.addr(portHubHTTP),
			"TETRAL_COMPUTER_HUB_METRICS_ADDR":              p.addr(portHubMetrics),
			"TETRAL_COMPUTER_HUB_PAGE_TOKEN_KEY":            s.PageTokenKey,
			"TETRAL_COMPUTER_HUB_REPLICA":                   "computer-hub-1",
			"TETRAL_COMPUTER_HUB_SERVER_URL":                p.url(portEntry),
			"TETRAL_AUTH_INTERNAL_PRINCIPAL_PUBLIC_KEY_B64": s.PrincipalPublicKey,
		}},
		{name: "bridge", role: roletoken.RoleBridge, command: p.binary("tetral-bridge"), ready: p.url(portBridgeHTTP) + "/ready", env: map[string]string{
			"TETRAL_BRIDGE_API_GRPC_ADDR":           p.addr(portBridgeGRPC),
			"TETRAL_BRIDGE_API_HTTP_ADDR":           p.addr(portBridgeHTTP),
			"TETRAL_RUNTIME_BINDING_TOKEN_HMAC_KEY": s.BindingTokenKey,
		}},
		{name: "queue", role: roletoken.RoleQueue, command: p.binary("tetral-queue"), ready: p.url(portQueueHTTP) + "/ready", env: map[string]string{
			"TETRAL_QUEUE_GRPC_ADDR": p.addr(portQueueGRPC),
			"TETRAL_QUEUE_HTTP_ADDR": p.addr(portQueueHTTP),
		}},
		{name: "job-runner", role: roletoken.RoleJobRunner, command: p.binary("tetral-job-runner"), ready: p.url(portJobRunnerHTTP) + "/ready", env: map[string]string{
			"TETRAL_BRIDGE_JOB_RUNNER_HTTP_ADDR": p.addr(portJobRunnerHTTP),
			"TETRAL_QUEUE_GRPC_ADDR":             p.addr(portQueueGRPC),
		}},
		{name: "cleanup", role: roletoken.RoleCleanup, command: p.binary("tetral-cleanup"), ready: p.url(portCleanupHTTP) + "/ready", env: map[string]string{
			"TETRAL_CLEANUP_HTTP_ADDR": p.addr(portCleanupHTTP),
		}},
		{name: "provider-gateway", role: roletoken.RoleProviderGateway, command: p.script("provider-gateway"), ready: p.url(portGatewayHTTP) + "/readyz", env: map[string]string{
			"TETRAL_PROVIDER_GATEWAY_GRPC_ADDR":     p.addr(portGatewayGRPC),
			"TETRAL_PROVIDER_GATEWAY_HTTP_ADDR":     p.addr(portGatewayHTTP),
			"TETRAL_BRIDGE_API_GRPC_ADDR":           p.addr(portBridgeGRPC),
			"TETRAL_RUNTIME_BINDING_TOKEN_HMAC_KEY": s.BindingTokenKey,
			"ENGINE_VAULT_KEY":                      s.VaultKey,
		}},
		{name: "mcp-connector", role: roletoken.RoleMCPConnector, command: p.script("mcp-connector"), ready: p.url(portMCPHTTP) + "/readyz", env: map[string]string{
			"TETRAL_MCP_CONNECTOR_GRPC_ADDR":        p.addr(portMCPGRPC),
			"TETRAL_MCP_CONNECTOR_HTTP_ADDR":        p.addr(portMCPHTTP),
			"TETRAL_BRIDGE_API_GRPC_ADDR":           p.addr(portBridgeGRPC),
			"TETRAL_RUNTIME_BINDING_TOKEN_HMAC_KEY": s.BindingTokenKey,
			"ENGINE_VAULT_KEY":                      s.VaultKey,
			"TETRAL_DATABASE_POOL_MAX":              "10",
		}},
	}
	for _, runtime := range runtimes {
		programs = append(programs, program{name: runtime.ID, role: roletoken.RoleRuntime, command: p.binary("tetral-agent-runtime"), ready: "http://" + runtime.HTTPAddress + "/ready", env: map[string]string{
			"TETRAL_RUNTIME_ID":           runtime.ID,
			"TETRAL_RUNTIME_GRPC_ADDR":    runtime.GRPCAddress,
			"TETRAL_RUNTIME_HTTP_ADDR":    runtime.HTTPAddress,
			"TETRAL_RUNTIME_CAPACITY":     strconv.Itoa(runtime.Capacity),
			"TETRAL_BRIDGE_API_GRPC_ADDR": p.addr(portBridgeGRPC),
			"TETRAL_GATEWAY_GRPC_ADDR":    p.addr(portGatewayGRPC),
		}})
	}
	programs = append(programs, program{name: "entry", role: roletoken.RoleEntry, command: p.binary("tetral-entry"), ready: "", env: map[string]string{
		"TETRAL_ENTRY_HTTP_ADDR":        p.addr(portEntry),
		"TETRAL_ENTRY_AUTH_GRPC_ADDR":   p.addr(portAuthGRPC),
		"TETRAL_ENTRY_AUTH_URL":         p.url(portAuthHTTP),
		"TETRAL_ENTRY_API_URL":          p.url(portAPIHTTP),
		"TETRAL_ENTRY_EVENT_STREAM_URL": p.url(portEventStreamHTTP),
		"TETRAL_ENTRY_COMPUTER_HUB_URL": p.url(portHubHTTP),
	}})
	return programs
}

func (p plan) environment(prog program) ([]string, error) {
	token, err := roletoken.Sign(p.secrets.RolePrivateKey, prog.role)
	if err != nil {
		return nil, err
	}
	values := map[string]string{
		"TETRAL_DEPLOYMENT_ENVIRONMENT": "local",
		"TETRAL_SERVICE_VERSION":        "dev",
		"TETRAL_DATABASE_URL":           p.settings.DatabaseURL,
		"TETRAL_ROLE_PUBLIC_KEY":        p.secrets.RolePublicKey,
		"TETRAL_ROLE_TOKEN":             token,
		"TETRAL_BLOB_DIRECTORY":         p.home.objectsDir(),
		"TETRAL_HTTP_TRANSPORT":         "plaintext",
	}
	if p.settings.DatabaseCAPath != "" {
		serverName, err := p.settings.databaseServerName()
		if err != nil {
			return nil, err
		}
		values["TETRAL_DATABASE_TLS_CA_PATH"] = p.settings.DatabaseCAPath
		values["TETRAL_DATABASE_TLS_SERVER_NAME"] = serverName
	}
	for _, key := range []string{"PATH", "HOME", "TMPDIR", "LANG", "TETRAL_LOG_LEVEL"} {
		if value, ok := os.LookupEnv(key); ok {
			values[key] = value
		}
	}
	for key, value := range prog.env {
		values[key] = value
	}
	env := make([]string, 0, len(values))
	for key, value := range values {
		env = append(env, key+"="+value)
	}
	return env, nil
}

func locateBun() (string, error) {
	bun, err := exec.LookPath("bun")
	if err != nil {
		return "", fmt.Errorf("bun is not on PATH; the provider gateway and the MCP connector run on it")
	}
	return bun, nil
}
