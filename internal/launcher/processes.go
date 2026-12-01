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
	portEntry        = 0
	portEntryMetrics = 1
)

const (
	portAgentControllerGRPC = iota + 10
	portAgentControllerHTTP
	portGatewayGRPC
	portGatewayHTTP
	portMCPGRPC
	portMCPHTTP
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
		{name: "agent-controller", role: roletoken.RoleAgentController, command: p.binary("tetral-agent-controller"), ready: p.url(portAgentControllerHTTP) + "/ready", env: map[string]string{
			"TETRAL_AGENT_CONTROLLER_GRPC_ADDR":     p.addr(portAgentControllerGRPC),
			"TETRAL_AGENT_CONTROLLER_HTTP_ADDR":     p.addr(portAgentControllerHTTP),
			"TETRAL_RUNTIME_BINDING_TOKEN_HMAC_KEY": s.BindingTokenKey,
		}},
		{name: "provider-gateway", role: roletoken.RoleProviderGateway, command: p.script("provider-gateway"), ready: p.url(portGatewayHTTP) + "/readyz", env: map[string]string{
			"TETRAL_PROVIDER_GATEWAY_GRPC_ADDR":     p.addr(portGatewayGRPC),
			"TETRAL_PROVIDER_GATEWAY_HTTP_ADDR":     p.addr(portGatewayHTTP),
			"TETRAL_AGENT_CONTROLLER_GRPC_ADDR":     p.addr(portAgentControllerGRPC),
			"TETRAL_RUNTIME_BINDING_TOKEN_HMAC_KEY": s.BindingTokenKey,
			"ENGINE_VAULT_KEY":                      s.VaultKey,
		}},
		{name: "mcp-connector", role: roletoken.RoleMCPConnector, command: p.script("mcp-connector"), ready: p.url(portMCPHTTP) + "/readyz", env: map[string]string{
			"TETRAL_MCP_CONNECTOR_GRPC_ADDR":        p.addr(portMCPGRPC),
			"TETRAL_MCP_CONNECTOR_HTTP_ADDR":        p.addr(portMCPHTTP),
			"TETRAL_AGENT_CONTROLLER_GRPC_ADDR":     p.addr(portAgentControllerGRPC),
			"TETRAL_RUNTIME_BINDING_TOKEN_HMAC_KEY": s.BindingTokenKey,
			"ENGINE_VAULT_KEY":                      s.VaultKey,
			"TETRAL_DATABASE_POOL_MAX":              "10",
		}},
	}
	for _, runtime := range runtimes {
		programs = append(programs, program{name: runtime.ID, role: roletoken.RoleRuntime, command: p.binary("tetral-agent-runtime"), ready: "http://" + runtime.HTTPAddress + "/ready", env: map[string]string{
			"TETRAL_RUNTIME_ID":                 runtime.ID,
			"TETRAL_RUNTIME_GRPC_ADDR":          runtime.GRPCAddress,
			"TETRAL_RUNTIME_HTTP_ADDR":          runtime.HTTPAddress,
			"TETRAL_RUNTIME_CAPACITY":           strconv.Itoa(runtime.Capacity),
			"TETRAL_AGENT_CONTROLLER_GRPC_ADDR": p.addr(portAgentControllerGRPC),
			"TETRAL_GATEWAY_GRPC_ADDR":          p.addr(portGatewayGRPC),
		}})
	}
	programs = append(programs, program{name: "entry", role: roletoken.RoleEntry, command: p.binary("tetral-entry"), ready: p.url(portEntryMetrics) + "/ready", env: map[string]string{
		"TETRAL_ENTRY_HTTP_ADDR":         p.addr(portEntry),
		"TETRAL_ENTRY_METRICS_ADDR":      p.addr(portEntryMetrics),
		"TETRAL_ENTRY_PAGE_TOKEN_KEY":    s.PageTokenKey,
		"TETRAL_COMPUTER_HUB_REPLICA":    "entry-1",
		"TETRAL_COMPUTER_HUB_SERVER_URL": p.url(portEntry),
		"ENGINE_VAULT_KEY":               s.VaultKey,
		"ENGINE_DATA_DIR":                p.home.path("data"),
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
