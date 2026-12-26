package launcher

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/tetral-ai/tetral/internal/buildinfo"
	"github.com/tetral-ai/tetral/internal/providerendpoint"
	"github.com/tetral-ai/tetral/internal/release"
	"github.com/tetral-ai/tetral/internal/roletoken"
)

const (
	portEntry        = 0
	portEntryMetrics = 1
)

const (
	minCLIVersionSetting         = "TETRAL_COMPUTER_HUB_MIN_CLI_VERSION"
	recommendedCLIVersionSetting = "TETRAL_COMPUTER_HUB_RECOMMENDED_CLI_VERSION"
)

const (
	portAgentControllerGRPC = iota + 10
	portAgentControllerHTTP
	portProviderGatewayGRPC
	portGatewayHTTP
	portMCPConnectorGRPC
	portScriptHostGRPC
	portScriptHostHTTP
	portRuntimeGRPC = 40
	portRuntimeHTTP = 41
)

const (
	scriptHostDrainLimitSetting = "TETRAL_SCRIPT_HOST_DRAIN_LIMIT_MS"
	defaultScriptHostDrainLimit = 600 * time.Second
	scriptHostStopMargin        = 30 * time.Second
	runtimeDrainSetting         = "TETRAL_RUNTIME_DRAIN_TIMEOUT_MS"
	defaultRuntimeDrain         = 45 * time.Second
	runtimeStopMargin           = 15 * time.Second
)

var sharedSettings = []string{"PATH", "HOME", "TMPDIR", "LANG", "TETRAL_LOG_LEVEL", "TETRAL_LOG_MAX_RECORD_BYTES", "TETRAL_LOG_SUMMARY_INTERVAL_MS", "TETRAL_LOG_BURST", "OTEL_EXPORTER_OTLP_ENDPOINT", "TETRAL_TRACE_SAMPLE_RATIO", deploymentEnvironmentSetting}

const (
	deploymentEnvironmentSetting = "TETRAL_DEPLOYMENT_ENVIRONMENT"
	objectStoreBucketSetting     = "TETRAL_BLOB_BUCKET"
	publicURLSetting             = "TETRAL_COMPUTER_HUB_SERVER_URL"
)

var objectStoreSettings = []string{
	"TETRAL_BLOB_REGION",
	objectStoreBucketSetting,
	"TETRAL_BLOB_ACCESS_KEY",
	"TETRAL_BLOB_SECRET_KEY",
	"TETRAL_BLOB_ENDPOINT",
	"TETRAL_BLOB_ALLOW_INSECURE",
	"TETRAL_BLOB_LOCAL_TEST_MODE",
	"TETRAL_BLOB_TLS_CA_PATH",
	"TETRAL_BLOB_TLS_SERVER_NAME",
	"TETRAL_BLOB_DELETE_TIMEOUT_MS",
	"TETRAL_BLOB_STALL_TIMEOUT_MS",
}

type program struct {
	name          string
	role          roletoken.Role
	noCredentials bool
	command       []string
	env           map[string]string
	defaults      map[string]string
	inherit       []string
	ready         string
	stopGrace     time.Duration
}

type plan struct {
	home     Home
	settings Settings
	secrets  Secrets
	binDir   string
	bun      string
	cli      release.CLIVersions
	lookup   func(string) (string, bool)
}

func releaseCLI(binDir string) (release.CLIVersions, error) {
	encoded, err := os.ReadFile(filepath.Join(filepath.Dir(binDir), release.ManifestFile)) //nolint:gosec
	if errors.Is(err, fs.ErrNotExist) {
		return release.CLIVersions{}, nil
	}
	if err != nil {
		return release.CLIVersions{}, err
	}
	var manifest release.Manifest
	if err := json.Unmarshal(encoded, &manifest); err != nil {
		return release.CLIVersions{}, fmt.Errorf("the %s beside %s cannot be read: %w", release.ManifestFile, binDir, err)
	}
	return manifest.CLI, nil
}

func (p plan) cliDefaults() map[string]string {
	if p.cli.Minimum == "" || p.cli.Recommended == "" {
		return nil
	}
	return map[string]string{minCLIVersionSetting: p.cli.Minimum, recommendedCLIVersionSetting: p.cli.Recommended}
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
		{name: "agent-controller", role: roletoken.RoleAgentController, command: p.binary("tetral-agent-controller"), ready: p.url(portAgentControllerHTTP) + "/ready", inherit: []string{
			"TETRAL_AGENT_CONTROLLER_UPKEEP_INTERVAL",
			"TETRAL_AGENT_CONTROLLER_SESSION_IDLE_CLEANUP_MS",
			"TETRAL_AGENT_CONTROLLER_DELIVERY_MAX_SESSIONS",
			"TETRAL_AGENT_CONTROLLER_STALLED_AFTER_MS",
			"TETRAL_AGENT_CONTROLLER_DELIVERY_MAX_WORKERS",
			"TETRAL_AGENT_CONTROLLER_MAX_OPEN_SUBAGENTS",
			"TETRAL_PROVIDER_RESCHEDULE_BUDGET",
			"TETRAL_COMPACTION_RESCHEDULE_BUDGET",
		}, env: map[string]string{
			"TETRAL_AGENT_CONTROLLER_GRPC_ADDR":     p.addr(portAgentControllerGRPC),
			"TETRAL_AGENT_CONTROLLER_HTTP_ADDR":     p.addr(portAgentControllerHTTP),
			"TETRAL_RUNTIME_BINDING_TOKEN_HMAC_KEY": s.BindingTokenKey,
		}},
		{name: "gateway", role: roletoken.RoleGateway, command: p.script("gateway"), ready: p.url(portGatewayHTTP) + "/ready", inherit: []string{
			"TETRAL_PROVIDER_GATEWAY_MAX_CONCURRENT_TURNS",
			"TETRAL_PROVIDER_GATEWAY_MAX_QUEUED_TURNS",
			"TETRAL_PROVIDER_GATEWAY_MAX_QUEUED_BYTES",
			"TETRAL_PROVIDER_GATEWAY_MAX_QUEUE_WAIT_MS",
			"TETRAL_PROVIDER_GATEWAY_FIRST_EVENT_TIMEOUT_MS",
			"TETRAL_PROVIDER_GATEWAY_PROGRESS_TIMEOUT_MS",
			"TETRAL_MCP_CALL_TIMEOUT_MS",
			"TETRAL_MCP_EXECUTION_TIMEOUT_MS",
			"TETRAL_MCP_DISCOVERY_TIMEOUT_MS",
			"TETRAL_MCP_MAX_CONNECTIONS",
			"TETRAL_MCP_MAX_CALLS",
			providerendpoint.Setting,
		}, env: map[string]string{
			"TETRAL_GATEWAY_HTTP_ADDR":              p.addr(portGatewayHTTP),
			"TETRAL_PROVIDER_GATEWAY_GRPC_ADDR":     p.addr(portProviderGatewayGRPC),
			"TETRAL_MCP_CONNECTOR_GRPC_ADDR":        p.addr(portMCPConnectorGRPC),
			"TETRAL_AGENT_CONTROLLER_GRPC_ADDR":     p.addr(portAgentControllerGRPC),
			"TETRAL_RUNTIME_BINDING_TOKEN_HMAC_KEY": s.BindingTokenKey,
			"ENGINE_VAULT_KEY":                      s.VaultKey,
		}},
		{name: "script-host", noCredentials: true, command: p.binary("tetral-script-host"), ready: p.url(portScriptHostHTTP) + "/ready", stopGrace: scriptHostStopGrace(), inherit: []string{
			"TETRAL_SCRIPT_HOST_IDLE_SESSION_CLOSE_MS",
			"TETRAL_SCRIPT_HOST_PEER_TIMEOUT_MS",
			scriptHostDrainLimitSetting,
			"TETRAL_SCRIPT_HOST_MAX_HOSTS",
			"TETRAL_SCRIPT_HOST_MAX_HOST_SESSIONS",
			"TETRAL_SCRIPT_HOST_ALLOW_UNSANDBOXED_DEV",
		}, env: map[string]string{
			"TETRAL_SCRIPT_HOST_GRPC_ADDR":   p.addr(portScriptHostGRPC),
			"TETRAL_SCRIPT_HOST_HTTP_ADDR":   p.addr(portScriptHostHTTP),
			"TETRAL_SCRIPT_HOST_ENGINE_HOME": p.home.Dir,
		}},
	}
	for _, runtime := range runtimes {
		programs = append(programs, program{name: runtime.ID, role: roletoken.RoleRuntime, command: p.binary("tetral-agent-runtime"), ready: "http://" + runtime.HTTPAddress + "/ready", stopGrace: runtimeStopGrace(), inherit: []string{
			"TETRAL_RUNTIME_THREAD_SWEEP_INTERVAL_MS",
			"TETRAL_RUNTIME_THREAD_IDLE_MS",
			runtimeDrainSetting,
			"TETRAL_RUNTIME_APPROVAL_REVIEWER_MODEL",
			"TETRAL_RUNTIME_APPROVAL_REVIEWER_EFFORT",
			"TETRAL_RUNTIME_APPROVAL_REVIEW_TIMEOUT_MS",
			"TETRAL_RUNTIME_APPROVAL_REVIEW_MESSAGE_ENTRY_TOKENS",
			"TETRAL_RUNTIME_APPROVAL_REVIEW_TOOL_ENTRY_TOKENS",
			"TETRAL_RUNTIME_APPROVAL_REVIEW_MESSAGE_TOTAL_TOKENS",
			"TETRAL_RUNTIME_APPROVAL_REVIEW_TOOL_TOTAL_TOKENS",
			"TETRAL_RUNTIME_APPROVAL_REVIEW_RECENT_NON_USER_ENTRIES",
			"TETRAL_RUNTIME_APPROVAL_REVIEWER_POLICY_FILE",
			"TETRAL_RUNTIME_APPROVAL_REVIEW_MAX_DENIALS_PER_TURN",
			"TETRAL_RUNTIME_APPROVAL_REVIEW_SCRIPT_RESULT_TOKENS",
			"TETRAL_RUNTIME_REVIEW_LIST_MAX_BYTES",
			"TETRAL_RUNTIME_COMPACTION_BACKGROUND",
			"TETRAL_AGENT_CONTROLLER_STORE_SUMMARY_TIMEOUT_MS",
			"TETRAL_AGENT_CONTROLLER_COMMIT_COMPACTION_TIMEOUT_MS",
			"TETRAL_AGENT_CONTROLLER_VOID_SUMMARY_TIMEOUT_MS",
			"TETRAL_AGENT_CONTROLLER_RECORD_MODEL_REQUEST_SPANS_TIMEOUT_MS",
			"TETRAL_RUNTIME_SCRIPT_HOST_HEARTBEAT_MS",
			"TETRAL_RUNTIME_CODE_MODE_YIELD_TIME_MS",
			"TETRAL_RUNTIME_CODE_MODE_MAX_OUTPUT_TOKENS",
			"TETRAL_RUNTIME_CODE_MODE_SEARCH_LIMIT",
			"TETRAL_RUNTIME_CODE_MODE_MAX_HEAP_BYTES",
			"TETRAL_RUNTIME_CODE_MODE_MAX_YIELD_TIME_MS",
			"TETRAL_RUNTIME_MCP_CALL_TIMEOUT_MS",
		}, env: map[string]string{
			"TETRAL_RUNTIME_ID":                 runtime.ID,
			"TETRAL_RUNTIME_GRPC_ADDR":          runtime.GRPCAddress,
			"TETRAL_RUNTIME_HTTP_ADDR":          runtime.HTTPAddress,
			"TETRAL_RUNTIME_CAPACITY":           strconv.Itoa(runtime.Capacity),
			"TETRAL_AGENT_CONTROLLER_GRPC_ADDR": p.addr(portAgentControllerGRPC),
			"TETRAL_PROVIDER_GATEWAY_GRPC_ADDR": p.addr(portProviderGatewayGRPC),
			"TETRAL_RUNTIME_SCRIPT_HOST_ADDR":   p.addr(portScriptHostGRPC),
			"TETRAL_MCP_CONNECTOR_GRPC_ADDR":    p.addr(portMCPConnectorGRPC),
		}})
	}
	programs = append(programs, program{name: "entry", role: roletoken.RoleEntry, command: p.binary("tetral-entry"), ready: p.url(portEntryMetrics) + "/ready", defaults: p.cliDefaults(), inherit: []string{
		"TETRAL_OPERATOR_API_KEY", minCLIVersionSetting, recommendedCLIVersionSetting, "TETRAL_TRUSTED_PROXIES",
		"TETRAL_ENTRY_MAX_STREAMS", "TETRAL_ENTRY_MAX_WORKSPACE_STREAMS", "TETRAL_ENTRY_HTTP_MAX_CONNECTIONS", "TETRAL_ENTRY_HTTP_IDLE_TIMEOUT_MS",
		"TETRAL_DISK_PATHS", "TETRAL_DISK_WARN_USED_PERCENT", "TETRAL_DISK_WARN_FREE_BYTES", "TETRAL_DISK_STOP_FREE_BYTES",
		"TETRAL_WORKSPACE_MAX_SESSIONS", "TETRAL_WORKSPACE_MAX_AGENTS", "TETRAL_WORKSPACE_MAX_VAULTS", "TETRAL_WORKSPACE_MAX_API_KEYS", "TETRAL_WORKSPACE_MAX_INSTANCES",
		providerendpoint.Setting,
	}, env: map[string]string{
		"TETRAL_ENTRY_HTTP_ADDR":         p.addr(portEntry),
		"TETRAL_ENTRY_METRICS_ADDR":      p.addr(portEntryMetrics),
		"TETRAL_ENTRY_PAGE_TOKEN_KEY":    s.PageTokenKey,
		"TETRAL_COMPUTER_HUB_REPLICA":    "entry-1",
		"TETRAL_COMPUTER_HUB_SERVER_URL": p.publicURL(),
		"ENGINE_VAULT_KEY":               s.VaultKey,
		"ENGINE_DATA_DIR":                p.home.path("data"),
	}})
	return programs
}

func (p plan) environment(prog program) ([]string, error) {
	if prog.noCredentials {
		values := map[string]string{
			deploymentEnvironmentSetting: "local",
			"TETRAL_SERVICE_VERSION":     buildinfo.Version,
			"TETRAL_ROLE_PUBLIC_KEY":     p.secrets.RolePublicKey,
		}
		return p.assemble(values, append(append([]string{}, sharedSettings...), prog.inherit...), prog.defaults, prog.env), nil
	}
	token, err := roletoken.Sign(p.secrets.RolePrivateKey, prog.role)
	if err != nil {
		return nil, err
	}
	values := map[string]string{
		deploymentEnvironmentSetting: "local",
		"TETRAL_SERVICE_VERSION":     buildinfo.Version,
		"TETRAL_DATABASE_URL":        p.settings.DatabaseURL,
		"TETRAL_ROLE_PUBLIC_KEY":     p.secrets.RolePublicKey,
		"TETRAL_ROLE_TOKEN":          token,
	}
	inherit := append([]string{"TETRAL_DB_MAX_OPEN_CONNS", "TETRAL_DATABASE_POOL_MAX"}, sharedSettings...)
	if os.Getenv(objectStoreBucketSetting) != "" {
		inherit = append(inherit, objectStoreSettings...)
	} else {
		values["TETRAL_BLOB_DIRECTORY"] = p.home.objectsDir()
	}
	if p.settings.DatabaseCAPath != "" {
		serverName, err := p.settings.databaseServerName()
		if err != nil {
			return nil, err
		}
		values["TETRAL_DATABASE_TLS_CA_PATH"] = p.settings.DatabaseCAPath
		values["TETRAL_DATABASE_TLS_SERVER_NAME"] = serverName
	}
	return p.assemble(values, append(inherit, prog.inherit...), prog.defaults, prog.env), nil
}

func deploymentEnvironment() string {
	if named := strings.TrimSpace(os.Getenv(deploymentEnvironmentSetting)); named != "" {
		return named
	}
	return "local"
}

func (p plan) publicURL() string {
	if public := strings.TrimRight(strings.TrimSpace(os.Getenv(publicURLSetting)), "/"); public != "" {
		return public
	}
	return p.url(portEntry)
}

func (p plan) assemble(values map[string]string, inherit []string, defaults, fixed map[string]string) []string {
	lookup := p.lookup
	if lookup == nil {
		lookup = os.LookupEnv
	}
	overridden := false
	for key := range defaults {
		if _, ok := lookup(key); ok {
			overridden = true
		}
	}
	if !overridden {
		for key, value := range defaults {
			values[key] = value
		}
	}
	for _, key := range inherit {
		if value, ok := lookup(key); ok {
			values[key] = value
		}
	}
	for key, value := range fixed {
		values[key] = value
	}
	env := make([]string, 0, len(values))
	for key, value := range values {
		env = append(env, key+"="+value)
	}
	return env
}

func scriptHostStopGrace() time.Duration {
	return drainGrace(os.Getenv(scriptHostDrainLimitSetting), defaultScriptHostDrainLimit, scriptHostStopMargin)
}

func runtimeStopGrace() time.Duration {
	return drainGrace(os.Getenv(runtimeDrainSetting), defaultRuntimeDrain, runtimeStopMargin)
}

func drainGrace(configured string, limit, margin time.Duration) time.Duration {
	if raw := strings.TrimSpace(configured); raw != "" {
		milliseconds, err := strconv.ParseUint(strings.TrimPrefix(raw, "+"), 10, 64)
		if err != nil || milliseconds == 0 {
			return stopDeadline
		}
		if milliseconds > uint64((math.MaxInt64-int64(margin))/int64(time.Millisecond)) {
			return math.MaxInt64
		}
		limit = time.Duration(milliseconds) * time.Millisecond
	}
	return limit + margin
}

func locateBun() (string, error) {
	bun, err := exec.LookPath("bun")
	if err != nil {
		return "", fmt.Errorf("bun is not on PATH; the provider gateway and the MCP connector run on it")
	}
	return bun, nil
}
