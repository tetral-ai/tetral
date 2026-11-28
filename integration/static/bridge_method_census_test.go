package static

import (
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"unicode"
)

const bridgeServicePath = "/tetral.bridge.v1.AgentRuntimeBridgeService/"

type bridgeMethodPolicyRow struct {
	Method string `json:"method"`
	Path   string `json:"path"`
	Kind   string `json:"kind"`
}

func TestBridgeMethodPolicyListsExactlyTheBridgeRPCsAndEachTunableRowHasItsInventoryKey(t *testing.T) {
	root := finalArchitectureEngineRoot(t)
	proto, err := os.ReadFile(filepath.Join(root, "services/bridge/proto/tetral/bridge/v1/bridge.proto"))
	if err != nil {
		t.Fatal(err)
	}
	policy, err := os.ReadFile(filepath.Join(root, "services/agent-runtime/bridge-method-policy.json"))
	if err != nil {
		t.Fatal(err)
	}
	inventory, err := os.ReadFile(filepath.Join(root, "deploy/managed/configuration-inventory.json"))
	if err != nil {
		t.Fatal(err)
	}
	for _, problem := range bridgeMethodCensusProblems(t, string(proto), policy, inventory) {
		t.Error(problem)
	}
}

func bridgeMethodCensusProblems(t *testing.T, proto string, policy, inventory []byte) []string {
	t.Helper()
	rpcs := bridgeServiceRPCs(t, proto)
	var rows []bridgeMethodPolicyRow
	if err := json.Unmarshal(policy, &rows); err != nil {
		t.Fatalf("bridge-method-policy.json: %v", err)
	}
	keys := runtimeBridgeDeadlineKeys(t, inventory)
	var problems []string
	listed := map[string]bool{}
	for _, row := range rows {
		if listed[row.Method] {
			problems = append(problems, "bridge-method-policy.json lists "+row.Method+" twice")
		}
		listed[row.Method] = true
		if !slices.Contains(rpcs, row.Method) {
			problems = append(problems, "bridge-method-policy.json lists "+row.Method+", which AgentRuntimeBridgeService does not declare")
		}
		if row.Path != bridgeServicePath+row.Method {
			problems = append(problems, "bridge-method-policy.json gives "+row.Method+" the path "+row.Path)
		}
		if row.Kind == "fixed" || row.Kind == "size_scaled" {
			key := bridgeMethodTimeoutKey(row.Method)
			if !slices.Contains(keys, key) {
				problems = append(problems, "the inventory family runtime-bridge-rpc-deadlines lacks "+key+" of "+row.Method)
			}
		}
	}
	for _, rpc := range rpcs {
		if !listed[rpc] {
			problems = append(problems, "AgentRuntimeBridgeService declares "+rpc+", which bridge-method-policy.json does not list")
		}
	}
	return problems
}

func bridgeServiceRPCs(t *testing.T, proto string) []string {
	t.Helper()
	start := strings.Index(proto, "service AgentRuntimeBridgeService {")
	if start < 0 {
		t.Fatal("bridge.proto declares no AgentRuntimeBridgeService")
	}
	body := proto[start:]
	body = body[:strings.Index(body, "\n}")]
	var rpcs []string
	for _, match := range regexp.MustCompile(`(?m)^\s*rpc\s+([A-Za-z0-9]+)\s*\(`).FindAllStringSubmatch(body, -1) {
		rpcs = append(rpcs, match[1])
	}
	if len(rpcs) == 0 {
		t.Fatal("AgentRuntimeBridgeService declares no RPC")
	}
	return rpcs
}

func runtimeBridgeDeadlineKeys(t *testing.T, inventory []byte) []string {
	t.Helper()
	var document struct {
		Families []struct {
			ID                     string   `json:"id"`
			DerivedEnvironmentKeys []string `json:"derived_environment_keys"`
		} `json:"families"`
	}
	if err := json.Unmarshal(inventory, &document); err != nil {
		t.Fatalf("configuration-inventory.json: %v", err)
	}
	for _, family := range document.Families {
		if family.ID == "runtime-bridge-rpc-deadlines" {
			return family.DerivedEnvironmentKeys
		}
	}
	t.Fatal("configuration-inventory.json has no family runtime-bridge-rpc-deadlines")
	return nil
}

func bridgeMethodTimeoutKey(method string) string {
	switch method {
	case "RegisterRuntimeProcess":
		return "TETRAL_RUNTIME_REGISTER_TIMEOUT_MS"
	case "ReportRuntimeProcess":
		return "TETRAL_RUNTIME_REPORT_TIMEOUT_MS"
	}
	var snake strings.Builder
	for index, letter := range method {
		if index > 0 && unicode.IsUpper(letter) {
			snake.WriteByte('_')
		}
		snake.WriteRune(unicode.ToUpper(letter))
	}
	return "TETRAL_BRIDGE_" + snake.String() + "_TIMEOUT_MS"
}

func TestBridgeMethodCensusNamesTheMethodOrKeyThatBreaksIt(t *testing.T) {
	root := finalArchitectureEngineRoot(t)
	proto, err := os.ReadFile(filepath.Join(root, "services/bridge/proto/tetral/bridge/v1/bridge.proto"))
	if err != nil {
		t.Fatal(err)
	}
	policy, err := os.ReadFile(filepath.Join(root, "services/agent-runtime/bridge-method-policy.json"))
	if err != nil {
		t.Fatal(err)
	}
	inventory, err := os.ReadFile(filepath.Join(root, "deploy/managed/configuration-inventory.json"))
	if err != nil {
		t.Fatal(err)
	}
	unlisted := strings.Replace(string(proto), "service AgentRuntimeBridgeService {", "service AgentRuntimeBridgeService {\n  rpc UnlistedProbe(LoadContextRequest) returns (LoadContextResponse);", 1)
	withoutKey := strings.Replace(string(inventory), `"TETRAL_BRIDGE_LOAD_CONTEXT_TIMEOUT_MS",`, "", 1)
	for _, tc := range []struct {
		name      string
		proto     string
		inventory []byte
		want      string
	}{
		{name: "an RPC without its row", proto: unlisted, inventory: inventory, want: "AgentRuntimeBridgeService declares UnlistedProbe, which bridge-method-policy.json does not list"},
		{name: "a row without its inventory key", proto: string(proto), inventory: []byte(withoutKey), want: "the inventory family runtime-bridge-rpc-deadlines lacks TETRAL_BRIDGE_LOAD_CONTEXT_TIMEOUT_MS of LoadContext"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			problems := bridgeMethodCensusProblems(t, tc.proto, policy, tc.inventory)
			if !slices.Equal(problems, []string{tc.want}) {
				t.Fatalf("census problems = %q; want [%q]", problems, tc.want)
			}
		})
	}
}
