package static

import (
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

const bridgeServicePath = "/tetral.bridge.v1.AgentRuntimeBridgeService/"

type bridgeMethodPolicyRow struct {
	Method string `json:"method"`
	Path   string `json:"path"`
	Kind   string `json:"kind"`
}

func TestBridgeMethodPolicyListsExactlyTheBridgeRPCs(t *testing.T) {
	root := finalArchitectureEngineRoot(t)
	proto, err := os.ReadFile(filepath.Join(root, "services/bridge/proto/tetral/bridge/v1/bridge.proto"))
	if err != nil {
		t.Fatal(err)
	}
	policy, err := os.ReadFile(filepath.Join(root, "services/agent-runtime/bridge-method-policy.json"))
	if err != nil {
		t.Fatal(err)
	}
	for _, problem := range bridgeMethodCensusProblems(t, string(proto), policy) {
		t.Error(problem)
	}
}

func bridgeMethodCensusProblems(t *testing.T, proto string, policy []byte) []string {
	t.Helper()
	rpcs := bridgeServiceRPCs(t, proto)
	var rows []bridgeMethodPolicyRow
	if err := json.Unmarshal(policy, &rows); err != nil {
		t.Fatalf("bridge-method-policy.json: %v", err)
	}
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

func TestBridgeMethodCensusNamesTheMethodThatBreaksIt(t *testing.T) {
	root := finalArchitectureEngineRoot(t)
	proto, err := os.ReadFile(filepath.Join(root, "services/bridge/proto/tetral/bridge/v1/bridge.proto"))
	if err != nil {
		t.Fatal(err)
	}
	policy, err := os.ReadFile(filepath.Join(root, "services/agent-runtime/bridge-method-policy.json"))
	if err != nil {
		t.Fatal(err)
	}
	unlisted := strings.Replace(string(proto), "service AgentRuntimeBridgeService {", "service AgentRuntimeBridgeService {\n  rpc UnlistedProbe(LoadContextRequest) returns (LoadContextResponse);", 1)
	for _, tc := range []struct {
		name  string
		proto string
		want  string
	}{
		{name: "an RPC without its row", proto: unlisted, want: "AgentRuntimeBridgeService declares UnlistedProbe, which bridge-method-policy.json does not list"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			problems := bridgeMethodCensusProblems(t, tc.proto, policy)
			if !slices.Equal(problems, []string{tc.want}) {
				t.Fatalf("census problems = %q; want [%q]", problems, tc.want)
			}
		})
	}
}
