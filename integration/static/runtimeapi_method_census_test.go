package static

import (
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/tetral-ai/tetral/services/agent-controller/runtimeapi"
)

const runtimeAPIServicePath = "/tetral.agent_controller.v1.AgentControllerService/"

type runtimeAPIMethodPolicyRow struct {
	Method string `json:"method"`
	Path   string `json:"path"`
	Kind   string `json:"kind"`
}

func TestRuntimeAPIMethodPolicyListsExactlyTheRuntimeAPIRPCs(t *testing.T) {
	root := finalArchitectureEngineRoot(t)
	proto, err := os.ReadFile(filepath.Join(root, "services/agent-controller/proto/tetral/agent_controller/v1/agent_controller.proto"))
	if err != nil {
		t.Fatal(err)
	}
	policy, err := os.ReadFile(filepath.Join(root, "services/agent-runtime/agent-controller-method-policy.json"))
	if err != nil {
		t.Fatal(err)
	}
	for _, problem := range runtimeAPIMethodCensusProblems(t, string(proto), policy) {
		t.Error(problem)
	}
}

func runtimeAPIMethodCensusProblems(t *testing.T, proto string, policy []byte) []string {
	t.Helper()
	rpcs := runtimeAPIServiceRPCs(t, proto)
	var rows []runtimeAPIMethodPolicyRow
	if err := json.Unmarshal(policy, &rows); err != nil {
		t.Fatalf("agent-controller-method-policy.json: %v", err)
	}
	var problems []string
	listed := map[string]bool{}
	for _, row := range rows {
		if listed[row.Method] {
			problems = append(problems, "agent-controller-method-policy.json lists "+row.Method+" twice")
		}
		listed[row.Method] = true
		if !slices.Contains(rpcs, row.Method) {
			problems = append(problems, "agent-controller-method-policy.json lists "+row.Method+", which AgentControllerService does not declare")
		}
		if row.Path != runtimeAPIServicePath+row.Method {
			problems = append(problems, "agent-controller-method-policy.json gives "+row.Method+" the path "+row.Path)
		}
	}
	for _, rpc := range rpcs {
		if !listed[rpc] {
			problems = append(problems, "AgentControllerService declares "+rpc+", which agent-controller-method-policy.json does not list")
		}
	}
	var waits []string
	for _, row := range rows {
		if row.Kind == "no_deadline" {
			waits = append(waits, row.Path)
		}
	}
	slices.Sort(waits)
	if ended := slices.Sorted(slices.Values(runtimeapi.LongWaits)); !slices.Equal(waits, ended) {
		problems = append(problems, "agent-controller-method-policy.json gives no deadline to ["+strings.Join(waits, " ")+"], and the Agent Controller ends at its drain the waits ["+strings.Join(ended, " ")+"]; want the same methods")
	}
	return problems
}

func runtimeAPIServiceRPCs(t *testing.T, proto string) []string {
	t.Helper()
	start := strings.Index(proto, "service AgentControllerService {")
	if start < 0 {
		t.Fatal("agent_controller.proto declares no AgentControllerService")
	}
	body := proto[start:]
	body = body[:strings.Index(body, "\n}")]
	var rpcs []string
	for _, match := range regexp.MustCompile(`(?m)^\s*rpc\s+([A-Za-z0-9]+)\s*\(`).FindAllStringSubmatch(body, -1) {
		rpcs = append(rpcs, match[1])
	}
	if len(rpcs) == 0 {
		t.Fatal("AgentControllerService declares no RPC")
	}
	return rpcs
}

func TestRuntimeAPIMethodCensusNamesTheMethodThatBreaksIt(t *testing.T) {
	root := finalArchitectureEngineRoot(t)
	proto, err := os.ReadFile(filepath.Join(root, "services/agent-controller/proto/tetral/agent_controller/v1/agent_controller.proto"))
	if err != nil {
		t.Fatal(err)
	}
	policy, err := os.ReadFile(filepath.Join(root, "services/agent-runtime/agent-controller-method-policy.json"))
	if err != nil {
		t.Fatal(err)
	}
	unlisted := strings.Replace(string(proto), "service AgentControllerService {", "service AgentControllerService {\n  rpc UnlistedProbe(LoadContextRequest) returns (LoadContextResponse);", 1)
	for _, tc := range []struct {
		name  string
		proto string
		want  string
	}{
		{name: "an RPC without its row", proto: unlisted, want: "AgentControllerService declares UnlistedProbe, which agent-controller-method-policy.json does not list"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			problems := runtimeAPIMethodCensusProblems(t, tc.proto, policy)
			if !slices.Equal(problems, []string{tc.want}) {
				t.Fatalf("census problems = %q; want [%q]", problems, tc.want)
			}
		})
	}
}
