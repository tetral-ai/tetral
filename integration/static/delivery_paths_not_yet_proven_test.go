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

var (
	runtimeCommandHandler = regexp.MustCompile(`(?m)^    async fn ([a-z_]+)\(`)
	runtimeCommandRPC     = regexp.MustCompile(`(?m)^\s*rpc ([A-Za-z]+)\(`)
)

func TestDeliveryPathsNotYetProvenAreTheCommandsTheRuntimeDoesNotServe(t *testing.T) {
	root := finalArchitectureEngineRoot(t)
	read := func(path string) string {
		body, err := os.ReadFile(filepath.Join(root, path)) //nolint:gosec
		if err != nil {
			t.Fatal(err)
		}
		return string(body)
	}
	var rows []struct {
		Command string `json:"command"`
		Path    string `json:"path"`
	}
	if err := json.Unmarshal([]byte(read("services/agent-controller/delivery/paths-not-yet-proven.json")), &rows); err != nil {
		t.Fatal(err)
	}
	var listed []string
	for _, row := range rows {
		if row.Command == "" || row.Path == "" {
			t.Fatalf("a row names no command or no path: %+v", row)
		}
		listed = append(listed, row.Command)
	}
	slices.Sort(listed)

	var rpcs []string
	for _, match := range runtimeCommandRPC.FindAllStringSubmatch(read("services/agent-runtime/proto/tetral/agent_runtime/v1/agent_runtime.proto"), -1) {
		rpcs = append(rpcs, match[1])
	}
	handlers := read("services/agent-runtime/crates/server/src/handlers.rs")
	starts := runtimeCommandHandler.FindAllStringSubmatchIndex(handlers, -1)
	var unserved []string
	served := 0
	for index, start := range starts {
		end := len(handlers)
		if index+1 < len(starts) {
			end = starts[index+1][0]
		}
		name := handlers[start[2]:start[3]]
		command := ""
		for _, part := range strings.Split(name, "_") {
			command += strings.ToUpper(part[:1]) + part[1:]
		}
		if !slices.Contains(rpcs, command) {
			continue
		}
		if strings.Contains(handlers[start[0]:end], "Status::unimplemented(") {
			unserved = append(unserved, command)
		} else {
			served++
		}
	}
	slices.Sort(unserved)
	if len(unserved)+served != len(rpcs) {
		t.Fatalf("found %d handlers for %d Runtime commands", len(unserved)+served, len(rpcs))
	}
	if !slices.Equal(listed, unserved) {
		t.Fatalf("paths not yet proven = %v; the Runtime does not serve %v", listed, unserved)
	}
}
