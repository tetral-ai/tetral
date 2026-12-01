package testinfra

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/release"
)

func TestRuntimeProgramIsBuiltOnceBeforeTheTestsThatDeclareIt(t *testing.T) {
	declaring := []Selection{
		{Group: "go", Packages: []string{"example.com/first"}, Dependencies: []string{"docker", runtimeProgramDependency}},
		{Group: "go", Packages: []string{"example.com/second"}, Dependencies: []string{runtimeProgramDependency}},
		{Group: "go", Packages: []string{"example.com/probing"}, Dependencies: []string{transportProbeDependency}},
		{Group: "go", Packages: []string{"example.com/third"}},
	}
	for _, tc := range []struct {
		name       string
		selections []Selection
		builds     int
	}{
		{name: "a plan whose tests declare the program holds one build", selections: declaring, builds: 1},
		{name: "a plan whose tests declare the probe alone holds one build", selections: declaring[2:], builds: 1},
		{name: "a plan whose tests declare no program holds none", selections: declaring[3:], builds: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plan := Plan{Profile: ProfileFull, Selections: tc.selections, Dependencies: selectedDependencies(tc.selections)}
			planned := countOf(plan.Dependencies, runtimeProgramDependency) + countOf(plan.Dependencies, transportProbeDependency)
			if (planned > 0) != (tc.builds == 1) {
				t.Fatalf("plan dependencies %v hold the program = %t; want %t", plan.Dependencies, planned > 0, tc.builds == 1)
			}
			builds := 0
			starters := dependencyStarters{
				docker: func(context.Context) error { return nil },
				program: func(_ context.Context, m *dependencyManager) error {
					builds++
					m.environment = append(m.environment, EnvTestRuntimeProgram+"=/built/"+runtimeProgramName)
					m.evidence = append(m.evidence, DependencyEvidence{Name: runtimeProgramDependency, Source: "runner-build"})
					return nil
				},
			}
			manager, err := startDependenciesWith(t.Context(), plan.Dependencies, nil, starters)
			if err != nil {
				t.Fatal(err)
			}
			if builds != tc.builds {
				t.Fatalf("dependency startup built the Runtime program %d times; want %d", builds, tc.builds)
			}
			exported := slices.Contains(manager.environment, EnvTestRuntimeProgram+"=/built/"+runtimeProgramName)
			if exported != (tc.builds == 1) {
				t.Fatalf("test environment %v exports the program = %t; want %t", manager.environment, exported, tc.builds == 1)
			}
			for _, selection := range plan.Selections {
				commands, err := commandsForSelection(plan, selection, "", t.TempDir(), DependencyAuditChanged)
				if err != nil {
					t.Fatal(err)
				}
				for _, command := range commands {
					if slices.Contains(command.Arguments, "cargo") || !slices.ContainsFunc(command.Arguments, func(argument string) bool { return strings.HasPrefix(argument, "-timeout=") }) {
						t.Fatalf("go test command %v builds the program or runs without its time limit", command.Arguments)
					}
				}
			}
		})
	}
}

func TestRuntimeProgramBuildRunsTheLockedReleaseBuildInTheImagesRustImage(t *testing.T) {
	root := repositoryRootForTest(t)
	build, err := newRuntimeProgramBuild(root)
	if err != nil {
		t.Fatal(err)
	}
	dockerfile, err := os.ReadFile(filepath.Join(root, "services", "agent-runtime", "Dockerfile"))
	if err != nil {
		t.Fatal(err)
	}
	inventory, err := release.LoadBaseInventory()
	if err != nil {
		t.Fatal(err)
	}
	var fromLine string
	for line := range strings.Lines(string(dockerfile)) {
		if strings.HasPrefix(line, "FROM ") && strings.HasSuffix(strings.TrimSpace(line), " AS build") {
			fromLine = strings.TrimSpace(line)
		}
	}
	if fromLine != "FROM "+build.image+" AS build" {
		t.Fatalf("program build image %q is not the Dockerfile's build stage %q", build.image, fromLine)
	}
	if !slices.ContainsFunc(inventory.Entries, func(entry release.BaseInventoryEntry) bool { return entry.Reference == build.image }) {
		t.Fatalf("program build image %q is absent from the base inventory", build.image)
	}
	command := strings.Join(build.command(), " ")
	for _, want := range []string{
		"--user " + strconv.Itoa(os.Getuid()) + ":" + strconv.Itoa(os.Getgid()),
		"--env RUSTUP_TOOLCHAIN=1.100.0",
		"--workdir " + filepath.Join(root, "services", "agent-runtime"),
		build.image + " cargo build --locked --release --bin tetral-agent-runtime --bin transport-probe",
	} {
		if !strings.Contains(command, want) {
			t.Fatalf("program build command %q lacks %q", command, want)
		}
	}
	if want := filepath.Join(root, "services", "agent-runtime", "target", "release", "tetral-agent-runtime"); build.program() != want {
		t.Fatalf("program path = %q; want %q", build.program(), want)
	}
}

func TestRuntimeProgramFromTheRunnerEndsWithTheFailureOfItsConfiguration(t *testing.T) {
	program := os.Getenv(EnvTestRuntimeProgram)
	if program == "" {
		t.Skip("requires the runner-built Runtime program")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	command := exec.CommandContext(ctx, program)
	command.Env = []string{}
	var stderr strings.Builder
	command.Stderr = &stderr
	err := command.Run()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 1 {
		t.Fatalf("Runtime program %s ended with %v; want the status 1, stderr %q", program, err, stderr.String())
	}
	var last map[string]any
	for line := range strings.Lines(stderr.String()) {
		if strings.HasPrefix(line, "{") {
			last = nil
			if err := json.Unmarshal([]byte(line), &last); err != nil {
				t.Fatalf("record %q does not parse: %v", line, err)
			}
		}
	}
	if last["event"] != "workload.command_failed" || last["error.code"] != "configuration" {
		t.Fatalf("last record = %v; want workload.command_failed with the error.code of the configuration phase", last)
	}
}

func TestRuntimeProgramFromTheRunnerWritesItsConfiguredIdentityAndEndsABadDiagnosticSettingAsAConfigurationFailureWithoutItsValue(t *testing.T) {
	program := os.Getenv(EnvTestRuntimeProgram)
	if program == "" {
		t.Skip("requires the runner-built Runtime program")
	}
	const badLevel = "loud-level-marker"
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	command := exec.CommandContext(ctx, program)
	command.Env = []string{"TETRAL_SERVICE_VERSION=1.2.3", "TETRAL_DEPLOYMENT_ENVIRONMENT=staging", "TETRAL_LOG_LEVEL=" + badLevel}
	var stdout, stderr strings.Builder
	command.Stdout = &stdout
	command.Stderr = &stderr
	err := command.Run()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 1 {
		t.Fatalf("Runtime program %s ended with %v; want the status 1, stderr %q", program, err, stderr.String())
	}
	var records []map[string]any
	for line := range strings.Lines(stderr.String()) {
		var record map[string]any
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			continue
		}
		for _, identity := range []string{"time", "service.instance.id", "process.pid"} {
			delete(record, identity)
		}
		for _, timing := range []string{"config_ms", "dependencies_ms", "ready_ms"} {
			if value, ok := record[timing].(float64); ok {
				record[timing] = value >= 0
			}
		}
		records = append(records, record)
	}
	identity := func(event string, fields map[string]any) map[string]any {
		record := map[string]any{"event": event, "msg": event, "log.type": "app", "service.name": "agent-runtime", "deployment.environment": "staging", "service.version": "1.2.3"}
		for name, value := range fields {
			record[name] = value
		}
		return record
	}
	const problem = "TETRAL_LOG_LEVEL is invalid"
	want := []map[string]any{
		identity("cold_start.phase_started", map[string]any{"level": "INFO", "cold_start.kind": "service", "cold_start.phase": "config", "operation": "cold_start"}),
		identity("startup_failed", map[string]any{"level": "ERROR", "component": "agent-runtime", "event.kind": "startup_failed", "kind": "config_error", "message": problem, "operation": "startup",
			"startup.cause_category": "configuration", "startup.config_problem": problem, "error.class": "config_error", "error.code": "config_error", "error.message_safe": "configuration invalid", "error.message": problem}),
		identity("cold_start.completed", map[string]any{"level": "INFO", "cold_start.kind": "service", "cold_start.start_kind": "new", "outcome": "config_error", "config_ms": true, "dependencies_ms": true, "ready_ms": true, "operation": "cold_start"}),
		identity("workload.command_failed", map[string]any{"level": "ERROR", "event.kind": "workload.command_failed", "operation": "workload.lifecycle", "component": "workload", "phase": "configuration",
			"error.class": "process_error", "error.code": "configuration", "error.message_safe": "workload command failed", "error.message": problem}),
	}
	written := strings.Contains(stderr.String(), badLevel) || strings.Contains(stdout.String(), badLevel)
	if !reflect.DeepEqual(records, want) || written {
		t.Fatalf("records = %v, the setting's value written: %t; want %v and the value written nowhere", records, written, want)
	}
}

func countOf(values []string, value string) int {
	count := 0
	for _, candidate := range values {
		if candidate == value {
			count++
		}
	}
	return count
}

func TestEngineProgramsAreBuiltOnceAfterTheRuntimeProgramForTheTestsThatDeclareThem(t *testing.T) {
	for _, tc := range []struct {
		name         string
		dependencies []string
		want         []string
	}{
		{name: "the chain and the probe", dependencies: []string{engineProgramsDependency, transportProbeDependency, engineProgramsDependency}, want: []string{"program", "engine"}},
		{name: "the probe alone", dependencies: []string{transportProbeDependency}, want: []string{"program"}},
		{name: "nothing built", dependencies: []string{"docker"}, want: nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var built []string
			starters := dependencyStarters{
				docker:  func(context.Context) error { return nil },
				program: func(context.Context, *dependencyManager) error { built = append(built, "program"); return nil },
				engine: func(_ context.Context, m *dependencyManager) error {
					built = append(built, "engine")
					m.environment = append(m.environment, EnvTestEngineBin+"=/built")
					return nil
				},
			}
			manager, err := startDependenciesWith(t.Context(), tc.dependencies, nil, starters)
			if err != nil {
				t.Fatal(err)
			}
			exported := slices.Contains(manager.environment, EnvTestEngineBin+"=/built")
			if !slices.Equal(built, tc.want) || exported != slices.Contains(tc.want, "engine") {
				t.Fatalf("builds %v, the programs' directory exported %t; want %v", built, exported, tc.want)
			}
		})
	}
}
