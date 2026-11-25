package testinfra

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	"github.com/tetral-ai/tetral/internal/testinfra/ciflow"
)

func TestGoCommandsApplyIntegrationPackageWatchdog(t *testing.T) {
	// Force tool lookup to fail after the native worker constructs its command;
	// this command-contract test must not execute the selected compositions.
	t.Setenv("PATH", t.TempDir())
	tests := []struct {
		name    string
		profile Profile
		shards  int
		pkg     string
		timeout string
	}{
		{name: "full integration", profile: ProfileFull, pkg: "github.com/tetral-ai/tetral/integration", timeout: "-timeout=80m"},
		{name: "affected integration", profile: ProfileAffected, pkg: "github.com/tetral-ai/tetral/integration", timeout: "-timeout=80m"},
		{name: "integration slice of a shard", profile: ProfileFull, shards: 5, pkg: "github.com/tetral-ai/tetral/integration", timeout: "-timeout=35m"},
		{name: "other package of a shard", profile: ProfileFull, shards: 5, pkg: "github.com/tetral-ai/tetral/services/bridge", timeout: "-timeout=20m"},
		{name: "unrelated package", profile: ProfileFull, pkg: "github.com/tetral-ai/tetral/services/bridge", timeout: "-timeout=20m"},
		{name: "integration subpackage", profile: ProfileFull, pkg: "github.com/tetral-ai/tetral/integration/static", timeout: "-timeout=20m"},
		{name: "fast integration", profile: ProfileFast, pkg: "github.com/tetral-ai/tetral/integration"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			selection := Selection{Group: "go", Packages: []string{test.pkg}, Tests: []string{"TestSelected"}}
			want := []string{"go", "test", "-json", "-count=1"}
			if test.timeout != "" {
				want = append(want, "-race", test.timeout)
			}
			plan := Plan{Profile: test.profile}
			if test.shards > 0 {
				plan.GoSelection = &GoShardIdentity{ShardCount: test.shards}
			}
			serial, err := commandsForSelection(plan, selection, t.TempDir(), t.TempDir(), DependencyAuditChanged)
			if err != nil || len(serial) != 1 {
				t.Fatalf("serial commands = %v/%v; want one command", serial, err)
			}
			if !slices.Equal(serial[0].Arguments, append(slices.Clone(want), test.pkg)) {
				t.Fatalf("serial command = %v; want %v", serial[0].Arguments, append(slices.Clone(want), test.pkg))
			}
			worker, err := executeGoSelections(context.Background(), plan, []Selection{selection}, RunOptions{
				Root: t.TempDir(), OutputDir: t.TempDir(), MaxWorkers: 1,
			}, &dependencyManager{})
			if err == nil || len(worker) != 1 || worker[0].Status != "apparatus-failed" {
				t.Fatalf("worker result = %v/%v; want tool lookup failure", worker, err)
			}
			want = append(want, "-run", "^(?:TestSelected)$", test.pkg)
			if !slices.Equal(worker[0].Command, want) {
				t.Fatalf("worker command = %v; want %v", worker[0].Command, want)
			}
		})
	}

	t.Run("serial multiple packages", func(t *testing.T) {
		packages := []string{"github.com/tetral-ai/tetral/services/bridge", "github.com/tetral-ai/tetral/integration"}
		commands, err := commandsForSelection(Plan{Profile: ProfileFull}, Selection{Group: "go", Packages: packages}, t.TempDir(), t.TempDir(), DependencyAuditChanged)
		if err != nil || len(commands) != 1 {
			t.Fatalf("serial commands = %v/%v; want one command", commands, err)
		}
		want := append([]string{"go", "test", "-json", "-count=1", "-race", "-timeout=80m"}, packages...)
		if !slices.Equal(commands[0].Arguments, want) {
			t.Fatalf("serial multi-package command = %v; want %v", commands[0].Arguments, want)
		}
	})
}

func TestWholeIntegrationPackageRaceBudgetIsTwiceItsMeasuredTime(t *testing.T) {
	commands, err := commandsForSelection(Plan{Profile: ProfileFull}, Selection{Group: "go", Packages: []string{"github.com/tetral-ai/tetral/integration"}}, t.TempDir(), t.TempDir(), DependencyAuditChanged)
	if err != nil || len(commands) != 1 {
		t.Fatalf("commands = %v/%v; want one command", commands, err)
	}
	budget := goTestBudget(t, commands[0].Arguments)
	if measured := integrationRaceTotal(t); budget < 2*measured {
		t.Fatalf("the whole integration package's Race budget %s does not leave twofold headroom over its measured Race time %s", budget, measured)
	}
}

func goTestBudget(t *testing.T, arguments []string) time.Duration {
	t.Helper()
	var budget time.Duration
	for _, argument := range arguments {
		value, ok := strings.CutPrefix(argument, "-timeout=")
		if !ok {
			continue
		}
		if budget != 0 {
			t.Fatalf("Go command %v names more than one timeout", arguments)
		}
		parsed, err := time.ParseDuration(value)
		if err != nil || parsed <= 0 {
			t.Fatalf("Go timeout %q is malformed: %v", value, err)
		}
		budget = parsed
	}
	if budget == 0 {
		t.Fatalf("Go command %v has no whole-package budget", arguments)
	}
	return budget
}

func integrationRaceTotal(t *testing.T) time.Duration {
	t.Helper()
	weights, err := loadGoShardWeights()
	if err != nil {
		t.Fatal(err)
	}
	measured := time.Duration(weights.Packages["github.com/tetral-ai/tetral/integration"].ElapsedMS) * time.Millisecond
	if measured == 0 {
		t.Fatal("the shard weights hold no Race time of the integration package")
	}
	return measured
}

func TestCoverageInstallsCrossLanguageDependenciesBeforeGoTests(t *testing.T) {
	commands, err := commandsForSelection(
		Plan{},
		Selection{Group: "coverage"},
		t.TempDir(),
		t.TempDir(),
		DependencyAuditChanged,
	)
	if err != nil {
		t.Fatal(err)
	}
	if len(commands) < 3 {
		t.Fatalf("coverage commands = %v; want dependency setup before tests", commands)
	}
	wantInstall := []string{"bun", "install", "--frozen-lockfile"}
	if commands[0].WorkingDir != "services/agent-runtime" || !slices.Equal(commands[0].Arguments, wantInstall) {
		t.Fatalf("first coverage command = %v in %q; want Runtime dependency install", commands[0].Arguments, commands[0].WorkingDir)
	}
	if commands[1].WorkingDir != "services/gateway" || !slices.Equal(commands[1].Arguments, wantInstall) {
		t.Fatalf("second coverage command = %v in %q; want Gateway dependency install", commands[1].Arguments, commands[1].WorkingDir)
	}
	if !slices.Equal(commands[2].Arguments[:2], []string{"go", "test"}) {
		t.Fatalf("third coverage command = %v; want Go tests after dependency setup", commands[2].Arguments)
	}

	// Coverage times are not in the repository, so this checks the package's
	// summed Race time from the shard weights: lower than a coverage run, and
	// growing with the package.
	budget := goTestBudget(t, commands[2].Arguments)
	if measured := integrationRaceTotal(t); budget < 2*measured {
		t.Fatalf("coverage Go budget %s does not leave twofold headroom over the integration package's Race time %s", budget, measured)
	}

	// The job must outlast the Go budget so a stuck package reports through
	// go test's watchdog, with time left for dependency setup, compilation and
	// the Bun coverage commands that share the job.
	workflow, err := parseYAMLFile(filepath.Join(testRepositoryRoot(t), ".github", "workflows", "scheduled-verification.yml"))
	if err != nil {
		t.Fatal(err)
	}
	minutes, err := strconv.Atoi(scalar(mappingValue(mappingValue(mappingValue(workflow.Content[0], "jobs"), "coverage"), "timeout-minutes")))
	if err != nil {
		t.Fatalf("scheduled coverage job has no numeric timeout-minutes: %v", err)
	}
	if jobLimit := time.Duration(minutes) * time.Minute; jobLimit < budget+15*time.Minute {
		t.Fatalf("scheduled coverage job limit %s leaves less than 15 minutes around the Go budget %s", jobLimit, budget)
	}
}

func TestSecuritySelectionAppliesDependencyAuditPolicy(t *testing.T) {
	tests := []struct {
		name      string
		mode      DependencyAuditMode
		paths     []string
		wantAudit bool
	}{
		{name: "changed unrelated", mode: DependencyAuditChanged, paths: []string{"services/bridge/runtime_delivery.go"}},
		{name: "changed package manifest", mode: DependencyAuditChanged, paths: []string{"services/gateway/package.json"}, wantAudit: true},
		{name: "changed lockfile", mode: DependencyAuditChanged, paths: []string{"services/agent-runtime/bun.lock"}, wantAudit: true},
		{name: "changed audit runner", mode: DependencyAuditChanged, paths: []string{"scripts/run-bun-audit.sh"}, wantAudit: true},
		{name: "changed audit plumbing", mode: DependencyAuditChanged, paths: []string{"internal/testinfra/runner.go"}, wantAudit: true},
		{name: "always", mode: DependencyAuditAlways, wantAudit: true},
		{name: "never", mode: DependencyAuditNever, paths: []string{"services/gateway/package.json"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			plan := Plan{Revision: Revision{ChangedPaths: test.paths}}
			commands, err := commandsForSelection(plan, Selection{Group: "security"}, t.TempDir(), t.TempDir(), test.mode)
			if err != nil {
				t.Fatal(err)
			}
			var audits [][]string
			staticChecks := 0
			runtimeInstalls := 0
			gatewayInstalls := 0
			for _, command := range commands {
				if len(command.Arguments) > 0 && command.Arguments[0] == "./scripts/run-bun-audit.sh" {
					audits = append(audits, command.Arguments[1:])
				}
				if slices.Equal(command.Arguments, []string{"bun", "install", "--frozen-lockfile"}) {
					switch command.WorkingDir {
					case "services/agent-runtime":
						runtimeInstalls++
					case "services/gateway":
						gatewayInstalls++
					}
				}
				if slices.Equal(command.Arguments[:min(3, len(command.Arguments))], []string{"go", "test", "./integration/static"}) {
					staticChecks++
				}
			}
			// One audit names both packages, so one package's findings cannot
			// stop the other package's audit.
			var wantAudits [][]string
			wantGatewayInstalls := 0
			if test.wantAudit {
				wantAudits = [][]string{{"services/agent-runtime", "services/gateway"}}
				wantGatewayInstalls = 1
			}
			if !slices.EqualFunc(audits, wantAudits, slices.Equal[[]string]) {
				t.Fatalf("online audits = %v; want %v", audits, wantAudits)
			}
			if runtimeInstalls != 1 {
				t.Fatalf("Runtime installs = %d; want 1 for deterministic boundary checks", runtimeInstalls)
			}
			if gatewayInstalls != wantGatewayInstalls {
				t.Fatalf("Gateway installs = %d; want %d", gatewayInstalls, wantGatewayInstalls)
			}
			if staticChecks != 1 {
				t.Fatalf("static security checks = %d; want 1", staticChecks)
			}
		})
	}
}

func TestDependencyAuditModeRejectsUnknownPolicy(t *testing.T) {
	if _, err := ParseDependencyAuditMode("sometimes"); err == nil {
		t.Fatal("unknown dependency audit policy was accepted")
	}
}

func TestRunnerAnchorsRelativeEvidencePathsAtRepositoryRoot(t *testing.T) {
	root := t.TempDir()
	result, err := Execute(context.Background(), Plan{}, RunOptions{Root: root, OutputDir: ".test-results/example"})
	if err != nil || result.Status != "pass" {
		t.Fatalf("empty evidence run = %s/%v", result.Status, err)
	}
	if _, err := os.Stat(filepath.Join(root, ".test-results", "example", "result.json")); err != nil {
		t.Fatalf("relative evidence output was not rooted at the repository: %v", err)
	}
	if body, err := os.ReadFile(filepath.Join(root, ".test-results", "example", resourceRecordFile)); err != nil || bytes.Count(body, []byte("\n")) < 2 {
		t.Fatalf("resource record = %q, %v; want a first and a last sample", body, err)
	}
}

func TestResourceRecordSamplesMemoryLoadAndContainers(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	r, err := NewDockerResources(ctx, t, "resource-record")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = r.Close(context.Background()) })
	c, err := r.Run(ctx, ContainerSpec{Image: postgresImage, Entrypoint: "sh", Command: []string{"-c", "sleep 300"}})
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), resourceRecordFile)
	stop := recordResources(path, 20*time.Millisecond)
	for body, _ := os.ReadFile(path); bytes.Count(body, []byte("\n")) < 2; body, _ = os.ReadFile(path) {
		if ctx.Err() != nil {
			t.Fatalf("the record holds %q; want two samples before its stop", body)
		}
		time.Sleep(20 * time.Millisecond)
	}
	stop()
	body, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(body)), "\n")
	var previous time.Time
	sawContainer := false
	for _, line := range lines {
		var sample resourceSample
		if err := json.Unmarshal([]byte(line), &sample); err != nil {
			t.Fatalf("sample %q: %v", line, err)
		}
		// A docker stats call that outlives its deadline on a loaded host is
		// recorded in the sample; the /proc reads have no deadline.
		hostErrors := slices.DeleteFunc(slices.Clone(sample.Errors), func(e string) bool { return strings.HasPrefix(e, "docker stats: ") })
		if !sample.At.After(previous) || sample.MemAvailableBytes <= 0 || sample.MemAvailableBytes > sample.MemTotalBytes || sample.Load1 < 0 || len(hostErrors) != 0 {
			t.Fatalf("sample %+v after %s; want a later time, available memory within the total, a load and no error reading them", sample, previous)
		}
		previous = sample.At
		sawContainer = sawContainer || strings.Contains(sample.ContainerMemory[c.Name], " / ")
	}
	if len(lines) < 3 || !sawContainer {
		t.Fatalf("%d samples, container %s recorded %v; want several, with its memory", len(lines), c.Name, sawContainer)
	}
}

func TestStepWithoutStructuredArtifactUsesVisibleDiagnosticName(t *testing.T) {
	output := t.TempDir()
	manager := &dependencyManager{environment: os.Environ()}
	step, err := runStep(context.Background(), t.TempDir(), "protocol", commandSpec{Arguments: []string{"go", "version"}}, manager, output)
	if err != nil || step.Status != "pass" {
		t.Fatalf("diagnostic step = %s/%v", step.Status, err)
	}
	entries, err := os.ReadDir(output)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || strings.HasPrefix(entries[0].Name(), ".") || !strings.HasSuffix(entries[0].Name(), ".log") {
		t.Fatalf("diagnostic files = %v; want one visible log", entries)
	}
}

func TestFailedStepPrintsDiagnosticExcerpt(t *testing.T) {
	goReport := strings.Join([]string{
		`{"Action":"run","Package":"example/pkg","Test":"TestPassing"}`,
		`{"Action":"output","Package":"example/pkg","Test":"TestPassing","Output":"    passing_test.go:3: passing noise\n"}`,
		`{"Action":"pass","Package":"example/pkg","Test":"TestPassing"}`,
		`{"Action":"run","Package":"example/pkg","Test":"TestBroken"}`,
		`{"Action":"output","Package":"example/pkg","Test":"TestBroken","Output":"    broken_test.go:9: deadline: context canceled\n"}`,
		`{"Action":"output","Package":"example/pkg","Test":"TestBroken","Output":"--- FAIL: TestBroken (0.08s)\n"}`,
		`{"Action":"fail","Package":"example/pkg","Test":"TestBroken"}`,
		`{"Action":"output","Package":"example/pkg","Output":"FAIL\texample/pkg\t0.1s\n"}`,
		`{"Action":"fail","Package":"example/pkg"}`,
	}, "\n")
	skipReport := strings.Join([]string{
		`{"Action":"run","Package":"example/pkg","Test":"TestNeedsFixture"}`,
		`{"Action":"output","Package":"example/pkg","Test":"TestNeedsFixture","Output":"    fixture_test.go:3: NATS fixture is not provisioned\n"}`,
		`{"Action":"output","Package":"example/pkg","Test":"TestNeedsFixture","Output":"--- SKIP: TestNeedsFixture (0.00s)\n"}`,
		`{"Action":"skip","Package":"example/pkg","Test":"TestNeedsFixture"}`,
		`{"Action":"run","Package":"example/pkg","Test":"TestPassing"}`,
		`{"Action":"output","Package":"example/pkg","Test":"TestPassing","Output":"    passing_test.go:3: passing noise\n"}`,
		`{"Action":"pass","Package":"example/pkg","Test":"TestPassing"}`,
		`{"Action":"pass","Package":"example/pkg"}`,
	}, "\n")
	longLine := "advisory 100 " + strings.Repeat("x", 987)
	var longLog strings.Builder
	for line := 1; line < 100; line++ {
		fmt.Fprintf(&longLog, "advisory %03d\n", line)
	}
	longLog.WriteString(longLine + "\n")
	// printf spells the command's own summary entry, so the command line in
	// the excerpt header does not contain it.
	const commandWrite = "step command wrote the summary"
	for _, tc := range []struct {
		name, kind, diagnostic string
		rejectSkip             bool
		want, absent           []string
		cause                  string
	}{
		{
			name: "go test JSON", kind: "go-json", diagnostic: goReport,
			want:   []string{"    broken_test.go:9: deadline: context canceled", "--- FAIL: TestBroken (0.08s)", "FAIL\texample/pkg\t0.1s"},
			absent: []string{"passing noise", `"Action"`},
			cause:  "`TestBroken`",
		},
		{
			name: "bun test", diagnostic: "bun test v1.3.14\n\ngateway.test.ts:\n(pass) gateway > accepts a stream [3.00ms]\n(fail) gateway > routes a stream [12.00ms]\n\n 1 pass\n 1 fail\n",
			want:  []string{"(fail) gateway > routes a stream [12.00ms]"},
			cause: "`gateway > routes a stream`",
		},
		{
			name: "rejected Go test skip", kind: "go-json", diagnostic: skipReport, rejectSkip: true,
			want:   []string{"    fixture_test.go:3: NATS fixture is not provisioned", "--- SKIP: TestNeedsFixture (0.00s)"},
			absent: []string{"passing noise"},
		},
		{
			name: "plain log beyond the caps", diagnostic: longLog.String(),
			want:   []string{"advisory 001", "advisory 020", "... 20 lines omitted ...", "advisory 041", longLine[:300] + " ..."},
			absent: []string{"advisory 021", "advisory 040", longLine[:301]},
		},
		{
			name: "carriage return, control characters and a legacy command", diagnostic: "advisory text\r::warning::forged annotation\nbell\a nul\x00 kept\ttab\nregistry says ##[error]forged\n",
			want:   []string{"::warning::forged annotation", "bell nul kept\ttab", "registry says # #[error]forged"},
			absent: []string{"\r", "\a", "\x00", "##["},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			directory := t.TempDir()
			fixture := filepath.Join(directory, "diagnostic")
			writeTestFile(t, directory, "diagnostic", tc.diagnostic)
			summary := filepath.Join(directory, "summary.md")
			t.Setenv("GITHUB_STEP_SUMMARY", summary)
			stdout, err := os.Create(filepath.Join(directory, "stdout"))
			if err != nil {
				t.Fatal(err)
			}
			saved := os.Stdout
			os.Stdout = stdout
			t.Cleanup(func() { os.Stdout = saved })
			spec := commandSpec{
				Arguments:  []string{"sh", "-c", `cat "$0"; if [ -n "${GITHUB_STEP_SUMMARY:-}" ]; then printf 'step %s wrote the summary\n' command >> "$GITHUB_STEP_SUMMARY"; fi; exit 1`, fixture},
				Kind:       tc.kind,
				RejectSkip: tc.rejectSkip,
			}
			if tc.kind != "" {
				spec.Artifact = "go.jsonl"
			}
			if _, err := runStep(context.Background(), directory, "go", spec, &dependencyManager{environment: os.Environ()}, t.TempDir()); err == nil {
				t.Fatal("failing step passed")
			}
			for name, path := range map[string]string{"job log": stdout.Name(), "job summary": summary} {
				body, err := os.ReadFile(path)
				if err != nil {
					t.Fatal(err)
				}
				for _, line := range tc.want {
					if !strings.Contains(string(body), line) {
						t.Errorf("%s lacks %q:\n%s", name, line, body)
					}
				}
				for _, line := range append(tc.absent, commandWrite) {
					if strings.Contains(string(body), line) {
						t.Errorf("%s contains %q:\n%s", name, line, body)
					}
				}
			}
			// The runner reads a bare carriage return as a line end, so every
			// line after the two header lines must carry the excerpt prefix.
			log, err := os.ReadFile(stdout.Name())
			if err != nil {
				t.Fatal(err)
			}
			printed := strings.Split(strings.TrimSuffix(strings.ReplaceAll(string(log), "\r", "\n"), "\n"), "\n")
			for _, line := range printed[min(2, len(printed)):] {
				if !strings.HasPrefix(line, "  | ") {
					t.Errorf("job log line %q lacks the excerpt prefix", line)
				}
			}
			if tc.cause != "" {
				// GitHub writes each line of the job log behind a timestamp.
				jobLog := "2026-11-16T06:41:12.0000000Z " + strings.Join(printed, "\n2026-11-16T06:41:12.0000000Z ")
				if cause := ciflow.JobCause(jobLog); cause != tc.cause {
					t.Errorf("the job log's cause = %s; want %s", cause, tc.cause)
				}
			}
		})
	}
}

// Whatever kind of step the run's limit or a signal ends, its failure is what
// ended it, not the result file the killed command never wrote.
func TestAStepEndedByTheRunSaysWhatEndedIt(t *testing.T) {
	limit := errors.New("stopped by the run's limit of 200ms")
	ends := []struct {
		name string
		end  func(t *testing.T) (context.Context, context.CancelFunc)
		want string
	}{
		{name: "a signal", end: func(t *testing.T) (context.Context, context.CancelFunc) {
			ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
			timer := time.AfterFunc(200*time.Millisecond, func() {
				if err := syscall.Kill(os.Getpid(), syscall.SIGINT); err != nil {
					t.Error(err)
				}
			})
			return ctx, func() { timer.Stop(); stop() }
		}, want: "interrupt signal received"},
		{name: "the run's limit", end: func(*testing.T) (context.Context, context.CancelFunc) {
			return context.WithTimeoutCause(context.Background(), 200*time.Millisecond, limit)
		}, want: limit.Error()},
	}
	// The kinds of step the runner runs: a command judged by its exit, a Go
	// suite judged by its JSON events, a Bun suite judged by its JUnit file,
	// and the start of the run's dependencies.
	steps := []struct {
		name string
		run  func(ctx context.Context, t *testing.T) (string, error)
	}{
		{name: "command", run: func(ctx context.Context, t *testing.T) (string, error) {
			return endedStep(ctx, t, commandSpec{Arguments: []string{"sleep", "30"}})
		}},
		{name: "Go suite", run: func(ctx context.Context, t *testing.T) (string, error) {
			return endedStep(ctx, t, commandSpec{Arguments: []string{"sleep", "30"}, Artifact: "go.jsonl", Kind: "go-json", RejectSkip: true, ExpectedPackages: []string{"example.com/ended"}})
		}},
		{name: "Bun suite", run: func(ctx context.Context, t *testing.T) (string, error) {
			return endedStep(ctx, t, commandSpec{Arguments: []string{"sleep", "30"}, Artifact: "gateway-junit.xml", Kind: "junit", RejectSkip: true, ExpectedFiles: []string{"packages/ended.test.ts"}})
		}},
		{name: "dependency start", run: func(ctx context.Context, t *testing.T) (string, error) {
			_, err := startDependenciesWith(ctx, []string{"nats"}, os.Environ(), dependencyStarters{nats: func(ctx context.Context, _ *dependencyManager) error {
				<-ctx.Done()
				return ctx.Err()
			}})
			if err == nil {
				return "", nil
			}
			return err.Error(), err
		}},
		{name: "planning", run: func(ctx context.Context, t *testing.T) (string, error) {
			// A go list that stalls, as on a module download with no network.
			stub := t.TempDir()
			if err := os.WriteFile(filepath.Join(stub, "go"), []byte("#!/bin/sh\nexec sleep 30\n"), 0o755); err != nil { //nolint:gosec // The stub must be executable.
				t.Fatal(err)
			}
			t.Setenv("PATH", stub+string(os.PathListSeparator)+os.Getenv("PATH"))
			root, err := filepath.Abs(testRepositoryRoot(t))
			if err != nil {
				t.Fatal(err)
			}
			// A listing an earlier test kept would spare the plan its go list.
			goPackageListings.Lock()
			delete(goPackageListings.byRoot, root)
			goPackageListings.Unlock()
			started := time.Now()
			_, err = BuildPlan(ctx, root, ProfileFast, "")
			if err == nil {
				t.Fatal("planning with a stalled go list succeeded")
			}
			output := t.TempDir()
			result, err := PlanFailed(ctx, ProfileFast, RunOptions{Root: root, OutputDir: output}, started, err)
			var written Result
			if body, readErr := os.ReadFile(filepath.Join(output, "result.json")); readErr != nil || json.Unmarshal(body, &written) != nil || !reflect.DeepEqual(written.Steps, result.Steps) {
				t.Errorf("result.json does not hold the stopped plan step: %v", readErr)
			}
			if result.Status != "fail" {
				t.Errorf("result status = %s; want fail", result.Status)
			}
			return result.Steps[0].FirstFailure, err
		}},
	}
	for _, end := range ends {
		for _, step := range steps {
			t.Run(end.name+"/"+step.name, func(t *testing.T) {
				ctx, cancel := end.end(t)
				defer cancel()
				started := time.Now()
				firstFailure, err := step.run(ctx, t)
				if elapsed := time.Since(started); elapsed > 10*time.Second || err == nil || !strings.Contains(firstFailure, end.want) || !strings.Contains(err.Error(), end.want) {
					t.Fatalf("after %s: first failure %q, error %v; want both to name %q", elapsed, firstFailure, err, end.want)
				}
			})
		}
	}
}

func TestFailedPlanReportsTheFailedCommandsOwnError(t *testing.T) {
	const cause = "go: example.com/m@v1.0.0: reading https://proxy.golang.org/example.com/m/@v/v1.0.0.zip: unexpected EOF"
	stub := t.TempDir()
	if err := os.WriteFile(filepath.Join(stub, "go"), []byte("#!/bin/sh\necho '"+cause+"' >&2\nexit 1\n"), 0o755); err != nil { //nolint:gosec // The stub must be executable.
		t.Fatal(err)
	}
	t.Setenv("PATH", stub+string(os.PathListSeparator)+os.Getenv("PATH"))
	root, err := filepath.Abs(testRepositoryRoot(t))
	if err != nil {
		t.Fatal(err)
	}
	// A listing an earlier test kept would spare the plan its go list.
	goPackageListings.Lock()
	delete(goPackageListings.byRoot, root)
	goPackageListings.Unlock()
	started := time.Now()
	_, planErr := BuildPlan(context.Background(), root, ProfileFast, "")
	if planErr == nil {
		t.Fatal("planning with a failing go list succeeded")
	}
	output := t.TempDir()
	result, err := PlanFailed(context.Background(), ProfileFast, RunOptions{Root: root, OutputDir: output}, started, planErr)
	var written Result
	if body, readErr := os.ReadFile(filepath.Join(output, "result.json")); readErr != nil || json.Unmarshal(body, &written) != nil || len(written.Steps) != 1 {
		t.Fatalf("result.json does not hold the plan step: %v", readErr)
	}
	if result.Status != "apparatus-failed" || !strings.Contains(err.Error(), "go list: exit status 1") || !strings.Contains(err.Error(), cause) || !strings.Contains(written.Steps[0].FirstFailure, cause) {
		t.Fatalf("status %s, error %v, recorded first failure %q; want each to carry go list's own error", result.Status, err, written.Steps[0].FirstFailure)
	}
}

func endedStep(ctx context.Context, t *testing.T, spec commandSpec) (string, error) {
	step, err := runStep(ctx, t.TempDir(), "gateway", spec, &dependencyManager{environment: os.Environ()}, t.TempDir())
	if step.Status != "fail" {
		t.Errorf("step status = %s; want fail", step.Status)
	}
	return step.FirstFailure, err
}

func TestEvidenceRecordsStepIntervalAndRunnerHost(t *testing.T) {
	before := time.Now()
	manager := &dependencyManager{environment: os.Environ()}
	step, err := runStep(context.Background(), t.TempDir(), "protocol", commandSpec{Arguments: []string{"go", "version"}}, manager, t.TempDir())
	after := time.Now()
	if err != nil {
		t.Fatal(err)
	}
	for name, at := range map[string]time.Time{"start": step.StartedAt, "end": step.FinishedAt} {
		if at.Before(before) || at.After(after) {
			t.Fatalf("step %s %s is outside the command's run [%s, %s]", name, at, before, after)
		}
	}

	t.Setenv("ImageOS", "ubuntu24")
	t.Setenv("ImageVersion", "20261004.327.1")
	if image := executionEnvelopeFromEnvironment().RunnerImage; image != "ubuntu24/20261004.327.1" {
		t.Fatalf("runner image = %q", image)
	}
}

func TestEvidenceRecordsGoCacheRestore(t *testing.T) {
	const key = "go-race-v1-Linux-go1.26.9-cc0123456789ab-sum-head"
	measured := GoCacheRestore{Key: key, Elapsed: 38 * time.Second, RestoredBytes: 6_400_000_000, DiskFreeBefore: 22_000_000_000, DiskFreeAfter: 15_600_000_000}
	for _, tc := range []struct {
		name, key, matched, outcome, match string
	}{
		{name: "job without the Go build cache"},
		{name: "no entry", key: key, outcome: "success", match: "miss"},
		{name: "an older entry by restore key", key: key, matched: "go-race-v1-Linux-go1.26.9-cc0123456789ab-sum-base", outcome: "success", match: "prefix"},
		{name: "the tested commit's entry", key: key, matched: strings.ToLower(key), outcome: "success", match: "exact"},
		{name: "too little free disk to restore", key: key, outcome: "skipped", match: "skipped"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("TETRAL_CI_GO_CACHE_KEY", tc.key)
			t.Setenv("TETRAL_CI_GO_CACHE_MATCHED_KEY", tc.matched)
			t.Setenv("TETRAL_CI_GO_CACHE_RESTORE_OUTCOME", tc.outcome)
			t.Setenv("TETRAL_CI_GO_CACHE_RESTORE_NS", "38000000000")
			t.Setenv("TETRAL_CI_GO_CACHE_RESTORED_BYTES", "6400000000")
			t.Setenv("TETRAL_CI_GO_CACHE_DISK_FREE_BEFORE", "22000000000")
			t.Setenv("TETRAL_CI_GO_CACHE_DISK_FREE_AFTER", "15600000000")
			got := executionEnvelopeFromEnvironment().GoCache
			if tc.key == "" {
				if got != nil {
					t.Fatalf("Go build cache restore = %+v; want none", got)
				}
				return
			}
			want := measured
			want.MatchedKey, want.Match = tc.matched, tc.match
			if got == nil || *got != want {
				t.Fatalf("Go build cache restore = %+v; want %+v", got, want)
			}
		})
	}
}

func TestProcessAndStructuredReportProduceOneDecisiveVerdict(t *testing.T) {
	processFailure := errors.New("exit status 1")
	testFailure := errors.New("test failed")
	if err := reconcileProcessAndReport(processFailure, testFailure, true); !errors.Is(err, testFailure) {
		t.Fatalf("complete failure report verdict = %v; want test failure", err)
	}
	if err := reconcileProcessAndReport(processFailure, invalidReport("truncated"), true); err == nil {
		t.Fatal("failed process with malformed report was accepted")
	} else {
		var malformed *reportError
		if !errors.As(err, &malformed) {
			t.Fatalf("malformed report verdict = %T; want apparatus failure", err)
		}
	}
	if err := reconcileProcessAndReport(processFailure, nil, true); err == nil {
		t.Fatal("failed process with passing report was accepted")
	} else {
		var malformed *reportError
		if !errors.As(err, &malformed) {
			t.Fatalf("incoherent report verdict = %T; want apparatus failure", err)
		}
	}
	if err := reconcileProcessAndReport(nil, testFailure, true); !errors.Is(err, testFailure) {
		t.Fatalf("zero process exit with failing report verdict = %v; want test failure", err)
	}
}

func TestGoJSONReconcilesSelectedRunnableUniverse(t *testing.T) {
	path := filepath.Join(t.TempDir(), "go.jsonl")
	writeReport(t, path, `{"Action":"run","Package":"example.test/p","Test":"TestOne"}
{"Action":"pass","Package":"example.test/p","Test":"TestOne"}
{"Action":"pass","Package":"example.test/p"}
`)
	if _, err := inspectGoJSON(path, true, []string{"example.test/p"}, []string{"TestOne"}); err != nil {
		t.Fatalf("complete report: %v", err)
	}
	writeReport(t, path, `{"Action":"run","Package":"example.test/p","Test":"TestOne"}
{"Action":"pass","Package":"example.test/p","Test":"TestOne"}
{"Action":"run","Package":"example.test/p","Test":"TestOne"}
{"Action":"pass","Package":"example.test/p","Test":"TestOne"}
{"Action":"pass","Package":"example.test/p"}
`)
	if _, err := inspectGoJSON(path, true, []string{"example.test/p"}, []string{"TestOne"}); err == nil {
		t.Fatal("duplicate runnable lifecycle was accepted")
	}
	writeReport(t, path, `{"Action":"run","Package":"example.test/p","Test":"TestOne"}
{"Action":"pass","Package":"example.test/p","Test":"TestOne"}
{"Action":"pass","Package":"example.test/p"}
`)
	if _, err := inspectGoJSON(path, true, []string{"example.test/p"}, []string{"TestOne", "TestOmitted"}); err == nil {
		t.Fatal("omitted selected runnable was accepted")
	}
	writeReport(t, path, `{"Action":"skip","Package":"example.test/p","Test":"TestOne"}
{"Action":"pass","Package":"example.test/p"}
`)
	if _, err := inspectGoJSON(path, true, []string{"example.test/p"}, []string{"TestOne"}); err == nil {
		t.Fatal("unexpected native skip was accepted")
	}
	writeReport(t, path, "not-json\n")
	if _, err := inspectGoJSON(path, true, []string{"example.test/p"}, []string{"TestOne"}); err == nil {
		t.Fatal("malformed Go JSON report was accepted")
	}
}

func TestGoJSONAcceptsExplicitNoTestPackageOnlyForCompileSelection(t *testing.T) {
	path := filepath.Join(t.TempDir(), "go.jsonl")
	writeReport(t, path, `{"Action":"start","Package":"example.test/compile"}
{"Action":"output","Package":"example.test/compile","Output":"?   example.test/compile [no test files]\n"}
{"Action":"skip","Package":"example.test/compile"}
`)
	if _, err := inspectGoJSON(path, true, []string{"example.test/compile"}, nil); err != nil {
		t.Fatalf("compile-only package report rejected: %v", err)
	}
	if _, err := inspectGoJSON(path, true, []string{"example.test/compile"}, []string{"TestExpected"}); err == nil {
		t.Fatal("no-test package report satisfied an expected runnable")
	}
}

func TestJUnitReconcilesSelectedFileUniverse(t *testing.T) {
	path := filepath.Join(t.TempDir(), "bun.xml")
	writeReport(t, path, `<?xml version="1.0"?><testsuites tests="1" failures="0" skipped="0"><testsuite file="pkg/one.test.ts" tests="1" failures="0" skipped="0"><testcase name="one"/></testsuite></testsuites>`)
	if _, err := inspectJUnit(path, true, []string{"pkg/one.test.ts"}); err != nil {
		t.Fatalf("complete report: %v", err)
	}
	if _, err := inspectJUnit(path, true, []string{"pkg/one.test.ts", "pkg/two.test.ts"}); err == nil {
		t.Fatal("omitted selected Bun file was accepted")
	}
	writeReport(t, path, `<?xml version="1.0"?><testsuites><testsuite file="pkg/one.test.ts"></testsuite></testsuites>`)
	if _, err := inspectJUnit(path, true, []string{"pkg/one.test.ts"}); err == nil {
		t.Fatal("empty JUnit report was accepted")
	}
	writeReport(t, path, `<?xml version="1.0"?><testsuites tests="2"><testsuite file="pkg/one.test.ts" tests="1"><testcase name="one"/></testsuite></testsuites>`)
	if _, err := inspectJUnit(path, true, []string{"pkg/one.test.ts"}); err == nil {
		t.Fatal("inconsistent JUnit totals were accepted")
	}
	writeReport(t, path, `<?xml version="1.0"?><testsuite file="pkg/one.test.ts" tests="1" failures="0" skipped="0"><testcase name="one"/></testsuite>`)
	if _, err := inspectJUnit(path, true, []string{"pkg/one.test.ts"}); err != nil {
		t.Fatalf("single-suite report: %v", err)
	}
	writeReport(t, path, `<?xml version="1.0"?><not-junit/>`)
	if _, err := inspectJUnit(path, true, nil); err == nil {
		t.Fatal("unsupported JUnit root was accepted")
	}
}

func writeReport(t *testing.T, path, body string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestFailedRunKeepsItsDependencyContainersLogs(t *testing.T) {
	t.Setenv(storagetest.EnvTestDatabaseURL, "")
	root := t.TempDir()
	for path, body := range map[string]string{
		"go.mod": "module example.com/failing\n\ngo 1.26\n",
		"failing/failing_test.go": "package failing\n\nimport (\n\t\"os\"\n\t\"testing\"\n)\n\n" +
			"func TestFailsAgainstTheDatabase(t *testing.T) {\n\tt.Log(\"evidence directory: \" + os.Getenv(\"" + EnvTestEvidenceDir + "\"))\n\tt.Fatal(\"deliberate failure\")\n}\n",
	} {
		if err := os.MkdirAll(filepath.Dir(filepath.Join(root, path)), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(root, path), []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	output := t.TempDir()
	plan := Plan{Profile: ProfileFast, Dependencies: []string{"postgresql"}, Selections: []Selection{{Group: "go", Packages: []string{"./failing"}, Tests: []string{"TestFailsAgainstTheDatabase"}}}}
	result, err := Execute(context.Background(), plan, RunOptions{Root: root, OutputDir: output})
	if err == nil || result.Status != "fail" {
		t.Fatalf("run = %s, %v; want a failed run", result.Status, err)
	}
	logs, _ := filepath.Glob(filepath.Join(output, "dependency-logs", "postgresql-tetral-test-postgres-*.log"))
	if len(logs) != 1 {
		t.Fatalf("dependency logs = %q; want one PostgreSQL log", logs)
	}
	body, err := os.ReadFile(logs[0])
	if err != nil || !strings.Contains(string(body), "database system is ready to accept connections") {
		t.Fatalf("PostgreSQL log = %q, %v; want its start", body, err)
	}
	reports, _ := filepath.Glob(filepath.Join(output, "go-*.jsonl"))
	if len(reports) != 1 {
		t.Fatalf("Go reports = %q; want one", reports)
	}
	if report, err := os.ReadFile(reports[0]); err != nil || !strings.Contains(string(report), "evidence directory: "+output) {
		t.Fatalf("the test was not told the evidence directory %s: %v", output, err)
	}
}

func TestFailedRunKeepsTheLogsOfContainersItsEndedTestsLeft(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	output := t.TempDir()
	// The owner stands in for a test process that ended without cleanup.
	owner := exec.Command("sleep", "600")
	if err := owner.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = owner.Process.Kill(); _ = owner.Wait() })
	name, err := dependencyContainerName("orphan-log-proof")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = removeContainer(context.Background(), name) })
	arguments := slices.Concat([]string{"run", "-d", "--name", name},
		ownerLabels("orphan-log-proof", "ended-test", owner.Process.Pid, processStartIdentity(owner.Process.Pid), output),
		[]string{postgresImage, "sh", "-c", "echo orphan-cause; sleep 300"})
	if err := runQuiet(ctx, "docker", arguments...); err != nil {
		t.Fatal(err)
	}
	for logs, _ := commandOutput(ctx, "docker", "logs", name); !strings.Contains(logs, "orphan-cause"); logs, _ = commandOutput(ctx, "docker", "logs", name) {
		if ctx.Err() != nil {
			t.Fatalf("the container never logged its line: %q", logs)
		}
		time.Sleep(50 * time.Millisecond)
	}
	if err := owner.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = owner.Wait()
	root := t.TempDir()
	writeTestFile(t, root, "go.mod", "module example.com/failing\n\ngo 1.26\n")
	if err := os.Mkdir(filepath.Join(root, "failing"), 0o700); err != nil {
		t.Fatal(err)
	}
	writeTestFile(t, root, "failing/failing_test.go", "package failing\n\nimport \"testing\"\n\nfunc TestFails(t *testing.T) { t.Fatal(\"deliberate failure\") }\n")
	plan := Plan{Profile: ProfileFast, Selections: []Selection{{Group: "go", Packages: []string{"./failing"}, Tests: []string{"TestFails"}}}}
	if result, err := Execute(ctx, plan, RunOptions{Root: root, OutputDir: output}); err == nil || result.Status != "fail" {
		t.Fatalf("run = %s, %v; want a failed run", result.Status, err)
	}
	path := filepath.Join(output, "container-logs", "orphaned", "postgres-"+name+".log")
	body, err := os.ReadFile(path) //nolint:gosec // The path is beneath this test's directory.
	if err != nil || !strings.Contains(string(body), "orphan-cause") {
		t.Fatalf("log %s = %q, %v; want the orphan's own line", path, body, err)
	}
	if exists, err := dockerResourceExists(ctx, "container", "name", "^"+name+"$"); err != nil || exists {
		t.Fatalf("the orphan remained after its log was kept: %v, %v", exists, err)
	}
}

func TestRuntimeRustStepAcceptsOnlyAReportOfEveryListedTest(t *testing.T) {
	list := `{"rust-suites":{"tetral-runtime-testkit::clock":{"testcases":{"paused":{"ignored":false},"real":{"ignored":false}}},"tetral-runtime-kernel":{"testcases":{"spawn":{"ignored":false}}}}}`
	clock := `<testsuite name="tetral-runtime-testkit::clock" tests="2"><testcase name="paused"/><testcase name="real"/></testsuite>`
	kernel := `<testsuite name="tetral-runtime-kernel" tests="1"><testcase name="spawn"/></testsuite>`
	for _, tc := range []struct {
		name, list, suites string
		wantStatus         string
		wantFailure        string
	}{
		{name: "a report of every listed test passes", suites: clock + kernel, wantStatus: "pass"},
		{name: "a report lacking one test binary fails", suites: clock, wantStatus: "apparatus-failed", wantFailure: "tetral-runtime-kernel spawn"},
		{name: "a report lacking one test of a binary fails", suites: `<testsuite name="tetral-runtime-testkit::clock" tests="1"><testcase name="paused"/></testsuite>` + kernel, wantStatus: "apparatus-failed", wantFailure: "tetral-runtime-testkit::clock real"},
		{name: "a failing test fails", suites: clock + `<testsuite name="tetral-runtime-kernel" tests="1"><testcase name="spawn"><failure message="boom"/></testcase></testsuite>`, wantStatus: "fail", wantFailure: "tetral-runtime-kernel spawn"},
		{name: "a skipped test fails", suites: clock + `<testsuite name="tetral-runtime-kernel" tests="1"><testcase name="spawn"><skipped/></testcase></testsuite>`, wantStatus: "fail", wantFailure: "tetral-runtime-kernel spawn"},
		{name: "a listed test that is ignored fails", list: strings.Replace(list, `"spawn":{"ignored":false}`, `"spawn":{"ignored":true}`, 1), suites: clock, wantStatus: "fail", wantFailure: "tetral-runtime-kernel spawn"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root, output := t.TempDir(), t.TempDir()
			listPath := filepath.Join(output, runtimeTestListArtifact)
			listed := list
			if tc.list != "" {
				listed = tc.list
			}
			writeReport(t, listPath, listed)
			source := filepath.Join(root, runtimeWorkspace, "target", "nextest", "ci", "junit.xml")
			if err := os.MkdirAll(filepath.Join(root, runtimeWorkspace), 0o700); err != nil {
				t.Fatal(err)
			}
			report := `<?xml version="1.0"?><testsuites name="nextest-run">` + tc.suites + `</testsuites>`
			spec := commandSpec{
				Arguments:        []string{"sh", "-c", `mkdir -p "$(dirname "$1")" && printf '%s' "$2" > "$1"`, "sh", source, report},
				WorkingDir:       runtimeWorkspace,
				Artifact:         runtimeTestReportArtifact,
				Kind:             "nextest-junit",
				ReportSource:     runtimeWorkspace + "/target/nextest/ci/junit.xml",
				ExpectedTestList: listPath,
			}
			step, err := runStep(t.Context(), root, "runtime", spec, &dependencyManager{environment: os.Environ()}, output)
			if step.Status != tc.wantStatus || (tc.wantStatus == "pass") != (err == nil) || step.FirstFailure != tc.wantFailure {
				t.Fatalf("step = %s, first failure %q, error %v; want %s, first failure %q", step.Status, step.FirstFailure, err, tc.wantStatus, tc.wantFailure)
			}
			if _, err := os.Stat(filepath.Join(output, runtimeTestReportArtifact)); err != nil {
				t.Fatalf("the Rust JUnit report was not kept as evidence: %v", err)
			}
		})
	}
}

func TestRuntimeRustReportNamesEachListedTestThatDidNotRun(t *testing.T) {
	for _, tc := range []struct {
		fixture     string
		wantFailure string
		wantErr     string
	}{
		{fixture: "complete"},
		{fixture: "ignored", wantFailure: "fixture-ignored::only_ignored would_fail_if_run", wantErr: "unexpected Rust test skip"},
	} {
		t.Run(tc.fixture, func(t *testing.T) {
			directory := filepath.Join("testdata", "nextest", tc.fixture)
			failure, err := inspectNextestJUnit(filepath.Join(directory, "junit.xml"), filepath.Join(directory, "list.json"))
			gotErr := ""
			if err != nil {
				gotErr = err.Error()
			}
			if failure != tc.wantFailure || gotErr != tc.wantErr {
				t.Fatalf("first failure %q, error %q; want %q, %q", failure, gotErr, tc.wantFailure, tc.wantErr)
			}
		})
	}
}

func TestDependencyAuditChecksTheRuntimeCratesWhenTheirLockOrPolicyChanges(t *testing.T) {
	for _, tc := range []struct {
		path      string
		wantCheck bool
	}{
		{path: "services/agent-runtime/Cargo.lock", wantCheck: true},
		{path: "services/agent-runtime/Cargo.toml", wantCheck: true},
		{path: "services/agent-runtime/crates/pod/Cargo.toml", wantCheck: true},
		{path: "internal/rs-observability/Cargo.toml", wantCheck: true},
		{path: "services/agent-runtime/deny.toml", wantCheck: true},
		{path: "scripts/install-cargo-deny.sh", wantCheck: true},
		{path: "services/bridge/runtime_delivery.go"},
		{path: "services/agent-runtime/crates/pod/src/main.rs"},
	} {
		t.Run(tc.path, func(t *testing.T) {
			plan := Plan{Revision: Revision{ChangedPaths: []string{tc.path}}}
			commands, err := commandsForSelection(plan, Selection{Group: "security"}, t.TempDir(), t.TempDir(), DependencyAuditChanged)
			if err != nil {
				t.Fatal(err)
			}
			checks := 0
			for _, command := range commands {
				if slices.Equal(command.Arguments, []string{"cargo", "deny", "--locked", "check"}) && command.WorkingDir == runtimeWorkspace {
					checks++
				}
			}
			if want := map[bool]int{true: 1, false: 0}[tc.wantCheck]; checks != want {
				t.Fatalf("cargo deny checks = %d; want %d", checks, want)
			}
		})
	}
}
