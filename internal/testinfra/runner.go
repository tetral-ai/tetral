package testinfra

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/tetral-ai/tetral/api"
)

type RunOptions struct {
	Root                string
	OutputDir           string
	PlanOnly            bool
	MaxWorkers          int
	DependencyAuditMode DependencyAuditMode
}

type DependencyAuditMode string

const (
	DependencyAuditChanged DependencyAuditMode = "changed"
	DependencyAuditAlways  DependencyAuditMode = "always"
	DependencyAuditNever   DependencyAuditMode = "never"
)

func ParseDependencyAuditMode(value string) (DependencyAuditMode, error) {
	mode := DependencyAuditMode(value)
	if mode == "" {
		mode = DependencyAuditChanged
	}
	switch mode {
	case DependencyAuditChanged, DependencyAuditAlways, DependencyAuditNever:
		return mode, nil
	default:
		return "", fmt.Errorf("unknown dependency audit mode %q", value)
	}
}

func Execute(ctx context.Context, plan Plan, options RunOptions) (Result, error) {
	result := Result{Plan: plan, Execution: executionEnvelopeFromEnvironment(), StartedAt: time.Now().UTC(), Status: "pass"}
	dependencyAuditMode, err := ParseDependencyAuditMode(string(options.DependencyAuditMode))
	if err != nil {
		result.Status = "apparatus-failed"
		result.FinishedAt = time.Now().UTC()
		return result, err
	}
	options.DependencyAuditMode = dependencyAuditMode
	if options.PlanOnly {
		result.FinishedAt = time.Now().UTC()
		return result, nil
	}
	if options.MaxWorkers <= 0 {
		options.MaxWorkers = max(1, min(runtime.NumCPU(), 4))
	}
	options.OutputDir = resultDirectory(options, result.StartedAt)
	if err := os.MkdirAll(options.OutputDir, 0o700); err != nil {
		return result, err
	}
	defer recordResources(filepath.Join(options.OutputDir, resourceRecordFile), resourceRecordInterval)()

	setupStart := time.Now()
	dependencies, err := startDependencies(ctx, plan.Dependencies, options.Root, options.OutputDir)
	result.Setup = time.Since(setupStart)
	if err != nil {
		result.Status = "apparatus-failed"
		result.FinishedAt = time.Now().UTC()
		_ = writeJSON(filepath.Join(options.OutputDir, "result.json"), result)
		return result, err
	}
	if evidence, absErr := filepath.Abs(options.OutputDir); absErr == nil {
		dependencies.environment = append(withoutEnvironmentVariable(dependencies.environment, EnvTestEvidenceDir), EnvTestEvidenceDir+"="+evidence)
	}
	var runErr error
	goSelections := make([]Selection, 0)
	for _, selection := range plan.Selections {
		if selection.Group == "go" && len(selection.Packages) == 1 {
			goSelections = append(goSelections, selection)
			continue
		}
		steps, stepErr := executeSelection(ctx, plan, selection, options, dependencies)
		result.Steps = append(result.Steps, steps...)
		if stepErr != nil {
			runErr = errors.Join(runErr, stepErr)
			break
		}
	}
	if runErr == nil && len(goSelections) > 0 {
		steps, stepErr := executeGoSelections(ctx, plan, goSelections, options, dependencies)
		result.Steps = append(result.Steps, steps...)
		runErr = errors.Join(runErr, stepErr)
	}

	if runErr != nil {
		dependencies.saveLogs(options.OutputDir)
		// A test process ended by its timeout or a signal leaves its
		// fixtures' containers behind.
		orphanCtx, cancelOrphans := context.WithTimeout(context.Background(), dependencyStopTimeout)
		_ = cleanupOrphanedDependencyContainers(orphanCtx)
		cancelOrphans()
	}
	teardownStart := time.Now()
	stopErr := dependencies.stopBounded()
	result.Teardown = time.Since(teardownStart)
	result.Dependencies = append(result.Dependencies, dependencies.evidence...)
	if stopErr != nil {
		result.Status = "apparatus-failed"
		runErr = errors.Join(runErr, stopErr)
	} else if runErr != nil {
		result.Status = "fail"
		for _, step := range result.Steps {
			if step.Status == "apparatus-failed" {
				result.Status = "apparatus-failed"
				break
			}
		}
	}
	result.FinishedAt = time.Now().UTC()
	if writeErr := writeJSON(filepath.Join(options.OutputDir, "result.json"), result); writeErr != nil {
		result.Status = "apparatus-failed"
		runErr = errors.Join(runErr, writeErr)
	}
	return result, runErr
}

// resultDirectory is where a run started at startedAt writes its result.
func resultDirectory(options RunOptions, startedAt time.Time) string {
	if options.OutputDir == "" {
		return filepath.Join(options.Root, ".test-results", startedAt.Format("20060102T150405.000000000Z"))
	}
	if !filepath.IsAbs(options.OutputDir) {
		return filepath.Join(options.Root, options.OutputDir)
	}
	return options.OutputDir
}

// PlanFailed writes the result of a run whose plan could not be built, as
// Execute writes one, with a plan step that failed with planErr; a plan step
// that ctx stopped fails with what stopped it.
func PlanFailed(ctx context.Context, profile Profile, options RunOptions, startedAt time.Time, planErr error) (Result, error) {
	finished := time.Now().UTC()
	step := StepResult{Group: "plan", WorkingDir: options.Root, Status: "apparatus-failed", StartedAt: startedAt.UTC(), FinishedAt: finished, Elapsed: finished.Sub(startedAt), FirstFailure: planErr.Error()}
	if ctx.Err() != nil {
		step.Status, step.FirstFailure = "fail", stoppedBy(ctx).Error()
	}
	result := Result{Plan: Plan{Profile: profile}, Execution: executionEnvelopeFromEnvironment(), StartedAt: startedAt.UTC(), FinishedAt: finished, Status: step.Status, Steps: []StepResult{step}}
	if options.PlanOnly {
		return result, planErr
	}
	directory := resultDirectory(options, result.StartedAt)
	if err := os.MkdirAll(directory, 0o700); err != nil {
		return result, errors.Join(planErr, err)
	}
	return result, errors.Join(planErr, writeJSON(filepath.Join(directory, "result.json"), result))
}

func executionEnvelopeFromEnvironment() ExecutionEnvelope {
	return ExecutionEnvelope{
		Repository:        os.Getenv("TETRAL_CI_REPOSITORY"),
		EventHeadSHA:      os.Getenv("TETRAL_CI_EVENT_HEAD_SHA"),
		EventBaseSHA:      os.Getenv("TETRAL_CI_EVENT_BASE_SHA"),
		TestMergeSHA:      os.Getenv("TETRAL_CI_TEST_MERGE_SHA"),
		RequiredCheckSHA:  os.Getenv("TETRAL_CI_REQUIRED_CHECK_SHA"),
		WorkflowSourceSHA: os.Getenv("TETRAL_CI_WORKFLOW_SOURCE_SHA"),
		Workflow:          os.Getenv("TETRAL_CI_WORKFLOW"),
		RunID:             os.Getenv("TETRAL_CI_RUN_ID"),
		RunAttempt:        os.Getenv("TETRAL_CI_RUN_ATTEMPT"),
		Job:               os.Getenv("TETRAL_CI_JOB"),
		Producer:          os.Getenv("TETRAL_CI_PRODUCER"),
		CPUModel:          hostCPUModel(),
		RunnerImage:       hostedRunnerImage(os.Getenv("ImageOS"), os.Getenv("ImageVersion")),
		GoCache:           goCacheRestoreFromEnvironment(),
	}
}

// The evidence action exports its Go build cache restore when its step restores
// that cache; other steps record none.
func goCacheRestoreFromEnvironment() *GoCacheRestore {
	key := os.Getenv("TETRAL_CI_GO_CACHE_KEY")
	if key == "" {
		return nil
	}
	integer := func(name string) int64 {
		value, _ := strconv.ParseInt(os.Getenv(name), 10, 64)
		return value
	}
	restore := &GoCacheRestore{
		Key: key, MatchedKey: os.Getenv("TETRAL_CI_GO_CACHE_MATCHED_KEY"), Match: "prefix",
		Elapsed:        time.Duration(integer("TETRAL_CI_GO_CACHE_RESTORE_NS")),
		RestoredBytes:  integer("TETRAL_CI_GO_CACHE_RESTORED_BYTES"),
		DiskFreeBefore: integer("TETRAL_CI_GO_CACHE_DISK_FREE_BEFORE"),
		DiskFreeAfter:  integer("TETRAL_CI_GO_CACHE_DISK_FREE_AFTER"),
	}
	switch {
	case os.Getenv("TETRAL_CI_GO_CACHE_RESTORE_OUTCOME") == "skipped":
		restore.Match = "skipped"
	case restore.MatchedKey == "":
		restore.Match = "miss"
	case strings.EqualFold(restore.MatchedKey, key):
		// actions/cache matches keys case-insensitively.
		restore.Match = "exact"
	}
	return restore
}

// Hosted runners of one image differ in CPU model, which changes test speed
// between jobs of the same run; benchmark comparisons report it per job.
func hostCPUModel() string {
	body, err := os.ReadFile("/proc/cpuinfo")
	if err != nil {
		return ""
	}
	for _, line := range strings.Split(string(body), "\n") {
		name, value, found := strings.Cut(line, ":")
		if found && strings.TrimSpace(name) == "model name" {
			return strings.TrimSpace(value)
		}
	}
	return ""
}

// GitHub-hosted runner images export ImageOS and ImageVersion to every
// process; other environments leave the identity empty.
func hostedRunnerImage(imageOS, imageVersion string) string {
	if imageVersion == "" {
		return ""
	}
	if imageOS == "" {
		return imageVersion
	}
	return imageOS + "/" + imageVersion
}

func executeSelection(ctx context.Context, plan Plan, selection Selection, options RunOptions, dependencies *dependencyManager) ([]StepResult, error) {
	commands, err := commandsForSelection(plan, selection, options.Root, options.OutputDir, options.DependencyAuditMode)
	if err != nil {
		return nil, err
	}
	var results []StepResult
	for _, command := range commands {
		step, stepErr := runStep(ctx, options.Root, selection.Group, command, dependencies, options.OutputDir)
		results = append(results, step)
		if stepErr != nil {
			return results, stepErr
		}
	}
	return results, nil
}

func goTestExecutionArguments(plan Plan, selection Selection) []string {
	profile := plan.Profile
	arguments := []string{"go", "test", "-json", "-count=1"}
	if profile != ProfileFast {
		arguments = append(arguments, "-race", goPackageTimeout(plan, selection.Packages))
	}
	if len(selection.Tests) > 0 {
		tests := make([]string, len(selection.Tests))
		for index, name := range selection.Tests {
			tests[index] = regexp.QuoteMeta(name)
		}
		arguments = append(arguments, "-run", "^(?:"+strings.Join(tests, "|")+")$")
	} else if profile == ProfileFast {
		arguments = append(arguments, "-run", "a^")
	}
	return append(arguments, selection.Packages[0])
}

func executeGoSelections(ctx context.Context, plan Plan, selections []Selection, options RunOptions, dependencies *dependencyManager) ([]StepResult, error) {
	profile := plan.Profile
	type outcome struct {
		index int
		step  StepResult
		err   error
	}
	jobs := make(chan int)
	outcomes := make(chan outcome, len(selections))
	workers := min(options.MaxWorkers, len(selections))
	var wait sync.WaitGroup
	for worker := 0; worker < workers; worker++ {
		wait.Add(1)
		go func() {
			defer wait.Done()
			for index := range jobs {
				selection := selections[index]
				arguments := goTestExecutionArguments(plan, selection)
				command := commandSpec{
					Arguments:         arguments,
					Artifact:          "go-" + string(profile) + "-" + sanitizeArtifact(selection.Packages[0]) + ".jsonl",
					Kind:              "go-json",
					RejectSkip:        true,
					ExpectedRunnables: selection.Tests,
					ExpectedPackages:  selection.Packages,
					Environment:       []string{api.CoverageFileEnv + "=" + filepath.Join(options.OutputDir, apiCoverageFile)},
				}
				step, err := runStep(ctx, options.Root, "go", command, dependencies, options.OutputDir)
				outcomes <- outcome{index: index, step: step, err: err}
			}
		}()
	}
	go func() {
		for index := range selections {
			jobs <- index
		}
		close(jobs)
		wait.Wait()
		close(outcomes)
	}()
	results := make([]StepResult, len(selections))
	var runErr error
	for item := range outcomes {
		results[item.index] = item.step
		runErr = errors.Join(runErr, item.err)
	}
	return results, runErr
}

// apiCoverageFile is the file, in a result directory, that the Go tests of
// the run append what they checked against Engine's OpenAPI file to.
const apiCoverageFile = "api-coverage.jsonl"

type commandSpec struct {
	Arguments  []string
	WorkingDir string
	// Environment entries replace same-named variables of the isolated
	// process environment for this command only.
	Environment       []string
	Artifact          string
	Kind              string
	RejectSkip        bool
	ExpectedRunnables []string
	ExpectedFiles     []string
	ExpectedPackages  []string
	ReportSource      string
	ExpectedTestList  string
}

const descendantRegistryEnv = "TETRAL_TEST_DESCENDANT_REGISTRY"

// shardedIntegrationWatchdogMinutes bounds the integration package's slice in
// a sharded run: more than twice the slowest slice measured, and far enough
// below the Go Race job's limit that Go names the hung test before the job
// ends with the result unwritten.
const shardedIntegrationWatchdogMinutes = 35

// wholeIntegrationPackageTimeout bounds a command that runs the integration
// package whole, in one binary: a local Race run and report-only coverage.
// Tests hold it to twice the package's Race total in go_shard_weights.json.
const wholeIntegrationPackageTimeout = "-timeout=80m"

func goPackageTimeout(plan Plan, packages []string) string {
	for _, name := range packages {
		if name == "github.com/tetral-ai/tetral/integration" {
			if plan.GoSelection != nil && plan.GoSelection.ShardCount > 1 {
				return fmt.Sprintf("-timeout=%dm", shardedIntegrationWatchdogMinutes)
			}
			return wholeIntegrationPackageTimeout
		}
	}
	return "-timeout=20m"
}

func commandsForSelection(plan Plan, selection Selection, root, outputDir string, dependencyAuditMode DependencyAuditMode) ([]commandSpec, error) {
	switch selection.Group {
	case "repository":
		return []commandSpec{{Arguments: []string{"go", "run", "./internal/testinfra/cmd/tetral-format-check"}}}, nil
	case "go-static":
		return []commandSpec{
			{Arguments: []string{"go", "build", "./..."}},
			{Arguments: []string{"go", "vet", "./..."}},
			{Arguments: []string{"golangci-lint", "run", "--config", ".golangci.yml", "./..."}},
		}, nil
	case "go":
		packages := selection.Packages
		if len(packages) == 0 {
			packages = []string{"./..."}
		}
		arguments := []string{"go", "test", "-json", "-count=1"}
		if plan.Profile != ProfileFast {
			arguments = append(arguments, "-race", goPackageTimeout(plan, selection.Packages))
		}
		arguments = append(arguments, packages...)
		return []commandSpec{{Arguments: arguments, Artifact: "go.jsonl", Kind: "go-json"}}, nil
	case "runtime":
		dir := "services/agent-runtime"
		var unitTests, integrationTests []string
		for _, file := range selection.Tests {
			switch {
			case strings.Contains(file, "/test/unit/"):
				unitTests = append(unitTests, file)
			case strings.Contains(file, "/test/integration/"):
				integrationTests = append(integrationTests, file)
			default:
				return nil, fmt.Errorf("runtime test file %q has no execution class", file)
			}
		}
		if len(unitTests) == 0 {
			return nil, fmt.Errorf("runtime selection contains no unit test files")
		}
		commands := []commandSpec{
			{Arguments: []string{"bun", "install", "--frozen-lockfile"}, WorkingDir: "services/gateway"},
			{Arguments: []string{"bun", "install", "--frozen-lockfile"}, WorkingDir: dir},
			{Arguments: []string{"bun", "run", "typecheck"}, WorkingDir: dir},
			{Arguments: append([]string{"bun", "test", "--reporter=junit", "--reporter-outfile=" + filepath.Join(outputDir, "runtime-junit.xml")}, unitTests...), WorkingDir: dir, Artifact: "runtime-junit.xml", Kind: "junit", RejectSkip: true, ExpectedFiles: unitTests},
		}
		if fullEvidencePlan(plan) {
			if len(integrationTests) == 0 {
				return nil, fmt.Errorf("full runtime selection contains no integration test files")
			}
			commands = append(commands,
				commandSpec{Arguments: append([]string{"bun", "test", "--reporter=junit", "--reporter-outfile=" + filepath.Join(outputDir, "runtime-integration-junit.xml")}, integrationTests...), WorkingDir: dir, Artifact: "runtime-integration-junit.xml", Kind: "junit", ExpectedFiles: integrationTests},
				commandSpec{Arguments: []string{"bun", "run", "build"}, WorkingDir: dir},
			)
		}
		commands = append(commands, runtimeRustCommands(outputDir)...)
		if plan.Profile != ProfileFast {
			commands = append(commands, commandSpec{Arguments: []string{"./scripts/run-runtime-image-smoke.sh"}})
		}
		return commands, nil
	case "gateway":
		dir := "services/gateway"
		testPaths := selection.Tests
		if len(testPaths) == 0 {
			return nil, fmt.Errorf("gateway selection contains no test files")
		}
		expected, err := enumerateBunTestFiles(filepath.Join(root, dir), testPaths)
		if err != nil {
			return nil, err
		}
		commands := []commandSpec{
			{Arguments: []string{"bun", "install", "--frozen-lockfile"}, WorkingDir: "services/agent-runtime"},
			{Arguments: []string{"bun", "install", "--frozen-lockfile"}, WorkingDir: dir},
			{Arguments: []string{"bun", "run", "typecheck"}, WorkingDir: dir},
			{Arguments: append([]string{"bun", "test", "--reporter=junit", "--reporter-outfile=" + filepath.Join(outputDir, "gateway-junit.xml")}, testPaths...), WorkingDir: dir, Artifact: "gateway-junit.xml", Kind: "junit", RejectSkip: true, ExpectedFiles: expected},
		}
		if fullEvidencePlan(plan) {
			commands = append(commands, commandSpec{Arguments: []string{"bun", "run", "build"}, WorkingDir: dir})
		}
		return commands, nil
	case "protocol":
		return []commandSpec{
			{Arguments: []string{"buf", "lint"}},
			{Arguments: []string{"go", "test", "./integration/static", "-run", "Test.*BufGenerationFreshness", "-count=1"}},
			{Arguments: []string{"go", "test", "-race", "-count=1", "./integration/grpcinterop"}},
		}, nil
	case "deployment":
		lock, err := loadEdgeDependencyLock(root)
		if err != nil {
			return nil, err
		}
		toolchain := lock.Gateway.SecretHelper.Toolchain
		if toolchain == "" {
			return nil, errors.New("edge dependency lock names no SecretType helper toolchain")
		}
		return []commandSpec{
			{Arguments: []string{"go", "test", "-count=1", "./deploy/kubernetes", "./deploy/helm", "./deploy/istio", "./deploy/nats"}},
			{Arguments: []string{"helm", "lint", "deploy/helm/tetral"}},
			// The nested SecretType helper module is outside the root package
			// listing; its tests run with the toolchain the lock selects.
			{Arguments: []string{"go", "test", "-mod=readonly", "-count=1", "./..."}, WorkingDir: "integration/envoy-gateway-secret-helper", Environment: []string{"GOTOOLCHAIN=" + toolchain}},
		}, nil
	case "security":
		commands := []commandSpec{
			{Arguments: []string{"bun", "install", "--frozen-lockfile"}, WorkingDir: "services/agent-runtime"},
		}
		if runDependencyAudit(plan, dependencyAuditMode) {
			commands = append(commands,
				commandSpec{Arguments: []string{"bun", "install", "--frozen-lockfile"}, WorkingDir: "services/gateway"},
				commandSpec{Arguments: []string{"./scripts/run-bun-audit.sh", "services/agent-runtime", "services/gateway"}},
				commandSpec{Arguments: []string{"cargo", "deny", "--locked", "check"}, WorkingDir: runtimeWorkspace},
			)
		}
		if helperVulnerabilityAuditNeeded(plan, dependencyAuditMode) {
			commands = append(commands, commandSpec{Arguments: []string{"python3", "scripts/check-envoy-secret-helper.py"}})
		}
		return append(commands, commandSpec{Arguments: []string{"go", "test", "./integration/static", "-run", "Test.*Secret|Test.*Redact|Test.*Import|Test.*Boundary|Test.*Log", "-count=1"}}), nil
	case "sandbox-image":
		return []commandSpec{
			{Arguments: []string{"./scripts/run-helper-privilege-container.sh"}},
			{Arguments: []string{"./scripts/run-sandbox-local-image-smoke.sh"}},
		}, nil
	case "coverage":
		return []commandSpec{
			{Arguments: []string{"bun", "install", "--frozen-lockfile"}, WorkingDir: "services/agent-runtime"},
			{Arguments: []string{"bun", "install", "--frozen-lockfile"}, WorkingDir: "services/gateway"},
			{Arguments: []string{"go", "test", "-count=1", wholeIntegrationPackageTimeout, "-covermode=atomic", "-coverprofile=" + filepath.Join(outputDir, "go-coverage.out"), "./..."}},
			{Arguments: []string{"bun", "test", "--coverage", "--coverage-reporter=lcov", "--coverage-dir=" + filepath.Join(outputDir, "runtime-coverage"), "packages/core/test/unit/", "packages/protocol/test/unit/", "packages/runtime-pod/test/unit/"}, WorkingDir: "services/agent-runtime"},
			{Arguments: []string{"bun", "test", "--coverage", "--coverage-reporter=lcov", "--coverage-dir=" + filepath.Join(outputDir, "gateway-coverage"), "packages/protocol/test/unit/", "packages/lowering/test/", "packages/provider-gateway/test/unit/", "packages/provider-gateway/test/golden/", "packages/mcp-connector/test/unit/"}, WorkingDir: "services/gateway"},
		}, nil
	default:
		return nil, fmt.Errorf("unknown evidence group %q", selection.Group)
	}
}

func helperVulnerabilityAuditNeeded(plan Plan, mode DependencyAuditMode) bool {
	if mode == DependencyAuditAlways {
		return true
	}
	if mode == DependencyAuditNever {
		return false
	}
	for _, path := range plan.Revision.ChangedPaths {
		if strings.HasPrefix(path, "integration/envoy-gateway-secret-helper/") || path == "scripts/check-envoy-secret-helper.py" || path == "deploy/dependencies.lock.json" || path == "go.mod" || path == "go.sum" || path == ".github/workflows/engine-vulncheck.yml" || path == "internal/testinfra/runner.go" {
			return true
		}
	}
	return false
}

func runDependencyAudit(plan Plan, mode DependencyAuditMode) bool {
	switch mode {
	case DependencyAuditAlways:
		return true
	case DependencyAuditNever:
		return false
	}
	auditOwnerPaths := map[string]bool{
		".github/actions/run-test-evidence/action.yml":    true,
		".github/workflows/main-branch-verification.yml":  true,
		".github/workflows/pull-request-verification.yml": true,
		".github/workflows/scheduled-verification.yml":    true,
		"internal/testinfra/cmd/tetral-test/main.go":      true,
		"internal/testinfra/runner.go":                    true,
		"scripts/run-bun-audit.sh":                        true,
		"scripts/install-cargo-deny.sh":                   true,
		runtimeWorkspace + "/deny.toml":                   true,
		runtimeWorkspace + "/Cargo.lock":                  true,
	}
	for _, path := range plan.Revision.ChangedPaths {
		base := filepath.Base(path)
		if base == "package.json" || base == "bun.lock" || auditOwnerPaths[path] || runtimeWorkspaceManifest(path) {
			return true
		}
	}
	return false
}

const runtimeWorkspace = "services/agent-runtime"

func runtimeWorkspaceManifest(path string) bool {
	if filepath.Base(path) != "Cargo.toml" {
		return false
	}
	return strings.HasPrefix(path, runtimeWorkspace+"/") || path == "internal/rs-observability/Cargo.toml"
}

const (
	runtimeTestListArtifact   = "runtime-rust-tests.json"
	runtimeTestReportArtifact = "runtime-rust-junit.xml"
)

func runtimeRustCommands(outputDir string) []commandSpec {
	return []commandSpec{
		{Arguments: []string{"cargo", "fmt", "--check"}, WorkingDir: runtimeWorkspace},
		{Arguments: []string{"cargo", "clippy", "--locked", "--all-targets", "--", "-D", "warnings"}, WorkingDir: runtimeWorkspace},
		{Arguments: []string{"cargo", "nextest", "list", "--locked", "--message-format", "json"}, WorkingDir: runtimeWorkspace, Artifact: runtimeTestListArtifact, Kind: "stdout"},
		{
			Arguments: []string{"cargo", "nextest", "run", "--locked", "--profile", "ci"}, WorkingDir: runtimeWorkspace,
			Artifact: runtimeTestReportArtifact, Kind: "nextest-junit", ReportSource: runtimeWorkspace + "/target/nextest/ci/junit.xml",
			ExpectedTestList: filepath.Join(outputDir, runtimeTestListArtifact),
		},
	}
}

func runStep(ctx context.Context, root, group string, spec commandSpec, dependencies *dependencyManager, outputDir string) (StepResult, error) {
	workingDir := root
	if spec.WorkingDir != "" {
		workingDir = filepath.Join(root, spec.WorkingDir)
	}
	step := StepResult{Group: group, Command: spec.Arguments, WorkingDir: spec.WorkingDir, Status: "pass", Artifact: spec.Artifact}
	if len(spec.Arguments) == 0 {
		return step, nil
	}
	environment, processRunID, err := dependencies.environmentForProcess()
	if err != nil {
		step.Status = "apparatus-failed"
		step.FirstFailure = "prepare isolated process environment"
		return step, err
	}
	descendantRegistry := filepath.Join(outputDir, "descendants-"+sanitizeArtifact(group)+"-"+fmt.Sprintf("%x", sha256.Sum256([]byte(strings.Join(spec.Arguments, "\x00"))))[:12]+".txt")
	environment = append(withoutEnvironmentVariable(environment, descendantRegistryEnv), descendantRegistryEnv+"="+descendantRegistry)
	// Only this runner reports into the job summary; a test that drives a
	// failing step of its own must not add that step to the real job's summary.
	environment = withoutEnvironmentVariable(environment, stepSummaryEnv)
	for _, entry := range spec.Environment {
		name, _, _ := strings.Cut(entry, "=")
		environment = append(withoutEnvironmentVariable(environment, name), entry)
	}
	artifactPath := ""
	if spec.Artifact != "" {
		artifactPath = filepath.Join(outputDir, spec.Artifact)
	}
	logName := ""
	if spec.Artifact != "" {
		logName = spec.Artifact + ".log"
	}
	if spec.Kind == "go-json" {
		logName = spec.Artifact
	}
	if logName == "" {
		digest := sha256.Sum256([]byte(strings.Join(spec.Arguments, "\x00")))
		logName = sanitizeArtifact(group) + "-" + fmt.Sprintf("%x", digest[:6]) + ".log"
	}
	logPath := filepath.Join(outputDir, logName)
	// Output paths are derived from the runner-owned result directory and closed inventory.
	//nolint:gosec
	file, err := os.Create(logPath)
	if err != nil {
		return step, err
	}
	var output io.Writer = file
	// Commands are selected from the runner's closed evidence inventory; no shell is used.
	//nolint:gosec
	command := exec.Command(spec.Arguments[0], spec.Arguments[1:]...)
	command.Dir = workingDir
	command.Env = environment
	command.Stdout = output
	command.Stderr = output
	var stdoutArtifact *os.File
	if spec.Kind == "stdout" {
		//nolint:gosec
		if stdoutArtifact, err = os.Create(artifactPath); err != nil {
			_ = file.Close()
			return step, err
		}
		command.Stdout = stdoutArtifact
	}
	if spec.ReportSource != "" {
		if err := os.Remove(filepath.Join(root, spec.ReportSource)); err != nil && !errors.Is(err, os.ErrNotExist) {
			_ = file.Close()
			return step, err
		}
	}
	started := time.Now()
	processErr := startManagedCommand(ctx, command)
	if stdoutArtifact != nil {
		if closeErr := stdoutArtifact.Close(); closeErr != nil {
			processErr = errors.Join(processErr, invalidReport("close %s: %v", spec.Artifact, closeErr))
		}
	}
	if spec.ReportSource != "" {
		if copyErr := copyReport(filepath.Join(root, spec.ReportSource), artifactPath); copyErr != nil {
			processErr = errors.Join(processErr, invalidReport("collect %s: %v", spec.ReportSource, copyErr))
		}
	}
	step.Elapsed = time.Since(started)
	step.StartedAt = started.UTC()
	step.FinishedAt = step.StartedAt.Add(step.Elapsed)
	if closeErr := file.Close(); closeErr != nil {
		processErr = errors.Join(processErr, invalidReport("close diagnostic report: %v", closeErr))
	}
	var firstFailure string
	var reportErr error
	if artifactPath != "" {
		switch spec.Kind {
		case "go-json":
			firstFailure, reportErr = inspectGoJSON(artifactPath, spec.RejectSkip, spec.ExpectedPackages, spec.ExpectedRunnables)
		case "junit":
			firstFailure, reportErr = inspectJUnit(artifactPath, spec.RejectSkip, spec.ExpectedFiles)
		case "nextest-junit":
			firstFailure, reportErr = inspectNextestJUnit(artifactPath, spec.ExpectedTestList)
		}
	}
	step.FirstFailure = firstFailure
	err = reconcileProcessAndReport(processErr, reportErr, spec.Kind != "")
	if ctx.Err() != nil {
		// The run ended the command, so its report is cut short wherever it
		// stopped; why it ended is the failure.
		err = stoppedBy(ctx)
		step.FirstFailure = err.Error()
	}
	if cleanupErr := dependencies.closeProcessRun(processRunID); cleanupErr != nil {
		err = errors.Join(err, invalidReport("test process cleanup failed"))
	}
	if descendantErr := terminateRegisteredDescendants(descendantRegistry); descendantErr != nil {
		err = errors.Join(err, invalidReport("test process left a live detached descendant"))
	}
	if err != nil {
		step.Status = "fail"
		var reportErr *reportError
		if errors.As(err, &reportErr) {
			step.Status = "apparatus-failed"
		}
		if step.FirstFailure == "" {
			step.FirstFailure = err.Error()
		}
		reportFailedStep(group, spec, logPath)
		return step, fmt.Errorf("%s evidence failed (diagnostic %s): %w", group, logPath, err)
	}
	return step, nil
}

// stoppedBy is why ctx ended a command: the signal that stopped the run, or
// its limit.
func stoppedBy(ctx context.Context) error {
	return context.Cause(ctx)
}

func terminateRegisteredDescendants(path string) error {
	// The path is the runner-owned descendant registry for this step.
	//nolint:gosec
	body, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	type registeredDescendant struct {
		pid      int
		identity string
	}
	var descendants []registeredDescendant
	for _, line := range strings.Split(strings.TrimSpace(string(body)), "\n") {
		parts := strings.SplitN(line, ":", 2)
		if len(parts) != 2 {
			return fmt.Errorf("malformed descendant registration")
		}
		pid, err := strconv.Atoi(parts[0])
		if err != nil {
			return fmt.Errorf("malformed descendant registration")
		}
		descendants = append(descendants, registeredDescendant{pid: pid, identity: parts[1]})
	}
	// PostgreSQL capability cleanup runs before descendant cleanup. Give a
	// cooperative process a short bounded window to observe that revocation and
	// exit; a process that remains alive is killed and reported as apparatus
	// leakage.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		live := false
		for _, descendant := range descendants {
			live = live || processIdentityAlive(descendant.pid, descendant.identity)
		}
		if !live {
			return nil
		}
		time.Sleep(20 * time.Millisecond)
	}
	var live bool
	for _, descendant := range descendants {
		if !processIdentityAlive(descendant.pid, descendant.identity) {
			continue
		}
		live = true
		if process, err := os.FindProcess(descendant.pid); err == nil {
			_ = process.Kill()
		}
	}
	if live {
		return fmt.Errorf("registered detached descendant remained alive")
	}
	return nil
}

func reconcileProcessAndReport(processErr, reportErr error, structured bool) error {
	if !structured {
		return processErr
	}
	if processErr == nil {
		return reportErr
	}
	if reportErr == nil {
		return invalidReport("command failed despite a passing structured report")
	}
	var malformed *reportError
	if errors.As(reportErr, &malformed) {
		return errors.Join(processErr, reportErr)
	}
	return reportErr
}

type reportError struct{ message string }

func (e *reportError) Error() string { return e.message }

func invalidReport(format string, arguments ...any) error {
	return &reportError{message: fmt.Sprintf(format, arguments...)}
}

func inspectGoJSON(path string, rejectSkip bool, expectedPackages, expectedRunnables []string) (string, error) {
	// The path is a runner-owned structured result artifact.
	//nolint:gosec
	file, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer func() { _ = file.Close() }()
	scanner := bufio.NewScanner(file)
	scanner.Buffer(make([]byte, 64*1024), 4*1024*1024)
	terminal := map[string]int{}
	runEvents := map[string]int{}
	packagePassed := map[string]bool{}
	packageHasNoTests := map[string]bool{}
	for scanner.Scan() {
		var event struct {
			Action  string `json:"Action"`
			Package string `json:"Package"`
			Test    string `json:"Test"`
			Output  string `json:"Output"`
		}
		if err := json.Unmarshal(scanner.Bytes(), &event); err != nil {
			return "", invalidReport("Go JSON report contains a malformed event: %v", err)
		}
		if event.Action == "fail" {
			return event.Package + " " + event.Test, fmt.Errorf("go test failure")
		}
		if event.Action == "pass" && event.Test == "" {
			packagePassed[event.Package] = true
		}
		if event.Action == "output" && event.Test == "" && strings.Contains(event.Output, "[no test files]") {
			packageHasNoTests[event.Package] = true
		}
		if event.Test != "" && !strings.Contains(event.Test, "/") {
			key := event.Package + "\x00" + event.Test
			if event.Action == "run" {
				runEvents[key]++
			}
			if event.Action == "pass" || event.Action == "fail" || event.Action == "skip" {
				terminal[key]++
			}
		}
		if rejectSkip && event.Action == "skip" && event.Test != "" {
			return event.Package + " " + event.Test, fmt.Errorf("unexpected Go test skip")
		}
	}
	if err := scanner.Err(); err != nil {
		return "", invalidReport("read Go JSON report: %v", err)
	}
	if len(expectedPackages) == 0 && len(packagePassed) == 0 {
		return "", invalidReport("Go JSON report is missing the package pass event")
	}
	for _, packageName := range expectedPackages {
		if !packagePassed[packageName] && (len(expectedRunnables) != 0 || !packageHasNoTests[packageName]) {
			return packageName, invalidReport("Go JSON report omitted selected package %s", packageName)
		}
	}
	expected := make(map[string]bool, len(expectedRunnables))
	for _, name := range expectedRunnables {
		expected[name] = true
	}
	if len(expected) > 0 && len(expectedPackages) == 1 {
		prefix := expectedPackages[0] + "\x00"
		for key, count := range terminal {
			if !strings.HasPrefix(key, prefix) {
				return key, invalidReport("Go JSON report contains an unexpected package runnable")
			}
			name := strings.TrimPrefix(key, prefix)
			if !expected[name] {
				return name, invalidReport("Go JSON report contains unexpected runnable %s", name)
			}
			if count != 1 || runEvents[key] != 1 {
				return name, invalidReport("Go JSON report contains an inconsistent lifecycle for runnable %s", name)
			}
		}
	}
	for _, name := range expectedRunnables {
		key := name
		if len(expectedPackages) == 1 {
			key = expectedPackages[0] + "\x00" + name
		}
		if terminal[key] != 1 || runEvents[key] != 1 {
			return name, invalidReport("Go JSON report omitted selected runnable %s", name)
		}
	}
	return "", nil
}

type junitSuites struct {
	XMLName  xml.Name     `xml:"testsuites"`
	Tests    *int         `xml:"tests,attr"`
	Failures *int         `xml:"failures,attr"`
	Skipped  *int         `xml:"skipped,attr"`
	Suites   []junitSuite `xml:"testsuite"`
}

type junitSuite struct {
	XMLName   xml.Name        `xml:"testsuite"`
	Name      string          `xml:"name,attr"`
	File      string          `xml:"file,attr"`
	Tests     *int            `xml:"tests,attr"`
	Failures  *int            `xml:"failures,attr"`
	Skipped   *int            `xml:"skipped,attr"`
	Suites    []junitSuite    `xml:"testsuite"`
	TestCases []junitTestCase `xml:"testcase"`
}

type junitTestCase struct {
	Name    string       `xml:"name,attr"`
	Failure *junitDetail `xml:"failure"`
	Error   *junitDetail `xml:"error"`
	Skipped *struct{}    `xml:"skipped"`
}

type junitDetail struct {
	Message string `xml:"message,attr"`
	Body    string `xml:",chardata"`
}

func inspectJUnit(path string, rejectSkip bool, expectedFiles []string) (string, error) {
	// The path is a runner-owned structured result artifact.
	//nolint:gosec
	body, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	var suites junitSuites
	if err := xml.Unmarshal(body, &suites); err != nil || suites.XMLName.Local != "testsuites" {
		var suite junitSuite
		if singleErr := xml.Unmarshal(body, &suite); singleErr != nil {
			return "", invalidReport("Bun JUnit report is malformed")
		}
		if suite.XMLName.Local != "testsuite" {
			return "", invalidReport("Bun JUnit report has an unsupported root element")
		}
		suites.Suites = []junitSuite{suite}
	}
	seenFiles := map[string]bool{}
	type totals struct{ tests, failures, skipped int }
	var visit func(junitSuite) (totals, string, error)
	visit = func(suite junitSuite) (totals, string, error) {
		actual := totals{}
		if suite.File != "" {
			seenFiles[filepath.ToSlash(suite.File)] = true
		}
		for _, test := range suite.TestCases {
			actual.tests++
			if test.Failure != nil || test.Error != nil {
				actual.failures++
				return actual, suite.Name + " " + test.Name, fmt.Errorf("bun test failure")
			}
			if test.Skipped != nil {
				actual.skipped++
				if rejectSkip {
					return actual, suite.Name + " " + test.Name, fmt.Errorf("unexpected Bun test skip")
				}
			}
		}
		for _, child := range suite.Suites {
			childTotals, failure, err := visit(child)
			if err != nil {
				return actual, failure, err
			}
			actual.tests += childTotals.tests
			actual.failures += childTotals.failures
			actual.skipped += childTotals.skipped
		}
		if (suite.Tests != nil && *suite.Tests != actual.tests) || (suite.Failures != nil && *suite.Failures != actual.failures) || (suite.Skipped != nil && *suite.Skipped != actual.skipped) {
			return actual, suite.Name, invalidReport("Bun JUnit suite totals are inconsistent")
		}
		return actual, "", nil
	}
	documentTotals := totals{}
	for _, suite := range suites.Suites {
		actual, failure, err := visit(suite)
		if err != nil {
			return failure, err
		}
		documentTotals.tests += actual.tests
		documentTotals.failures += actual.failures
		documentTotals.skipped += actual.skipped
	}
	if (suites.Tests != nil && *suites.Tests != documentTotals.tests) || (suites.Failures != nil && *suites.Failures != documentTotals.failures) || (suites.Skipped != nil && *suites.Skipped != documentTotals.skipped) {
		return "", invalidReport("Bun JUnit document totals are inconsistent")
	}
	if documentTotals.tests == 0 {
		return "", invalidReport("Bun JUnit report contains no test cases")
	}
	for _, expected := range expectedFiles {
		if !seenFiles[filepath.ToSlash(expected)] {
			return expected, invalidReport("Bun JUnit report omitted selected file %s", expected)
		}
	}
	return "", nil
}

func copyReport(source, destination string) error {
	//nolint:gosec
	body, err := os.ReadFile(source)
	if err != nil {
		return err
	}
	//nolint:gosec
	return os.WriteFile(destination, body, 0o600)
}

type nextestTestList struct {
	Suites map[string]struct {
		TestCases map[string]struct {
			Ignored bool `json:"ignored"`
		} `json:"testcases"`
	} `json:"rust-suites"`
}

func inspectNextestJUnit(reportPath, listPath string) (string, error) {
	//nolint:gosec
	listBody, err := os.ReadFile(listPath)
	if err != nil {
		return "", invalidReport("read the Rust test list: %v", err)
	}
	var list nextestTestList
	if err := json.Unmarshal(listBody, &list); err != nil || list.Suites == nil {
		return "", invalidReport("the Rust test list is malformed")
	}
	//nolint:gosec
	reportBody, err := os.ReadFile(reportPath)
	if err != nil {
		return "", invalidReport("read the Rust JUnit report: %v", err)
	}
	var report junitSuites
	if err := xml.Unmarshal(reportBody, &report); err != nil || report.XMLName.Local != "testsuites" {
		return "", invalidReport("the Rust JUnit report is malformed")
	}
	ran := map[string]map[string]bool{}
	for _, suite := range report.Suites {
		for _, test := range suite.TestCases {
			name := suite.Name + " " + test.Name
			if test.Failure != nil || test.Error != nil {
				return name, fmt.Errorf("rust test failure")
			}
			if test.Skipped != nil {
				return name, fmt.Errorf("unexpected Rust test skip")
			}
			if ran[suite.Name] == nil {
				ran[suite.Name] = map[string]bool{}
			}
			ran[suite.Name][test.Name] = true
		}
	}
	binaries := make([]string, 0, len(list.Suites))
	for binary := range list.Suites {
		binaries = append(binaries, binary)
	}
	sort.Strings(binaries)
	expected := 0
	for _, binary := range binaries {
		tests := make([]string, 0, len(list.Suites[binary].TestCases))
		for test := range list.Suites[binary].TestCases {
			tests = append(tests, test)
		}
		sort.Strings(tests)
		for _, test := range tests {
			expected++
			if list.Suites[binary].TestCases[test].Ignored {
				return binary + " " + test, fmt.Errorf("unexpected Rust test skip")
			}
			if !ran[binary][test] {
				return binary + " " + test, invalidReport("the Rust JUnit report omitted test %s of binary %s", test, binary)
			}
		}
	}
	if expected == 0 {
		return "", invalidReport("the Rust test list holds no test")
	}
	return "", nil
}

func allBunTestFiles(root string) ([]string, error) {
	var files []string
	err := filepath.WalkDir(root, func(path string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() && (entry.Name() == "node_modules" || entry.Name() == "dist") {
			return filepath.SkipDir
		}
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".test.ts") {
			return nil
		}
		relative, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		files = append(files, filepath.ToSlash(relative))
		return nil
	})
	sort.Strings(files)
	return files, err
}

func gatewayTestFiles(root string, profile Profile) ([]string, []Exclusion, error) {
	all, err := allBunTestFiles(root)
	if err != nil {
		return nil, nil, err
	}
	var selected []string
	var excluded []Exclusion
	for _, file := range all {
		// Files are enumerated beneath the repository-owned Gateway test root.
		//nolint:gosec
		body, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(file)))
		if err != nil {
			return nil, nil, err
		}
		capability := ""
		reason := ""
		if profile == ProfileFast && strings.Contains(string(body), "TETRAL_TEST_DATABASE_URL") {
			capability = "postgresql"
			reason = "requires the PostgreSQL test database contract"
		}
		if capability != "" {
			excluded = append(excluded, Exclusion{Runnable: file, Capability: capability, Disposition: "not-applicable", Reason: reason})
			continue
		}
		selected = append(selected, file)
	}
	return selected, excluded, nil
}

func runtimeTestFiles(root string, full bool) ([]string, []Exclusion, error) {
	all, err := allBunTestFiles(root)
	if err != nil {
		return nil, nil, err
	}
	var selected []string
	var excluded []Exclusion
	for _, file := range all {
		switch {
		case strings.Contains(file, "/test/unit/"):
			selected = append(selected, file)
		case strings.Contains(file, "/test/integration/"):
			if full {
				selected = append(selected, file)
			} else {
				excluded = append(excluded, Exclusion{
					Runnable: file, Capability: "runtime-integration", Disposition: "not-applicable",
					Reason: "executed by the Full evidence profile",
				})
			}
		default:
			return nil, nil, fmt.Errorf("runtime test file %q has no evidence disposition", file)
		}
	}
	return selected, excluded, nil
}

func enumerateBunTestFiles(root string, selections []string) ([]string, error) {
	files := map[string]bool{}
	for _, selection := range selections {
		path := filepath.Join(root, filepath.FromSlash(selection))
		info, err := os.Stat(path)
		if err != nil {
			return nil, err
		}
		if !info.IsDir() {
			relative, err := filepath.Rel(root, path)
			if err != nil {
				return nil, err
			}
			files[filepath.ToSlash(relative)] = true
			continue
		}
		if err := filepath.WalkDir(path, func(candidate string, entry os.DirEntry, walkErr error) error {
			if walkErr != nil {
				return walkErr
			}
			if entry.IsDir() && (entry.Name() == "node_modules" || entry.Name() == "dist") {
				return filepath.SkipDir
			}
			if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".test.ts") {
				return nil
			}
			relative, err := filepath.Rel(root, candidate)
			if err != nil {
				return err
			}
			files[filepath.ToSlash(relative)] = true
			return nil
		}); err != nil {
			return nil, err
		}
	}
	result := make([]string, 0, len(files))
	for file := range files {
		result = append(result, file)
	}
	sort.Strings(result)
	return result, nil
}

func writeJSON(path string, value any) error {
	body, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(body, '\n'), 0o600)
}

func sanitizeArtifact(value string) string {
	replacer := strings.NewReplacer("/", "_", ".", "_", "[", "_", "]", "_")
	return replacer.Replace(value)
}
