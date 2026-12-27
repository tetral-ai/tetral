package launcher

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

var reviewSettings = map[string]string{
	"TETRAL_RUNTIME_APPROVAL_REVIEWER_MODEL":                 "openai/gpt-6-luna-of-the-test",
	"TETRAL_RUNTIME_APPROVAL_REVIEWER_EFFORT":                "medium",
	"TETRAL_RUNTIME_APPROVAL_REVIEW_TIMEOUT_MS":              "2001",
	"TETRAL_RUNTIME_APPROVAL_REVIEW_MESSAGE_ENTRY_TOKENS":    "5002",
	"TETRAL_RUNTIME_APPROVAL_REVIEW_TOOL_ENTRY_TOKENS":       "1003",
	"TETRAL_RUNTIME_APPROVAL_REVIEW_MESSAGE_TOTAL_TOKENS":    "20004",
	"TETRAL_RUNTIME_APPROVAL_REVIEW_TOOL_TOTAL_TOKENS":       "10005",
	"TETRAL_RUNTIME_APPROVAL_REVIEW_RECENT_NON_USER_ENTRIES": "46",
	"TETRAL_RUNTIME_APPROVAL_REVIEWER_POLICY_FILE":           "/etc/tetral/policy-of-the-test.md",
	"TETRAL_RUNTIME_APPROVAL_REVIEW_MAX_DENIALS_PER_TURN":    "7",
	"TETRAL_RUNTIME_APPROVAL_REVIEW_SCRIPT_RESULT_TOKENS":    "6008",
	"TETRAL_RUNTIME_REVIEW_LIST_MAX_BYTES":                   "8000009",
}

var compactionSettings = map[string]string{
	"TETRAL_RUNTIME_COMPACTION_BACKGROUND":                          "false",
	"TETRAL_AGENT_CONTROLLER_STORE_SUMMARY_TIMEOUT_MS":              "3011",
	"TETRAL_AGENT_CONTROLLER_COMMIT_COMPACTION_TIMEOUT_MS":          "3012",
	"TETRAL_AGENT_CONTROLLER_VOID_SUMMARY_TIMEOUT_MS":               "3013",
	"TETRAL_AGENT_CONTROLLER_RECORD_MODEL_REQUEST_SPANS_TIMEOUT_MS": "3014",
}

var codeModeSettings = map[string]string{
	"TETRAL_RUNTIME_SCRIPT_HOST_HEARTBEAT_MS":    "30021",
	"TETRAL_RUNTIME_CODE_MODE_YIELD_TIME_MS":     "10022",
	"TETRAL_RUNTIME_CODE_MODE_MAX_OUTPUT_TOKENS": "10023",
	"TETRAL_RUNTIME_CODE_MODE_SEARCH_LIMIT":      "24",
	"TETRAL_RUNTIME_CODE_MODE_MAX_HEAP_BYTES":    "268435425",
	"TETRAL_RUNTIME_CODE_MODE_MAX_YIELD_TIME_MS": "300026",
	"TETRAL_RUNTIME_MCP_CALL_TIMEOUT_MS":         "190027",
}

func settingsOfARuntime() map[string]string {
	settings := map[string]string{}
	for _, group := range []map[string]string{reviewSettings, compactionSettings, codeModeSettings} {
		for name, value := range group {
			settings[name] = value
		}
	}
	return settings
}

const notListed = "TETRAL_RUNTIME_APPROVAL_REVIEW_SETTING_THAT_IS_NOT_LISTED"

func variables(lines []string) map[string]string {
	held := map[string]string{}
	for _, line := range lines {
		if name, value, found := strings.Cut(line, "="); found {
			held[name] = value
		}
	}
	return held
}

func TestARuntimeIsStartedWithEachSettingOfTheApprovalReviewOfTheContextCompactionAndOfItsScriptsFromTheLaunchersEnvironmentAndWithNoneThatIsNotListed(t *testing.T) {
	if len(reviewSettings) != 12 {
		t.Fatalf("the test holds %d settings of the approval review; want twelve", len(reviewSettings))
	}
	if len(compactionSettings) != 5 {
		t.Fatalf("the test holds %d settings of the context compaction; want five", len(compactionSettings))
	}
	if len(codeModeSettings) != 7 {
		t.Fatalf("the test holds %d settings of the scripts; want seven", len(codeModeSettings))
	}
	settings := settingsOfARuntime()
	seen := map[string]bool{}
	for name, value := range settings {
		if seen[value] {
			t.Fatalf("the value %q is given to two settings; each needs its own", value)
		}
		seen[value] = true
		t.Setenv(name, value)
	}
	t.Setenv(notListed, "not listed")

	home := Home{Dir: t.TempDir()}
	bin := t.TempDir()
	for _, dir := range []string{home.LogsDir(), home.runDir()} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	const reports = "#!/bin/sh\nenv > environment.partial && mv environment.partial environment\n"
	if err := os.WriteFile(filepath.Join(bin, "tetral-agent-runtime"), []byte(reports), 0o700); err != nil { //nolint:gosec
		t.Fatal(err)
	}
	public, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	p := plan{home: home, binDir: bin, bun: "bun", settings: Settings{DatabaseURL: "postgres://127.0.0.1:1/none", PortBase: 7900},
		secrets: Secrets{RolePrivateKey: private, RolePublicKey: base64.StdEncoding.EncodeToString(public)}}
	programs := p.programs([]RuntimeFile{{ID: "runtime-1", GRPCAddress: "127.0.0.1:7940", HTTPAddress: "127.0.0.1:7941", Capacity: 1}})

	var runtime *program
	for i, prog := range programs {
		built, err := p.environment(prog)
		if err != nil {
			t.Fatalf("the environment of %s: %v", prog.name, err)
		}
		held := variables(built)
		if _, leaked := held[notListed]; leaked {
			t.Fatalf("the environment of %s holds %s; want no setting that is not listed", prog.name, notListed)
		}
		if prog.name == "runtime-1" {
			runtime = &programs[i]
			for name, value := range settings {
				if held[name] != value {
					t.Fatalf("the environment built for the Runtime holds %s=%q; want %q", name, held[name], value)
				}
			}
			continue
		}
		for name := range settings {
			if value, given := held[name]; given {
				t.Fatalf("the environment of %s holds %s=%q; want the settings of a Runtime given to a Runtime only", prog.name, name, value)
			}
		}
	}
	if runtime == nil {
		t.Fatalf("the launcher plans %d programs and none is the Runtime", len(programs))
	}

	started, err := p.spawn(*runtime)
	if err != nil {
		t.Fatalf("the start of the Runtime's program: %v", err)
	}
	select {
	case <-started.exited:
	case <-time.After(30 * time.Second):
		_ = started.cmd.Process.Kill()
		t.Fatal("the started program did not end within 30 s")
	}
	reported, err := os.ReadFile(filepath.Join(home.Dir, "environment"))
	if err != nil {
		t.Fatalf("the environment the started program reported: %v", err)
	}
	held := variables(strings.Split(string(reported), "\n"))
	for name, value := range settings {
		if held[name] != value {
			t.Fatalf("the started program holds %s=%q; want %q", name, held[name], value)
		}
	}
	if _, leaked := held[notListed]; leaked {
		t.Fatalf("the started program holds %s; want no setting that is not listed", notListed)
	}
	if held["TETRAL_RUNTIME_ID"] != "runtime-1" {
		t.Fatalf("the started program holds TETRAL_RUNTIME_ID=%q; want it started as the Runtime runtime-1", held["TETRAL_RUNTIME_ID"])
	}
}

var limitsOfEachProgram = map[string][]string{
	"entry": {
		"TETRAL_ENTRY_MAX_STREAMS", "TETRAL_ENTRY_MAX_WORKSPACE_STREAMS", "TETRAL_ENTRY_HTTP_MAX_CONNECTIONS", "TETRAL_ENTRY_HTTP_IDLE_TIMEOUT_MS",
		"TETRAL_DISK_PATHS", "TETRAL_DISK_WARN_USED_PERCENT", "TETRAL_DISK_WARN_FREE_BYTES", "TETRAL_DISK_STOP_FREE_BYTES",
		"TETRAL_WORKSPACE_MAX_SESSIONS", "TETRAL_WORKSPACE_MAX_AGENTS", "TETRAL_WORKSPACE_MAX_VAULTS", "TETRAL_WORKSPACE_MAX_API_KEYS", "TETRAL_WORKSPACE_MAX_INSTANCES",
	},
	"agent-controller": {"TETRAL_AGENT_CONTROLLER_DELIVERY_MAX_SESSIONS", "TETRAL_AGENT_CONTROLLER_DELIVERY_MAX_WORKERS"},
	"gateway": {
		"TETRAL_PROVIDER_GATEWAY_MAX_CONCURRENT_TURNS", "TETRAL_PROVIDER_GATEWAY_MAX_QUEUED_TURNS", "TETRAL_PROVIDER_GATEWAY_MAX_QUEUED_BYTES", "TETRAL_PROVIDER_GATEWAY_MAX_QUEUE_WAIT_MS",
		"TETRAL_PROVIDER_GATEWAY_FIRST_EVENT_TIMEOUT_MS", "TETRAL_PROVIDER_GATEWAY_PROGRESS_TIMEOUT_MS",
		"TETRAL_MCP_MAX_CONNECTIONS", "TETRAL_MCP_MAX_CALLS",
	},
	"script-host": {"TETRAL_SCRIPT_HOST_MAX_HOSTS", "TETRAL_SCRIPT_HOST_MAX_HOST_SESSIONS"},
}

var poolSizes = []string{"TETRAL_DB_MAX_OPEN_CONNS", "TETRAL_DATABASE_POOL_MAX"}

func TestEachProgramIsGivenTheLimitsItReadsFromTheLaunchersEnvironmentNoOtherProgramIsGivenThemAndEachWithTheDatabaseIsGivenThePoolSizes(t *testing.T) {
	t.Parallel()
	given := map[string]string{"TETRAL_A_SETTING_THAT_IS_NOT_LISTED": "not listed"}
	for _, names := range limitsOfEachProgram {
		for _, name := range names {
			given[name] = "the value of " + name
		}
	}
	for _, name := range poolSizes {
		given[name] = "the value of " + name
	}
	found := map[string]bool{}
	for program, held := range environmentsGiven(t, given) {
		found[program] = true
		if value, leaked := held["TETRAL_A_SETTING_THAT_IS_NOT_LISTED"]; leaked {
			t.Fatalf("the environment of %s holds a setting that is not listed, %q", program, value)
		}
		for owner, names := range limitsOfEachProgram {
			for _, name := range names {
				value, holds := held[name]
				if owner == program && value != given[name] {
					t.Fatalf("the environment of %s holds %s=%q; want %q", program, name, value, given[name])
				}
				if owner != program && holds {
					t.Fatalf("the environment of %s holds %s=%q; want it given to %s only", program, name, value, owner)
				}
			}
		}
		_, withDatabase := held["TETRAL_DATABASE_URL"]
		for _, setting := range poolSizes {
			if value, holds := held[setting]; holds != withDatabase || (holds && value != given[setting]) {
				t.Fatalf("the environment of %s, given the database %t, holds %s=%q (%t); want the pool sizes given to each program with the database and to no other", program, withDatabase, setting, value, holds)
			}
		}
	}
	for owner := range limitsOfEachProgram {
		if !found[owner] {
			t.Fatalf("the launcher plans no program named %s; the programs it plans: %v", owner, found)
		}
	}
	if !found["runtime-1"] {
		t.Fatalf("the launcher plans no Runtime; the programs it plans: %v", found)
	}
}

func TestEveryProgramTheScriptHostIncludedIsGivenTheSharedSettingsOfTheLaunchersEnvironment(t *testing.T) {
	t.Parallel()
	shared := []string{"PATH", "HOME", "TMPDIR", "LANG", "TETRAL_LOG_LEVEL", "TETRAL_LOG_MAX_RECORD_BYTES", "TETRAL_LOG_SUMMARY_INTERVAL_MS", "TETRAL_LOG_BURST", "OTEL_EXPORTER_OTLP_ENDPOINT", "TETRAL_TRACE_SAMPLE_RATIO", "TETRAL_DEPLOYMENT_ENVIRONMENT"}
	given := map[string]string{}
	for _, name := range shared {
		given[name] = "the value of " + name
	}
	environments := environmentsGiven(t, given)
	if _, planned := environments["script-host"]; !planned {
		t.Fatalf("the launcher plans no Script Host; it plans %d programs", len(environments))
	}
	for program, held := range environments {
		for _, name := range shared {
			if held[name] != given[name] {
				t.Fatalf("the environment of %s holds %s=%q; want %q", program, name, held[name], given[name])
			}
		}
	}
}

func environmentsGiven(t *testing.T, given map[string]string) map[string]map[string]string {
	t.Helper()
	public, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	p := plan{home: Home{Dir: t.TempDir()}, binDir: t.TempDir(), bun: "bun", settings: Settings{DatabaseURL: "postgres://127.0.0.1:1/none", PortBase: 7900},
		secrets: Secrets{RolePrivateKey: private, RolePublicKey: base64.StdEncoding.EncodeToString(public)},
		lookup: func(name string) (string, bool) {
			value, set := given[name]
			return value, set
		}}
	environments := map[string]map[string]string{}
	for _, prog := range p.programs([]RuntimeFile{{ID: "runtime-1", GRPCAddress: "127.0.0.1:7940", HTTPAddress: "127.0.0.1:7941", Capacity: 1}}) {
		built, err := p.environment(prog)
		if err != nil {
			t.Fatalf("the environment of %s: %v", prog.name, err)
		}
		environments[prog.name] = variables(built)
	}
	return environments
}
