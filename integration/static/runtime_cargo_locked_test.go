package static

import (
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

func TestEngineCargoCommandsRunWithTheLockedLockfile(t *testing.T) {
	root := finalArchitectureEngineRoot(t)
	var files []string
	for _, pattern := range []string{"Makefile", "scripts/*.sh", "services/script-host/scripts/*.py", ".github/workflows/*.yml", ".github/actions/*/action.yml"} {
		matches, err := filepath.Glob(filepath.Join(root, pattern))
		if err != nil {
			t.Fatal(err)
		}
		for _, match := range matches {
			name := filepath.Base(match)
			if strings.HasPrefix(name, "cli-") || strings.HasPrefix(filepath.Base(filepath.Dir(match)), "cli-") || strings.HasSuffix(name, "_test.go") {
				continue
			}
			files = append(files, match)
		}
	}
	commands := 0
	for _, file := range files {
		body, err := os.ReadFile(file) //nolint:gosec
		if err != nil {
			t.Fatal(err)
		}
		var found, unlocked []string
		if strings.HasSuffix(file, ".go") {
			found, unlocked = goCargoCommands(string(body))
		} else if strings.HasSuffix(file, ".py") {
			found, unlocked = pythonCargoCommands(string(body))
		} else {
			found, unlocked = shellCargoCommands(string(body))
		}
		commands += len(found)
		for _, command := range unlocked {
			t.Errorf("%s runs %q without --locked", finalArchitectureRel(t, root, file), command)
		}
	}
	if commands == 0 {
		t.Fatal("found no Engine cargo command to check")
	}
}

func TestCargoCommandScanFindsEachCommandWithoutTheLockedLockfile(t *testing.T) {
	shell := "cd services/agent-runtime && cargo fmt --check && cargo clippy --all-targets\nRUN cargo build \\\n    --locked --release\ncargo -V\n- name: Restore the Runtime cargo cache\ncargo install protoc-gen-prost@0.5.0; cargo nextest run --locked\ncd services/agent-runtime && $(REMAPPED) cargo build --release --bin tetral-agent-runtime\n"
	found, unlocked := shellCargoCommands(shell)
	if want := []string{"cargo clippy --all-targets", "cargo install protoc-gen-prost@0.5.0", "cargo build --release --bin tetral-agent-runtime"}; len(found) != 6 || !slices.Equal(unlocked, want) {
		t.Fatalf("shell scan found %q and unlocked %q; want 6 commands and %q", found, unlocked, want)
	}
	pythonSource := "subprocess.run(\n    [\"cargo\", \"build\", \"--locked\", \"--release\"],\n    check=True,\n)\nsubprocess.run([\"cargo\", \"fetch\"], cwd=tree)\n"
	found, unlocked = pythonCargoCommands(pythonSource)
	if len(found) != 2 || len(unlocked) != 1 || !strings.Contains(unlocked[0], `"fetch"`) {
		t.Fatalf("Python scan found %q and unlocked %q; want 2 commands and the fetch", found, unlocked)
	}
	goSource := "x := []string{\"cargo\", \"fmt\", \"--check\"}\ny := []string{\"cargo\", \"deny\", \"check\"}\nz := []string{\n\t\"cargo\", \"build\", \"--locked\",\n}\n"
	found, unlocked = goCargoCommands(goSource)
	if len(found) != 3 || len(unlocked) != 1 || !strings.Contains(unlocked[0], `"deny"`) {
		t.Fatalf("Go scan found %q and unlocked %q; want 3 commands and the deny check", found, unlocked)
	}
}

var cargoCommandSeparator = regexp.MustCompile(`&&|\|\||;|\|`)

var makeVariable = regexp.MustCompile(`^\$\([A-Z_]+\)$`)

func shellCargoCommands(body string) (found, unlocked []string) {
	for _, line := range strings.Split(strings.ReplaceAll(body, "\\\n", " "), "\n") {
		for _, segment := range cargoCommandSeparator.Split(line, -1) {
			fields := strings.Fields(segment)
			for index, field := range fields {
				if field != "cargo" || index+1 == len(fields) || strings.HasPrefix(fields[index+1], "-") || strings.HasPrefix(fields[index+1], "$") || !commandPosition(fields[:index]) {
					continue
				}
				command := strings.Join(fields[index:], " ")
				found = append(found, command)
				if fields[index+1] != "fmt" && !slices.Contains(fields[index:], "--locked") {
					unlocked = append(unlocked, command)
				}
				break
			}
		}
	}
	return found, unlocked
}

func commandPosition(before []string) bool {
	for _, field := range before {
		if !strings.Contains(field, "=") && !makeVariable.MatchString(field) && !slices.Contains([]string{"run:", "RUN", "-", "env", "exec", "phase"}, field) {
			return false
		}
	}
	return true
}

var pythonCargoCommand = regexp.MustCompile(`"cargo",\s*"([a-z-]+)"[^\]]*`)

func pythonCargoCommands(body string) (found, unlocked []string) {
	for _, match := range pythonCargoCommand.FindAllStringSubmatch(body, -1) {
		found = append(found, match[0])
		if match[1] != "fmt" && !strings.Contains(match[0], `"--locked"`) {
			unlocked = append(unlocked, match[0])
		}
	}
	return found, unlocked
}

var goCargoCommand = regexp.MustCompile(`"cargo",\s*"([a-z-]+)"[^}]*`)

func goCargoCommands(body string) (found, unlocked []string) {
	for _, match := range goCargoCommand.FindAllStringSubmatch(body, -1) {
		found = append(found, match[0])
		if match[1] != "fmt" && !strings.Contains(match[0], `"--locked"`) {
			unlocked = append(unlocked, match[0])
		}
	}
	return found, unlocked
}
