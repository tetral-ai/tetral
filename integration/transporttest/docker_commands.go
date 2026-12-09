package transporttest

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"unicode"
)

const evidenceLabel = "tetral.test.evidence"

const (
	commandTailLines = 20
	commandTailBytes = 4 << 10
	excerptLineBytes = 300
)

var terminalStyle = regexp.MustCompile(`\x1b\[[0-9;]*[A-Za-z]`)

func dockerAvailable(ctx context.Context) error {
	if err := runQuiet(ctx, "docker", "info", "--format", "{{.ServerVersion}}"); err != nil {
		return fmt.Errorf("selected evidence requires Docker: %w", err)
	}
	return nil
}

func dependencyContainerLabels(kind, runID string) []string {
	pid, started := currentProcessIdentity()
	return ownerLabels(kind, runID, pid, started, os.Getenv(EnvTestEvidenceDir))
}

func ownerLabels(kind, runID string, pid int, started, evidence string) []string {
	labels := []string{
		"--label", "tetral.test.owner=transporttest",
		"--label", "tetral.test.kind=" + kind,
		"--label", "tetral.test.run-id=" + runID,
		"--label", "tetral.test.owner-pid=" + strconv.Itoa(pid),
		"--label", "tetral.test.owner-start=" + started,
	}
	if evidence != "" {
		labels = append(labels, "--label", evidenceLabel+"="+evidence)
	}
	return labels
}

func cleanupOrphanedDependencyContainers(ctx context.Context) error {
	output, err := commandOutput(ctx, "docker", "ps", "-aq", "--filter", "label=tetral.test.owner=transporttest")
	if err != nil {
		return fmt.Errorf("list owned test dependency containers: %w", err)
	}
	for _, container := range strings.Fields(output) {
		pidText, err := commandOutput(ctx, "docker", "inspect", "--format", "{{index .Config.Labels \"tetral.test.owner-pid\"}}", container)
		if err != nil {
			if exists, checkErr := dockerResourceExists(ctx, "container", "id", container); checkErr == nil && !exists {
				continue
			}
			return fmt.Errorf("inspect owned test dependency container: %w", err)
		}
		started, err := commandOutput(ctx, "docker", "inspect", "--format", "{{index .Config.Labels \"tetral.test.owner-start\"}}", container)
		if err != nil {
			if exists, checkErr := dockerResourceExists(ctx, "container", "id", container); checkErr == nil && !exists {
				continue
			}
			return fmt.Errorf("inspect owned test dependency container: %w", err)
		}
		pid, err := strconv.Atoi(strings.TrimSpace(pidText))
		if err != nil || processIdentityAlive(pid, strings.TrimSpace(started)) {
			continue
		}
		if identity, err := commandOutput(ctx, "docker", "inspect", "--format", `{{.Config.Image}} {{.Name}} {{index .Config.Labels "`+evidenceLabel+`"}}`, container); err == nil {
			if fields := strings.SplitN(strings.TrimSpace(identity), " ", 3); len(fields) == 3 && fields[2] != "" {
				name := strings.TrimPrefix(fields[1], "/")
				keepOrphanLog(ctx, name, filepath.Join(fields[2], "container-logs", "orphaned", imageName(fields[0])+"-"+name+".log"))
			}
		}
		if err := removeContainer(ctx, container); err != nil {
			if removed, checkErr := waitDockerResourceRemoved(ctx, "container", "id", container); checkErr == nil && removed {
				continue
			}
			return fmt.Errorf("remove orphaned test dependency container: %w", err)
		}
	}
	return nil
}

func keepOrphanLog(ctx context.Context, name, path string) {
	//nolint:gosec
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return
	}
	file, err := os.CreateTemp(filepath.Dir(path), ".orphan-log-*")
	if err != nil {
		return
	}
	defer func() { _ = os.Remove(file.Name()) }()
	//nolint:gosec
	command := exec.CommandContext(ctx, "docker", "logs", "--timestamps", name)
	command.Stdout, command.Stderr = file, file
	err = command.Run()
	if closeErr := file.Close(); err != nil || closeErr != nil {
		return
	}
	_ = os.Link(file.Name(), path)
}

func dependencyContainerName(kind string) (string, error) {
	suffix, err := randomIdentity(6)
	if err != nil {
		return "", err
	}
	return "tetral-test-" + kind + "-" + suffix, nil
}

func randomIdentity(byteCount int) (string, error) {
	value := make([]byte, byteCount)
	if _, err := rand.Read(value); err != nil {
		return "", err
	}
	return hex.EncodeToString(value), nil
}

func dockerPort(ctx context.Context, container, target string) (string, error) {
	//nolint:gosec
	output, err := commandStdout(exec.CommandContext(ctx, "docker", "port", container, target))
	if err != nil {
		return "", fmt.Errorf("resolve dependency port: %w", err)
	}
	line := strings.TrimSpace(string(output))
	separator := strings.LastIndexByte(line, ':')
	if separator < 0 {
		return "", fmt.Errorf("dependency port output is malformed")
	}
	return line[separator+1:], nil
}

func dockerOutput(ctx context.Context, arguments ...string) (string, error) {
	//nolint:gosec
	output, err := commandStdout(exec.CommandContext(ctx, "docker", arguments...))
	if err != nil {
		return "", fmt.Errorf("inspect dependency: %w", err)
	}
	return strings.TrimSpace(string(output)), nil
}

func commandOutput(ctx context.Context, name string, arguments ...string) (string, error) {
	//nolint:gosec
	output, err := commandStdout(exec.CommandContext(ctx, name, arguments...))
	return string(output), err
}

func runQuiet(ctx context.Context, name string, arguments ...string) error {
	//nolint:gosec
	command := exec.CommandContext(ctx, name, arguments...)
	return runCommand(command, nil)
}

// A failure names the program and its subcommand only: the other arguments
// can hold a fixture's credentials. The tail is a file, not a pipe, so Wait
// still returns when the command exits while a descendant, such as the node
// process that bun x starts, holds it open.
func runCommand(command *exec.Cmd, stdout io.Writer) error {
	tail, err := os.CreateTemp("", "tetral-command-output-")
	if err != nil {
		return err
	}
	defer func() {
		_ = tail.Close()
		_ = os.Remove(tail.Name())
	}()
	command.Stdout, command.Stderr = tail, tail
	if stdout != nil {
		command.Stdout = stdout
	}
	if err := command.Run(); err != nil {
		return fmt.Errorf("%s: %w%s", commandName(command), err, commandOutputTail(tail))
	}
	return nil
}

func commandStdout(command *exec.Cmd) ([]byte, error) {
	var stdout bytes.Buffer
	err := runCommand(command, &stdout)
	return stdout.Bytes(), err
}

func commandName(command *exec.Cmd) string {
	name := filepath.Base(command.Args[0])
	if len(command.Args) > 1 && !strings.HasPrefix(command.Args[1], "-") {
		name += " " + command.Args[1]
	}
	return name
}

func commandOutputTail(output *os.File) string {
	info, err := output.Stat()
	if err != nil {
		return ""
	}
	start := max(0, info.Size()-commandTailBytes)
	tail := make([]byte, info.Size()-start)
	read, _ := output.ReadAt(tail, start)
	return outputTail(tail[:read], start > 0)
}

func outputTail(tail []byte, cut bool) string {
	if len(tail) > commandTailBytes {
		tail, cut = tail[len(tail)-commandTailBytes:], true
	}
	lines := logSafeLines(tail)
	if cut && len(lines) > 1 {
		// A cut tail can begin inside its first line.
		lines = lines[1:]
	}
	lines = lines[max(0, len(lines)-commandTailLines):]
	if len(lines) == 0 {
		return ""
	}
	return "\n  | " + strings.Join(lines, "\n  | ")
}

// The Actions runner also ends a line at a bare carriage return, so each one
// becomes a line break that gets the excerpt prefix and no line starts a `::`
// workflow command. The runner reads a legacy `##[` command anywhere in a
// line, so that sequence is broken up. Other control characters are dropped.
func logSafeLines(body []byte) []string {
	text := strings.ReplaceAll(terminalStyle.ReplaceAllString(string(body), ""), "\r\n", "\n")
	text = strings.Map(func(r rune) rune {
		switch {
		case r == '\r':
			return '\n'
		case r == '\n' || r == '\t':
			return r
		case unicode.IsControl(r):
			return -1
		}
		return r
	}, text)
	text = strings.ReplaceAll(text, "##[", "# #[")
	text = strings.TrimRight(text, " \t\n")
	if strings.TrimSpace(text) == "" {
		return nil
	}
	lines := strings.Split(text, "\n")
	for index, line := range lines {
		lines[index] = truncateExcerptLine(line)
	}
	return lines
}

func truncateExcerptLine(line string) string {
	if len(line) <= excerptLineBytes {
		return line
	}
	return strings.ToValidUTF8(line[:excerptLineBytes], "") + " ..."
}

func sanitizeArtifact(value string) string {
	replacer := strings.NewReplacer("/", "_", ".", "_", "[", "_", "]", "_")
	return replacer.Replace(value)
}
