package testinfra

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

const (
	runtimeProgramDependency = "runtime-program"
	transportProbeDependency = "transport-probe"
	engineProgramsDependency = "engine-programs"
	EnvTestEngineBin         = "TETRAL_TEST_ENGINE_BIN"
	EnvTestRuntimeProgram    = "TETRAL_TEST_RUNTIME_PROGRAM"
	EnvTestTransportProbe    = "TETRAL_TEST_TRANSPORT_PROBE"
	EnvTestPlayedReviewer    = "TETRAL_TEST_PLAYED_REVIEWER_RUNTIME"
	runtimeProgramName       = "tetral-agent-runtime"
	transportProbeName       = "transport-probe"
	playedReviewerName       = "tetral-agent-runtime-played-reviewer"
)

type runtimeProgramBuild struct {
	root      string
	toolchain string
}

func (build runtimeProgramBuild) workspace() string {
	return filepath.Join(build.root, "services", "agent-runtime")
}

func (build runtimeProgramBuild) program() string {
	return filepath.Join(build.workspace(), "target", "release", runtimeProgramName)
}

func (build runtimeProgramBuild) probe() string {
	return filepath.Join(build.workspace(), "target", "release", transportProbeName)
}

func (build runtimeProgramBuild) playedReviewer() string {
	return filepath.Join(build.workspace(), "target", "release", playedReviewerName)
}

func (build runtimeProgramBuild) command() []string {
	return []string{"cargo", "build", "--locked", "--release", "--bin", runtimeProgramName, "--bin", transportProbeName, "--bin", playedReviewerName}
}

func newRuntimeProgramBuild(root string) (runtimeProgramBuild, error) {
	if root == "" {
		return runtimeProgramBuild{}, errors.New("the Runtime program build requires a repository root")
	}
	toolchain, err := runtimeToolchain(root)
	if err != nil {
		return runtimeProgramBuild{}, err
	}
	return runtimeProgramBuild{root: root, toolchain: toolchain}, nil
}

func runtimeToolchain(root string) (string, error) {
	//nolint:gosec
	body, err := os.ReadFile(filepath.Join(root, "services", "agent-runtime", "rust-toolchain.toml"))
	if err != nil {
		return "", err
	}
	for line := range strings.Lines(string(body)) {
		if value, found := strings.CutPrefix(strings.TrimSpace(line), "channel = "); found {
			if channel, err := strconv.Unquote(value); err == nil && channel != "" {
				return channel, nil
			}
		}
	}
	return "", errors.New("rust-toolchain.toml names no channel")
}

func (m *dependencyManager) buildRuntimeProgram(ctx context.Context) error {
	build, err := newRuntimeProgramBuild(m.root)
	if err != nil {
		return err
	}
	command := build.command()
	if err := runQuietInDir(ctx, build.workspace(), command[0], command[1:]...); err != nil {
		return fmt.Errorf("build the Runtime program: %w", err)
	}
	for _, built := range []string{build.program(), build.probe(), build.playedReviewer()} {
		if _, err := os.Stat(built); err != nil {
			return fmt.Errorf("the Runtime program build left no %s: %w", filepath.Base(built), err)
		}
	}
	for _, variable := range []string{EnvTestRuntimeProgram, EnvTestTransportProbe, EnvTestPlayedReviewer} {
		m.environment = withoutEnvironmentVariable(m.environment, variable)
	}
	m.environment = append(m.environment,
		EnvTestRuntimeProgram+"="+build.program(), EnvTestTransportProbe+"="+build.probe(), EnvTestPlayedReviewer+"="+build.playedReviewer())
	for _, name := range []string{runtimeProgramDependency, transportProbeDependency} {
		m.evidence = append(m.evidence, DependencyEvidence{Name: name, Source: "runner-build", Identity: "cargo build", Version: build.toolchain})
	}
	return nil
}

func (m *dependencyManager) buildEnginePrograms(ctx context.Context) error {
	if m.root == "" {
		return errors.New("the engine programs build requires a repository root")
	}
	build, err := newRuntimeProgramBuild(m.root)
	if err != nil {
		return err
	}
	directory, err := os.MkdirTemp("", "tetral-test-engine-")
	if err != nil {
		return err
	}
	m.directories = append(m.directories, directory)
	m.directoryDependencies = append(m.directoryDependencies, engineProgramsDependency)
	if err := runQuietInDir(ctx, m.root, "make", "engine-programs", "BIN="+directory); err != nil {
		return fmt.Errorf("build the engine programs: %w", err)
	}
	program, err := os.ReadFile(build.program())
	if err != nil {
		return fmt.Errorf("the engine programs need the Runtime program: %w", err)
	}
	if err := os.WriteFile(filepath.Join(directory, runtimeProgramName), program, 0o700); err != nil { //nolint:gosec
		return err
	}
	m.environment = append(withoutEnvironmentVariable(m.environment, EnvTestEngineBin), EnvTestEngineBin+"="+directory)
	m.evidence = append(m.evidence, DependencyEvidence{Name: engineProgramsDependency, Source: "runner-build", Identity: "make engine-programs", Version: build.toolchain})
	return nil
}
