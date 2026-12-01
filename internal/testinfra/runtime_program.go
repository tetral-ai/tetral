package testinfra

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/tetral-ai/tetral/internal/release"
)

const (
	runtimeProgramDependency = "runtime-program"
	transportProbeDependency = "transport-probe"
	engineProgramsDependency = "engine-programs"
	EnvTestEngineBin         = "TETRAL_TEST_ENGINE_BIN"
	EnvTestRuntimeProgram    = "TETRAL_TEST_RUNTIME_PROGRAM"
	EnvTestTransportProbe    = "TETRAL_TEST_TRANSPORT_PROBE"
	runtimeProgramName       = "tetral-agent-runtime"
	transportProbeName       = "transport-probe"
	runtimeProgramCargoHome  = "/cargo-home"
)

type runtimeProgramBuild struct {
	root      string
	cargoHome string
	image     string
	toolchain string
	user      string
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

func (build runtimeProgramBuild) command() []string {
	return []string{
		"docker", "run", "--rm", "--platform", "linux/amd64",
		"--user", build.user,
		"--mount", "type=tmpfs,destination=" + runtimeProgramCargoHome + ",tmpfs-mode=1777",
		"--volume", filepath.Join(build.cargoHome, "registry") + ":" + runtimeProgramCargoHome + "/registry",
		"--volume", filepath.Join(build.cargoHome, "git") + ":" + runtimeProgramCargoHome + "/git",
		"--volume", build.root + ":" + build.root,
		"--workdir", build.workspace(),
		"--env", "CARGO_HOME=" + runtimeProgramCargoHome,
		"--env", "RUSTUP_TOOLCHAIN=" + build.toolchain,
		build.image,
		"cargo", "build", "--locked", "--release", "--bin", runtimeProgramName, "--bin", transportProbeName,
	}
}

func newRuntimeProgramBuild(root string) (runtimeProgramBuild, error) {
	if root == "" {
		return runtimeProgramBuild{}, errors.New("the Runtime program build requires a repository root")
	}
	image, err := runtimeBuildImage()
	if err != nil {
		return runtimeProgramBuild{}, err
	}
	toolchain, err := runtimeToolchain(root)
	if err != nil {
		return runtimeProgramBuild{}, err
	}
	cargoHome := os.Getenv("CARGO_HOME")
	if cargoHome == "" {
		home, err := os.UserHomeDir()
		if err != nil {
			return runtimeProgramBuild{}, err
		}
		cargoHome = filepath.Join(home, ".cargo")
	}
	return runtimeProgramBuild{
		root: root, cargoHome: cargoHome, image: image, toolchain: toolchain,
		user: strconv.Itoa(os.Getuid()) + ":" + strconv.Itoa(os.Getgid()),
	}, nil
}

func runtimeBuildImage() (string, error) {
	inventory, err := release.LoadBaseInventory()
	if err != nil {
		return "", err
	}
	for _, entry := range inventory.Entries {
		if entry.Dockerfile == "services/agent-runtime/Dockerfile" && entry.Stage == "build" {
			return entry.Reference, nil
		}
	}
	return "", errors.New("the Runtime's Rust build image is absent from the base inventory")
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
	if err := dockerAvailable(ctx); err != nil {
		return err
	}
	build, err := newRuntimeProgramBuild(m.root)
	if err != nil {
		return err
	}
	for _, directory := range []string{"registry", "git"} {
		if err := os.MkdirAll(filepath.Join(build.cargoHome, directory), 0o750); err != nil {
			return err
		}
	}
	command := build.command()
	if err := runQuiet(ctx, command[0], command[1:]...); err != nil {
		return fmt.Errorf("build the Runtime program: %w", err)
	}
	for _, built := range []string{build.program(), build.probe()} {
		if _, err := os.Stat(built); err != nil {
			return fmt.Errorf("the Runtime program build left no %s: %w", filepath.Base(built), err)
		}
	}
	m.environment = append(withoutEnvironmentVariable(withoutEnvironmentVariable(m.environment, EnvTestRuntimeProgram), EnvTestTransportProbe),
		EnvTestRuntimeProgram+"="+build.program(), EnvTestTransportProbe+"="+build.probe())
	for _, name := range []string{runtimeProgramDependency, transportProbeDependency} {
		m.evidence = append(m.evidence, DependencyEvidence{Name: name, Source: "runner-build", Identity: build.image, Version: build.toolchain})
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
