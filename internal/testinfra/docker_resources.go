package testinfra

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

type DockerResources struct {
	mu         sync.Mutex
	runID      string
	kind       string
	test       FixtureTest
	containers []string
	images     map[string]string
	networks   []string
	closed     bool
}

type FixtureTest interface {
	Name() string
	Failed() bool
}

const EnvTestEvidenceDir = "TETRAL_TEST_EVIDENCE_DIR"

type DockerMount struct {
	Source   string
	Target   string
	ReadOnly bool
}

type ContainerSpec struct {
	Image   string
	Network string
	Aliases []string
	Env     map[string]string
	Mounts  []DockerMount
	Ports   []int

	HostPorts  map[int]int
	Command    []string
	Entrypoint string
	User       string
}

type DockerContainer struct {
	Name    string
	ImageID string
}

func NewDockerResources(ctx context.Context, test FixtureTest, kind string) (*DockerResources, error) {
	if kind == "" || strings.Trim(kind, "abcdefghijklmnopqrstuvwxyz0123456789-") != "" {
		return nil, errors.New("invalid Docker fixture kind")
	}
	if err := dockerAvailable(ctx); err != nil {
		return nil, err
	}
	if err := cleanupOrphanedDependencyContainers(ctx); err != nil {
		return nil, err
	}
	if err := cleanupOrphanedDependencyNetworks(ctx); err != nil {
		return nil, err
	}
	runID, err := randomIdentity(16)
	if err != nil {
		return nil, err
	}
	return &DockerResources{runID: runID, kind: kind, test: test, images: map[string]string{}}, nil
}

func (r *DockerResources) Network(ctx context.Context) (string, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return "", errors.New("docker fixture is closed")
	}
	name, err := dependencyContainerName(r.kind)
	if err != nil {
		return "", err
	}

	r.networks = append(r.networks, name)
	args := append([]string{"network", "create"}, dependencyContainerLabels(r.kind, r.runID)...)
	if err := runQuiet(ctx, "docker", append(args, name)...); err != nil {
		return "", fmt.Errorf("create Docker fixture network: %w", err)
	}
	return name, nil
}

func (r *DockerResources) Run(ctx context.Context, spec ContainerSpec) (*DockerContainer, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil, errors.New("docker fixture is closed")
	}
	if spec.Image == "" || strings.HasPrefix(spec.Image, "-") {
		return nil, errors.New("invalid Docker fixture image")
	}
	args := []string{"run", "-d"}
	name, err := dependencyContainerName(r.kind)
	if err != nil {
		return nil, err
	}
	args = append(args, "--name", name)
	args = append(args, dependencyContainerLabels(r.kind, r.runID)...)
	if spec.Network != "" {
		if !contains(r.networks, spec.Network) {
			return nil, errors.New("docker fixture network is not owned by this fixture")
		}
		args = append(args, "--network", spec.Network)
	}
	for _, alias := range spec.Aliases {
		args = append(args, "--network-alias", alias)
	}
	for containerPort, hostPort := range spec.HostPorts {
		declared := false
		for _, port := range spec.Ports {
			declared = declared || port == containerPort
		}
		if !declared || hostPort < 1 || hostPort > 65535 {
			return nil, errors.New("fixed Docker fixture binding requires a declared port and valid host port")
		}
	}
	for _, port := range spec.Ports {
		if port < 1 || port > 65535 {
			return nil, errors.New("invalid Docker fixture port")
		}
		hostPort := ""
		if fixed := spec.HostPorts[port]; fixed != 0 {
			hostPort = strconv.Itoa(fixed)
		}
		args = append(args, "--publish", "127.0.0.1:"+hostPort+":"+strconv.Itoa(port))
	}
	for _, mount := range spec.Mounts {
		if !filepath.IsAbs(mount.Source) || !filepath.IsAbs(mount.Target) || strings.ContainsAny(mount.Source+mount.Target, ",\n\r") {
			return nil, errors.New("docker fixture mounts require absolute paths without commas")
		}
		value := "type=bind,src=" + mount.Source + ",dst=" + mount.Target
		if mount.ReadOnly {
			value += ",readonly"
		}
		args = append(args, "--mount", value)
	}
	keys := make([]string, 0, len(spec.Env))
	for key := range spec.Env {
		if key == "" || strings.ContainsAny(key, "=\x00") {
			return nil, errors.New("invalid Docker fixture environment key")
		}
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		args = append(args, "--env", key+"="+spec.Env[key])
	}
	if spec.Entrypoint != "" {
		args = append(args, "--entrypoint", spec.Entrypoint)
	}
	if spec.User != "" {
		args = append(args, "--user", spec.User)
	}
	args = append(args, spec.Image)
	args = append(args, spec.Command...)
	r.containers = append(r.containers, name)
	r.images[name] = spec.Image
	if err := runQuiet(ctx, "docker", args...); err != nil {
		return nil, fmt.Errorf("start Docker fixture container: %w", err)
	}
	identity, err := dockerOutput(ctx, "inspect", "--format", "{{.Image}}", name)
	if err != nil {
		return nil, err
	}
	return &DockerContainer{Name: name, ImageID: identity}, nil
}

func (c *DockerContainer) Port(ctx context.Context, port int) (string, error) {
	return dockerPort(ctx, c.Name, strconv.Itoa(port)+"/tcp")
}

func (c *DockerContainer) Address(ctx context.Context, port int) (string, error) {
	resolved, err := c.Port(ctx, port)
	if err != nil {
		return "", err
	}
	return net.JoinHostPort("127.0.0.1", resolved), nil
}

func (c *DockerContainer) Exec(ctx context.Context, args ...string) (string, error) {
	return boundedDockerOutput(ctx, append([]string{"exec", c.Name}, args...)...)
}

type DockerContainerState struct {
	Running   bool `json:"running"`
	ExitCode  int  `json:"exitCode"`
	OOMKilled bool `json:"oomKilled"`
}

func (c *DockerContainer) State(ctx context.Context) (DockerContainerState, error) {
	body, err := boundedDockerOutput(ctx, "inspect", "--format", `{"running":{{.State.Running}},"exitCode":{{.State.ExitCode}},"oomKilled":{{.State.OOMKilled}}}`, c.Name)
	if err != nil {
		return DockerContainerState{}, err
	}
	var state DockerContainerState
	if err := json.Unmarshal([]byte(body), &state); err != nil {
		return DockerContainerState{}, errors.New("decode finite Docker fixture state")
	}
	return state, nil
}

func (c *DockerContainer) Logs(ctx context.Context) (string, error) {
	return boundedDockerOutput(ctx, "logs", "--tail", "200", c.Name)
}

func (c *DockerContainer) Signal(ctx context.Context, signal string) error {
	return runQuiet(ctx, "docker", "kill", "--signal", signal, c.Name)
}

func (c *DockerContainer) Wait(ctx context.Context) (int, error) {
	output, err := dockerOutput(ctx, "wait", c.Name)
	if err != nil {
		return 0, err
	}
	code, err := strconv.Atoi(output)
	if err != nil {
		return 0, errors.New("docker fixture returned an invalid exit status")
	}
	return code, nil
}

func (r *DockerResources) Close(ctx context.Context) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.closed = true
	if evidence := os.Getenv(EnvTestEvidenceDir); evidence != "" && r.test != nil && r.test.Failed() {
		directory := filepath.Join(evidence, "container-logs", sanitizeArtifact(r.test.Name()))
		for _, name := range r.containers {
			saveContainerLog(ctx, name, filepath.Join(directory, imageName(r.images[name])+"-"+name+".log"))
		}
	}
	var failures []error
	for _, resource := range []struct {
		kind  string
		names *[]string
	}{
		{"container", &r.containers}, {"network", &r.networks},
	} {
		var remaining []string
		for i := len(*resource.names) - 1; i >= 0; i-- {
			name := (*resource.names)[i]
			var err error
			if resource.kind == "container" {
				err = removeContainer(ctx, name)
			} else {
				err = runQuiet(ctx, "docker", "network", "rm", name)
			}
			if err != nil {

				removed, inspectErr := waitDockerResourceRemoved(ctx, resource.kind, "name", "^"+name+"$")
				if inspectErr != nil || !removed {
					failures = append(failures, fmt.Errorf("remove Docker fixture %s: %w", resource.kind, err))
					remaining = append(remaining, name)
				}
			}
		}
		*resource.names = remaining
	}
	return errors.Join(failures...)
}

func saveContainerLog(ctx context.Context, name, path string) {

	//nolint:gosec
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return
	}
	//nolint:gosec
	file, err := os.Create(path)
	if err != nil {
		return
	}
	defer func() { _ = file.Close() }()

	//nolint:gosec
	command := exec.CommandContext(ctx, "docker", "logs", "--timestamps", name)
	command.Stdout, command.Stderr = file, file
	if err := command.Run(); err != nil {
		_, _ = fmt.Fprintf(file, "\nreading this container's log failed: %v\n", err)
	}
}

func imageName(image string) string {
	name := image[strings.LastIndex(image, "/")+1:]
	if at := strings.IndexAny(name, ":@"); at >= 0 {
		name = name[:at]
	}
	return name
}

func removeContainer(ctx context.Context, name string) error {
	return runQuiet(ctx, "docker", "container", "rm", "--force", "--volumes", name)
}

func cleanupOrphanedDependencyNetworks(ctx context.Context) error {
	output, err := dockerOutput(ctx, "network", "ls", "-q", "--filter", "label=tetral.test.owner=testinfra")
	if err != nil {
		return err
	}
	for _, network := range strings.Fields(output) {
		identity, err := dockerOutput(ctx, "network", "inspect", "--format", `{{index .Labels "tetral.test.owner-pid"}} {{index .Labels "tetral.test.owner-start"}}`, network)
		if err != nil {
			if exists, checkErr := dockerResourceExists(ctx, "network", "id", network); checkErr == nil && !exists {
				continue
			}
			return err
		}
		fields := strings.Fields(identity)
		if len(fields) != 2 {
			continue
		}
		pid, err := strconv.Atoi(fields[0])
		if err != nil || processIdentityAlive(pid, fields[1]) {
			continue
		}
		if err := runQuiet(ctx, "docker", "network", "rm", network); err != nil {
			if removed, checkErr := waitDockerResourceRemoved(ctx, "network", "id", network); checkErr == nil && removed {
				continue
			}
			return fmt.Errorf("remove orphaned Docker fixture network: %w", err)
		}
	}
	return nil
}

func dockerResourceExists(ctx context.Context, kind, filter, value string) (bool, error) {
	args := []string{kind, "ls", "-q", "--filter", filter + "=" + value}
	if kind == "container" {
		args = append(args, "--all")
	}
	output, err := dockerOutput(ctx, args...)
	return output != "", err
}

func waitDockerResourceRemoved(ctx context.Context, kind, filter, value string) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	poll := time.NewTicker(20 * time.Millisecond)
	defer poll.Stop()
	for {
		exists, err := dockerResourceExists(ctx, kind, filter, value)
		if err != nil {
			if ctx.Err() != nil {
				return false, ctx.Err()
			}
			return false, err
		}
		if !exists {
			return true, nil
		}
		select {
		case <-ctx.Done():
			return false, ctx.Err()
		case <-poll.C:
		}
	}
}

type boundedDockerBuffer struct {
	mu   sync.Mutex
	data []byte
}

func (b *boundedDockerBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	const limit = 1 << 20
	if len(b.data) < limit {
		remaining := min(len(p), limit-len(b.data))
		b.data = append(b.data, p[:remaining]...)
	}
	return len(p), nil
}

func boundedDockerOutput(ctx context.Context, args ...string) (string, error) {

	//nolint:gosec
	command := exec.CommandContext(ctx, "docker", args...)
	var output boundedDockerBuffer
	command.Stdout, command.Stderr = &output, &output
	if err := command.Run(); err != nil {
		return string(output.data), fmt.Errorf("docker fixture command %s failed: %w%s", commandName(command), err, outputTail(output.data, false))
	}
	return string(output.data), nil
}
