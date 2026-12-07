package launcher

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"
)

const (
	readyDeadline = 120 * time.Second
	stopDeadline  = 60 * time.Second
	commLimit     = 15
	readyPoll     = 20 * time.Millisecond
)

type child struct {
	program program
	cmd     *exec.Cmd
	exited  chan struct{}
}

func Start(ctx context.Context, home Home, binDir string, out io.Writer) error {
	settings, err := home.ReadSettings()
	if err != nil {
		return err
	}
	secrets, err := home.ReadSecrets()
	if err != nil {
		return err
	}
	runtimes, err := home.ReadRuntimes()
	if err != nil {
		return err
	}
	if running := home.running(); len(running) > 0 {
		return fmt.Errorf("%s is already running (%s); run stop first", home.Dir, strings.Join(running, ", "))
	}
	bun, err := locateBun()
	if err != nil {
		return err
	}
	p := plan{home: home, settings: settings, secrets: secrets, binDir: binDir, bun: bun}
	if err := os.MkdirAll(home.path("data"), 0o700); err != nil {
		return err
	}
	var children []*child
	fail := func(cause error) error {
		names := make([]string, 0, len(children))
		for _, started := range children {
			names = append(names, started.program.name)
		}
		_ = home.stopAll(names, stopDeadline)
		return cause
	}
	for _, prog := range p.programs(runtimes) {
		started, err := p.spawn(prog)
		if err != nil {
			return fail(fmt.Errorf("%s did not start: %w", prog.name, err))
		}
		children = append(children, started)
	}
	deadline := time.Now().Add(readyDeadline)
	for _, c := range children {
		if err := c.awaitReady(ctx, deadline); err != nil {
			return fail(fmt.Errorf("%s %v; its log is %s", c.program.name, err, home.LogFile(c.program.name)))
		}
		_, _ = fmt.Fprintf(out, "%s ready\n", c.program.name)
	}
	_, _ = fmt.Fprintf(out, "the public API listens on %s\n", p.url(portEntry))
	return nil
}

func (p plan) spawn(prog program) (*child, error) {
	env, err := p.environment(prog)
	if err != nil {
		return nil, err
	}
	if _, err := os.Stat(prog.command[0]); err != nil {
		return nil, fmt.Errorf("its program %s is missing; build first", prog.command[0])
	}
	log, err := os.OpenFile(p.home.LogFile(prog.name), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return nil, err
	}
	defer func() { _ = log.Close() }()
	cmd := exec.Command(prog.command[0], prog.command[1:]...) //nolint:gosec
	cmd.Env = env
	cmd.Dir = p.home.Dir
	cmd.Stdout = log
	cmd.Stderr = log
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	record := strconv.Itoa(cmd.Process.Pid) + " " + comm(prog.command[0]) + "\n"
	if err := os.WriteFile(p.home.pidFile(prog.name), []byte(record), 0o600); err != nil {
		_ = cmd.Process.Kill()
		return nil, err
	}
	c := &child{program: prog, cmd: cmd, exited: make(chan struct{})}
	go func() { _ = cmd.Wait(); close(c.exited) }()
	return c, nil
}

func (c *child) awaitReady(ctx context.Context, deadline time.Time) error {
	client := &http.Client{Timeout: time.Second}
	for {
		select {
		case <-c.exited:
			return fmt.Errorf("exited during start")
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		if c.ready(client) {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("was not ready within %s", readyDeadline)
		}
		time.Sleep(readyPoll)
	}
}

func (c *child) ready(client *http.Client) bool {
	if c.program.ready == "" {
		conn, err := net.DialTimeout("tcp", c.program.env["TETRAL_ENTRY_HTTP_ADDR"], time.Second)
		if err != nil {
			return false
		}
		_ = conn.Close()
		return true
	}
	response, err := client.Get(c.program.ready)
	if err != nil {
		return false
	}
	_ = response.Body.Close()
	return response.StatusCode == http.StatusOK
}

func comm(command string) string {
	name := filepath.Base(command)
	if len(name) > commLimit {
		name = name[:commLimit]
	}
	return name
}

func Stop(home Home, out io.Writer) error {
	entries, err := os.ReadDir(home.runDir())
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("%s holds no installation", home.Dir)
		}
		return err
	}
	var names []string
	for _, entry := range entries {
		if name, ok := strings.CutSuffix(entry.Name(), ".pid"); ok {
			names = append(names, name)
		}
	}
	failures := home.stopAll(names, stopDeadline)
	var failed []string
	for _, name := range names {
		if err, ok := failures[name]; ok {
			failed = append(failed, name+": "+err.Error())
			continue
		}
		_, _ = fmt.Fprintf(out, "%s stopped\n", name)
	}
	if len(failed) > 0 {
		return errors.New(strings.Join(failed, "; "))
	}
	return nil
}

func (h Home) running() []string {
	entries, err := os.ReadDir(h.runDir())
	if err != nil {
		return nil
	}
	var running []string
	for _, entry := range entries {
		name, ok := strings.CutSuffix(entry.Name(), ".pid")
		if !ok {
			continue
		}
		if pid, ok := h.livePID(name); ok && pid > 0 {
			running = append(running, name)
		} else {
			_ = os.Remove(h.pidFile(name))
		}
	}
	return running
}

func (h Home) livePID(name string) (int, bool) {
	data, err := os.ReadFile(h.pidFile(name))
	if err != nil {
		return 0, false
	}
	fields := strings.Fields(string(data))
	if len(fields) != 2 {
		return 0, false
	}
	pid, err := strconv.Atoi(fields[0])
	if err != nil || pid <= 1 {
		return 0, false
	}
	if syscall.Kill(pid, 0) != nil {
		return 0, false
	}
	if current, live := runningCommand(pid); !live || comm(current) != fields[1] {
		return 0, false
	}
	return pid, true
}

func runningCommand(pid int) (string, bool) {
	if _, err := os.Stat("/proc/self/stat"); err != nil {
		current, err := exec.Command("ps", "-o", "comm=", "-p", strconv.Itoa(pid)).Output() //nolint:gosec
		return strings.TrimSpace(string(current)), err == nil
	}
	data, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/stat")
	if err != nil {
		return "", false
	}
	stat := string(data)
	from, to := strings.IndexByte(stat, '('), strings.LastIndexByte(stat, ')')
	if from < 0 || to < from || len(stat) < to+3 || stat[to+2] == 'Z' {
		return "", false
	}
	return stat[from+1 : to], true
}

func (h Home) stopAll(names []string, grace time.Duration) map[string]error {
	failures := map[string]error{}
	pids := map[string]int{}
	for _, name := range names {
		if pid, live := h.livePID(name); live {
			pids[name] = pid
			_ = syscall.Kill(pid, syscall.SIGTERM)
		} else if err := os.Remove(h.pidFile(name)); err != nil && !errors.Is(err, fs.ErrNotExist) {
			failures[name] = err
		}
	}
	deadline := time.Now().Add(grace)
	for len(pids) > 0 && time.Now().Before(deadline) {
		for name := range pids {
			if _, still := h.livePID(name); !still {
				delete(pids, name)
				if err := os.Remove(h.pidFile(name)); err != nil && !errors.Is(err, fs.ErrNotExist) {
					failures[name] = err
				}
			}
		}
		time.Sleep(readyPoll)
	}
	for _, pid := range pids {
		_ = syscall.Kill(pid, syscall.SIGKILL)
	}
	if len(pids) > 0 {
		time.Sleep(200 * time.Millisecond)
	}
	for name, pid := range pids {
		if _, still := h.livePID(name); still {
			failures[name] = fmt.Errorf("process %d did not end", pid)
			continue
		}
		if err := os.Remove(h.pidFile(name)); err != nil && !errors.Is(err, fs.ErrNotExist) {
			failures[name] = err
		}
	}
	return failures
}
