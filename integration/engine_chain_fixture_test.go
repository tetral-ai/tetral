package integration

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"math/rand/v2"
	"mime/multipart"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/integration/enginetest"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
)

const engineBinEnvironment = "TETRAL_TEST_ENGINE_BIN"

const (
	enginePortSpan   = 50
	firstEnginePort  = 10000
	enginePortBlocks = 440
)

type engineChain struct {
	t           *testing.T
	bin         string
	home        string
	databaseURL string
	admin       *sql.DB
	portBase    int
	entry       string
	outputs     []string
	initArgs    []string
	env         []string
	developer   *enginetest.Developer
	runtime     string
	expected    []string
	lost        *atomic.Bool
}

func engineBin(t *testing.T) string {
	t.Helper()
	bin := os.Getenv(engineBinEnvironment)
	if bin == "" {
		if os.Getenv("TETRAL_TEST_EVIDENCE_DIR") != "" || os.Getenv("CI") != "" {
			t.Fatal("the test runner gave no built programs in " + engineBinEnvironment + "; declare engine-programs for this test")
		}
		t.Skip("requires the built programs of make build in " + engineBinEnvironment)
	}
	if _, err := os.Stat(filepath.Join(bin, "tetral-server")); err != nil { //nolint:gosec
		t.Fatalf("%s holds no tetral-server: %v", engineBinEnvironment, err)
	}
	return bin
}

func newEngineChain(t *testing.T) *engineChain {
	t.Helper()
	bin := engineBin(t)
	admin := storagetest.NewInstalledPostgreSQLAdminDB(t)
	return newEngineChainOn(t, bin, storagetest.RuntimeDatabaseURL(t, admin), admin)
}

func newEngineChainOnAnEmptyDatabase(t *testing.T) *engineChain {
	t.Helper()
	bin := engineBin(t)
	admin := storagetest.NewEmptyPostgreSQLAdminDB(t)
	return newEngineChainOn(t, bin, storagetest.RuntimeDatabaseURL(t, admin), admin)
}

func newEngineChainOn(t *testing.T, bin, databaseURL string, admin *sql.DB, initArgs ...string) *engineChain {
	t.Helper()
	c := &engineChain{t: t, bin: bin, home: filepath.Join(t.TempDir(), "home"), databaseURL: databaseURL, admin: admin, portBase: freePortBlock(t), initArgs: initArgs, developer: enginetest.NewDeveloper(t), lost: &atomic.Bool{}}
	c.entry = "http://" + net.JoinHostPort("127.0.0.1", strconv.Itoa(c.portBase))
	t.Cleanup(c.stopAll)
	return c
}

const (
	connectionsOfOneChain   = 25
	connectionsLeftToOthers = 50
	chainTestsAtOncePerCore = 2
	secondsToAskForTheLimit = 15
)

var chainTestsRunning = sync.OnceValue(func() chan struct{} {
	ctx, cancel := context.WithTimeout(context.Background(), secondsToAskForTheLimit*time.Second)
	defer cancel()
	atOnce := chainTestsAtOncePerCore * runtime.NumCPU()
	if limit, err := storagetest.ConnectionLimit(ctx); err == nil {
		atOnce = min(atOnce, (limit-connectionsLeftToOthers)/connectionsOfOneChain)
	}
	return make(chan struct{}, max(atOnce, 1))
})

func besideOtherTests(t *testing.T) {
	t.Helper()
	t.Parallel()
	running := chainTestsRunning()
	running <- struct{}{}
	t.Cleanup(func() { <-running })
}

var portBlocks = struct {
	sync.Mutex
	next  int
	taken map[int]bool
}{next: rand.IntN(enginePortBlocks), taken: map[int]bool{}} //nolint:gosec

func freePortBlock(t *testing.T) int {
	t.Helper()
	portBlocks.Lock()
	defer portBlocks.Unlock()
	for range enginePortBlocks {
		block := portBlocks.next
		portBlocks.next = (block + 1) % enginePortBlocks
		base := firstEnginePort + block*enginePortSpan
		free := !portBlocks.taken[block]
		for offset := 0; offset < enginePortSpan && free; offset++ {
			listener, err := net.Listen("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(base+offset)))
			if err != nil {
				free = false
				continue
			}
			_ = listener.Close()
		}
		if free {
			portBlocks.taken[block] = true
			t.Cleanup(func() {
				portBlocks.Lock()
				defer portBlocks.Unlock()
				delete(portBlocks.taken, block)
			})
			return base
		}
	}
	t.Fatal("no free block of ports")
	return 0
}

func (c *engineChain) command(ctx context.Context, stdin io.Reader, env []string, args ...string) (string, error) {
	c.t.Helper()
	cmd := exec.CommandContext(ctx, filepath.Join(c.bin, "tetral-server"), append([]string{"--home", c.home}, args...)...) //nolint:gosec
	cmd.Env = append(append([]string{"PATH=" + os.Getenv("PATH"), "HOME=" + os.Getenv("HOME")}, c.env...), env...)
	cmd.Stdin = stdin
	var output bytes.Buffer
	cmd.Stdout = &output
	cmd.Stderr = &output
	err := cmd.Run()
	c.outputs = append(c.outputs, output.String())
	return output.String(), err
}

func (c *engineChain) run(args ...string) string {
	c.t.Helper()
	return c.runWith(nil, args...)
}

func (c *engineChain) runWith(stdin io.Reader, args ...string) string {
	c.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	output, err := c.command(ctx, stdin, []string{"TETRAL_DATABASE_URL=" + c.databaseURL}, args...)
	if err != nil {
		c.t.Fatalf("tetral-server %s: %v\n%s%s", strings.Join(args, " "), err, output, c.namedLogTails(output))
	}
	return output
}

func (c *engineChain) namedLogTails(output string) string {
	var tails strings.Builder
	logs, _ := filepath.Glob(filepath.Join(c.home, "logs", "*.log"))
	for _, path := range logs {
		if !strings.Contains(output, path) {
			continue
		}
		data, err := os.ReadFile(path) //nolint:gosec
		if err != nil {
			continue
		}
		tails.WriteString("\n" + filepath.Base(path) + ":\n")
		if len(data) > 4000 {
			for _, line := range strings.Split(string(data[:len(data)-4000]), "\n") {
				if strings.Contains(line, `"level":"ERROR"`) || strings.Contains(line, `"level":"WARN"`) || !strings.HasPrefix(line, "{") {
					tails.WriteString(line + "\n")
				}
			}
			data = data[len(data)-4000:]
		}
		tails.Write(data)
	}
	return tails.String()
}

func (c *engineChain) init() {
	c.t.Helper()
	c.run(append([]string{"init", "--port-base", strconv.Itoa(c.portBase)}, c.initArgs...)...)
}

func (c *engineChain) start() {
	c.t.Helper()
	c.run("start")
}

func (c *engineChain) stop() {
	c.t.Helper()
	c.run("stop")
}

func (c *engineChain) stopAll() {
	failed := c.t.Failed()
	if _, err := os.Stat(filepath.Join(c.home, "run")); err == nil {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		_, _ = c.command(ctx, nil, nil, "stop")
	}
	undeclared, unexpected := c.recordsOf(`"event":"diagnostic.invalid_event"`), c.unexpectedErrors()
	if failed || unexpected != "" {
		c.t.Log(c.recordedFailures())
	}
	if undeclared != "" {
		c.t.Errorf("the processes wrote records their tables do not declare:%s", undeclared)
	}
	if unexpected != "" {
		c.t.Errorf("the processes recorded errors this test does not expect:%s", unexpected)
	}
}

func (c *engineChain) expectsErrors(events ...string) {
	c.expected = append(c.expected, events...)
}

func (c *engineChain) unexpectedErrors() string {
	const width = 700
	var found strings.Builder
	logs, _ := filepath.Glob(filepath.Join(c.home, "logs", "*.log"))
	for _, path := range logs {
		data, err := os.ReadFile(path) //nolint:gosec
		if err != nil {
			continue
		}
		for _, line := range strings.Split(string(data), "\n") {
			if !strings.Contains(line, `"level":"ERROR"`) {
				continue
			}
			var record struct {
				Event    string `json:"event"`
				Original string `json:"event.original"`
			}
			if json.Unmarshal([]byte(line), &record) == nil {
				event := record.Event
				if record.Original != "" {
					event = record.Original
				}
				if slices.Contains(c.expected, event) || slices.Contains(failuresOutside, event) || (c.lost.Load() && slices.Contains(failuresOfALoss, event)) {
					continue
				}
			}
			found.WriteString("\n" + filepath.Base(path) + ": " + shownRecord(line, width))
			var named struct {
				Input string `json:"runtime.input.id"`
			}
			if json.Unmarshal([]byte(line), &named) == nil && named.Input != "" {
				found.WriteString(c.recordsNaming(named.Input, width))
			}
		}
	}
	return found.String()
}

func (c *engineChain) recordsNaming(id string, width int) string {
	const kept = 40
	var lines []string
	logs, _ := filepath.Glob(filepath.Join(c.home, "logs", "*.log"))
	for _, path := range logs {
		data, err := os.ReadFile(path) //nolint:gosec
		if err != nil {
			continue
		}
		for _, line := range strings.Split(string(data), "\n") {
			if strings.Contains(line, `"`+id+`"`) {
				lines = append(lines, "\n\t"+filepath.Base(path)+": "+shownRecord(line, width))
			}
		}
	}
	return "\n\twhat the processes recorded of " + id + ":" + strings.Join(lines[max(0, len(lines)-kept):], "")
}

var (
	failuresOutside = []string{"provider_request_streamed_failed"}
	failuresOfALoss = []string{"workload.command_failed", "runtime_binding_handoff_incomplete", "runtime.binding.release_rejected", "runtime_declaration_rejected",
		"runtime_process_report_failed", "shutdown_drain_timeout", "script.session_ended"}
)

func shownRecord(line string, width int) string {
	var record map[string]any
	if json.Unmarshal([]byte(line), &record) != nil {
		return line[:min(len(line), width)]
	}
	for _, field := range []string{"time", "msg", "level", "trace_id", "span_id", "service.name", "service.version", "service.instance.id", "deployment.environment", "log.type", "event.kind", "workspace.id"} {
		delete(record, field)
	}
	shown, err := json.Marshal(record)
	if err != nil {
		return line[:min(len(line), width)]
	}
	return string(shown[:min(len(shown), width)])
}

func (c *engineChain) recordsOf(text string) string {
	const width = 700
	var found strings.Builder
	logs, _ := filepath.Glob(filepath.Join(c.home, "logs", "*.log"))
	for _, path := range logs {
		data, err := os.ReadFile(path) //nolint:gosec
		if err != nil {
			continue
		}
		for _, line := range strings.Split(string(data), "\n") {
			if strings.Contains(line, text) {
				found.WriteString("\n" + filepath.Base(path) + ": " + line[:min(len(line), width)])
			}
		}
	}
	return found.String()
}

func (c *engineChain) recordedFailures() string {
	const kept, width = 12, 2000
	var recorded strings.Builder
	recorded.WriteString("what the processes of the failed test recorded as a warning or an error:")
	logs, _ := filepath.Glob(filepath.Join(c.home, "logs", "*.log"))
	for _, path := range logs {
		data, err := os.ReadFile(path) //nolint:gosec
		if err != nil {
			continue
		}
		var lines []string
		for _, line := range strings.Split(string(data), "\n") {
			if strings.Contains(line, `"level":"ERROR"`) || strings.Contains(line, `"level":"WARN"`) || (line != "" && !strings.HasPrefix(line, "{")) {
				lines = append(lines, line[:min(len(line), width)])
			}
		}
		for _, line := range lines[max(0, len(lines)-kept):] {
			recorded.WriteString("\n" + filepath.Base(path) + ": " + line)
		}
	}
	return recorded.String()
}

func (c *engineChain) createWorkspace(name string) string {
	c.t.Helper()
	output := c.run("workspace", "create", name)
	lines := strings.Split(strings.TrimSpace(output), "\n")
	key := strings.TrimSpace(lines[len(lines)-1])
	if key == "" || strings.Contains(key, " ") {
		c.t.Fatalf("workspace create printed no key: %q", output)
	}
	return key
}

func (c *engineChain) pid(name string) int {
	c.t.Helper()
	data, err := os.ReadFile(filepath.Join(c.home, "run", name+".pid")) //nolint:gosec
	if err != nil {
		c.t.Fatalf("the PID of %s: %v", name, err)
	}
	pid, err := strconv.Atoi(strings.Fields(string(data))[0])
	if err != nil {
		c.t.Fatal(err)
	}
	return pid
}

func (c *engineChain) kill(name string) {
	c.t.Helper()
	pid := c.pid(name)
	c.lost.Store(true)
	if err := syscall.Kill(pid, syscall.SIGKILL); err != nil {
		c.t.Fatalf("kill %s: %v", name, err)
	}
	for deadline := time.Now().Add(10 * time.Second); anyThreadRuns(pid); time.Sleep(50 * time.Millisecond) {
		if time.Now().After(deadline) {
			c.t.Fatalf("%s did not end", name)
		}
	}
}

func (c *engineChain) replaces(name string, signal syscall.Signal) int {
	c.t.Helper()
	pid := c.pid(name)
	logged := filepath.Join(c.home, "logs", name+".log")
	gone := append([]int{pid}, childrenOf(pid)...)
	c.lost.Store(true)
	if err := syscall.Kill(pid, signal); err != nil {
		c.t.Fatalf("signal %s: %v", name, err)
	}
	c.eventually(name+" and the processes it started end", 2*time.Minute, func() (bool, string) {
		for _, each := range gone {
			if anyThreadRuns(each) {
				return false, strconv.Itoa(each)
			}
		}
		return true, ""
	})
	locked, held := filepath.Join(c.home, "run", name+".lock"), ""
	c.eventually("the run lock of "+name+" is free", 2*time.Minute, func() (bool, string) {
		file, err := os.Open(locked) //nolint:gosec
		if err != nil {
			return false, err.Error()
		}
		defer func() { _ = file.Close() }()
		if err := syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil { //nolint:gosec
			held = strings.Join(holdersOf(locked), ", ")
			return false, "held by " + held
		}
		return true, ""
	})
	if held != "" {
		c.t.Logf("the run lock of %s was held by %s after its process %d ended", name, held, pid)
	}
	record, err := os.ReadFile(filepath.Join(c.home, "run", name+".pid")) //nolint:gosec
	if err != nil {
		c.t.Fatal(err)
	}
	fields := strings.Fields(string(record))
	if len(fields) != 3 {
		c.t.Fatalf("the PID record of %s is %q", name, record)
	}
	log, err := os.OpenFile(logged, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600) //nolint:gosec
	if err != nil {
		c.t.Fatal(err)
	}
	cmd := exec.Command(filepath.Join(c.bin, "tetral-server"), "--home", c.home, "exec", name) //nolint:gosec
	cmd.Env = append(append([]string{"PATH=" + os.Getenv("PATH"), "HOME=" + os.Getenv("HOME")}, c.env...), "TETRAL_DATABASE_URL="+c.databaseURL)
	cmd.Stdout, cmd.Stderr = log, log
	if err := cmd.Start(); err != nil {
		c.t.Fatal(err)
	}
	ended := make(chan struct{})
	go func() {
		_ = cmd.Wait()
		close(ended)
	}()
	c.t.Cleanup(func() {
		_ = cmd.Process.Signal(syscall.SIGTERM)
		select {
		case <-ended:
		case <-time.After(time.Minute):
			_ = cmd.Process.Kill()
			<-ended
		}
		_ = log.Close()
	})
	if err := os.WriteFile(filepath.Join(c.home, "run", name+".pid"), fmt.Appendf(nil, "%d %s %s\n", cmd.Process.Pid, fields[1], fields[2]), 0o600); err != nil { //nolint:gosec
		c.t.Fatal(err)
	}
	c.run("status", "--wait", "60", "--pid", strconv.Itoa(cmd.Process.Pid), name)
	if name != "script-host" && !c.startedIn(logged, cmd.Process.Pid) {
		c.t.Errorf("the log of %s holds no start record of the process %d that replaced the process %d", name, cmd.Process.Pid, pid)
	}
	return pid
}

func (c *engineChain) startedIn(path string, pid int) bool {
	data, err := os.ReadFile(path) //nolint:gosec
	if err != nil {
		return false
	}
	for _, line := range strings.Split(string(data), "\n") {
		var record struct {
			Event string `json:"event"`
			PID   int    `json:"process.pid"`
		}
		if json.Unmarshal([]byte(line), &record) == nil && record.Event == "workload.started" && record.PID == pid {
			return true
		}
	}
	return false
}

func processAlive(pid int) bool {
	data, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return false
	}
	fields := strings.Fields(string(data))
	return len(fields) > 2 && fields[2] != "Z"
}

func anyThreadRuns(pid int) bool {
	threads, _ := filepath.Glob(fmt.Sprintf("/proc/%d/task/*/stat", pid))
	for _, thread := range threads {
		data, err := os.ReadFile(thread) //nolint:gosec
		if err != nil {
			continue
		}
		stat := string(data)
		if after := strings.LastIndexByte(stat, ')'); after >= 0 && len(stat) > after+2 && stat[after+2] != 'Z' {
			return true
		}
	}
	return false
}

func holdersOf(path string) []string {
	var holders []string
	links, _ := filepath.Glob("/proc/[0-9]*/fd/*")
	for _, link := range links {
		if target, err := os.Readlink(link); err == nil && target == path {
			pid := strings.Split(link, "/")[2]
			name, _ := os.ReadFile("/proc/" + pid + "/comm") //nolint:gosec
			holders = append(holders, pid+" "+strings.TrimSpace(string(name)))
		}
	}
	return holders
}

func liveThreads(pid int) string {
	name, _ := os.ReadFile(fmt.Sprintf("/proc/%d/comm", pid)) //nolint:gosec
	threads, _ := filepath.Glob(fmt.Sprintf("/proc/%d/task/*", pid))
	counts := map[string]int{}
	for _, thread := range threads {
		data, err := os.ReadFile(thread + "/stat") //nolint:gosec
		if err != nil {
			continue
		}
		stat := string(data)
		after := strings.LastIndexByte(stat, ')')
		if after < 0 || len(stat) <= after+2 || stat[after+2] == 'Z' {
			continue
		}
		wait, _ := os.ReadFile(thread + "/wchan") //nolint:gosec
		counts[string(stat[after+2])+" "+string(wait)]++
	}
	return fmt.Sprintf("%s, threads by state and wait %v", strings.TrimSpace(string(name)), counts)
}

func (c *engineChain) writeRuntime(id string, grpcOffset, httpOffset, capacity int) {
	c.t.Helper()
	body, err := json.Marshal(map[string]any{
		"id":           id,
		"grpc_address": net.JoinHostPort("127.0.0.1", strconv.Itoa(c.portBase+grpcOffset)),
		"http_address": net.JoinHostPort("127.0.0.1", strconv.Itoa(c.portBase+httpOffset)),
		"capacity":     capacity,
	})
	if err != nil {
		c.t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(c.home, "runtimes", id+".json"), body, 0o600); err != nil {
		c.t.Fatal(err)
	}
}

func (c *engineChain) removeRuntime(id string) {
	c.t.Helper()
	if err := os.Remove(filepath.Join(c.home, "runtimes", id+".json")); err != nil {
		c.t.Fatal(err)
	}
}

type publicAnswer struct {
	status int
	header http.Header
	body   []byte
}

func (a publicAnswer) json(t *testing.T) map[string]any {
	t.Helper()
	var value map[string]any
	if err := json.Unmarshal(a.body, &value); err != nil {
		t.Fatalf("answer %d is not JSON: %s", a.status, a.body)
	}
	return value
}

func (c *engineChain) call(method, path string, header http.Header, body any) publicAnswer {
	c.t.Helper()
	return c.callMarked(false, method, path, header, body)
}

func (c *engineChain) callMeantToBeRefused(method, path string, header http.Header, body any) publicAnswer {
	c.t.Helper()
	return c.callMarked(true, method, path, header, body)
}

func (c *engineChain) callMarked(invalid bool, method, path string, header http.Header, body any) publicAnswer {
	c.t.Helper()
	var reader io.Reader
	if body != nil {
		data, err := json.Marshal(body)
		if err != nil {
			c.t.Fatal(err)
		}
		reader = bytes.NewReader(data)
	}
	request, err := http.NewRequest(method, c.entry+path, reader)
	if err != nil {
		c.t.Fatal(err)
	}
	for name, values := range header {
		request.Header[name] = values
	}
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	if invalid {
		request = enginetest.InvalidRequest(request)
	}
	response, err := (&http.Client{Timeout: 30 * time.Second, Transport: c.developer.Transport(http.DefaultTransport)}).Do(request)
	if err != nil {
		c.t.Fatalf("%s %s: %v", method, path, err)
	}
	defer func() { _ = response.Body.Close() }()
	data, err := io.ReadAll(response.Body)
	if err != nil {
		c.t.Fatal(err)
	}
	return publicAnswer{status: response.StatusCode, header: response.Header, body: data}
}

func (c *engineChain) callForm(path, key string, fields map[string]string, files map[string][]byte) publicAnswer {
	c.t.Helper()
	return c.callFormAs(path, apiKey(key), fields, files)
}

func (c *engineChain) callFormAs(path string, header http.Header, fields map[string]string, files map[string][]byte) publicAnswer {
	c.t.Helper()
	var body bytes.Buffer
	form := multipart.NewWriter(&body)
	for _, name := range slices.Sorted(maps.Keys(fields)) {
		if err := form.WriteField(name, fields[name]); err != nil {
			c.t.Fatal(err)
		}
	}
	for _, name := range slices.Sorted(maps.Keys(files)) {
		part, err := form.CreateFormFile(name, name)
		if err != nil {
			c.t.Fatal(err)
		}
		if _, err := part.Write(files[name]); err != nil {
			c.t.Fatal(err)
		}
	}
	if err := form.Close(); err != nil {
		c.t.Fatal(err)
	}
	request, err := http.NewRequest(http.MethodPost, c.entry+path+"", &body)
	if err != nil {
		c.t.Fatal(err)
	}
	request.Header = header.Clone()
	request.Header.Set("Content-Type", form.FormDataContentType())
	response, err := (&http.Client{Timeout: 30 * time.Second, Transport: c.developer.Transport(http.DefaultTransport)}).Do(request)
	if err != nil {
		c.t.Fatalf("POST %s: %v", path, err)
	}
	defer func() { _ = response.Body.Close() }()
	data, err := io.ReadAll(response.Body)
	if err != nil {
		c.t.Fatal(err)
	}
	return publicAnswer{status: response.StatusCode, header: response.Header, body: data}
}

func apiKey(key string) http.Header { return http.Header{"X-Api-Key": {key}} }

func (c *engineChain) createAgent(key, name string) string {
	c.t.Helper()
	return c.createAgentOf(key, name, anthropicModel)
}

func (c *engineChain) createAgentOf(key, name, model string) string {
	c.t.Helper()
	answer := c.call(http.MethodPost, "/v1/agents", apiKey(key), map[string]any{"name": name, "model": model})
	if answer.status != http.StatusOK && answer.status != http.StatusCreated {
		c.t.Fatalf("create agent: %d %s", answer.status, answer.body)
	}
	id, _ := answer.json(c.t)["id"].(string)
	return id
}

func (c *engineChain) listAgents(key string) []string {
	c.t.Helper()
	answer := c.call(http.MethodGet, "/v1/agents", apiKey(key), nil)
	if answer.status != http.StatusOK {
		c.t.Fatalf("list agents: %d %s", answer.status, answer.body)
	}
	data, _ := answer.json(c.t)["data"].([]any)
	ids := []string{}
	for _, item := range data {
		if id, ok := item.(map[string]any)["id"].(string); ok {
			ids = append(ids, id)
		}
	}
	return ids
}

func (c *engineChain) createSession(key, agent string) string {
	c.t.Helper()
	answer := c.call(http.MethodPost, "/v1/sessions", apiKey(key), map[string]any{"agent": agent, "vault_ids": []string{}})
	if answer.status != http.StatusOK && answer.status != http.StatusCreated {
		c.t.Fatalf("create session: %d %s", answer.status, answer.body)
	}
	id, _ := answer.json(c.t)["id"].(string)
	return id
}

func (c *engineChain) sendMessage(key, session, text string) string {
	c.t.Helper()
	answer := c.call(http.MethodPost, "/v1/sessions/"+session+"/events", apiKey(key), map[string]any{"events": []any{map[string]any{
		"type": "user.message", "content": []any{map[string]any{"type": "text", "text": text}},
	}}})
	if answer.status != http.StatusOK && answer.status != http.StatusCreated && answer.status != http.StatusAccepted {
		c.t.Fatalf("send message: %d %s", answer.status, answer.body)
	}
	data, _ := answer.json(c.t)["data"].([]any)
	if len(data) == 0 {
		return ""
	}
	id, _ := data[0].(map[string]any)["id"].(string)
	return id
}

func (c *engineChain) eventually(what string, limit time.Duration, check func() (bool, string)) {
	c.t.Helper()
	deadline := time.Now().Add(limit)
	for pause := 10 * time.Millisecond; ; pause = min(pause*2, 100*time.Millisecond) {
		ok, state := check()
		if ok {
			return
		}
		if time.Now().After(deadline) {
			c.t.Fatalf("%s within %s; last state: %s", what, limit, state)
		}
		time.Sleep(pause)
	}
}

func (c *engineChain) homeFilesHolding(secret string) []string {
	c.t.Helper()
	var holding []string
	err := filepath.WalkDir(c.home, func(path string, entry os.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if bytes.Contains(data, []byte(secret)) {
			holding = append(holding, strings.TrimPrefix(path, c.home+"/"))
		}
		return nil
	})
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		c.t.Fatal(err)
	}
	return holding
}
