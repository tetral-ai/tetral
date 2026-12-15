package launcher

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protowire"

	"github.com/tetral-ai/tetral/internal/roletoken"
)

const (
	codeModeService   = "/codex.code_mode.v1.CodeModeHost/"
	scriptHostSession = "engine-session-of-the-stop"
	ordinaryGrace     = time.Second
	testedDrainLimit  = 4 * time.Second
	stopSlack         = 750 * time.Millisecond
)

type rawCodec struct{}

func (rawCodec) Marshal(v any) ([]byte, error) { return *v.(*[]byte), nil }

func (rawCodec) Unmarshal(data []byte, v any) error {
	*v.(*[]byte) = append([]byte(nil), data...)
	return nil
}

func (rawCodec) Name() string { return "proto" }

type exited struct {
	at     time.Time
	status *os.ProcessState
}

type stopFixture struct {
	t       *testing.T
	bin     string
	home    Home
	plan    plan
	private ed25519.PrivateKey
}

func newStopFixture(t *testing.T) *stopFixture {
	t.Helper()
	bin := os.Getenv("TETRAL_TEST_ENGINE_BIN")
	if bin == "" {
		t.Skip("requires the built programs of make build in TETRAL_TEST_ENGINE_BIN")
	}
	for _, program := range []string{"tetral-server", "tetral-script-host", "codex-code-mode-host"} {
		if _, err := os.Stat(filepath.Join(bin, program)); err != nil { //nolint:gosec
			t.Fatalf("TETRAL_TEST_ENGINE_BIN holds no %s: %v", program, err)
		}
	}
	t.Setenv(scriptHostDrainLimitSetting, strconv.FormatInt(testedDrainLimit.Milliseconds(), 10))
	home := Home{Dir: t.TempDir()}
	for _, dir := range []string{home.LogsDir(), home.runDir()} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	public, private, err := roletoken.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	f := &stopFixture{t: t, bin: bin, home: home, private: private}
	f.plan = plan{home: home, binDir: bin, bun: "bun", settings: Settings{DatabaseURL: "postgres://127.0.0.1:1/none", PortBase: freeScriptHostPorts(t)},
		secrets: Secrets{RolePrivateKey: private, RolePublicKey: roletoken.EncodePublicKey(public)}}
	t.Cleanup(func() {
		if _, err := os.Stat(home.runDir()); err == nil {
			_ = home.stopAll(f.names())
		}
	})
	return f
}

func freeScriptHostPorts(t *testing.T) int {
	t.Helper()
	folder := filepath.Join(os.TempDir(), "tetral-script-host-test-ports")
	if err := os.MkdirAll(folder, 0o700); err != nil {
		t.Fatal(err)
	}
	low, high := 61000-portScriptHostGRPC, 65000-portScriptHostHTTP
	span := high - low
	start := os.Getpid() % span
	for step := range span {
		base := low + (start+step)%span
		locks, ok := lockPorts(folder, base+portScriptHostGRPC, base+portScriptHostHTTP)
		if !ok {
			continue
		}
		t.Cleanup(func() {
			for _, lock := range locks {
				_ = lock.Close()
			}
		})
		return base
	}
	t.Fatal("no free pair of ports for the script host")
	return 0
}

func lockPorts(folder string, ports ...int) ([]*os.File, bool) {
	var locks []*os.File
	release := func() {
		for _, lock := range locks {
			_ = lock.Close()
		}
	}
	for _, port := range ports {
		lock, err := os.OpenFile(filepath.Join(folder, strconv.Itoa(port)), os.O_CREATE|os.O_WRONLY, 0o600)
		if err != nil {
			release()
			return nil, false
		}
		locks = append(locks, lock)
		if syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB) != nil {
			release()
			return nil, false
		}
		listener, err := net.Listen("tcp", loopback(port))
		if err != nil {
			release()
			return nil, false
		}
		_ = listener.Close()
	}
	return locks, true
}

func (f *stopFixture) names() []string {
	entries, _ := os.ReadDir(f.home.runDir())
	var names []string
	for _, entry := range entries {
		if name, ok := strings.CutSuffix(entry.Name(), ".pid"); ok {
			names = append(names, name)
		}
	}
	return names
}

func (f *stopFixture) watch(c *child) <-chan exited {
	ended := make(chan exited, 1)
	go func() {
		<-c.exited
		ended <- exited{at: time.Now(), status: c.cmd.ProcessState}
	}()
	return ended
}

func (f *stopFixture) scriptHost() (*child, <-chan exited) {
	f.t.Helper()
	for _, prog := range f.plan.programs(nil) {
		if prog.name != "script-host" {
			continue
		}
		if want := testedDrainLimit + scriptHostStopMargin; prog.stopGrace != want {
			f.t.Fatalf("the script host's stop grace is %s; want its drain limit and %s, %s", prog.stopGrace, scriptHostStopMargin, want)
		}
		started, err := f.plan.spawn(prog)
		if err != nil {
			f.t.Fatalf("the start of the script host: %v", err)
		}
		ended := f.watch(started)
		if err := started.awaitReady(context.Background(), time.Now().Add(30*time.Second)); err != nil {
			f.t.Fatalf("the script host %v: %s", err, f.log("script-host"))
		}
		return started, ended
	}
	f.t.Fatal("the launcher plans no script host")
	return nil, nil
}

func (f *stopFixture) stubborn() <-chan exited {
	f.t.Helper()
	dir := f.t.TempDir()
	marker := filepath.Join(dir, "trapped")
	script := "#!/bin/sh\ntrap '' TERM\n: > " + marker + "\nwhile :; do sleep 0.05; done\n"
	path := filepath.Join(dir, "stubborn")
	if err := os.WriteFile(path, []byte(script), 0o700); err != nil { //nolint:gosec
		f.t.Fatal(err)
	}
	started, err := f.plan.spawn(program{name: "stubborn", role: roletoken.RoleEntry, command: []string{path}, stopGrace: ordinaryGrace})
	if err != nil {
		f.t.Fatalf("the start of the service that ignores SIGTERM: %v", err)
	}
	ended := f.watch(started)
	deadline := time.Now().Add(10 * time.Second)
	for {
		if _, err := os.Stat(marker); err == nil {
			break
		}
		if time.Now().After(deadline) {
			f.t.Fatal("the service that ignores SIGTERM did not set its trap")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if _, live := f.home.livePID("stubborn"); !live {
		f.t.Fatal("the launcher does not see the service that ignores SIGTERM as running")
	}
	return ended
}

func (f *stopFixture) connect() *grpc.ClientConn {
	f.t.Helper()
	conn, err := grpc.NewClient(f.plan.addr(portScriptHostGRPC),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.ForceCodec(rawCodec{}))) //nolint:staticcheck
	if err != nil {
		f.t.Fatal(err)
	}
	f.t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func (f *stopFixture) context() context.Context {
	f.t.Helper()
	token, err := roletoken.Sign(f.private, roletoken.RoleRuntime)
	if err != nil {
		f.t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	f.t.Cleanup(cancel)
	return metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+token, "tetral-session-id", scriptHostSession)
}

func serverStream(ctx context.Context, f *stopFixture, conn *grpc.ClientConn, method string, request []byte) grpc.ClientStream {
	f.t.Helper()
	stream, err := conn.NewStream(ctx, &grpc.StreamDesc{ServerStreams: true}, codeModeService+method)
	if err != nil {
		f.t.Fatalf("%s: %v", method, err)
	}
	if err := stream.SendMsg(&request); err != nil {
		f.t.Fatalf("%s: %v", method, err)
	}
	if err := stream.CloseSend(); err != nil {
		f.t.Fatalf("%s: %v", method, err)
	}
	return stream
}

func fields(message []byte, number protowire.Number) [][]byte {
	var found [][]byte
	for len(message) > 0 {
		num, typ, n := protowire.ConsumeTag(message)
		if n < 0 {
			return found
		}
		message = message[n:]
		if num == number && typ == protowire.BytesType {
			value, m := protowire.ConsumeBytes(message)
			if m < 0 {
				return found
			}
			found = append(found, value)
			message = message[m:]
			continue
		}
		m := protowire.ConsumeFieldValue(num, typ, message)
		if m < 0 {
			return found
		}
		message = message[m:]
	}
	return found
}

func field(message []byte, path ...protowire.Number) []byte {
	for _, number := range path {
		found := fields(message, number)
		if len(found) == 0 {
			return nil
		}
		message = found[0]
	}
	return message
}

func receive(f *stopFixture, stream grpc.ClientStream, what string) []byte {
	f.t.Helper()
	var message []byte
	if err := stream.RecvMsg(&message); err != nil {
		f.t.Fatalf("%s: %v", what, err)
	}
	return message
}

func (f *stopFixture) openAndRun(ctx context.Context, conn *grpc.ClientConn, source string) (grpc.ClientStream, grpc.ClientStream, string) {
	f.t.Helper()
	session := serverStream(ctx, f, conn, "OpenSession", nil)
	id := string(field(receive(f, session, "SessionOpened"), 1, 1))
	if id == "" {
		f.t.Fatal("the first session event names no session")
	}
	var request []byte
	request = protowire.AppendTag(request, 1, protowire.BytesType)
	request = protowire.AppendString(request, id)
	request = protowire.AppendTag(request, 2, protowire.BytesType)
	request = protowire.AppendString(request, "execution-of-the-stop")
	request = protowire.AppendTag(request, 3, protowire.BytesType)
	request = protowire.AppendString(request, "tool-call-of-the-stop")
	request = protowire.AppendTag(request, 4, protowire.BytesType)
	request = protowire.AppendString(request, source)
	execution := serverStream(ctx, f, conn, "Execute", request)
	if field(receive(f, execution, "ExecutionStarted"), 1) == nil {
		f.t.Fatal("the first execute event is not ExecutionStarted")
	}
	return session, execution, id
}

func (f *stopFixture) onlyChild(pid int) int {
	f.t.Helper()
	tasks, err := filepath.Glob("/proc/" + strconv.Itoa(pid) + "/task/*/children")
	if err != nil {
		f.t.Fatal(err)
	}
	var children []string
	for _, task := range tasks {
		data, err := os.ReadFile(task) //nolint:gosec
		if err == nil {
			children = append(children, strings.Fields(string(data))...)
		}
	}
	if len(children) != 1 {
		f.t.Fatalf("the script host runs %d processes; want one", len(children))
	}
	child, err := strconv.Atoi(children[0])
	if err != nil {
		f.t.Fatal(err)
	}
	return child
}

func (f *stopFixture) stop() (<-chan error, *bytes.Buffer, time.Time) {
	f.t.Helper()
	var output bytes.Buffer
	cmd := exec.Command(filepath.Join(f.bin, "tetral-server"), "--home", f.home.Dir, "stop") //nolint:gosec
	cmd.Env = []string{"PATH=" + os.Getenv("PATH")}
	cmd.Stdout = &output
	cmd.Stderr = &output
	began := time.Now()
	if err := cmd.Start(); err != nil {
		f.t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	return done, &output, began
}

func (f *stopFixture) log(name string) string {
	data, _ := os.ReadFile(f.home.LogFile(name))
	return string(data)
}

func (f *stopFixture) records(event string) []map[string]any {
	var found []map[string]any
	for _, line := range strings.Split(f.log("script-host"), "\n") {
		var record map[string]any
		if json.Unmarshal([]byte(line), &record) == nil && record["event"] == event {
			found = append(found, record)
		}
	}
	return found
}

func processGone(pid int) bool {
	_, err := os.Stat("/proc/" + strconv.Itoa(pid))
	return errors.Is(err, fs.ErrNotExist)
}

func drain(stream grpc.ClientStream) error {
	for {
		var message []byte
		if err := stream.RecvMsg(&message); err != nil {
			return err
		}
	}
}

func signalOf(state *os.ProcessState) syscall.Signal {
	if status, ok := state.Sys().(syscall.WaitStatus); ok && status.Signaled() {
		return status.Signal()
	}
	return 0
}

func TestStopKillsAStubbornServiceAtItsOwnGraceWhileTheScriptHostFinishesItsScript(t *testing.T) {
	f := newStopFixture(t)
	stubbornEnded := f.stubborn()
	scriptHost, scriptHostEnded := f.scriptHost()
	conn := f.connect()
	ctx := f.context()
	session, execution, id := f.openAndRun(ctx, conn, `const end = Date.now() + 2000; while (Date.now() < end) {} text("finished");`)
	scriptStarted := time.Now()
	host := f.onlyChild(scriptHost.cmd.Process.Pid)

	done, output, began := f.stop()
	outcome := receive(f, execution, "the outcome of the running script")
	finished := time.Now()
	if text := string(field(outcome, 2, 2, 1, 1)); text != "finished" {
		t.Fatalf("the running script ended with %q; want it to finish", text)
	}
	var request, response []byte
	request = protowire.AppendTag(request, 1, protowire.BytesType)
	request = protowire.AppendString(request, id)
	if err := conn.Invoke(ctx, codeModeService+"CloseSession", &request, &response); err != nil {
		t.Fatalf("CloseSession during the drain: %v", err)
	}
	if err := drain(session); !errors.Is(err, io.EOF) {
		t.Fatalf("the closed session's stream ended with %v; want its clean end", err)
	}

	var stopErr error
	select {
	case stopErr = <-done:
	case <-time.After(time.Minute):
		t.Fatal("tetral-server stop did not return within a minute")
	}
	returned := time.Now()
	if stopErr != nil {
		t.Fatalf("tetral-server stop: %v: %s", stopErr, output)
	}
	for _, name := range []string{"stubborn", "script-host"} {
		if !strings.Contains(output.String(), name+" stopped") {
			t.Fatalf("tetral-server stop reported %q; want %s stopped", output, name)
		}
		if _, err := os.Stat(f.home.pidFile(name)); err == nil {
			t.Fatalf("tetral-server stop left the PID file of %s", name)
		}
	}

	stubborn := <-stubbornEnded
	if signal := signalOf(stubborn.status); signal != syscall.SIGKILL {
		t.Fatalf("the service that ignores SIGTERM ended by %v; want SIGKILL", stubborn.status)
	}
	if after := stubborn.at.Sub(began); after < ordinaryGrace || after > ordinaryGrace+stopSlack {
		t.Fatalf("the service that ignores SIGTERM was killed %s after the stop; want its own grace of %s", after, ordinaryGrace)
	}
	ended := <-scriptHostEnded
	if !ended.status.Success() {
		t.Fatalf("the script host ended with %v; want a clean exit", ended.status)
	}
	if ran := finished.Sub(scriptStarted); ran < 2*time.Second-stopSlack {
		t.Fatalf("the script finished %s after it started; want its two seconds", ran)
	}
	if !ended.at.After(stubborn.at) || !ended.at.After(finished) {
		t.Fatal("the script host ended before the stubborn service was killed or before its script finished")
	}
	if after := ended.at.Sub(began); after > testedDrainLimit {
		t.Fatalf("the script host ended %s after the stop; want it within its drain limit of %s", after, testedDrainLimit)
	}
	if late := returned.Sub(ended.at); late > stopSlack {
		t.Fatalf("tetral-server stop returned %s after the last process ended; want it at once", late)
	}
	if !processGone(host) {
		t.Fatalf("the code-mode host %d outlived the script host", host)
	}
	if drains := f.records("scripthost.drain_started"); len(drains) != 1 {
		t.Fatalf("the script host wrote %d drain records; want one: %s", len(drains), f.log("script-host"))
	}
	for _, event := range []string{"scripthost.host_exited", "scripthost.sessions_closed", "workload.command_failed"} {
		if found := f.records(event); len(found) != 0 {
			t.Fatalf("the script host wrote %s: %v", event, found)
		}
	}
}

func TestStopEndsANeverEndingScriptAtTheDrainLimitAndLeavesNoProcess(t *testing.T) {
	f := newStopFixture(t)
	scriptHost, scriptHostEnded := f.scriptHost()
	conn := f.connect()
	ctx := f.context()
	session, execution, _ := f.openAndRun(ctx, conn, `for (;;) {}`)
	host := f.onlyChild(scriptHost.cmd.Process.Pid)

	done, output, began := f.stop()
	var stopErr error
	select {
	case stopErr = <-done:
	case <-time.After(time.Minute):
		t.Fatal("tetral-server stop did not return within a minute")
	}
	returned := time.Now()
	if stopErr != nil {
		t.Fatalf("tetral-server stop: %v: %s", stopErr, output)
	}
	if took := returned.Sub(began); took < testedDrainLimit || took > testedDrainLimit+2*stopSlack {
		t.Fatalf("tetral-server stop took %s; want the drain limit of %s", took, testedDrainLimit)
	}
	ended := <-scriptHostEnded
	if !ended.status.Success() {
		t.Fatalf("the script host ended with %v; want a clean exit after the drain limit", ended.status)
	}
	if !processGone(host) {
		t.Fatalf("the code-mode host %d outlived the script host", host)
	}
	for what, stream := range map[string]grpc.ClientStream{"the script": execution, "the session": session} {
		if err := drain(stream); status.Code(err) != codes.Unavailable {
			t.Fatalf("the stream of %s ended with %v; want UNAVAILABLE", what, err)
		}
	}
	closes := f.records("scripthost.sessions_closed")
	if len(closes) != 1 || closes[0]["reason"] != "drain_limit" || fmt.Sprint(closes[0]["closed.count"]) != "1" {
		t.Fatalf("the script host recorded the forced close as %v; want one close of one session by the drain limit", closes)
	}
	if found := f.records("scripthost.host_exited"); len(found) != 0 {
		t.Fatalf("the script host wrote host_exited for its own stop: %v", found)
	}
}
