package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"

	"github.com/tetral-ai/tetral/integration/enginetest"
	"github.com/tetral-ai/tetral/internal/launcher"
	"github.com/tetral-ai/tetral/internal/protocol"
	"github.com/tetral-ai/tetral/internal/roletoken"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
	providergatewayv1 "github.com/tetral-ai/tetral/services/gateway/gen/tetral/provider_gateway/v1"
)

const (
	scriptLostWords       = "The script stopped before it finished."
	scriptInterruptWords  = "The script was stopped because the turn was interrupted."
	scriptTurnEndWords    = "The script was stopped because the turn ended."
	scriptNoHostWords     = "The script could not be started and did not run."
	scriptStormReviewMs   = 3000
	scriptStormStirs      = 24
	scriptStormSureEvery  = 2
	scriptStormPairsEvery = 3
	scriptLingers         = "setTimeout(done, 600000)"
	scriptStormRounds     = 5
	scriptStormWindow     = 32_000
	scriptStormReported   = 15_000
	scriptStormChildWords = "One child of it runs a command."
	scriptStormChildExit  = 17
	scriptStormCeiling    = 16_000
	scriptStormLongText   = 6_000
)

var scriptStormSeeds = []uint64{20261210, 53, 977}

var (
	scriptStormStep       = regexp.MustCompile(`attempt\("([^"]+)"`)
	scriptStormCell       = regexp.MustCompile(`^Script running with cell ID (\d+)`)
	scriptStormNotice     = regexp.MustCompile(`^Script with cell ID (\d+) is no longer running\.`)
	scriptStormWatchedEnd = regexp.MustCompile(`^Script with cell ID (\d+) (?:completed|failed|terminated)\n`)
	scriptStormListed     = regexp.MustCompile(`(?m)^\d+\. (\S+) (.*): (completed|failed)$`)
	scriptStormExits      = []int{0, 3, 7}
	scriptStormAnswer     = regexp.MustCompile(`(?:out of|answer to|pressed for) (evt_[0-9a-f]{16})`)
	scriptStormEndedUnrun = regexp.MustCompile(`^(Tool execution outcome is unknown|The tool call was not executed)`)
	scriptStormQuiet      = regexp.MustCompile(`attempt\("([^"]+)", \(\) => tools\.list_agents\(\{\}\)\)`)
)

func scriptStormMustReach() []string {
	return []string{
		"scripts the model ran", "waits the model made", "calls of a script", "calls of a script sent to the machine", "calls of a script its client answered",
		"calls of a script its developer allowed", "calls of a script its developer denied", "scripts that did not parse", "scripts that threw",
		"Runtimes killed", "script hosts killed", "script hosts stopped", "interrupts", "interrupts right before a kill", "streams resumed",
		"scripts lost while their first call was open", "scripts lost while a wait for them was open", "scripts lost after they yielded",
		"scripts lost with a call at the machine", "scripts lost with a call at their client", "scripts lost with a call at their developer",
		"scripts an interrupt ended right before a kill",
		"calls of a script sent to a local MCP server", "calls of a script a remote MCP server answered", "calls a remote MCP server got", "remote MCP servers that left",
		"scripts lost with a call at a remote MCP server", "scripts lost while a reviewer judged their call", "scripts lost with a result of a call on its way",
		"reviews that allowed a call of a script", "reviews that denied a call of a script", "reviews that gave no verdict", "reviews that ended with no answer",
		"children a script opened", "requests of a child that runs scripts", "scripts the end of their turn stopped",
		"requests for the end of a call that were lost",
		"machines an ephemeral computer was given", "calls of a script sent to the machine of an ephemeral computer",
		"summaries the model was asked for", "histories a summary replaced", "summaries that kept what a request had shown", "scripts lost in a Session whose history a summary replaces",
		"summaries asked with the history of the request before them", "summaries asked of a history without its kept part", "summaries asked of nothing but the prompt, all the history being kept",
		"summaries asked beside a request that arrived before them", "summaries asked beside a request that arrived after them",
		"commands of a child's script that ended with another exit code than 0 and whose report the script and the child's model read",
		"tool lists a remote MCP server changed", "remote MCP sign-ins that fell due", "remote MCP sign-ins renewed while a call of another Session stayed open at the server", "Runtimes stopped", "links to the script host cut", "approvals given in another order than asked",
		"children archived while they waited", "calls of a tool a remote MCP server lists now and then",
		"results stored but not read when their Runtime was killed", "results not stored when their Runtime was killed",
		"lost scripts the first request after the fault told of", "calls of the now-and-then tool sent under a tool list that holds it",
		"yielded scripts the first request after the loss of their host told of", "lost scripts whose end lists each call they made",
		"lost scripts that made no call and whose end lists none",
		"requests to the model that name the now-and-then tool",
		"commands that ended with another exit code than 0 and whose report their script and the model read",
		"calls a machine reported after the storm saw their result",
		"requests for a summary that offer execute as their thread's stored prompt describes it",
		"requests after a summary replaced the history that offer execute as the swap stored it",
		"requests that offer execute as the stored prompt describes it after their thread was loaded again",
		"requests that offer another description of execute than before the swap that stored it",
	}
}

func scriptStormHeldAt() map[string]string {
	return map[string]string{
		"machine": "scripts lost with a call at the machine", "client": "scripts lost with a call at their client", "developer": "scripts lost with a call at their developer",
		"server": "scripts lost with a call at a remote MCP server", "reviewer": "scripts lost while a reviewer judged their call", "write": "scripts lost with a result of a call on its way",
	}
}

type scriptHost struct {
	pid   int
	ended chan struct{}
}

const lostRequestsForACallsEnd = 2

func (r *relay) losesARequestForACallsEnd(lost map[string]int) *heldCall {
	r.t.Helper()
	cut := r.hold("AwaitToolCall", beforeTheCall, func(request []byte) bool {
		var asked agentcontrollerv1.AwaitToolCallRequest
		if proto.Unmarshal(request, &asked) != nil || lost[asked.GetToolUseEventId()] == lostRequestsForACallsEnd {
			return false
		}
		lost[asked.GetToolUseEventId()]++
		return true
	})
	cut.lose()
	return cut
}

func (c *engineChain) startScriptHost() *scriptHost {
	c.t.Helper()
	secrets, err := launcher.Home{Dir: c.home}.ReadSecrets()
	if err != nil {
		c.t.Fatal(err)
	}
	address := func(offset int) string { return net.JoinHostPort("127.0.0.1", strconv.Itoa(c.portBase+offset)) }
	log, err := os.OpenFile(filepath.Join(c.home, "logs", "script-host.log"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		c.t.Fatal(err)
	}
	cmd := exec.Command(filepath.Join(c.bin, "tetral-script-host")) //nolint:gosec
	cmd.Env = []string{
		"TETRAL_DEPLOYMENT_ENVIRONMENT=local", "TETRAL_SERVICE_VERSION=dev", roletoken.EnvPublicKey + "=" + secrets.RolePublicKey,
		"TETRAL_SCRIPT_HOST_GRPC_ADDR=" + address(15), "TETRAL_SCRIPT_HOST_HTTP_ADDR=" + address(16), "TETRAL_SCRIPT_HOST_ENGINE_HOME=" + c.home,
		"TETRAL_SCRIPT_HOST_DRAIN_LIMIT_MS=500",
	}
	cmd.Dir = os.TempDir()
	cmd.Stdout, cmd.Stderr = log, log
	if err := cmd.Start(); err != nil {
		c.t.Fatal(err)
	}
	c.faults.started("script-host", cmd.Process.Pid)
	host := &scriptHost{pid: cmd.Process.Pid, ended: make(chan struct{})}
	go func() {
		_ = cmd.Wait()
		close(host.ended)
	}()
	c.t.Cleanup(func() {
		_ = cmd.Process.Signal(syscall.SIGTERM)
		select {
		case <-host.ended:
		case <-time.After(30 * time.Second):
			_ = cmd.Process.Kill()
			<-host.ended
		}
		_ = log.Close()
	})
	c.eventually("the script host listens again", 30*time.Second, func() (bool, string) {
		answer, err := http.Get("http://" + address(16) + "/ready")
		if err != nil {
			return false, err.Error()
		}
		_ = answer.Body.Close()
		return answer.StatusCode == http.StatusOK, answer.Status
	})
	c.faults.serves("script-host", cmd.Process.Pid, time.Now())
	return host
}

func childrenOf(pid int) []int {
	var children []int
	entries, _ := os.ReadDir("/proc")
	for _, entry := range entries {
		id, err := strconv.Atoi(entry.Name())
		if err != nil {
			continue
		}
		data, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", id))
		if err != nil {
			continue
		}
		text := string(data)
		fields := strings.Fields(text[strings.LastIndex(text, ")")+1:])
		if len(fields) > 1 && fields[1] == strconv.Itoa(pid) {
			children = append(children, id)
		}
	}
	return children
}

type scriptStormSession struct {
	kind, marker, id, computer string
	ephemeral, summarized      bool
	remote, reviewed           bool
	tools, calls               []string
	sent                       int
	refused                    map[string]bool
	left                       string
	leftSince                  time.Time
	allowed                    []string
	lastAllowedArrived         int
	overtaken                  map[string]bool
	vault, signIn              string
	due, renewedBeforeDue      int
}

type scriptStormWrite struct {
	call          *scriptStormCall
	state, stored string
}

type hostLink struct {
	mu       sync.Mutex
	listener net.Listener
	target   string
	open     []net.Conn
}

func newHostLink(t *testing.T) *hostLink {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	link := &hostLink{listener: listener}
	t.Cleanup(func() {
		_ = listener.Close()
		link.cut()
	})
	go func() {
		for {
			from, err := listener.Accept()
			if err != nil {
				return
			}
			link.mu.Lock()
			target := link.target
			link.mu.Unlock()
			to, err := net.Dial("tcp", target)
			if err != nil {
				_ = from.Close()
				continue
			}
			link.mu.Lock()
			link.open = append(link.open, from, to)
			link.mu.Unlock()
			ended := func(dst, src net.Conn) {
				_, _ = io.Copy(dst, src)
				_ = dst.Close()
				_ = src.Close()
				link.mu.Lock()
				defer link.mu.Unlock()
				link.open = slices.DeleteFunc(link.open, func(conn net.Conn) bool { return conn == dst || conn == src })
			}
			go ended(to, from)
			go ended(from, to)
		}
	}()
	return link
}

func (l *hostLink) opened() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.open) / 2
}

func (l *hostLink) to(target string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.target = target
}

func (l *hostLink) cut() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, conn := range l.open {
		_ = conn.Close()
	}
	cut := len(l.open) / 2
	l.open = nil
	return cut
}

type scriptStormCall struct {
	instruction  toolInstruction
	session      *scriptStormSession
	machine      *connectedMachine
	tool, use    string
	said         string
	mcp, erred   bool
	ended        string
	command      bool
	exit         int
	stdout       string
	stderr       string
	resultBefore string
}

type scriptStormCatalog struct {
	spare       bool
	after, from int
}

type observedWait struct {
	use  string
	long bool
}

type observedScript struct {
	session        *scriptStormSession
	use, code      string
	cell, state    string
	brief          bool
	interrupted    bool
	parked         bool
	waits          []observedWait
	made           []string
	held           map[string]string
	calls          []observedCall
	declared       time.Time
	results, ended []string
}

type observedCall struct {
	use, step, kind, name, server string
}

func (o *observedScript) alive() bool {
	return len(o.held) > 0 || strings.Contains(o.code, scriptLingers)
}

func stepNamed(code, text string) string {
	longest := ""
	for _, step := range scriptStormStep.FindAllStringSubmatch(code, -1) {
		if len(step[1]) > len(longest) && namesTheStep(text, step[1]) {
			longest = step[1]
		}
	}
	return longest
}

func namesTheStep(text, step string) bool {
	for from := 0; ; {
		at := strings.Index(text[from:], step)
		if at == -1 {
			return false
		}
		from += at + len(step)
		if from == len(text) || text[from] < '0' || text[from] > '9' {
			return true
		}
	}
}

type lostScript struct {
	script     *observedScript
	state      string
	fault      string
	nth        int
	words      string
	waits      []string
	sentBefore int
	overtaken  bool
	arrived    int
	pending    bool
	at         time.Time
}

type scriptStorm struct {
	started    time.Time
	t          *testing.T
	v          *conversation
	c          *engineChain
	seed       uint64
	random     *rand.Rand
	laptop     *connectedMachine
	machines   []*connectedMachine
	mcp        *fakeMcp
	released   map[int]bool
	doomed     map[string]bool
	cuts       []*heldCall
	cutOf      map[string]int
	host       *scriptHost
	sessions   []*scriptStormSession
	open       []*scriptStormCall
	sentOnce   map[string]string
	lines      []string
	hits       map[string]int
	reached    map[string]int
	broken     []string
	lost       []lostScript
	faults     int
	awaited    []string
	link       *hostLink
	linkCut    *expectedFault
	spare      bool
	reports    []*scriptStormCall
	unreported []*scriptStormCall
	wrote      map[string]string
	answered   map[string]bool
	writes     []scriptStormWrite
	relisted   int
	versions   []scriptStormCatalog
}

func (s *scriptStorm) note(action, format string, args ...any) {
	s.hits[action]++
	s.lines = append(s.lines, fmt.Sprintf("%03d %s: +%dus %s", len(s.lines)+1, action, time.Since(s.started).Microseconds(), fmt.Sprintf(format, args...)))
}

func (s *scriptStorm) breaks(format string, args ...any) {
	s.broken = append(s.broken, fmt.Sprintf(format, args...))
	s.lines = append(s.lines, fmt.Sprintf("%03d BROKEN: %s", len(s.lines)+1, s.broken[len(s.broken)-1]))
}

func (s *scriptStorm) sessionOf(id any) *scriptStormSession {
	for _, session := range s.sessions {
		if session.id == id {
			return session
		}
	}
	return nil
}

// The relay's clock orders observations even when a request waits behind a
// fault injection. A committed reply bounds the write, not the server's start.
func (s *scriptStorm) dispatchTrace(session, thread, call string) string {
	owner := s.sessionOf(session)
	if owner == nil || thread == "" || call == "" {
		return "\nno matching script storm call"
	}
	here := func(scope *agentcontrollerv1.RuntimeScope) bool {
		return scope.GetSessionId() == session && scope.GetSessionThreadId() == thread
	}
	type observation struct {
		at   time.Time
		text string
	}
	var timeline []observation
	add := func(at time.Time, text string) {
		if !at.IsZero() {
			timeline = append(timeline, observation{at, text})
		}
	}
	controller := s.v.controller
	var script string
	declarations := map[string]observation{}
	for _, rpc := range controller.callsOf("WriteEvent") {
		var q agentcontrollerv1.WriteEventRequest
		var a agentcontrollerv1.WriteEventResponse
		if len(rpc.answers) != 1 || proto.Unmarshal(rpc.request, &q) != nil || !here(q.GetScope()) || proto.Unmarshal(rpc.answers[0], &a) != nil {
			continue
		}
		id, tool := a.GetCommitted().GetEventId(), q.GetToolDeclaration()
		if id == call {
			script = tool.GetScriptExecutionId()
			add(rpc.closed, fmt.Sprintf("declared tool=%s script=%s", tool.GetToolName(), script))
		}
		switch tool.GetToolName() {
		case "execute":
			declarations[id] = observation{rpc.closed, fmt.Sprintf("declared execute=%s request=%s", id, q.GetModelRequestId())}
		case "wait":
			var input struct {
				Terminate bool
			}
			if json.Unmarshal([]byte(tool.GetPublicExecutionInputJson()), &input) == nil {
				declarations[id] = observation{rpc.closed, fmt.Sprintf("declared wait=%s request=%s terminate=%t", id, q.GetModelRequestId(), input.Terminate)}
			}
		}
	}
	for _, rpc := range controller.callsOf("AdmitToolCall") {
		var q agentcontrollerv1.AdmitToolCallRequest
		if proto.Unmarshal(rpc.request, &q) == nil && here(q.GetScope()) && q.GetToolUseEventId() == call {
			add(rpc.began, "relay received admission")
			add(rpc.sendStarted, "relay began forwarding admission")
			add(rpc.closed, "admission closed status="+rpc.code.String())
		}
	}
	for _, rpc := range controller.callsOf("SettleToolResult") {
		var q agentcontrollerv1.SettleToolResultRequest
		var a agentcontrollerv1.SettleToolResultResponse
		if script == "" || proto.Unmarshal(rpc.request, &q) != nil || !here(q.GetScope()) || q.GetScriptState().GetScriptExecutionId() != script {
			continue
		}
		id, state := q.GetSettlement().GetToolUseEventId(), q.GetScriptState()
		if decl, ok := declarations[id]; ok {
			add(decl.at, decl.text)
			delete(declarations, id)
		}
		if len(rpc.answers) == 1 && proto.Unmarshal(rpc.answers[0], &a) == nil && a.GetCommitted() != nil {
			if state.GetEnded() != nil {
				add(rpc.closed, "script end committed for="+id)
			} else if running := state.GetRunning(); running != nil {
				add(rpc.closed, fmt.Sprintf("script running for=%s cell=%s", id, running.GetCellId()))
			}
		}
	}

	var trace strings.Builder
	_, seen := s.sentOnce[call]
	fmt.Fprintf(&trace, "\nseed=%d marker=%s session=%s thread=%s call=%s machine_observed=%t", s.seed, owner.marker, session, thread, call, seen)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	var result string
	var dispatches int
	err := s.c.admin.QueryRowContext(ctx, `SELECT coalesce(result_event_id, 'pending'),
        (SELECT count(*) FROM session_tool_dispatches WHERE session_id = $1 AND session_thread_id = $2 AND tool_use_event_id = $3)
        FROM session_tool_calls WHERE session_id = $1 AND session_thread_id = $2 AND tool_use_event_id = $3`, session, thread, call).Scan(&result, &dispatches)
	if err != nil {
		trace.WriteString(" stored outcome unavailable")
	} else {
		fmt.Fprintf(&trace, " stored_result=%s dispatch_rows=%d", result, dispatches)
	}
	slices.SortStableFunc(timeline, func(a, b observation) int { return a.at.Compare(b.at) })
	for _, entry := range timeline {
		fmt.Fprintf(&trace, "\n  +%dus %s", entry.at.Sub(s.started).Microseconds(), entry.text)
	}
	return trace.String()
}

func (s *scriptStorm) givesTheMachinesAskedFor() {
	s.t.Helper()
	for _, request := range s.c.instanceRequests(s.v.key) {
		session := s.sessionOf(request.session)
		if session == nil || !session.ephemeral || request.computer != session.computer {
			s.breaks("a machine is asked for the computer %s of the Session %s, which is no ephemeral computer of the storm", request.computer, request.session)
			continue
		}
		answer := s.c.call(http.MethodPost, "/v1/instance_requests/"+request.id+"/claim", apiKey(s.v.key), map[string]any{"worker_id": "storm-worker"})
		if answer.status != http.StatusOK {
			if answer.status >= http.StatusInternalServerError {
				s.breaks("the claim of a machine asked for %s was answered %d %s", session.marker, answer.status, answer.body)
			}
			s.note("ephemeral", "a machine asked for %s is claimed: %d", session.marker, answer.status)
			continue
		}
		bootstrap, _ := answer.json(s.t)["bootstrap"].(map[string]any)
		instance, _ := bootstrap["instance_id"].(string)
		credential, _ := bootstrap["credential_id"].(string)
		connectionKey, _ := bootstrap["connection_key"].(string)
		if instance == "" || credential == "" || connectionKey == "" {
			s.breaks("the claim of a machine asked for %s gave an instance: %v, a credential: %v, a connection key: %v; want all three", session.marker, instance != "", credential != "", connectionKey != "")
			continue
		}
		s.machines = append(s.machines, s.c.connectMachineAs("ephemeral of "+session.marker, instance, credential, connectionKey))
		s.reached["machines an ephemeral computer was given"]++
		s.note("ephemeral", "a machine asked for %s (%s) connects", session.marker, request.kind)
	}
}

func (s *scriptStorm) takesWhatTheMachineWasSent() {
	s.t.Helper()
	s.givesTheMachinesAskedFor()
	for _, machine := range s.machines {
		for {
			select {
			case event := <-machine.tools:
				s.arrives(machine, decodedTool(s.t, event))
				continue
			default:
			}
			break
		}
	}
}

func (s *scriptStorm) arrives(machine *connectedMachine, instruction toolInstruction) {
	s.t.Helper()
	session := s.sessionOf(instruction.payload["session_id"])
	if session == nil {
		s.breaks("the machine was sent %s for a Session the storm has not: %s", instruction.kind, instruction.event.Data)
		return
	}
	task, _ := instruction.payload["task_id"].(string)
	switch instruction.kind {
	case "tool.cancel":
		before := len(s.open)
		s.open = slices.DeleteFunc(s.open, func(call *scriptStormCall) bool { return call.instruction.payload["task_id"] == task })
		s.note("arrives", "tool.cancel for a call of %s, which ends %d calls the machine held", session.marker, before-len(s.open))
	case "tool.execute", "mcp.call":
		use, _ := instruction.payload["tool_use_event_id"].(string)
		if earlier, seen := s.sentOnce[use]; seen {
			if earlier != instruction.message {
				s.breaks("the call %s of %s was sent to the machine under two instructions", use, session.marker)
			}
			s.note("arrives", "an instruction of %s again, under its identity", session.marker)
			return
		}
		s.sentOnce[use] = instruction.message
		tool, _ := instruction.payload["tool"].(string)
		s.open = append(s.open, &scriptStormCall{instruction: instruction, session: session, machine: machine, tool: tool, use: use, mcp: instruction.kind == "mcp.call"})
		switch {
		case instruction.kind == "mcp.call":
			s.reached["calls of a script sent to a local MCP server"]++
		case machine != s.laptop:
			s.reached["calls of a script sent to the machine of an ephemeral computer"]++
		default:
			s.reached["calls of a script sent to the machine"]++
		}
		if at := slices.Index(session.allowed, use); at != -1 {
			if at < session.lastAllowedArrived {
				s.breaks("the call %s of %s reached the machine after a call its developer allowed after it", use, session.marker)
			}
			session.lastAllowedArrived = max(session.lastAllowedArrived, at)
		}
		if session.ephemeral != (machine != s.laptop) {
			s.breaks("the call %s of %s was sent to a machine that is not its computer's", use, session.marker)
		}
		s.note("arrives", "%s of %s call=%s", tool, session.marker, use)
	default:
		s.breaks("the machine was sent %s, which no call of the storm asks for: %s", instruction.kind, instruction.event.Data)
	}
}

func (s *scriptStorm) theMachineWorks(all bool) int {
	s.t.Helper()
	s.takesWhatTheMachineWasSent()
	worked := 0
	for len(s.open) > 0 {
		at := s.random.IntN(len(s.open))
		call := s.open[at]
		s.open = slices.Delete(s.open, at, at+1)
		if s.cancelled(call) {
			s.note("machine", "%s of %s was cancelled and is left unanswered", call.tool, call.session.marker)
			continue
		}
		s.ends(call)
		worked++
		s.note("machine", "%s of %s ends", call.tool, call.session.marker)
		if !all {
			break
		}
	}
	return worked
}

func (s *scriptStorm) cancelled(call *scriptStormCall) bool {
	s.t.Helper()
	return s.c.count(`SELECT count(*) FROM session_tool_dispatches WHERE task_id = $1 AND type = 'tool.cancel'`, call.instruction.payload["task_id"]) != 0
}

func (s *scriptStorm) ends(call *scriptStormCall) {
	s.t.Helper()
	s.endsWith(call, scriptStormExits[len(s.reports)%len(scriptStormExits)])
}

func (s *scriptStorm) endsWith(call *scriptStormCall, exitCode int) {
	s.t.Helper()
	machine := call.machine
	connection := machine.machine.ConnectionID
	if err := s.c.admin.QueryRow(`SELECT COALESCE((SELECT result_event_id FROM session_tool_calls WHERE session_id = $1 AND tool_use_event_id = $2), '')`, call.session.id, call.use).Scan(&call.resultBefore); err != nil {
		s.t.Fatalf("the result the call %s has before its machine reports it: %v", call.use, err)
	}
	switch {
	case call.mcp && s.random.IntN(5) == 0:
		call.said, call.erred = "the key is stuck", true
		machine.reportsMcpCall(enginetest.McpCallErrored(connection, call.instruction.event, -32000, call.said))
		call.ended = "MCP error -32000: " + call.said
	case call.mcp:
		call.said = "pressed for " + call.use
		machine.reportsMcpCall(enginetest.McpCallSucceeded(connection, call.instruction.event, enginetest.McpCallResult(enginetest.McpTextContent(call.said))))
		call.ended = call.said
	case call.tool == "edit":
		machine.edits(call.instruction)
		input, _ := call.instruction.payload["input"].(map[string]any)
		call.ended = fmt.Sprintf("Edited %v\nReplacements: 1\nBytes written: 5", input["path"])
	case call.tool == "view_image":
		machine.views(call.instruction, picture(s.t, uint8(len(s.sentOnce))), nil)
		call.ended = "<image>"
	default:
		call.said = "out of " + call.use
		stdout, stderr := call.said+"\n", ""
		if exitCode != 0 {
			stderr = "warned of " + call.use + "\n"
		}
		call.ended = theCommandsEndReads(exitCode, stdout, stderr)
		call.command, call.exit, call.stdout, call.stderr = true, exitCode, stdout, stderr
		machine.exits(call.instruction, exitCode, stdout, stderr)
	}
	s.reports = append(s.reports, call)
}

func (m *connectedMachine) exits(instruction toolInstruction, exitCode int, stdout, stderr string) {
	m.c.t.Helper()
	ended := commandEnded(instruction.payload["task_id"], 0, stdout, stderr)
	ended["result"].(map[string]any)["exit_code"] = exitCode
	answers, err := m.machine.React(enginetest.CaseEnded, instruction.event, instruction.report(m.machine.ConnectionID, "terminal", 1, ended))
	if err != nil {
		m.c.t.Fatalf("the machine's report of a command that ended: %v", err)
	}
	if _, err := answers[0].Acknowledgement(); err != nil {
		m.c.t.Fatalf("the machine's report of a command that ended = %d %s: %v", answers[0].Status, answers[0].Body, err)
	}
}

func scriptStormResultShown(event map[string]any) string {
	content, _ := event["content"].([]any)
	var parts []string
	for _, item := range content {
		block, _ := item.(map[string]any)
		if text, ok := block["text"].(string); ok {
			parts = append(parts, wallTime.ReplaceAllString(text, "Wall time: N seconds"))
			continue
		}
		parts = append(parts, fmt.Sprintf("<%v>", block["type"]))
	}
	return strings.Join(parts, "|")
}

func theCommandsEndReads(exitCode int, stdout, stderr string) string {
	ended := fmt.Sprintf("Wall time: N seconds\nProcess exited with code %d\nStdout:\n%s", exitCode, stdout)
	if stderr != "" {
		ended += "Stderr:\n" + stderr
	}
	return ended
}

const (
	machineReportedLate   = "calls a machine reported after the storm saw their result"
	machineReportWasRead  = "calls whose machine's report their script and the model read"
	machineReportWasTaken = "calls whose machine's report their script read and no request to the model held"
	machineReportIsShown  = "calls that end as their machine reported them"
	machineReportOvertook = "calls that ended without their machine's report in an order the storm did not see"
)

func (call *scriptStormCall) endsAsItsMachineReported(about string, ofTheMainThread bool, ofItsThread, ofTheSession []map[string]any, line string, requests []providerArrival) (how, wrong string) {
	of := func(events []map[string]any) []map[string]any {
		var results []map[string]any
		for _, event := range events {
			if (event["type"] == "agent.tool_result" && event["tool_use_id"] == call.use) || (event["type"] == "agent.mcp_tool_result" && event["mcp_tool_use_id"] == call.use) {
				results = append(results, event)
			}
		}
		return results
	}
	own, shared := of(ofItsThread), of(ofTheSession)
	if len(own) != 1 {
		return "", fmt.Sprintf("%s shows %d results on its thread; want one", about, len(own))
	}
	result := own[0]
	if len(shared) > 1 || (len(shared) == 1 && shared[0]["id"] != result["id"]) || (ofTheMainThread && len(shared) == 0) {
		return "", fmt.Sprintf("%s has the result %v on its thread and %d results on its Session; want that one result there once, or of a child's call not at all", about, result["id"], len(shared))
	}
	shown, failed := scriptStormResultShown(result), result["is_error"] == true
	asReported := shown == call.ended && failed == call.erred
	request := 0
	if line != "" {
		var quoted strings.Builder
		encoder := json.NewEncoder(&quoted)
		encoder.SetEscapeHTML(false)
		_ = encoder.Encode(line)
		held := strings.Trim(strings.TrimSpace(quoted.String()), `"`)
		for _, arrival := range requests {
			if strings.Contains(arrival.Body, held) {
				request = arrival.Sequence
				break
			}
		}
	}
	switch {
	case call.resultBefore != "":
		if result["id"] != call.resultBefore || !failed || !scriptStormEndedUnrun.MatchString(shown) || line != "" {
			return "", fmt.Sprintf("%s had the result %s before its machine was let report it, and ends as the result %v %q, an error: %t, with its script writing %q; want that one result, an error that tells of no report, and a script that read none", about, call.resultBefore, result["id"], shown, failed, line)
		}
		return machineReportedLate, ""
	case line != "":
		if call.command {
			var read struct {
				ExitCode *int   `json:"exit_code"`
				Stdout   string `json:"stdout"`
				Stderr   string `json:"stderr"`
			}
			_, data, _ := strings.Cut(line, " returned ")
			if err := json.Unmarshal([]byte(data), &read); err != nil || read.ExitCode == nil || *read.ExitCode != call.exit || read.Stdout != call.stdout || read.Stderr != call.stderr {
				return "", fmt.Sprintf("%s was read by its script as %q, which request %d of its thread to the model holds (0: none); its machine reported the exit code %d, the stdout %q and the stderr %q", about, line, request, call.exit, call.stdout, call.stderr)
			}
		}
		if !asReported {
			return "", fmt.Sprintf("%s ends on its thread as %q, an error: %t; its machine was let report it while it had no result, its script read that report as %q and request %d of its thread to the model holds it (0: none), so want what its machine reported, %q, an error: %t", about, shown, failed, line, request, call.ended, call.erred)
		}
		if request == 0 {
			return machineReportWasTaken, ""
		}
		return machineReportWasRead, ""
	case asReported:
		return machineReportIsShown, ""
	case failed && scriptStormEndedUnrun.MatchString(shown):
		return machineReportOvertook, ""
	}
	return "", fmt.Sprintf("%s ends on its thread as %q, an error: %t; its machine reported what reads %q, an error: %t", about, shown, failed, call.ended, call.erred)
}

func (s *scriptStorm) theMachinesCallsEndAsItReported(session *scriptStormSession, main string, names map[string]string, streams map[string][]map[string]any, events []map[string]any, arrivals []providerArrival) {
	s.t.Helper()
	owner := map[string]string{}
	for thread, shown := range streams {
		for _, event := range shown {
			if event["type"] == "agent.tool_use" || event["type"] == "agent.mcp_tool_use" {
				id, _ := event["id"].(string)
				owner[id] = thread
			}
		}
	}
	for _, call := range s.reports {
		if call.session != session {
			continue
		}
		thread, shown := owner[call.use]
		if !shown {
			var stored, role, visibility string
			if err := s.c.admin.QueryRow(`SELECT thread.id, thread.role, thread.visibility FROM session_tool_calls call JOIN session_threads thread ON thread.session_id = call.session_id AND thread.id = call.session_thread_id
				WHERE call.session_id = $1 AND call.tool_use_event_id = $2`, session.id, call.use).Scan(&stored, &role, &visibility); err != nil {
				s.t.Fatalf("the thread of the call %s of %s: %v", call.use, session.marker, err)
			}
			if !session.reviewed || role != "approval_reviewer" || visibility != "internal" {
				s.t.Errorf("the %s call %s of %s, which its machine reported, is stored as a call of the thread %s, %s and %s, and is the call of none of the %d threads the Session lists", call.tool, call.use, session.marker, stored, role, visibility, len(streams))
				continue
			}
			s.reached["commands a reviewer ran on its own thread, which no stream shows"]++
			continue
		}
		var requests []providerArrival
		for _, arrival := range arrivals {
			if arrival.Session == session.marker && arrival.Thread == names[thread] && arrival.Role != "reviewer" {
				requests = append(requests, arrival)
			}
		}
		about := fmt.Sprintf("the %s call %s of the thread %s of %s", call.tool, call.use, names[thread], session.marker)
		how, wrong := call.endsAsItsMachineReported(about, thread == main, streams[thread], events, s.wrote[call.use], requests)
		if wrong != "" {
			s.t.Error(wrong)
			continue
		}
		s.reached[how]++
		readAnotherExit := how == machineReportWasRead && call.command && call.exit != 0
		if readAnotherExit {
			s.reached["commands that ended with another exit code than 0 and whose report their script and the model read"]++
		}
		if thread != main {
			s.reached["calls of a child's script a machine reported, each held to the child's thread"]++
			if readAnotherExit {
				s.reached["commands of a child's script that ended with another exit code than 0 and whose report the script and the child's model read"]++
			}
		}
	}
}

func (s *scriptStorm) answerOf(session *scriptStormSession, call observedCall) (said string, answered bool, peer string) {
	s.t.Helper()
	switch {
	case call.kind == "agent.custom_tool_use":
		return "answer to " + call.use, s.answered[call.use], "its client"
	case call.server == remoteMcpGitHub:
		for _, record := range s.mcp.calls(remoteMcpGitHub) {
			arguments, _ := record.Params["arguments"].(map[string]any)
			if record.Credential == "token-of-"+session.marker && arguments["query"] == call.step && record.Answered && record.Params["name"] != "fail" {
				return map[any]string{"find": "found", "spare": "spared"}[record.Params["name"]], true, "the remote MCP server"
			}
		}
		return "", false, "the remote MCP server"
	case call.server == localMcpServer || call.name == "exec_command" || call.name == "edit" || call.name == "view_image":
		for _, report := range s.reports {
			if report.use == call.use && report.resultBefore == "" {
				return report.said, !report.erred, "its machine"
			}
		}
		return "", false, "its machine"
	}
	return "", false, ""
}

func (s *scriptStorm) atTheServer() []mcpRecord {
	s.t.Helper()
	var waiting []mcpRecord
	for _, call := range s.mcp.calls(remoteMcpGitHub) {
		if !call.Answered && !call.Disconnected && !s.released[call.Sequence] {
			waiting = append(waiting, call)
		}
	}
	return waiting
}

func (s *scriptStorm) theServerAnswers(all bool) int {
	s.t.Helper()
	answered := 0
	for _, call := range s.atTheServer() {
		s.released[call.Sequence] = true
		if status, body := s.v.provider.control(http.MethodPost, fmt.Sprintf("/mcp/%s/calls/%d/release", remoteMcpGitHub, call.Sequence), nil, nil); status != http.StatusOK {
			s.t.Fatalf("release the call %d of the remote MCP server: %d %s", call.Sequence, status, body)
		}
		answered++
		s.reached["calls of a script a remote MCP server answered"]++
		s.note("server", "the call %d of the remote MCP server is answered", call.Sequence)
		if !all {
			break
		}
	}
	return answered
}

func (s *scriptStorm) underReview(session *scriptStormSession, scripts []*observedScript) {
	s.t.Helper()
	if !session.reviewed {
		return
	}
	state, err := s.v.provider.stateWithoutBodies()
	if err != nil {
		s.t.Fatal(err)
	}
	for _, arrival := range state.Arrivals {
		held := strings.HasSuffix(arrival.Decision, ", held") || arrival.Decision == "review silent"
		if arrival.Role != "reviewer" || arrival.Review == nil || arrival.Session != session.marker || !held || arrival.Finished || arrival.Disconnected ||
			time.Since(time.UnixMilli(arrival.At)) > scriptStormReviewMs*time.Millisecond*2/5 {
			continue
		}
		for _, script := range scripts {
			for _, step := range scriptStormStep.FindAllStringSubmatch(script.code, -1) {
				if script.state != "ended" && namesTheStep(arrival.Review.Action, step[1]) {
					script.held["the review of "+step[1]] = "reviewer"
				}
			}
		}
	}
}

func (s *scriptStorm) observed(session *scriptStormSession) []*observedScript {
	s.t.Helper()
	scripts := s.scriptsIn(session, s.c.sessionEvents(s.v.key, session.id))
	s.underReview(session, scripts)
	return scripts
}

func scriptStormResultText(event map[string]any) string {
	content, _ := event["content"].([]any)
	var texts []string
	for _, item := range content {
		block, _ := item.(map[string]any)
		if text, ok := block["text"].(string); ok {
			texts = append(texts, text)
		}
	}
	return strings.Join(texts, "|")
}

func (s *scriptStorm) scriptsIn(session *scriptStormSession, events []map[string]any) []*observedScript {
	var scripts []*observedScript
	byCall, byInner, asked := map[string]*observedScript{}, map[string]*observedScript{}, map[string]string{}
	type request struct {
		called int
		spoke  bool
	}
	requests := map[string]*request{}
	for _, event := range events {
		if _, ofAChild := event["session_thread_id"].(string); ofAChild {
			continue
		}
		id, _ := event["id"].(string)
		kind, _ := event["type"].(string)
		if kind == "agent.message" || kind == "agent.tool_use" || kind == "agent.custom_tool_use" || kind == "agent.mcp_tool_use" {
			for _, open := range requests {
				open.spoke = true
			}
		}
		switch kind {
		case "span.model_request_start":
			requests[id] = &request{}
		case "span.model_request_end":
			start, _ := event["model_request_start_id"].(string)
			ended := requests[start]
			delete(requests, start)
			if ended != nil && ended.spoke && ended.called == 0 && event["is_error"] == false {
				for _, script := range scripts {
					script.state = "ended"
				}
			}
		case "agent.tool_use", "agent.custom_tool_use", "agent.mcp_tool_use":
			name, _ := event["name"].(string)
			input, _ := event["input"].(map[string]any)
			if kind == "agent.tool_use" && (name == "execute" || name == "wait") {
				for _, open := range requests {
					open.called++
				}
			}
			if kind == "agent.tool_use" && name == "execute" {
				code, _ := input["code"].(string)
				_, brief := input["yield_time_ms"]
				declared, _ := time.Parse(time.RFC3339Nano, fmt.Sprint(event["processed_at"]))
				script := &observedScript{session: session, use: id, code: code, brief: brief, state: "first", held: map[string]string{}, declared: declared}
				scripts, byCall[id] = append(scripts, script), script
				continue
			}
			if kind == "agent.tool_use" && name == "wait" {
				cell, _ := input["cell_id"].(string)
				for at := len(scripts) - 1; at >= 0; at-- {
					if script := scripts[at]; script.cell == cell && script.state == "yielded" {
						script.state, byCall[id] = "waited", script
						script.waits = append(script.waits, observedWait{use: id, long: input["yield_time_ms"] == float64(600000)})
						break
					}
				}
				continue
			}
			written, _ := json.Marshal(input)
			for _, script := range scripts {
				owns := ""
				for _, step := range scriptStormStep.FindAllStringSubmatch(script.code, -1) {
					if owns == "" && namesTheStep(string(written), step[1]) {
						owns = step[1]
					}
				}
				if owns == "" {
					continue
				}
				where := "machine"
				if kind == "agent.custom_tool_use" {
					where = "client"
				} else if event["evaluated_permission"] == "ask" {
					where = "developer"
				} else if event["mcp_server_name"] == remoteMcpGitHub {
					where = "server"
					asked[id], _ = input["query"].(string)
				}
				script.held[id], byInner[id] = where, script
				script.made = append(script.made, owns)
				server, _ := event["mcp_server_name"].(string)
				script.calls = append(script.calls, observedCall{use: id, step: stepNamed(script.code, string(written)), kind: kind, name: name, server: server})
			}
		case "session.status_idle":
			if reason, _ := event["stop_reason"].(map[string]any); reason["type"] != "requires_action" {
				for _, script := range scripts {
					script.state = "ended"
				}
			}
		case "user.interrupt":
			for _, script := range scripts {
				script.interrupted = script.interrupted || script.state != "ended"
			}
		case "user.tool_confirmation":
			use, _ := event["tool_use_id"].(string)
			if script := byInner[use]; script != nil {
				if event["result"] == "allow" {
					script.held[use] = "machine"
				} else {
					delete(script.held, use)
				}
			}
		case "agent.tool_result", "agent.mcp_tool_result", "user.custom_tool_result":
			use, _ := event["tool_use_id"].(string)
			if kind == "user.custom_tool_result" {
				use, _ = event["custom_tool_use_id"].(string)
			}
			if kind == "agent.mcp_tool_result" {
				use, _ = event["mcp_tool_use_id"].(string)
			}
			if script := byInner[use]; script != nil {
				delete(script.held, use)
				continue
			}
			script := byCall[use]
			if script == nil {
				continue
			}
			text := scriptStormResultText(event)
			script.results = append(script.results, text)
			script.waits = slices.DeleteFunc(script.waits, func(wait observedWait) bool { return wait.use == use })
			if running := scriptStormCell.FindStringSubmatch(text); running != nil {
				script.state, script.cell = "yielded", running[1]
				continue
			}
			script.state = "ended"
			script.ended = append(script.ended, text)
		}
	}
	var waiting []mcpRecord
	if session.remote {
		waiting = s.atTheServer()
	}
	parked := false
	for _, event := range events {
		if _, ofAChild := event["session_thread_id"].(string); !ofAChild {
			reason, _ := event["stop_reason"].(map[string]any)
			parked = event["type"] == "session.status_idle" && reason["type"] == "requires_action"
		}
	}
	for _, script := range scripts {
		script.parked = parked
		for use, where := range script.held {
			if where == "machine" && !slices.ContainsFunc(s.open, func(call *scriptStormCall) bool { return call.use == use }) {
				delete(script.held, use)
			}
			if where == "server" && !slices.ContainsFunc(waiting, func(call mcpRecord) bool {
				arguments, _ := call.Params["arguments"].(map[string]any)
				return arguments["query"] == asked[use]
			}) {
				delete(script.held, use)
			}
		}
	}
	return scripts
}

func (s *scriptStorm) stable(script *observedScript, others []*observedScript) bool {
	if !script.alive() || script.interrupted || s.doomed[script.use] {
		return false
	}
	switch script.state {
	case "first":
		for _, where := range script.held {
			if script.parked && (where == "client" || where == "developer") {
				return true
			}
		}
		return len(script.held) > 0 && !script.brief && time.Since(script.declared) < 6*time.Second
	case "waited":
		return len(script.waits) == 1 && script.waits[0].long
	case "yielded":
		for _, where := range script.held {
			if script.parked && (where == "client" || where == "developer") {
				return true
			}
		}
		return slices.ContainsFunc(others, func(other *observedScript) bool {
			return other != script && other.state != "yielded" && s.stable(other, nil)
		})
	}
	return false
}

func (s *scriptStorm) loses(action, fault string, interruptFirst bool, written ...string) {
	s.t.Helper()
	s.takesWhatTheMachineWasSent()
	s.faults++
	var found []lostScript
	var running []string
	bySession := map[*scriptStormSession][]lostScript{}
	for _, session := range s.sessions {
		scripts := s.observed(session)
		for _, script := range scripts {
			if script.state != "ended" {
				running = append(running, script.use)
			}
			if len(written) == 2 && script.use == written[1] {
				script.held[written[0]] = "write"
			}
			if !s.stable(script, scripts) {
				continue
			}
			lost := lostScript{script: script, state: script.state, fault: fault, nth: s.faults, words: scriptLostWords, sentBefore: session.sent}
			for _, wait := range script.waits {
				lost.waits = append(lost.waits, wait.use)
			}
			bySession[session] = append(bySession[session], lost)
		}
	}
	var interrupted *scriptStormSession
	if interruptFirst {
		for _, session := range s.sessions {
			if len(bySession[session]) > 0 && (interrupted == nil || s.random.IntN(2) == 0) {
				interrupted = session
			}
		}
		if interrupted == nil {
			s.note(action+" missed", "no script runs that an interrupt could end before the %s is killed", fault)
			return
		}
		if status := s.interrupts(interrupted); status != http.StatusOK {
			s.note(action+" missed", "the interrupt of %s was answered %d", interrupted.marker, status)
			return
		}
	}
	pending := false
	if interrupted != nil && s.c.count(`SELECT count(*) FROM session_runtime_inbox WHERE session_id = $1 AND input_kind = 'interrupt_control' AND status NOT IN ('committed', 'cancelled')`, interrupted.id) > 0 {
		for at := range bySession[interrupted] {
			each := &bySession[interrupted][at]
			each.pending = s.c.count(`SELECT count(*) FROM session_scripts WHERE session_id = $1 AND execute_tool_use_event_id = $2 AND status = 'running'`, interrupted.id, each.script.use) > 0
			pending = pending || each.pending
		}
	}
	if pending {
		s.reached["interrupts right before a kill"]++
	} else if interrupted != nil {
		s.note(action, "the interrupt of %s settled before the %s was killed, and is not counted as overtaken by the kill", interrupted.marker, fault)
	}
	for session, lost := range bySession {
		for _, each := range lost {
			if session == interrupted {
				each.words = scriptInterruptWords
			} else {
				s.reached[map[string]string{"first": "scripts lost while their first call was open", "waited": "scripts lost while a wait for them was open", "yielded": "scripts lost after they yielded"}[each.state]]++
				for _, where := range each.script.held {
					s.reached[scriptStormHeldAt()[where]]++
				}
			}
			found = append(found, each)
		}
	}
	arrived, at := s.arrived(), time.Now()
	if s.linkCut != nil {
		s.linkCut.end()
		s.linkCut = nil
	}
	switch fault {
	case "Runtime":
		s.v.killRuntime()
		arrived = s.arrived()
		s.v.startRuntime()
		s.reached["Runtimes killed"]++
	case "Runtime drain":
		before := s.handedOver()
		s.v.runtime.signal(syscall.SIGTERM)
		failed := s.v.runtime.awaitExit(30 * time.Second)
		arrived = s.arrived()
		handed := s.handedOver() - before
		s.v.startRuntime()
		if failed {
			s.breaks("the stopping Runtime of fault %d ended with a failure after %d Sessions were handed over; want it to end clean within its time to hand them over", s.faults, handed)
		}
		if failed || handed == 0 {
			s.note(action, "the stopping Runtime ended with a failure: %t, after %d Sessions were handed over, and is not counted as stopped", failed, handed)
		} else {
			s.reached["Runtimes stopped"]++
			s.reached["Sessions a stopping Runtime handed over"] += handed
		}
	case "link to the script host":
		s.linkCut = s.c.cutsTheScriptHostLinkOf(s.v.runtime.name)
		if cut := s.link.cut(); cut == 0 {
			s.breaks("the link to the script host held no connection when it was cut")
		}
		s.reached["links to the script host cut"]++
	case "script host", "script host stop":
		pid := s.c.pid("script-host")
		if s.host != nil {
			pid = s.host.pid
		}
		children := childrenOf(pid)
		signal, done := syscall.SIGKILL, "script hosts killed"
		if fault == "script host stop" {
			signal, done = syscall.SIGTERM, "script hosts stopped"
		}
		s.c.loses("script-host")
		if err := syscall.Kill(pid, signal); err != nil {
			s.t.Fatalf("signal the script host: %v", err)
		}
		s.c.eventually("the lost script host and the processes it started are gone", 20*time.Second, func() (bool, string) {
			for _, each := range append([]int{pid}, children...) {
				if anyThreadRuns(each) {
					return false, fmt.Sprintf("after %v to the script host %d, %d runs: %s", signal, pid, each, liveThreads(each))
				}
			}
			return true, ""
		})
		s.host = s.c.startScriptHost()
		s.reached[done]++
	}
	for each := range found {
		found[each].arrived, found[each].at = arrived, at
	}
	s.lost = append(s.lost, found...)
	for _, use := range running {
		s.doomed[use] = true
	}
	var said []string
	for _, each := range found {
		said = append(said, fmt.Sprintf("%s of %s %s, held %v, want %q", each.script.use, each.script.session.marker, each.state, each.script.held, each.words))
	}
	s.note(action, "the %s, with %d scripts that could not end on their own: %s", fault, len(found), strings.Join(said, "; "))
}

func (s *scriptStorm) askedOnceItsRuntimeKnew(session *scriptStormSession, lost lostScript) int64 {
	s.t.Helper()
	var execution, thread string
	if err := s.c.admin.QueryRow(`SELECT execution_id, session_thread_id FROM session_scripts WHERE session_id = $1 AND execute_tool_use_event_id = $2`,
		session.id, lost.script.use).Scan(&execution, &thread); err != nil {
		s.t.Fatalf("the row of the script %s: %v", lost.script.use, err)
	}
	knew := lost.at
	sooner := func(call relayedCall) {
		if knew.Equal(lost.at) || call.closed.Before(knew) {
			knew = call.closed
		}
	}
	for _, call := range s.v.controller.callsOf("SettleLostScript") {
		if call.ended && call.code == codes.OK && call.closed.After(lost.at) &&
			decoded(s.t, call.request, &agentcontrollerv1.SettleLostScriptRequest{}).GetExecutionId() == execution {
			sooner(call)
		}
	}
	for _, call := range s.v.controller.callsOf("LoadContext") {
		if !call.ended || call.code != codes.OK || !call.closed.After(lost.at) {
			continue
		}
		if scope := decoded(s.t, call.request, &agentcontrollerv1.LoadContextRequest{}).GetScope(); scope.GetSessionId() == session.id && scope.GetSessionThreadId() == thread {
			sooner(call)
		}
	}
	for _, call := range s.v.gateway.callsOf("StreamProviderRequest") {
		if !call.began.After(knew) {
			continue
		}
		request := decoded(s.t, call.request, &providergatewayv1.ProviderRequest{})
		if request.GetSessionId() == session.id && request.GetSessionThreadId() == thread &&
			request.GetRequestKind() == providergatewayv1.ProviderRequestKind_PROVIDER_REQUEST_KIND_AGENT_PROVIDER_REQUEST {
			return call.began.UnixMilli()
		}
	}
	return 0
}

func (s *scriptStorm) handedOver() int {
	handed := 0
	for _, release := range s.v.controller.callsOf("ReleaseRuntimeBinding") {
		if release.ended && release.code == codes.OK && len(release.answers) == 1 {
			handed++
		}
	}
	return handed
}

func (s *scriptStorm) interrupts(session *scriptStormSession) int {
	s.t.Helper()
	return s.interruptsTheThread(session, "")
}

func (s *scriptStorm) interruptsTheThread(session *scriptStormSession, child string) int {
	s.t.Helper()
	interrupt := map[string]any{"type": "user.interrupt"}
	if child != "" {
		interrupt["session_thread_id"] = child
	}
	open := map[string]bool{}
	if child == "" {
		rows, err := s.c.admin.Query(`SELECT execute_tool_use_event_id FROM session_scripts WHERE session_id = $1 AND status = 'running'`, session.id)
		if err != nil {
			s.t.Fatal(err)
		}
		for rows.Next() {
			var use string
			if err := rows.Scan(&use); err != nil {
				s.t.Fatal(err)
			}
			open[use] = true
		}
		if err := rows.Close(); err != nil {
			s.t.Fatal(err)
		}
	}
	s.c.expectsAStartToCrossTheInterruptOf(session.id, child)
	answer := s.c.call(http.MethodPost, "/v1/sessions/"+session.id+"/events", apiKey(s.v.key), map[string]any{"events": []any{interrupt}})
	if answer.status >= http.StatusInternalServerError {
		s.breaks("the interrupt of %s was answered %d %s", session.marker, answer.status, answer.body)
	}
	if answer.status == http.StatusOK {
		s.reached["interrupts"]++
		for at := range s.lost {
			if lost := &s.lost[at]; lost.script.session == session && lost.words == scriptLostWords && open[lost.script.use] && !lost.overtaken {
				lost.overtaken = true
				s.note("overtaken", "the interrupt of %s was accepted while its lost script %s was not yet closed: it may end as interrupted", session.marker, lost.script.use)
			}
		}
	}
	return answer.status
}

func (s *scriptStorm) sends(session *scriptStormSession) bool {
	s.t.Helper()
	return s.sendsWith(session, session.summarized && session.sent%2 == 1)
}

func (s *scriptStorm) sendsWith(session *scriptStormSession, long bool) bool {
	s.t.Helper()
	text := fmt.Sprintf("storm message %d of %s", session.sent+1, session.marker)
	content := []any{map[string]any{"type": "text", "text": text}}
	if long {
		content = append(content, map[string]any{"type": "text", "text": strings.Repeat("and more of the same ", scriptStormLongText/21)})
	}
	answer := s.c.call(http.MethodPost, "/v1/sessions/"+session.id+"/events", apiKey(s.v.key), map[string]any{"events": []any{map[string]any{"type": "user.message", "content": content}}})
	if answer.status == http.StatusConflict && strings.Contains(string(answer.body), "session has a pending approval") {
		s.reached["messages refused while a call waits for its developer"]++
		s.note("message refused", "%s waits for its developer", session.marker)
		return false
	}
	if answer.status != http.StatusOK {
		s.t.Fatalf("the message %q = %d %s", text, answer.status, answer.body)
	}
	session.sent++
	s.note("message", "%d of %s", session.sent, session.marker)
	return true
}

func (s *scriptStorm) theClientAnswers(all bool) int {
	s.t.Helper()
	answered := 0
	for _, at := range s.random.Perm(len(s.sessions)) {
		session := s.sessions[at]
		asked, declared := s.askedOf(session)
		s.random.Shuffle(len(asked), func(i, j int) { asked[i], asked[j] = asked[j], asked[i] })
		for _, event := range asked {
			use, _ := event["id"].(string)
			if !all && answered > 0 && !session.overtaken[use] {
				continue
			}
			var askedBefore []string
			if event["type"] != "agent.custom_tool_use" {
				askedBefore = slices.Clone(declared[:slices.Index(declared, use)])
				declared = slices.DeleteFunc(declared, func(each string) bool { return each == use })
			}
			s.answers(session, event, askedBefore)
			answered++
		}
		if !all && answered > 0 {
			return answered
		}
	}
	return answered
}

func (s *scriptStorm) answersTheLastAskedFirst(session *scriptStormSession) {
	s.t.Helper()
	asked, declared := s.askedOf(session)
	for at := len(declared) - 1; at >= 0; at-- {
		event := asked[slices.IndexFunc(asked, func(event map[string]any) bool { return event["id"] == declared[at] })]
		s.answers(session, event, slices.Clone(declared[:at]))
	}
}

func (s *scriptStorm) askedOf(session *scriptStormSession) ([]map[string]any, []string) {
	s.t.Helper()
	settled := map[string]bool{}
	var asked []map[string]any
	for _, event := range s.c.sessionEvents(s.v.key, session.id) {
		switch event["type"] {
		case "agent.custom_tool_use":
			asked = append(asked, event)
		case "agent.tool_use", "agent.mcp_tool_use":
			if event["evaluated_permission"] == "ask" {
				asked = append(asked, event)
			}
		case "user.tool_confirmation", "agent.tool_result":
			settled[fmt.Sprint(event["tool_use_id"])] = true
		case "agent.mcp_tool_result":
			settled[fmt.Sprint(event["mcp_tool_use_id"])] = true
		case "user.custom_tool_result":
			settled[fmt.Sprint(event["custom_tool_use_id"])] = true
		}
	}
	asked = slices.DeleteFunc(asked, func(event map[string]any) bool {
		use, _ := event["id"].(string)
		return settled[use] || session.refused[use]
	})
	var declared []string
	for _, event := range asked {
		if use, _ := event["id"].(string); event["type"] != "agent.custom_tool_use" {
			declared = append(declared, use)
		}
	}
	return asked, declared
}

func (s *scriptStorm) answers(session *scriptStormSession, event map[string]any, askedBefore []string) {
	s.t.Helper()
	use, _ := event["id"].(string)
	var answer publicAnswer
	what := ""
	if event["type"] == "agent.custom_tool_use" {
		failed := s.random.IntN(4) == 0
		what = fmt.Sprintf("the client's result, an error: %v", failed)
		answer = s.c.call(http.MethodPost, "/v1/sessions/"+session.id+"/events", apiKey(s.v.key), map[string]any{"events": []any{map[string]any{
			"type": "user.custom_tool_result", "custom_tool_use_id": use, "is_error": failed, "content": []any{map[string]any{"type": "text", "text": "answer to " + use}},
		}}})
		if answer.status == http.StatusOK {
			s.reached["calls of a script its client answered"]++
			s.answered[use] = !failed
		}
	} else if s.reached["calls of a script its developer denied"] < s.reached["calls of a script its developer allowed"] {
		words := strings.Repeat("not this edit, the file is another's. ", 40)
		what = "deny, with many words"
		if answer = s.c.answerCall(s.v.key, session.id, use, "deny", &words); answer.status == http.StatusOK {
			s.reached["calls of a script its developer denied"]++
		}
	} else {
		what = "allow"
		if answer = s.c.answerCall(s.v.key, session.id, use, "allow", nil); answer.status == http.StatusOK {
			s.reached["calls of a script its developer allowed"]++
			session.allowed = append(session.allowed, use)
		}
	}
	if answer.status >= http.StatusInternalServerError {
		s.breaks("%s for a call of %s was answered %d %s", what, session.marker, answer.status, answer.body)
	}
	if answer.status != http.StatusOK {
		session.refused[use] = true
	} else if event["type"] != "agent.custom_tool_use" {
		if session.overtaken[use] {
			s.reached["approvals given in another order than asked"]++
		}
		for _, earlier := range askedBefore {
			session.overtaken[earlier] = true
		}
	}
	s.note("client", "%s for a call of %s: %d", what, session.marker, answer.status)
}

func (s *scriptStorm) arrived() int {
	s.t.Helper()
	arrived, violations, err := s.v.provider.counts()
	if err != nil {
		s.t.Fatal(err)
	}
	if violations != 0 {
		state, err := s.v.provider.state()
		var asked []string
		for _, arrival := range state.Arrivals {
			if arrival.Thread != "main" || arrival.Decision == "" {
				asked = append(asked, fmt.Sprintf("%d %s %s %s: %s", arrival.Sequence, arrival.Session, arrival.Thread, arrival.Role, arrival.Decision))
			}
			if arrival.Session == "" && arrival.Role == "agent" {
				history := arrival.asked(s.t).history
				for index, entry := range history {
					if len(entry) > 300 {
						history[index] = entry[:300] + "…"
					}
				}
				asked = append(asked, fmt.Sprintf("    %s at %s, its history: %s", arrival.Credential, arrival.URL, strings.Join(history, " ‖ ")))
			}
		}
		s.t.Fatalf("the fake provider recorded %q, %v, after the requests of other threads than a main one\n%s", state.Violations, err, strings.Join(asked, "\n"))
	}
	return arrived
}

func (s *scriptStorm) pauses() {
	s.t.Helper()
	last, still := "", time.Now()
	for deadline := time.Now().Add(2 * time.Second); time.Now().Before(deadline); time.Sleep(15 * time.Millisecond) {
		s.takesWhatTheMachineWasSent()
		now := fmt.Sprint(s.arrived(), s.c.count(`SELECT count(*) FROM session_events`), len(s.open))
		if now != last {
			last, still = now, time.Now()
			continue
		}
		if time.Since(still) > 120*time.Millisecond {
			return
		}
	}
}

func (s *scriptStorm) leftOf(session *scriptStormSession) string {
	s.t.Helper()
	var left string
	if err := s.c.admin.QueryRow(`SELECT concat_ws('; ',
		(SELECT 'calls without a result: ' || string_agg(tool_name || ' ' || status, ', ') FROM session_tool_calls WHERE session_id = $1 AND result_event_id IS NULL AND status <> 'cancelled'),
		(SELECT 'machine results not read: ' || count(*)::text FROM session_runtime_tool_results WHERE session_id = $1 AND execution_state IN ('pending', 'terminal_unconsumed') HAVING count(*) > 0),
		(SELECT 'inputs not taken: ' || string_agg(input_kind || ' ' || status, ', ') FROM session_runtime_inbox WHERE session_id = $1 AND status NOT IN ('committed', 'cancelled')),
		(SELECT 'threads at work: ' || string_agg(status, ', ') FROM session_threads WHERE session_id = $1 AND status IN ('running', 'rescheduling')),
		(SELECT 'scripts running: ' || count(*)::text FROM session_scripts WHERE session_id = $1 AND status = 'running' HAVING count(*) > 0),
		(SELECT 'model requests open: ' || count(*)::text FROM session_model_requests WHERE session_id = $1 AND state = 'open' HAVING count(*) > 0),
		(SELECT 'remote MCP claims open: ' || string_agg(mcp_claim_status, ', ') FROM session_runtime_tool_results WHERE session_id = $1 AND mcp_claim_status IN ('in_flight', 'stored')))`, session.id).Scan(&left); err != nil {
		s.t.Fatal(err)
	}
	return left
}

func (s *scriptStorm) rests() (bool, string) {
	s.t.Helper()
	s.c.followsTheInterruptCrossings()
	s.arrived()
	if s.theMachineWorks(true)+s.theClientAnswers(true)+s.theServerAnswers(true) > 0 {
		return false, "the machine, the client and the server had work"
	}
	if asked := s.c.instanceRequests(s.v.key); len(asked) != 0 {
		return false, fmt.Sprintf("%d machines are asked for", len(asked))
	}
	rest := ""
	for _, session := range s.sessions {
		left := s.leftOf(session)
		if left != session.left {
			session.left, session.leftSince = left, time.Now()
		}
		if left == "" {
			continue
		}
		rest = session.marker + ": " + left
		if time.Since(session.leftSince) <= time.Second {
			continue
		}
		waiting, err := s.c.admin.Query(`SELECT thread.id, thread.role = 'main' FROM session_threads thread WHERE thread.session_id = $1 AND (EXISTS (
			SELECT 1 FROM session_tool_calls call WHERE call.session_id = thread.session_id AND call.session_thread_id = thread.id
			   AND call.tool_name = 'wait' AND call.result_event_id IS NULL AND call.status <> 'cancelled')
			OR thread.status = 'running' AND NOT EXISTS (
			SELECT 1 FROM session_tool_calls call WHERE call.session_id = thread.session_id AND call.session_thread_id = thread.id
			   AND call.result_event_id IS NULL AND call.status <> 'cancelled')
			AND (SELECT bool_or(started.canonical_execution_input LIKE '%setTimeout(done, 600000)%') FROM session_scripts script
			   JOIN session_tool_calls started ON started.session_id = script.session_id AND started.tool_use_event_id = script.execute_tool_use_event_id
			  WHERE script.session_id = thread.session_id AND script.session_thread_id = thread.id AND script.status = 'running')) ORDER BY thread.id`, session.id)
		if err != nil {
			s.t.Fatal(err)
		}
		var children []string
		main := false
		for waiting.Next() {
			var thread string
			var isMain bool
			if err := waiting.Scan(&thread, &isMain); err != nil {
				s.t.Fatal(err)
			}
			if isMain {
				main = true
			} else {
				children = append(children, thread)
			}
		}
		if err := waiting.Close(); err != nil {
			s.t.Fatal(err)
		}
		if main {
			session.leftSince = time.Now()
			s.note("quiet", "the main thread of %s waits for a script that never ends and the Session is interrupted, its %d waiting children with it: %d", session.marker, len(children), s.interrupts(session))
			continue
		}
		for _, child := range children {
			session.leftSince = time.Now()
			s.note("quiet", "a child of %s waits for a script that never ends and is interrupted: %d", session.marker, s.interruptsTheThread(session, child))
		}
	}
	return rest == "", rest
}

func (s *scriptStorm) losesUnderAWrite(call *scriptStormCall, owner string) {
	s.t.Helper()
	hold := s.v.controller.hold("SettleMachineCallResult", beforeTheCall, func(request []byte) bool { return bytes.Contains(request, []byte(call.use)) })
	s.open = slices.DeleteFunc(s.open, func(each *scriptStormCall) bool { return each == call })
	s.endsWith(call, 0)
	var ended string
	s.c.eventually("the Runtime asks for what the machine reported of the call "+call.use+", or the call ends without that", 20*time.Second, func() (bool, string) {
		select {
		case <-hold.arrived:
			return true, ""
		default:
		}
		if err := s.c.admin.QueryRow(`SELECT COALESCE((SELECT result_event_id FROM session_tool_calls WHERE session_id = $1 AND tool_use_event_id = $2), '')`, call.session.id, call.use).Scan(&ended); err != nil {
			s.t.Fatalf("the result of the call %s whose write is held: %v", call.use, err)
		}
		return ended != "", "no call of SettleMachineCallResult reached its hold and the call has no result"
	})
	if ended != "" {
		hold.release()
		s.awaited = append(s.awaited, "kill under a held write")
		s.note("kill under a held write missed", "the call %s of %s ended as %s though its Runtime never asked for what its machine reported: its script %s was lost before; the fault waits for another call", call.use, call.session.marker, ended, owner)
		return
	}
	var state, stored string
	if err := s.c.admin.QueryRow(`SELECT COALESCE(execution_state, ''), COALESCE(result_json, '') FROM session_runtime_tool_results WHERE session_id = $1 AND tool_use_event_id = $2`, call.session.id, call.use).Scan(&state, &stored); err != nil {
		s.t.Fatalf("the result row of the call %s whose write is held: %v", call.use, err)
	}
	s.writes = append(s.writes, scriptStormWrite{call: call, state: state, stored: stored})
	s.note("kill under a held write", "the result row of the call %s of %s is %q when its Runtime is killed", call.use, call.session.marker, state)
	s.loses("kill under a held write", "Runtime", false, call.use, owner)
	hold.lose()
}

func (s *scriptStorm) losesBeforeAReport(call *scriptStormCall) {
	s.t.Helper()
	var state string
	if err := s.c.admin.QueryRow(`SELECT COALESCE((SELECT execution_state FROM session_runtime_tool_results WHERE session_id = $1 AND tool_use_event_id = $2), '')`, call.session.id, call.use).Scan(&state); err != nil {
		s.t.Fatalf("the result row of the call %s its machine never reports: %v", call.use, err)
	}
	s.writes = append(s.writes, scriptStormWrite{call: call, state: state})
	s.note("kill before a report", "the result row of the call %s of %s is %q when its Runtime is killed, and its machine reports it only after the storm rests", call.use, call.session.marker, state)
	s.loses("kill before a report", "Runtime", false)
	s.open = slices.DeleteFunc(s.open, func(each *scriptStormCall) bool { return each == call })
	s.unreported = append(s.unreported, call)
}

func (s *scriptStorm) reportsWhatEndedUnreported() {
	s.t.Helper()
	for _, call := range s.unreported {
		s.endsWith(call, 7)
		if call.resultBefore == "" {
			s.t.Errorf("the call %s of %s, which its machine did not report before its Runtime was killed, has no result when every Session rests", call.use, call.session.marker)
		}
		s.note("machine", "%s of %s, which ended as %s, is reported by its machine", call.tool, call.session.marker, call.resultBefore)
	}
	s.unreported = nil
}

func (s *scriptStorm) firesWhatItAwaited() {
	s.t.Helper()
	if len(s.awaited) == 0 {
		return
	}
	s.takesWhatTheMachineWasSent()
	stand := map[string]bool{}
	var written *scriptStormCall
	var paired *scriptStormSession
	owner := ""
	for _, session := range s.sessions {
		scripts := s.observed(session)
		developers := 0
		for _, script := range scripts {
			if !s.stable(script, scripts) {
				continue
			}
			for _, where := range script.held {
				if where == "developer" {
					developers++
				}
			}
			if developers > 1 && paired == nil {
				paired = session
			}
			stand[script.state], stand["any"] = true, true
			stand["summarized"] = stand["summarized"] || (session.summarized &&
				s.c.count(`SELECT count(*) FROM session_model_requests WHERE session_id = $1 AND request_kind = 'compaction_summary' AND state = 'completed'`, session.id) > 0)
			for use, where := range script.held {
				stand[where] = true
				at := slices.IndexFunc(s.open, func(call *scriptStormCall) bool { return call.use == use })
				if where == "machine" && script.state != "yielded" && written == nil && at != -1 && (s.open[at].mcp || s.open[at].tool == "exec_command") && !s.cancelled(s.open[at]) {
					written, owner = s.open[at], script.use
				}
			}
		}
	}
	stand["written"], stand["paired"] = written != nil, paired != nil
	for at, action := range s.awaited {
		needs := map[string]string{"interrupt and kill": "any", "kill under a wait": "waited", "host under a wait": "waited", "kill after a yield": "yielded", "host after a yield": "yielded",
			"kill under a review": "reviewer", "kill with a call at the server": "server", "kill with a call at the client": "client", "kill with a call at the developer": "developer", "kill under a held write": "written", "kill before a report": "written", "kill under a summarized history": "summarized", "answers in another order": "paired", "sign-in due": "server"}[action]
		if !stand[needs] {
			continue
		}
		s.awaited = slices.Delete(s.awaited, at, at+1)
		if action == "kill under a held write" {
			s.losesUnderAWrite(written, owner)
			return
		}
		if action == "kill before a report" {
			s.losesBeforeAReport(written)
			return
		}
		if action == "sign-in due" {
			if !s.letsASignInFallDue(action) {
				s.awaited = append(s.awaited, action)
			}
			return
		}
		if action == "answers in another order" {
			before := s.reached["approvals given in another order than asked"]
			s.answersTheLastAskedFirst(paired)
			if s.reached["approvals given in another order than asked"] == before {
				s.awaited = append(s.awaited, action)
				s.note(action+" missed", "the two calls of %s were not both answered", paired.marker)
			}
			return
		}
		fault := "Runtime"
		if strings.HasPrefix(action, "host") {
			fault = "script host"
		}
		s.loses(action, fault, action == "interrupt and kill")
		return
	}
}

func (s *scriptStorm) aChildsCommandEndsWithAnotherExitCode() {
	s.t.Helper()
	lead := s.sessions[slices.IndexFunc(s.sessions, func(session *scriptStormSession) bool { return session.kind == "lead" })]
	text := fmt.Sprintf("storm message %d of %s. %s", lead.sent+1, lead.marker, scriptStormChildWords)
	answer := s.c.call(http.MethodPost, "/v1/sessions/"+lead.id+"/events", apiKey(s.v.key), map[string]any{"events": []any{
		map[string]any{"type": "user.message", "content": []any{map[string]any{"type": "text", "text": text}}}}})
	if answer.status != http.StatusOK {
		s.t.Fatalf("the message %q = %d %s", text, answer.status, answer.body)
	}
	lead.sent++
	s.note("message", "%d of %s, which has one child run a command", lead.sent, lead.marker)
	decided := func() []string {
		var decided []string
		for _, arrival := range s.v.provider.arrivals() {
			if arrival.Session == lead.marker {
				decided = append(decided, arrival.Thread+": "+arrival.Decision)
			}
		}
		return decided
	}
	var call *scriptStormCall
	s.c.eventually("the command of the child "+lead.marker+" was told to open reaches the machine", time.Minute, func() (bool, string) {
		s.takesWhatTheMachineWasSent()
		for _, open := range s.open {
			input, _ := open.instruction.payload["input"].(map[string]any)
			if cmd, _ := input["cmd"].(string); open.session == lead && open.tool == "exec_command" && strings.HasSuffix(cmd, "-commands-1-0") {
				call = open
				return true, ""
			}
		}
		return false, fmt.Sprintf("the machine holds %d calls, and the model decided %q", len(s.open), decided())
	})
	s.open = slices.DeleteFunc(s.open, func(each *scriptStormCall) bool { return each == call })
	s.endsWith(call, scriptStormChildExit)
	s.c.eventually("the next request of that child to the model holds what its script read of the command", time.Minute, func() (bool, string) {
		for _, arrival := range s.v.provider.arrivals() {
			if arrival.Session == lead.marker && arrival.Thread != "main" && strings.Contains(arrival.Body, call.stdout[:len(call.stdout)-1]) {
				return true, ""
			}
		}
		return false, fmt.Sprintf("no request of the child holds it; the model decided %q", decided())
	})
	s.c.eventually("the turn of "+lead.marker+" that had a child run a command ends, and the turn its child's end began", time.Minute, func() (bool, string) {
		left, turns := s.leftOf(lead), 0
		for _, arrival := range s.v.provider.arrivals() {
			if arrival.Session == lead.marker && arrival.Thread == "main" && arrival.Finished {
				turns++
			}
		}
		return left == "" && turns == 3, fmt.Sprintf("%s is left and %d of the 3 requests of the main thread are answered; the model decided %q", left, turns, decided())
	})
	s.note("machine", "the command %s of a child of %s ends with the exit code %d, the child's next request to the model holds what its script read, and the Session rests: the model decided %q", call.use, lead.marker, scriptStormChildExit, decided())
}

func (s *scriptStorm) wanted() []string {
	s.t.Helper()
	kinds := map[string]bool{}
	for _, action := range s.awaited {
		brings := map[string][2]string{
			"interrupt and kill": {"", "scripts an interrupt ended right before a kill"},
			"kill under a wait":  {"", "scripts lost while a wait for them was open"}, "host under a wait": {"", "scripts lost while a wait for them was open"},
			"kill after a yield": {"", "scripts lost after they yielded"}, "host after a yield": {"", "scripts lost after they yielded"},
			"kill under a held write":           {"", scriptStormHeldAt()["write"]},
			"kill before a report":              {"", "results not stored when their Runtime was killed"},
			"kill under a review":               {"judged", scriptStormHeldAt()["reviewer"]},
			"kill with a call at the server":    {"servers", scriptStormHeldAt()["server"]},
			"kill with a call at the client":    {"client", scriptStormHeldAt()["client"]},
			"kill with a call at the developer": {"client", scriptStormHeldAt()["developer"]},
			"kill under a summarized history":   {"summarized", "scripts lost in a Session whose history a summary replaces"},
			"answers in another order":          {"client", "approvals given in another order than asked"},
			"sign-in due":                       {"servers", "remote MCP sign-ins renewed while a call of another Session stayed open at the server"},
		}[action]
		kinds[brings[0]] = kinds[brings[0]] || s.reached[brings[1]] == 0
	}
	for what, kind := range map[string]string{
		"calls of a script its client answered": "client", "calls of a script its developer allowed": "client", "calls of a script its developer denied": "client",
		"calls of a script sent to a local MCP server": "servers", "calls of a script a remote MCP server answered": "servers",
	} {
		kinds[kind] = kinds[kind] || s.reached[what] == 0
	}
	state, err := s.v.provider.stateWithoutBodies()
	if err != nil {
		s.t.Fatal(err)
	}
	allowed, denied, undecided := false, false, false
	for _, arrival := range state.Arrivals {
		if arrival.Role == "reviewer" && arrival.Finished {
			allowed = allowed || strings.HasPrefix(arrival.Decision, "review allow")
			denied = denied || strings.HasPrefix(arrival.Decision, "review deny")
			undecided = undecided || strings.HasPrefix(arrival.Decision, "review malformed") || strings.HasPrefix(arrival.Decision, "review empty")
		}
	}
	kinds["judged"] = kinds["judged"] || !allowed || !denied || !undecided
	var wanted []string
	for _, kind := range []string{"", "client", "servers", "judged", "summarized"} {
		if kinds[kind] {
			wanted = append(wanted, kind)
		}
	}
	return wanted
}

func (s *scriptStorm) acts(action string) {
	s.t.Helper()
	switch action {
	case "message":
		s.sends(s.sessions[s.random.IntN(len(s.sessions))])
	case "machine":
		if s.theMachineWorks(false) == 0 {
			s.note(action+" missed", "the machine holds no call")
		}
	case "client":
		if s.theClientAnswers(false) == 0 {
			s.note(action+" missed", "no call waits for its client or its developer")
		}
	case "interrupt":
		session := s.sessions[s.random.IntN(len(s.sessions))]
		s.note(action, "%s: %d", session.marker, s.interrupts(session))
	case "kill":
		s.loses(action, "Runtime", false)
	case "drain":
		s.loses(action, "Runtime drain", false)
	case "link cut":
		if s.link.opened() == 0 {
			s.note(action+" missed", "the Runtime holds no link to the script host")
			return
		}
		s.loses(action, "link to the script host", false)
	case "tools change":
		s.changesTheServersTools(action)
	case "archive":
		s.archivesAWaitingChild(action)
	case "host":
		s.loses(action, "script host", false)
	case "host stop":
		s.loses(action, "script host stop", false)
	case "server":
		if s.theServerAnswers(false) == 0 {
			s.note(action+" missed", "the remote MCP server holds no call")
		}
	case "cut":
		s.cuts = append(s.cuts, s.v.controller.losesARequestForACallsEnd(s.cutOf))
		s.note(action, "the next time the Runtime asks for the end of a call that lost no two such requests, its request is lost")
	case "server away":
		open := len(s.atTheServer())
		away := s.v.c.expectsTheServerAway(remoteMcpGitHub)
		s.mcp.refuse(remoteMcpGitHub)
		s.pauses()
		s.mcp.accept(remoteMcpGitHub)
		s.v.c.gatewayHasTurnedOnce()
		away.end()
		s.reached["remote MCP servers that left"]++
		s.note(action, "the remote MCP server refused every connection for a while, with %d calls open on it", open)
	case "interrupt and kill", "kill under a wait", "host under a wait", "kill after a yield", "host after a yield",
		"kill under a review", "kill with a call at the server", "kill with a call at the client", "kill with a call at the developer", "kill under a held write",
		"kill before a report", "kill under a summarized history", "answers in another order", "sign-in due":
		s.awaited = append(s.awaited, action)
		s.note(action+" awaited", "until a script stands as the fault needs it")
	case "resume":
		s.takesWhatTheMachineWasSent()
		s.laptop.resumesItsStream()
		s.reached["streams resumed"]++
		s.note(action, "the machine's stream, with %d calls open on it", len(s.open))
	default:
		s.t.Fatalf("the storm knows no action %q", action)
	}
}

func (s *scriptStorm) serverTools() []mcpTool {
	query := map[string]any{"type": "object", "properties": map[string]any{"query": map[string]any{"type": "string"}}}
	tools := []mcpTool{{Name: "find", Description: "Finds what a query names.", InputSchema: query}, {Name: "fail", Description: "Fails.", InputSchema: query}}
	if s.spare {
		tools = append(tools, mcpTool{Name: "spare", Description: "Is there when the server says so.", InputSchema: query})
	}
	return tools
}

func (s *scriptStorm) lastAtTheServer() int {
	s.t.Helper()
	last := 0
	for _, record := range s.mcp.record(remoteMcpGitHub) {
		last = max(last, record.Sequence)
	}
	return last
}

func (s *scriptStorm) setsTheServersTools() {
	s.t.Helper()
	after := s.lastAtTheServer()
	s.mcp.setTools(remoteMcpGitHub, "", s.serverTools())
	s.versions = append(s.versions, scriptStormCatalog{spare: s.spare, after: after, from: s.lastAtTheServer()})
}

func (s *scriptStorm) listedSpare(request int) (spare, known bool) {
	for at := len(s.versions) - 1; at >= 0; at-- {
		if request > s.versions[at].from {
			return s.versions[at].spare, at == len(s.versions)-1 || request <= s.versions[at+1].after
		}
	}
	return false, false
}

func (s *scriptStorm) changesTheServersTools(action string) {
	s.t.Helper()
	s.spare = !s.spare
	s.setsTheServersTools()
	relisted := len(s.mcp.lists(remoteMcpGitHub))
	var told struct {
		Streams int `json:"streams"`
	}
	status, body := s.v.provider.control(http.MethodPost, "/mcp/"+remoteMcpGitHub+"/list-changed", nil, &told)
	if status == http.StatusConflict {
		s.spare = !s.spare
		s.setsTheServersTools()
		s.note(action+" missed", "no client holds a notification stream of the remote MCP server, which keeps its tools: %s", body)
		return
	}
	if status != http.StatusOK || told.Streams == 0 {
		s.t.Fatalf("the remote MCP server says its tools changed: %d %s", status, body)
	}
	s.relisted = relisted
	s.reached["tool lists a remote MCP server changed"]++
	s.note(action, "the remote MCP server now lists spare: %t, and told %d streams", s.spare, told.Streams)
}

func (s *scriptStorm) letsASignInFallDue(action string) bool {
	s.t.Helper()
	open := s.atTheServer()
	var due *scriptStormSession
	for _, at := range s.random.Perm(len(s.sessions)) {
		session := s.sessions[at]
		if session.remote && session.summarized && !slices.ContainsFunc(open, func(call mcpRecord) bool { return call.Credential == "token-of-"+session.marker }) && s.leftOf(session) == "" {
			due = session
			break
		}
	}
	if due == nil || len(open) == 0 {
		return false
	}
	renewed := len(s.mcp.renewals(remoteMcpGitHub))
	due.renewedBeforeDue = s.renewalsOf(due.marker)
	objectOf(s.t, "let the remote MCP sign-in of "+due.marker+" fall due", s.c.call(http.MethodPost, "/v1/vaults/"+due.vault+"/credentials/"+due.signIn, apiKey(s.v.key),
		map[string]any{"auth": map[string]any{"type": "mcp_oauth", "mcp_server_url": remoteMcpGitHubURL, "access_token": "expired-token-of-" + due.marker, "expires_at": time.Now().Add(-time.Hour).UTC().Format(time.RFC3339)}}), http.StatusOK)
	due.due++
	s.reached["remote MCP sign-ins that fell due"]++
	s.sendsWith(due, true)
	s.c.eventually("the issuer to renew the sign-in of "+due.marker+" as the summary its long message asks lists the tools of the remote MCP server", time.Minute, func() (bool, string) {
		return len(s.mcp.renewals(remoteMcpGitHub)) > renewed, fmt.Sprintf("%d renewals", len(s.mcp.renewals(remoteMcpGitHub)))
	})
	still, across := s.atTheServer(), 0
	for _, call := range open {
		if slices.ContainsFunc(still, func(now mcpRecord) bool { return now.Sequence == call.Sequence }) {
			across++
		}
	}
	if across > 0 {
		s.reached["remote MCP sign-ins renewed while a call of another Session stayed open at the server"]++
	}
	s.note(action, "the sign-in of %s fell due and was renewed while %d calls of other Sessions stayed open at the remote MCP server", due.marker, across)
	return true
}

func (s *scriptStorm) renewalsOf(marker string) int {
	s.t.Helper()
	renewed := 0
	for _, renewal := range s.mcp.renewals(remoteMcpGitHub) {
		if renewal.Params["refresh_token"] == "refresh-of-"+marker {
			renewed++
		}
	}
	return renewed
}

func (s *scriptStorm) archivesAWaitingChild(action string) {
	s.t.Helper()
	for _, session := range s.sessions {
		if session.kind != "lead" {
			continue
		}
		var child string
		if err := s.c.admin.QueryRow(`SELECT COALESCE((SELECT id FROM session_threads WHERE session_id = $1 AND role <> 'main' AND status = 'idle' ORDER BY id LIMIT 1), '')`, session.id).Scan(&child); err != nil {
			s.t.Fatal(err)
		}
		if child == "" {
			s.note(action+" missed", "no child of %s waits", session.marker)
			return
		}
		answer := s.c.call(http.MethodPost, "/v1/sessions/"+session.id+"/threads/"+child+"/archive", apiKey(s.v.key), nil)
		if answer.status >= http.StatusInternalServerError {
			s.breaks("the archive of the waiting child %s of %s was answered %d %s", child, session.marker, answer.status, answer.body)
		}
		if answer.status == http.StatusOK {
			s.reached["children archived while they waited"]++
		}
		s.note(action, "the waiting child %s of %s: %d", child, session.marker, answer.status)
	}
}

func (s *scriptStorm) theHeldWriteEnds(write scriptStormWrite, events []map[string]any) {
	s.t.Helper()
	var state, consumer, reason string
	if err := s.c.admin.QueryRow(`SELECT COALESCE(execution_state, ''), COALESCE(consumed_by_terminal_event_id, ''), COALESCE(consumption_reason, '')
		FROM session_runtime_tool_results WHERE session_id = $1 AND tool_use_event_id = $2`, write.call.session.id, write.call.use).Scan(&state, &consumer, &reason); err != nil {
		s.t.Fatalf("the result row of the call %s: %v", write.call.use, err)
	}
	family, names := "agent.tool_result", "tool_use_id"
	if write.call.mcp {
		family, names = "agent.mcp_tool_result", "mcp_tool_use_id"
	}
	var result map[string]any
	for _, event := range events {
		if event["type"] == family && event[names] == write.call.use {
			result = event
		}
	}
	about := fmt.Sprintf("the call %s of %s, whose result row was %q when its Runtime was killed", write.call.use, write.call.session.marker, write.state)
	if result == nil {
		s.t.Errorf("%s, shows no result", about)
		return
	}
	text := scriptStormResultShown(result)
	unknown := strings.Contains(text, "Tool execution outcome is unknown")
	switch write.state {
	case "terminal_unconsumed":
		s.reached["results stored but not read when their Runtime was killed"]++
		if unknown || state != "consumed" || consumer != result["id"] || reason != "conversation_tool_result" {
			s.t.Errorf("%s, ends as %q with its row %s consumed by %q for %q; want the stored result read into the result %v", about, text, state, consumer, reason, result["id"])
		}
		if !strings.Contains(write.stored, write.call.said) {
			s.t.Errorf("%s, had %s stored for it when its write was held; want it to hold %q, which its machine reported", about, write.stored, write.call.said)
		}
		if failed := result["is_error"] == true; text != write.call.ended || failed != write.call.erred {
			s.t.Errorf("%s, ends as %q, an error: %t; want %q, an error: %t, as its machine reported it", about, text, failed, write.call.ended, write.call.erred)
		}
	case "pending":
		s.reached["results not stored when their Runtime was killed"]++
		if !unknown || result["is_error"] != true {
			s.t.Errorf("%s, ends as %q; want an error that its outcome is unknown", about, text)
		}
	default:
		s.t.Errorf("%s, a state the held write cannot be in", about)
	}
}

type scriptStormOutcome struct {
	reached map[string]int
	failed  bool
}

func aStormOfScripts(t *testing.T, seed uint64, outcome *scriptStormOutcome) {
	besideOtherTests(t)
	laptopCalls := func(more ...string) []string {
		return append(more,
			`tools.exec_command({ cmd: "ls {mark}", computer_id: "{computer}" })`,
			`tools.edit({ path: "{mark}.txt", old_string: "before", new_string: "after", computer_id: "{computer}" })`)
	}
	opens := `tools.spawn_agent({ task_name: "kid-{mark}", prompt: "[[thread kid-{mark}]] do a part of the work of {mark}", fork_turns: "none" })`
	onALaptop := []string{"edit", "exec_command", "view_image", "write_stdin", "execute", "wait"}
	vaulted := func(agent map[string]any, servers ...any) map[string]any {
		agent["mcp_servers"] = servers
		return agent
	}
	remote := map[string]any{"type": "url", "name": remoteMcpGitHub, "url": remoteMcpGitHubURL}
	local := map[string]any{"type": "local", "name": localMcpServer}
	lookup := map[string]any{"type": "custom", "name": "lookup", "description": "Looks an order up.",
		"input_schema": map[string]any{"type": "object", "properties": map[string]any{"order": map[string]any{"type": "string"}}, "required": []any{"order"}}}
	finds, fails, presses := `tools.github.find({ query: "{mark}" })`, `tools.github.fail({ query: "{mark}" })`, `tools.cua.press({ key: "{mark}", computer_id: "{computer}" })`
	spares := `tools.github.spare({ query: "{mark}" })`
	edits := `tools.edit({ path: "{mark}.md", old_string: "before", new_string: "after", computer_id: "{computer}" })`
	shapes := []struct {
		kind  string
		agent map[string]any
		named []string
		calls []string
		twice []string
	}{
		{kind: "plain", agent: map[string]any{"tools": []any{toolset("always_allow", nil)}}, named: onALaptop, calls: laptopCalls(
			`tools.exec_command({ cmd: "make {mark}", computer_id: "{computer}" })`,
			`tools.view_image({ path: "{mark}.png", computer_id: "{computer}" })`)},
		{kind: "client", agent: vaulted(map[string]any{"tools": []any{
			toolset("always_allow", map[string]map[string]any{"edit": {"permission_policy": map[string]any{"type": "always_ask"}}}),
			lookup, mcpToolset(localMcpServer, "always_allow"),
		}}, local), named: onALaptop, calls: laptopCalls(`tools.custom.lookup({ order: "{mark}" })`, `tools.custom.lookup({ order: "{mark}" })`, edits, presses), twice: []string{edits}},
		{kind: "servers", agent: vaulted(map[string]any{
			"tools": []any{toolset("always_allow", nil), mcpToolset(remoteMcpGitHub, "always_allow", map[string]any{"name": "fail", "permission_policy": map[string]any{"type": "always_ask"}}),
				mcpToolset(localMcpServer, "always_allow")},
		}, remote, local), named: onALaptop, calls: []string{finds, finds, fails, spares, presses, presses, `tools.exec_command({ cmd: "ls {mark}", computer_id: "{computer}" })`}, twice: []string{fails}},
		{kind: "judged", agent: vaulted(map[string]any{"tools": []any{map[string]any{"type": "tetral_agent_toolset", "default_config": map[string]any{"permission_policy": map[string]any{"type": "auto"}}},
			lookup, mcpToolset(remoteMcpGitHub, "always_allow")}}, remote),
			named: onALaptop, calls: laptopCalls(
				`tools.exec_command({ cmd: "sudo make {mark}", computer_id: "{computer}", sandbox_permissions: "require_escalated", justification: "needed by {mark}" })`,
				`tools.exec_command({ cmd: "sudo rm {mark}", computer_id: "{computer}", sandbox_permissions: "require_escalated", justification: "asked by {mark}" })`,
				`tools.exec_command({ cmd: "sudo chmod 600 {mark}", computer_id: "{computer}", sandbox_permissions: "require_escalated", justification: "kept by {mark}" })`,
				`tools.exec_command({ cmd: "sudo mkdir {mark}", computer_id: "{computer}", sandbox_permissions: "require_escalated", justification: "made for {mark}" })`,
				`tools.custom.lookup({ order: "{mark}" })`, finds)},
		{kind: "summarized", agent: vaulted(map[string]any{"tools": []any{toolset("always_allow", nil), lookup, mcpToolset(remoteMcpGitHub, "always_allow")}}, remote),
			named: onALaptop, calls: laptopCalls(finds, fails, spares, `tools.custom.lookup({ order: "{mark}" })`,
				`tools.exec_command({ cmd: "make {mark}", computer_id: "{computer}" })`,
				`tools.view_image({ path: "{mark}.png", computer_id: "{computer}" })`)},
		{kind: "lead", agent: vaulted(map[string]any{"tools": []any{toolset("always_allow", nil), mcpToolset(remoteMcpGitHub, "always_allow")}, "multiagent": subAgents("enabled")}, remote),
			named: onALaptop, calls: laptopCalls(
				opens+`.then(() => tools.wait_agent({ task_name: "kid-{mark}" }))`,
				opens+`.then(() => tools.send_message({ task_name: "kid-{mark}", message: "[[thread kid-{mark}]] one more part of {mark}" }))`,
				opens+`.then(() => tools.close_agent({ task_name: "kid-{mark}" }))`,
				`tools.list_agents({})`, finds)},
	}
	link := newHostLink(t)
	v := newRelayedConversationWithPlacesFor(t, len(shapes), "TETRAL_RUNTIME_DRAIN_TIMEOUT_MS=10000", fmt.Sprintf("TETRAL_RUNTIME_APPROVAL_REVIEW_TIMEOUT_MS=%d", scriptStormReviewMs),
		"TETRAL_RUNTIME_SCRIPT_HOST_ADDR="+link.listener.Addr().String(), "TETRAL_SCRIPT_HOST_DRAIN_LIMIT_MS=500", "TETRAL_LOG_BURST=1000")
	c := v.c
	link.to(c.address(15))
	s := &scriptStorm{started: time.Now(), t: t, v: v, c: c, seed: seed, random: rand.New(rand.NewPCG(seed, seed)), //nolint:gosec
		laptop: c.connectMachineWithLocalMcp(v.key, "laptop", protocol.Some(protocol.LocalMcpCapability{})), mcp: v.provider.withRemoteMcp(),
		spare: true, released: map[int]bool{}, doomed: map[string]bool{}, cutOf: map[string]int{}, answered: map[string]bool{}, wrote: map[string]string{}, sentOnce: map[string]string{}, hits: map[string]int{}, reached: map[string]int{}}
	s.machines = []*connectedMachine{s.laptop}
	outcome.reached = s.reached
	s.link = link
	c.dispatchTrace = s.dispatchTrace
	t.Cleanup(func() {
		t.Logf("the storm of scripts of seed %d, %d steps:\n%s", seed, len(s.lines), strings.Join(s.lines, "\n"))
	})
	s.laptop.reportsMcpTools(localMcpServer, "", mcpTool{Name: "press", Description: "Presses a key.",
		InputSchema: map[string]any{"type": "object", "properties": map[string]any{"key": map[string]any{"type": "string"}}}})
	s.setsTheServersTools()
	s.mcp.script(remoteMcpGitHub, mcpResult{ID: "found", Tool: "find", Held: true, Every: true, Answer: mcpTextResult("found")})
	s.mcp.script(remoteMcpGitHub, mcpResult{ID: "failed", Tool: "fail", Every: true, Answer: mcpContentResult(true, mcpText("the server could not"))})
	s.mcp.script(remoteMcpGitHub, mcpResult{ID: "spared", Tool: "spare", Every: true, Answer: mcpTextResult("spared")})
	var told []any
	for index, shape := range shapes {
		_, remotely := shape.agent["mcp_servers"]
		session := &scriptStormSession{kind: shape.kind, marker: fmt.Sprintf("scripts-%d", index+1), tools: shape.named, calls: shape.calls, refused: map[string]bool{}, overtaken: map[string]bool{},
			ephemeral: shape.kind == "summarized", summarized: shape.kind == "summarized" || shape.kind == "servers", reviewed: shape.kind == "judged", lastAllowedArrived: -1,
			remote: remotely && slices.ContainsFunc(shape.agent["mcp_servers"].([]any), func(server any) bool { return server.(map[string]any)["type"] == "url" })}
		shape.agent["name"], shape.agent["model"] = session.marker, anthropicModel
		on := map[string]any{"instance_id": s.laptop.instance, "working_directory": "/home/dev/" + session.marker}
		entry := map[string]any{"marker": session.marker, "tools": session.tools, "scripts": session.calls, "reviewed": session.reviewed, "sub_agents": shape.kind == "lead",
			"patient": session.reviewed || shape.kind == "servers"}
		if session.reviewed {
			entry["sure_every"] = scriptStormSureEvery
		}
		if shape.kind == "plain" {
			entry["pairs_every"] = scriptStormPairsEvery
		}
		if shape.kind == "client" || shape.kind == "servers" || shape.kind == "summarized" {
			entry["pairs_every"] = 2 + s.random.IntN(3)
		}
		if len(shape.twice) > 0 {
			entry["twice"] = shape.twice
		}
		if session.summarized {
			shape.agent["model"] = modelOf(anthropicModel, scriptStormWindow)
			reported := scriptStormReported
			if shape.kind == "servers" {
				reported = scriptStormCeiling
			}
			entry["usage"] = map[string]any{"input_tokens": reported, "output_tokens": 20}
		}
		if session.ephemeral {
			on = map[string]any{}
			shape.agent["system"] = "The work of " + session.marker + "."
		}
		vaults := []any{}
		if session.remote {
			session.vault, session.signIn = c.remoteMcpSignInVault(v.key, remoteMcpGitHubURL, "token-of-"+session.marker, "refresh-of-"+session.marker)
			vaults = append(vaults, session.vault)
		}
		var computers []string
		session.id, computers = c.createSessionWith(v.key, map[string]any{"agent": c.createAgentAs(v.key, shape.agent), "vault_ids": vaults, "computers": []any{on}})
		session.computer = computers[0]
		s.sessions = append(s.sessions, session)
		told = append(told, entry)
	}
	if status, body := v.provider.control(http.MethodPost, "/model", map[string]any{"seed": strconv.FormatUint(seed, 10), "max_tool_rounds": scriptStormRounds, "sessions": told,
		"reviewer": map[string]any{"credential": openaiPlatformKey, "held_percent": 85}}, nil); status != http.StatusOK {
		t.Fatalf("tell the fake provider its model: %d %s", status, body)
	}

	var plan []string
	for action, count := range map[string]int{"message": 16, "machine": 22, "client": 8, "server": 6, "server away": 1, "sign-in due": 2, "cut": 3, "interrupt": 3, "interrupt and kill": 1, "kill": 1, "host": 1, "host stop": 1, "resume": 2,
		"tools change": 3, "archive": 2, "drain": 1, "link cut": 1,
		"kill under a wait": 1, "host under a wait": 1, "kill after a yield": 1, "host after a yield": 1,
		"kill under a review": 1, "kill with a call at the server": 1, "kill with a call at the client": 1, "kill with a call at the developer": 1, "kill under a held write": 1, "kill before a report": 1, "answers in another order": 1, "kill under a summarized history": 1} {
		for range count {
			plan = append(plan, action)
		}
	}
	slices.Sort(plan)
	s.random.Shuffle(len(plan), func(i, j int) { plan[i], plan[j] = plan[j], plan[i] })
	s.aChildsCommandEndsWithAnotherExitCode()
	for _, session := range s.sessions {
		if session.remote {
			s.sends(session)
		}
	}
	c.eventually("a Session reads from the remote MCP server a tool list that holds spare", 30*time.Second, func() (bool, string) {
		lists := s.mcp.lists(remoteMcpGitHub)
		return slices.Contains(lists, `"" answered=true`), fmt.Sprint(lists)
	})
	for _, session := range s.sessions {
		if !session.remote {
			s.sends(session)
		}
	}
	for _, action := range plan {
		s.acts(action)
		s.pauses()
		s.firesWhatItAwaited()
		c.followsTheInterruptCrossings()
	}
	for round := 0; round < scriptStormStirs; round++ {
		wanted := s.wanted()
		if len(wanted) == 0 {
			break
		}
		if round%2 == 0 {
			kind := wanted[round/2%len(wanted)]
			for _, session := range s.sessions {
				if kind == "" || session.kind == kind {
					s.sends(session)
				}
			}
		} else {
			s.acts([]string{"machine", "client", "server"}[round/2%3])
		}
		s.pauses()
		s.firesWhatItAwaited()
		c.followsTheInterruptCrossings()
	}
	if len(s.awaited) != 0 {
		s.note("missed", "no script came to stand as these faults need it: %v", s.awaited)
	}
	s.note("quiet", "the storm ends; what waits is answered and what runs is ended")
	c.eventually("every Session of the storm rests with nothing left", 2*time.Minute, s.rests)
	s.reportsWhatEndedUnreported()
	for _, session := range s.sessions {
		if !s.sends(session) {
			t.Fatalf("%s rests and took no message", session.marker)
		}
	}
	c.eventually("every Session of the storm rests after its last message", 2*time.Minute, s.rests)
	c.followsTheInterruptCrossings()
	s.verifies()
}

func (s *scriptStorm) verifies() {
	s.t.Helper()
	t, c, v := s.t, s.c, s.v
	state, err := v.provider.state()
	if err != nil {
		t.Fatal(err)
	}
	if len(state.Violations) != 0 {
		t.Errorf("the fake provider recorded %q", state.Violations)
	}
	storedForTheServer := map[string]int{}
	for _, session := range s.sessions {
		events := c.sessionEvents(v.key, session.id)
		messages := 0
		for _, event := range events {
			switch event["type"] {
			case "user.message":
				messages++
			case "session.error":
				t.Errorf("%s shows the error %v, which nothing the storm did accounts for", session.marker, event["error"])
			}
		}
		if messages != session.sent {
			t.Errorf("%s shows %d of the %d messages it was sent", session.marker, messages, session.sent)
		}
		threads := c.threads(v.key, session.id)
		s.reached["children a script opened"] += len(threads) - 1
		main, names, streams := c.mainThread(session.id), map[string]string{}, map[string][]map[string]any{}
		for _, thread := range threads {
			of, _ := thread["id"].(string)
			var name string
			if err := c.admin.QueryRow(`SELECT COALESCE(task_name, 'main') FROM session_threads WHERE session_id = $1 AND id = $2`, session.id, of).Scan(&name); err != nil || name == "" || (name == "main") != (of == main) {
				t.Fatalf("the name the thread %s of %s is stored with = %q, %v; want main for the main thread alone and its task's name for a child", of, session.marker, name, err)
			}
			names[of] = name
			streams[of] = c.threadEvents(v.key, session.id, of)
			uses, results := map[string]int{}, map[string]int{}
			for _, event := range streams[of] {
				id, _ := event["id"].(string)
				if input, _ := event["input"].(map[string]any); event["type"] == "agent.mcp_tool_use" && event["mcp_server_name"] == remoteMcpGitHub {
					storedForTheServer[fmt.Sprint(input["query"])]++
				}
				switch event["type"] {
				case "agent.tool_use", "agent.mcp_tool_use":
					uses[id]++
				case "agent.tool_result", "agent.mcp_tool_result":
					use, _ := event["tool_use_id"].(string)
					if event["type"] == "agent.mcp_tool_result" {
						use, _ = event["mcp_tool_use_id"].(string)
					}
					results[use]++
					if uses[use] != 1 {
						t.Errorf("the thread %s of %s shows a result of the call %s, which it showed %d times before it", of, session.marker, use, uses[use])
					}
				case "session.error":
					t.Errorf("the thread %s of %s shows the error %v, which nothing the storm did accounts for", of, session.marker, event["error"])
				}
			}
			for use := range uses {
				if results[use] != 1 {
					t.Errorf("the thread %s of %s shows %d results of its call %s; want one", of, session.marker, results[use], use)
				}
			}
		}
		scripts := s.scriptsIn(session, events)
		byCode := map[string]*observedScript{}
		reads := func(script *observedScript) {
			for _, text := range script.results {
				for _, line := range strings.FieldsFunc(text, func(r rune) bool { return r == '\n' || r == '|' }) {
					step, read, returned := strings.Cut(line, " returned ")
					if !returned {
						continue
					}
					for _, answer := range scriptStormAnswer.FindAllStringSubmatch(read, -1) {
						if slices.ContainsFunc(script.calls, func(call observedCall) bool { return call.step == step && call.use == answer[1] }) {
							s.reached["answers a script read from the call they were given to"]++
							s.wrote[answer[1]] = line
						} else {
							t.Errorf("the script %s of %s wrote %q; the answer given to the call %s is read by its step %s, which did not make that call", script.use, session.marker, line, answer[1], step)
						}
					}
				}
			}
		}
		for of, shown := range streams {
			if of == main {
				continue
			}
			for _, script := range s.scriptsIn(session, shown) {
				reads(script)
			}
		}
		for _, script := range scripts {
			byCode[script.code] = script
			s.reached["scripts the model ran"]++
			s.reached["calls of a script"] += len(scriptStormStep.FindAllString(script.code, -1))
			if strings.HasPrefix(script.code, `text("broken by `) {
				s.reached["scripts that did not parse"]++
			}
			reads(script)
			if slices.ContainsFunc(script.ended, func(text string) bool { return strings.Contains(text, "Error: thrown by ") }) {
				s.reached["scripts that threw"]++
			}
			if slices.ContainsFunc(script.ended, func(text string) bool { return strings.Contains(text, scriptNoHostWords) }) {
				s.reached["scripts no host could start"]++
			}
		}
		spoke := map[string]bool{}
		for _, arrival := range state.Arrivals {
			if arrival.Session != session.marker {
				continue
			}
			switch {
			case arrival.Role != "reviewer":
				spoke[arrival.Thread] = true
				if arrival.Thread != "main" {
					s.reached["requests of a child that runs scripts"]++
				}
			case !arrival.Finished:
				s.reached["reviews that ended with no answer"]++
			case strings.HasPrefix(arrival.Decision, "review allow"):
				s.reached["reviews that allowed a call of a script"]++
			case strings.HasPrefix(arrival.Decision, "review deny"):
				s.reached["reviews that denied a call of a script"]++
			case arrival.Decision != "review looks":
				s.reached["reviews that gave no verdict"]++
			}
		}
		for thread := range spoke {
			if thread != "main" {
				s.theHistoryOf(session, thread, state.Arrivals)
			}
		}
		for _, event := range events {
			if event["type"] == "agent.tool_use" && event["name"] == "wait" {
				s.reached["waits the model made"]++
			}
		}
		notices, order, ended, shown := s.theHistoryOf(session, "main", state.Arrivals)
		for _, told := range notices {
			for _, notice := range told {
				if strings.Contains(notice, scriptTurnEndWords) {
					s.reached["scripts the end of their turn stopped"]++
				}
			}
		}
		for _, lost := range s.lost {
			if lost.script.session != session {
				continue
			}
			now := byCode[lost.script.code]
			about := fmt.Sprintf("the script %s of %s, which could not end on its own when the %s was killed (fault %d) and was %s", lost.script.use, session.marker, lost.fault, lost.nth, lost.state)
			other := scriptLostWords
			if lost.words == scriptLostWords {
				other = scriptInterruptWords
			}
			told := strings.Join(append(slices.Clone(now.results), notices[lost.script.code]...), "\n")
			place, recovered := order[lost.script.code], 0
			if place == 0 {
				place = ended[lost.script.code]
			}
			ofTheRuntime := lost.fault == "Runtime" || lost.fault == "Runtime drain"
			asked := int64(0)
			if !ofTheRuntime {
				asked = s.askedOnceItsRuntimeKnew(session, lost)
			}
			for _, arrival := range state.Arrivals {
				if arrival.Session == session.marker && arrival.Thread == "main" && arrival.Role != "reviewer" && !shown.summary[arrival.Sequence] &&
					((ofTheRuntime && arrival.Sequence > lost.arrived) || (asked != 0 && arrival.At >= asked)) {
					recovered = arrival.Sequence
					break
				}
			}
			switch {
			case recovered == 0 && place == 0:
				s.reached["lost scripts no request to the model followed"]++
			case recovered == 0:
				t.Errorf("%s, was followed by no request to the model of its thread", about)
			case place == 0 && shown.replaced[recovered]:
				s.reached["lost scripts told only in a history a summary replaced"]++
			case place == 0:
				t.Errorf("%s, is told nowhere in the history of request %d, the first to the model after its Runtime knew of the fault", about, recovered)
			case place > shown.through[recovered]:
				t.Errorf("%s, is told to the model at place %d of its history; request %d, the first after the fault, holds %d places", about, place, recovered, shown.through[recovered])
			default:
				s.reached["lost scripts the first request after the fault told of"]++
				if !ofTheRuntime && lost.state == "yielded" {
					s.reached["yielded scripts the first request after the loss of their host told of"]++
				}
				if ofTheRuntime && shown.replaced[recovered] {
					s.reached["scripts lost in a Session whose history a summary replaces"]++
				}
				if lost.pending && strings.Contains(told, scriptInterruptWords) {
					s.reached["scripts an interrupt ended right before a kill"]++
				}
			}
			if len(notices[lost.script.code]) > 1 {
				t.Errorf("%s, was told to the model %d times: %q; want at most once", about, len(notices[lost.script.code]), notices[lost.script.code])
			}
			if _, list, listed := strings.Cut(told, scriptCallsHeading); place != 0 {
				entries := scriptStormListed.FindAllStringSubmatch(list, -1)
				made := map[string]int{}
				for _, step := range now.made {
					made[step]++
				}
				for step, calls := range made {
					named := 0
					for _, entry := range entries {
						if namesTheStep(entry[2], step) {
							named++
						}
					}
					if named != calls {
						t.Errorf("%s, made %d calls for its step %s, and the list of its calls holds %d of them:\n%s", about, calls, step, named, told)
					}
				}
				places, nth := scriptStormListed.FindAllStringIndex(list, -1), map[string]int{}
				for at, entry := range entries {
					step := stepNamed(now.code, entry[2])
					var of []observedCall
					for _, call := range now.calls {
						if step != "" && call.step == step {
							of = append(of, call)
						}
					}
					nth[step]++
					if entry[3] != "completed" || nth[step] > len(of) {
						continue
					}
					body := list[places[at][1]:]
					if at+1 < len(places) {
						body = list[places[at][1]:places[at+1][0]]
					}
					call := of[nth[step]-1]
					said, answered, peer := s.answerOf(session, call)
					switch {
					case peer == "":
					case !answered:
						t.Errorf("%s, lists its call %s %s as completed; %s gave the call %s no answer without an error:\n%s", about, entry[1], entry[2], peer, call.use, told)
					case !strings.Contains(body, said):
						t.Errorf("%s, lists its call %s %s as completed with %q; %s answered the call %s with %q:\n%s", about, entry[1], entry[2], body, peer, call.use, said, told)
					default:
						s.reached["calls a lost script lists as completed that "+peer+" answered"]++
					}
				}
				quiet := 0
				for _, entry := range entries {
					switch {
					case slices.ContainsFunc(now.made, func(step string) bool { return namesTheStep(entry[2], step) }):
					case entry[1] == "list_agents" && entry[2] == "{}":
						quiet++
					default:
						t.Errorf("%s, was ended with a list that holds %s %s, a call the Session does not show it made:\n%s", about, entry[1], entry[2], told)
					}
				}
				owed, could, reached := 0, 0, -1
				lines := strings.Split(now.code, "\n")
				for at, line := range lines {
					for _, step := range scriptStormStep.FindAllStringSubmatch(line, -1) {
						if made[step[1]] > 0 {
							reached = at
						}
					}
				}
				for at, line := range lines {
					asks := len(scriptStormQuiet.FindAllString(line, -1))
					could += asks
					if at < reached {
						owed += asks
					}
				}
				switch {
				case quiet < owed || quiet > could:
					t.Errorf("%s, was ended with a list that holds %d calls of list_agents; its code makes %d before the last call the Session shows and %d in all:\n%s", about, quiet, owed, could, told)
				case listed:
					s.reached["lost scripts whose end lists each call they made"]++
					if quiet > 0 {
						s.reached["lost scripts whose end lists a call that carries no mark"]++
					}
				default:
					s.reached["lost scripts that made no call and whose end lists none"]++
				}
			}
			if lost.overtaken && strings.Contains(told, scriptInterruptWords) {
				if strings.Contains(told, scriptLostWords) {
					t.Errorf("%s, was ended both as lost and as interrupted:\n%s", about, told)
				}
				continue
			}
			if strings.Contains(told, other) {
				t.Errorf("%s, was ended with %q; want %q:\n%s", about, other, lost.words, told)
			}
			if lost.words != scriptLostWords {
				if !strings.Contains(told, lost.words) {
					t.Errorf("%s, was never told to have ended with %q:\n%s", about, lost.words, told)
				}
				continue
			}
			switch lost.state {
			case "first":
				if len(now.results) != 1 || !strings.HasPrefix(now.results[0], "Script failed") || !strings.Contains(now.results[0], scriptLostWords) || len(notices[lost.script.code]) != 0 {
					t.Errorf("%s, shows the results %q and the notices %q; want its call failed with %q and no notice", about, now.results, notices[lost.script.code], scriptLostWords)
				}
			default:
				for _, event := range events {
					if use, _ := event["tool_use_id"].(string); event["type"] != "agent.tool_result" || !slices.Contains(lost.waits, use) {
						continue
					}
					text := scriptStormResultText(event)
					if event["is_error"] != true || !strings.Contains(text, "No script with cell ID "+lost.script.cell+" is running.") || strings.Contains(text, scriptCallsHeading) {
						t.Errorf("%s, ended the wait %v as %q; want an error that names no running script and lists no call", about, event["tool_use_id"], text)
					}
				}
				told := notices[lost.script.code]
				if len(told) != 1 || !strings.Contains(told[0], scriptLostWords) {
					t.Errorf("%s, was told to the model as %q; want one notice with %q", about, told, scriptLostWords)
					continue
				}
				next := fmt.Sprintf("storm message %d of %s", lost.sentBefore+1, session.marker)
				if at, after := order[lost.script.code], order[next]; after != 0 && at > after {
					t.Errorf("%s, was told to the model after %q, a message that came after it was lost", about, next)
				}
			}
		}
		if left := s.leftOf(session); left != "" {
			t.Errorf("%s rests with %s", session.marker, left)
		}
		for _, write := range s.writes {
			if write.call.session != session {
				continue
			}
			s.theHeldWriteEnds(write, events)
		}
		s.theMachinesCallsEndAsItReported(session, main, names, streams, events, state.Arrivals)
	}
	if s.reached["tool lists a remote MCP server changed"] > 0 {
		if lists := s.mcp.lists(remoteMcpGitHub); len(lists) <= s.relisted {
			t.Errorf("the remote MCP server was asked for its tools %d times before it last said they changed and %d times in all; want them listed again after it", s.relisted, len(lists))
		}
	}
	held := map[string][]int64{}
	for _, record := range s.mcp.record(remoteMcpGitHub) {
		if spare, known := s.listedSpare(record.Sequence); record.Method == "tools/list" && record.Answered && (spare || !known) {
			held[record.Credential] = append(held[record.Credential], record.At)
		}
	}
	lists := map[string]bool{}
	for _, arrival := range state.Arrivals {
		if arrival.Role == "reviewer" {
			continue
		}
		of := arrival.Session + " " + arrival.Thread
		offer, offered, err := executeOfferOf(arrival.Body)
		if err != nil {
			t.Errorf("request %d to the model, of %s: %v", arrival.Sequence, of, err)
		}
		if !offered || err != nil {
			continue
		}
		listed := offer.undeclared + "\n" + offer.declared
		if !slices.ContainsFunc(s.sessions, func(session *scriptStormSession) bool { return session.marker == arrival.Session && session.remote }) {
			if strings.Contains(listed, "tools."+remoteMcpGitHub+".") {
				t.Errorf("request %d to the model, of %s, names tools of %s in the tool list of execute; its Session has no remote MCP server:\n%s", arrival.Sequence, of, remoteMcpGitHub, listed)
			}
			s.reached["requests to the model of a Session with no remote MCP server"]++
			continue
		}
		switch names := strings.Contains(listed, "tools."+remoteMcpGitHub+".spare"); {
		case names && !slices.ContainsFunc(held["token-of-"+arrival.Session], func(at int64) bool { return at <= arrival.At }):
			t.Errorf("request %d to the model, of %s, names tools.%s.spare in the tool list of execute before the server answered any request for its tools under the credential of its Session with spare", arrival.Sequence, of, remoteMcpGitHub)
		case names:
			lists[of] = true
			s.reached["requests to the model that name the now-and-then tool"]++
		case lists[of]:
			lists[of] = false
			s.reached["requests to the model that no longer name the now-and-then tool"]++
		}
	}
	read := map[string]mcpRecord{}
	for _, record := range s.mcp.record(remoteMcpGitHub) {
		switch {
		case record.Method == "tools/list" && record.Answered:
			read[record.Credential] = record
		case record.Method == "tools/call" && record.Params["name"] == "spare":
			s.reached["calls of a tool a remote MCP server lists now and then"]++
			list, listed := read[record.Credential]
			spare, known := s.listedSpare(list.Sequence)
			switch {
			case !listed:
				t.Errorf("the remote MCP server got the call of spare as its request %d over a connection that had read no tool list", record.Sequence)
			case known && !spare:
				t.Errorf("the remote MCP server got the call of spare as its request %d; the tool list its connection last read, request %d, did not hold spare", record.Sequence, list.Sequence)
			case known:
				s.reached["calls of the now-and-then tool sent under a tool list that holds it"]++
			}
		}
	}
	for _, cut := range s.cuts {
		select {
		case <-cut.arrived:
			s.reached["requests for the end of a call that were lost"]++
		default:
		}
	}
	started := map[string]int{}
	for _, call := range s.mcp.calls(remoteMcpGitHub) {
		arguments, _ := call.Params["arguments"].(map[string]any)
		asked := fmt.Sprintf("%v %v", call.Params["name"], arguments["query"])
		if query, _ := arguments["query"].(string); !strings.HasPrefix(query, strings.TrimPrefix(call.Credential, "token-of-")+"-") {
			t.Errorf("the remote MCP server received the call %s under the credential %q; want the credential of the Session whose script made it", asked, call.Credential)
		}
		if started[asked]++; started[asked] == 2 {
			t.Errorf("the remote MCP server received the call %s more than once", asked)
		}
		if storedForTheServer[fmt.Sprint(arguments["query"])] == 0 {
			t.Errorf("the remote MCP server received the call %s, which no thread of its Session stores", asked)
		}
		s.reached["calls a remote MCP server got"]++
	}
	renewedOf := map[string]int{}
	for _, renewal := range s.mcp.renewals(remoteMcpGitHub) {
		refresh, _ := renewal.Params["refresh_token"].(string)
		marker := strings.TrimPrefix(refresh, "refresh-of-")
		if at := slices.IndexFunc(s.sessions, func(session *scriptStormSession) bool { return session.marker == marker }); renewal.HTTPStatus != http.StatusOK || at < 0 || s.sessions[at].due == 0 {
			t.Errorf("the issuer of the remote MCP server got the renewal %d of %q and answered %d; want only renewals of a sign-in that fell due", renewal.Sequence, refresh, renewal.HTTPStatus)
		}
		renewedOf[marker]++
	}
	for _, session := range s.sessions {
		if session.due == 0 {
			continue
		}
		var stored string
		if err := c.admin.QueryRow(`SELECT expires_at FROM credentials WHERE id = $1`, session.signIn).Scan(&stored); err != nil {
			t.Fatal(err)
		}
		expires, _ := time.Parse(time.RFC3339Nano, stored)
		renewed := renewedOf[session.marker]
		afterTheLast := renewed - session.renewedBeforeDue
		if renewed > session.due || afterTheLast > 0 && time.Until(expires) < 30*time.Minute || afterTheLast == 0 && time.Until(expires) > 0 {
			t.Errorf("the remote MCP sign-in of %s fell due %d times, its issuer renewed it %d times, %d of them after it last fell due, and its credential is stored to expire at %q; want it renewed at most once each time, stored to expire in about an hour once renewed after it last fell due and in the past until then", session.marker, session.due, renewed, afterTheLast, stored)
		}
	}
	for _, record := range s.mcp.record(remoteMcpGitHub) {
		if strings.HasPrefix(record.Credential, "expired-") {
			t.Errorf("the remote MCP server got its request %d, %s, under the sign-in %q that had fallen due; want the renewed one", record.Sequence, record.Method, record.Credential)
		}
	}
	for _, problem := range s.broken {
		t.Errorf("the storm broke a rule: %s", problem)
	}
	var counted []string
	for what, count := range s.reached {
		counted = append(counted, fmt.Sprintf("%s=%d", what, count))
	}
	slices.Sort(counted)
	t.Logf("seed %d: %d requests to the model; reached %v", s.seed, len(state.Arrivals), counted)
	for _, session := range s.sessions {
		var decided []string
		for _, arrival := range state.Arrivals {
			if arrival.Session == session.marker {
				decided = append(decided, fmt.Sprintf("%d %s: %s", arrival.Sequence, arrival.Thread, arrival.Decision))
			}
		}
		t.Logf("what the model decided for %s, session %s, by the order in which its requests arrived:\n\t%s", session.marker, session.id, strings.Join(decided, "\n\t"))
	}
}

type spokenBlock struct {
	role, kind, id, name, text, code, cell string
	whole, same                            string
}

const (
	checkpointOpens  = "<conversation-checkpoint>\n"
	checkpointRecent = "\n</summary>\n\n<recent-context>\n"
	checkpointCloses = "\n</recent-context>\n</conversation-checkpoint>"
)

func renderedParts() []spokenBlock {
	return []spokenBlock{
		{text: "[User]: ", role: "user", kind: "text"}, {text: "[Platform notice]: ", role: "user", kind: "text"}, {text: "[Assistant]: ", role: "assistant", kind: "text"},
		{text: "[Assistant tool call]: ", role: "assistant", kind: "tool_use"}, {text: "[Tool result]: ", role: "user", kind: "tool_result"}, {text: "[Tool error]: ", role: "user", kind: "tool_result"},
		{text: "[Earlier summary]: ", role: "user", kind: "checkpoint"},
	}
}

func sameAs(kind, role, name, text string, input any) string {
	switch kind {
	case "text":
		return role + " says " + strings.TrimSpace(text)
	case "tool_use":
		whole, _ := json.Marshal(input)
		return "call of " + name + " with " + string(whole)
	case "tool_result":
		return "result " + strings.TrimSpace(text)
	}
	return ""
}

func keptIn(checkpoint string) []spokenBlock {
	from := strings.Index(checkpoint, checkpointRecent)
	if from == -1 || !strings.HasSuffix(checkpoint, checkpointCloses) {
		return nil
	}
	var kept []spokenBlock
	for _, line := range strings.Split(checkpoint[from+len(checkpointRecent):len(checkpoint)-len(checkpointCloses)], "\n") {
		opens := slices.IndexFunc(renderedParts(), func(part spokenBlock) bool { return strings.HasPrefix(line, part.text) })
		if opens == -1 {
			if len(kept) > 0 {
				kept[len(kept)-1].text += "\n" + line
			}
			continue
		}
		part := renderedParts()[opens]
		kept = append(kept, spokenBlock{role: part.role, kind: part.kind, text: strings.TrimPrefix(line, part.text)})
	}
	kept = slices.DeleteFunc(kept, func(part spokenBlock) bool { return part.kind == "checkpoint" })
	for at := range kept {
		part := &kept[at]
		part.text = strings.TrimRight(part.text, "\n")
		var input any
		if part.kind == "tool_use" {
			opens, closes := strings.Index(part.text, "("), strings.LastIndex(part.text, ")")
			if opens == -1 || closes < opens {
				continue
			}
			var named struct {
				Code string `json:"code"`
				Cell string `json:"cell_id"`
			}
			written := part.text[opens+1 : closes]
			_ = json.Unmarshal([]byte(written), &named)
			_ = json.Unmarshal([]byte(written), &input)
			part.name, part.code, part.cell = part.text[:opens], named.Code, named.Cell
		}
		part.same = sameAs(part.kind, part.role, part.name, part.text, input)
	}
	return kept
}

func spokenIn(t *testing.T, body string) []spokenBlock {
	t.Helper()
	var asked struct {
		Messages []struct {
			Role    string            `json:"role"`
			Content []json.RawMessage `json:"content"`
		} `json:"messages"`
	}
	if err := json.Unmarshal([]byte(body), &asked); err != nil {
		t.Fatalf("a request to the model is no JSON: %v", err)
	}
	var spoken []spokenBlock
	for _, message := range asked.Messages {
		for _, raw := range message.Content {
			var block struct {
				Type      string `json:"type"`
				ID        string `json:"id"`
				ToolUseID string `json:"tool_use_id"`
				Name      string `json:"name"`
				Text      string `json:"text"`
				Input     struct {
					Code string `json:"code"`
					Cell string `json:"cell_id"`
				} `json:"input"`
				Content json.RawMessage `json:"content"`
			}
			if err := json.Unmarshal(raw, &block); err != nil {
				t.Fatalf("a block of a request to the model is no JSON: %v", err)
			}
			var generic map[string]any
			_ = json.Unmarshal(raw, &generic)
			delete(generic, "cache_control")
			whole, _ := json.Marshal(generic)
			each := spokenBlock{role: message.Role, kind: block.Type, id: block.ID, name: block.Name, text: block.Text, code: block.Input.Code, cell: block.Input.Cell, whole: string(whole)}
			shown := block.Text
			if block.Type == "tool_result" {
				each.id = block.ToolUseID
				var texts []struct {
					Type   string `json:"type"`
					Text   string `json:"text"`
					Source struct {
						MediaType string `json:"media_type"`
					} `json:"source"`
				}
				if json.Unmarshal(block.Content, &texts) == nil && len(texts) > 0 {
					var lines []string
					for at, item := range texts {
						if at > 0 {
							each.text += "|"
						}
						each.text += item.Text
						if item.Type == "text" {
							lines = append(lines, item.Text)
						} else {
							lines = append(lines, "["+item.Source.MediaType+" omitted]")
						}
					}
					shown = strings.Join(lines, "\n")
				} else {
					_ = json.Unmarshal(block.Content, &each.text)
					shown = each.text
				}
			}
			each.same = sameAs(each.kind, each.role, each.name, shown, generic["input"])
			spoken = append(spoken, each)
		}
	}
	return spoken
}

func (s *scriptStorm) theHistoryOf(session *scriptStormSession, thread string, arrivals []providerArrival) (notices map[string][]string, order, ended map[string]int, shown scriptStormShown) {
	s.t.Helper()
	notices, order, ended = map[string][]string{}, map[string]int{}, map[string]int{}
	calls, running, since := map[string]spokenBlock{}, map[string]string{}, map[string]int{}
	lastMessage := 0
	spoken, shown := s.theSpokenTo(session, thread, arrivals)
	s.theOffersOfExecuteAreTheStoredOnes(session, thread, arrivals, shown)
	for at, block := range spoken {
		switch {
		case block.kind == "tool_use":
			calls[block.id] = block
		case block.kind == "tool_result":
			call := calls[block.id]
			if started := scriptStormCell.FindStringSubmatch(block.text); started != nil {
				if call.name == "execute" {
					if _, runs := running[started[1]]; runs {
						s.breaks("the model of the thread %s of %s was told at place %d of its history that a script runs as cell %s, and never that the script it was told runs as that cell at place %d ended",
							thread, session.marker, at+1, started[1], since[started[1]])
					}
					running[started[1]], since[started[1]] = call.code, at+1
				}
				continue
			}
			if call.name == "execute" && ended[call.code] == 0 {
				ended[call.code] = at + 1
			}
			if call.name == "wait" && !strings.Contains(block.text, "No script with cell ID") {
				if code, runs := running[call.cell]; runs && ended[code] == 0 {
					ended[code] = at + 1
				}
				delete(running, call.cell)
			}
		case block.kind == "text" && block.role == "user":
			if told := scriptStormWatchedEnd.FindStringSubmatch(block.text); told != nil {
				code, known := running[told[1]]
				if !known {
					s.breaks("the model of the thread %s of %s was told at place %d of its history %q of a script its history shows no longer running", thread, session.marker, at+1, block.text)
					continue
				}
				if ended[code] == 0 {
					ended[code] = at + 1
				}
				delete(running, told[1])
				s.reached["scripts whose end the model read without a wait"]++
				continue
			}
			if told := scriptStormNotice.FindStringSubmatch(block.text); told != nil {
				code, known := running[told[1]]
				if !known {
					var before []string
					for _, earlier := range spoken[max(0, at-8):at] {
						before = append(before, fmt.Sprintf("%s %s %s %s cell=%s %.160q", earlier.role, earlier.kind, earlier.id, earlier.name, earlier.cell, earlier.text))
					}
					s.breaks("the model of the thread %s of %s was told %q of a script its history shows no longer running, after\n%s", thread, session.marker, block.text, strings.Join(before, "\n"))
					continue
				}
				delete(running, told[1])
				notices[code] = append(notices[code], block.text)
				order[code] = at + 1
				continue
			}
			if strings.HasPrefix(block.text, "storm message ") || strings.Contains(block.text, "[[thread ") {
				order[block.text], lastMessage = at+1, at+1
			}
		}
	}
	for cell := range running {
		if since[cell] < lastMessage {
			s.breaks("the model of the thread %s of %s was told that the script of cell %s runs, at place %d of its history, and never that it ended, though a later turn began at place %d",
				thread, session.marker, cell, since[cell], lastMessage)
		}
	}
	return notices, order, ended, shown
}

type scriptStormShown struct {
	through           map[int]int
	replaced, summary map[int]bool
	swaps             map[int]int
}

type storedPrompt struct {
	executes []string
	at       time.Time
}

func (s *scriptStorm) thePromptsStoredFor(session *scriptStormSession, thread, id string) []storedPrompt {
	s.t.Helper()
	own := func(scope *agentcontrollerv1.RuntimeScope) bool {
		return scope.GetSessionId() == session.id && scope.GetSessionThreadId() == id
	}
	execute := func(definitions string) string {
		offer, offered, err := executeOfferOf(`{"tools":` + definitions + `}`)
		if err != nil || !offered {
			s.t.Errorf("a prompt stored for the thread %s of %s offers execute = %v, with the fault %v; want it offered", thread, session.marker, offered, err)
		}
		return offer.description
	}
	var first, unanswered storedPrompt
	for _, call := range s.v.controller.callsOf("StoreThreadPrompt") {
		request := decoded(s.t, call.request, &agentcontrollerv1.StoreThreadPromptRequest{})
		switch {
		case !own(request.GetScope()):
		case len(call.answers) == 0:
			if unanswered.executes == nil {
				unanswered.at = call.began
			}
			unanswered.executes = append(unanswered.executes, execute(request.GetToolDefinitionsJson()))
		case decoded(s.t, call.answers[0], &agentcontrollerv1.StoreThreadPromptResponse{}).GetStored() != nil:
			first = storedPrompt{executes: []string{execute(request.GetToolDefinitionsJson())}, at: call.began}
		}
	}
	if first.executes == nil {
		first = unanswered
	}
	var stored []storedPrompt
	if first.executes != nil {
		stored = append(stored, first)
	}
	var order []string
	swaps, committed := map[string]*storedPrompt{}, map[string]bool{}
	for _, call := range s.v.controller.callsOf("CommitCompaction") {
		request := decoded(s.t, call.request, &agentcontrollerv1.CommitCompactionRequest{})
		summary := request.GetModelRequestId()
		if !own(request.GetScope()) || committed[summary] {
			continue
		}
		commits := len(call.answers) > 0 && decoded(s.t, call.answers[0], &agentcontrollerv1.CommitCompactionResponse{}).GetCommitted() != nil
		if !commits && len(call.answers) > 0 {
			continue
		}
		if swaps[summary] == nil {
			swaps[summary] = &storedPrompt{at: call.began}
			order = append(order, summary)
		}
		if commits {
			swaps[summary].executes, committed[summary] = nil, true
		}
		swaps[summary].executes = append(swaps[summary].executes, execute(request.GetToolDefinitionsJson()))
	}
	for _, summary := range order {
		if committed[summary] || s.c.count(`SELECT count(*) FROM session_thread_summaries WHERE session_id = $1 AND model_request_id = $2 AND state = 'swapped'`, session.id, summary) > 0 {
			stored = append(stored, *swaps[summary])
		}
	}
	var definitions string
	if err := s.c.admin.QueryRow(`SELECT tool_definitions_json FROM session_thread_prompts WHERE session_id = $1 AND session_thread_id = $2`, session.id, id).Scan(&definitions); err != nil ||
		len(stored) == 0 || !slices.Contains(stored[len(stored)-1].executes, execute(definitions)) {
		s.t.Errorf("the prompt of the thread %s of %s, read with %v, does not describe execute as the last of the %d times a Runtime stored it or swapped it in", thread, session.marker, err, len(stored))
		return nil
	}
	return stored
}

func (s *scriptStorm) theOffersOfExecuteAreTheStoredOnes(session *scriptStormSession, thread string, arrivals []providerArrival, shown scriptStormShown) {
	s.t.Helper()
	id := s.c.mainThread(session.id)
	if thread != "main" {
		if err := s.c.admin.QueryRow(`SELECT id FROM session_threads WHERE session_id = $1 AND task_name = $2`, session.id, thread).Scan(&id); err != nil {
			s.t.Fatalf("the thread named %s of %s: %v", thread, session.marker, err)
		}
	}
	stored := s.thePromptsStoredFor(session, thread, id)
	if stored == nil {
		return
	}
	var loads []time.Time
	for _, call := range s.v.controller.callsOf("LoadContext") {
		if scope := decoded(s.t, call.request, &agentcontrollerv1.LoadContextRequest{}).GetScope(); call.ended && call.code == codes.OK && scope.GetSessionId() == session.id && scope.GetSessionThreadId() == id {
			loads = append(loads, call.closed)
		}
	}
	for _, arrival := range arrivals {
		swaps, judged := shown.swaps[arrival.Sequence]
		if arrival.Session != session.marker || arrival.Thread != thread || arrival.Role == "reviewer" || !judged {
			continue
		}
		offer, offered, err := executeOfferOf(arrival.Body)
		switch {
		case err != nil:
		case !offered:
			s.t.Errorf("request %d of the thread %s of %s offers no execute; every request of a thread that runs scripts offers it", arrival.Sequence, thread, session.marker)
		case swaps >= len(stored):
			s.t.Errorf("request %d of the thread %s of %s holds a history that %d summaries replaced; the thread's prompt was swapped %d times", arrival.Sequence, thread, session.marker, swaps, len(stored)-1)
		case !slices.Contains(stored[swaps].executes, offer.description):
			differs, held := 0, stored[swaps].executes[0]
			for differs < len(held) && differs < len(offer.description) && held[differs] == offer.description[differs] {
				differs++
			}
			s.t.Errorf("request %d of the thread %s of %s offers a description of execute that from byte %d reads %q; the prompt stored for the thread after %d swaps reads %q there",
				arrival.Sequence, thread, session.marker, differs, offer.description[differs:min(len(offer.description), differs+80)], swaps, held[differs:min(len(held), differs+80)])
		default:
			if shown.summary[arrival.Sequence] {
				s.reached["requests for a summary that offer execute as their thread's stored prompt describes it"]++
			}
			if swaps > 0 {
				s.reached["requests after a summary replaced the history that offer execute as the swap stored it"]++
				if !slices.ContainsFunc(stored[swaps-1].executes, func(before string) bool { return slices.Contains(stored[swaps].executes, before) }) {
					s.reached["requests that offer another description of execute than before the swap that stored it"]++
				}
			}
			if slices.ContainsFunc(loads, func(load time.Time) bool { return load.After(stored[swaps].at) && load.UnixMilli() < arrival.At }) {
				s.reached["requests that offer execute as the stored prompt describes it after their thread was loaded again"]++
			}
		}
	}
}

func asksForASummary(block spokenBlock) bool {
	return block.role == "user" && block.kind == "text" && (strings.HasPrefix(block.text, firstSummaryPrompt) || strings.HasPrefix(block.text, laterSummaryPrompt))
}

func beginsWith(now, before []spokenBlock) (bool, int) {
	for at, block := range before {
		if at >= len(now) || now[at].whole != block.whole {
			return false, at
		}
	}
	return true, len(before)
}

func seenOf(kept, all []spokenBlock) (seen, after int) {
	same := func(part, block spokenBlock) bool { return part.same == block.same }
	for seen := min(len(kept), len(all)); seen > 0; seen-- {
		if slices.EqualFunc(kept[:seen], all[len(all)-seen:], same) {
			return seen, 0
		}
	}
	for after := 1; after < len(all) && all[len(all)-after].role == "user" && all[len(all)-after].kind == "text"; after++ {
		end := len(all) - after
		if len(kept) > 0 && len(kept) <= end && slices.EqualFunc(kept, all[end-len(kept):end], same) {
			return len(kept), after
		}
	}
	return 0, 0
}

type askedOfTheGateway struct {
	id      string
	summary bool
	began   time.Time
	history []*providergatewayv1.ProviderContextEntry
	arrival int
}

var (
	backgroundSummaryRequest  = regexp.MustCompile(`^(.+)_b[0-9]+_[0-9a-f]+$`)
	synchronousSummaryRequest = regexp.MustCompile(`^.+_s[0-9]+_[0-9a-f]+$`)
)

func sameEntries(one, other []*providergatewayv1.ProviderContextEntry) bool {
	return slices.EqualFunc(one, other, func(entry, of *providergatewayv1.ProviderContextEntry) bool { return proto.Equal(entry, of) })
}

func partsOfEntries(history []*providergatewayv1.ProviderContextEntry) []string {
	var parts []string
	for _, entry := range history {
		role := "assistant"
		if entry.GetRole() == providergatewayv1.ProviderContextRole_PROVIDER_CONTEXT_ROLE_USER {
			role = "user"
		}
		for _, item := range entry.GetContent() {
			switch {
			case item.GetText().GetText() != "":
				parts = append(parts, role+" text")
			case item.GetToolCall() != nil:
				parts = append(parts, "tool_use "+item.GetToolCall().GetName())
			case item.GetToolResult() != nil:
				parts = append(parts, "tool_result")
			}
		}
	}
	return parts
}

func partsOfBlocks(history []spokenBlock) []string {
	var parts []string
	for _, block := range history {
		switch block.kind {
		case "text":
			parts = append(parts, block.role+" text")
		case "tool_use":
			parts = append(parts, "tool_use "+block.name)
		case "tool_result":
			parts = append(parts, "tool_result")
		}
	}
	return parts
}

func (s *scriptStorm) askedOfTheGatewayFor(session *scriptStormSession, thread string) []*askedOfTheGateway {
	s.t.Helper()
	threads := map[string]bool{}
	if thread == "main" {
		threads[s.c.mainThread(session.id)] = true
	} else {
		rows, err := s.c.admin.Query(`SELECT id FROM session_threads WHERE session_id = $1 AND task_name = $2`, session.id, thread)
		if err != nil {
			s.t.Fatalf("the threads named %s of %s: %v", thread, session.marker, err)
		}
		defer func() { _ = rows.Close() }()
		for rows.Next() {
			var id string
			if err := rows.Scan(&id); err != nil {
				s.t.Fatalf("a thread named %s of %s: %v", thread, session.marker, err)
			}
			threads[id] = true
		}
		if err := rows.Err(); err != nil {
			s.t.Fatalf("the threads named %s of %s: %v", thread, session.marker, err)
		}
	}
	var sent []*askedOfTheGateway
	for _, call := range s.v.gateway.callsOf("StreamProviderRequest") {
		request := decoded(s.t, call.request, &providergatewayv1.ProviderRequest{})
		summary := request.GetRequestKind() == providergatewayv1.ProviderRequestKind_PROVIDER_REQUEST_KIND_COMPACTION_SUMMARY
		if request.GetSessionId() != session.id || !threads[request.GetSessionThreadId()] ||
			(!summary && request.GetRequestKind() != providergatewayv1.ProviderRequestKind_PROVIDER_REQUEST_KIND_AGENT_PROVIDER_REQUEST) {
			continue
		}
		history := request.GetContext()
		if summary {
			if len(history) == 0 {
				s.t.Errorf("the request %s for a summary of the thread %s of %s holds no entry, so not its prompt either", request.GetModelRequestId(), thread, session.marker)
				continue
			}
			history = history[:len(history)-1]
		}
		sent = append(sent, &askedOfTheGateway{id: request.GetModelRequestId(), summary: summary, began: call.began, history: history, arrival: -1})
	}
	return sent
}

func (s *scriptStorm) theSpokenTo(session *scriptStormSession, thread string, arrivals []providerArrival) ([]spokenBlock, scriptStormShown) {
	s.t.Helper()
	shown := scriptStormShown{through: map[int]int{}, replaced: map[int]bool{}, summary: map[int]bool{}, swaps: map[int]int{}}
	var all, before []spokenBlock
	asked, swaps := 0, 0
	var own []providerArrival
	var histories [][]spokenBlock
	for _, arrival := range arrivals {
		if arrival.Session != session.marker || arrival.Thread != thread || arrival.Role == "reviewer" {
			continue
		}
		now := spokenIn(s.t, arrival.Body)
		if len(now) > 0 && asksForASummary(now[len(now)-1]) {
			now = now[:len(now)-1]
			shown.summary[arrival.Sequence] = true
		}
		own, histories = append(own, arrival), append(histories, now)
	}
	replaces := func(history []spokenBlock) bool {
		return len(history) > 0 && strings.HasPrefix(history[0].text, checkpointOpens)
	}
	sent := s.askedOfTheGatewayFor(session, thread)
	explains := make([]*askedOfTheGateway, len(own))
	for at, arrival := range own {
		arrived := time.UnixMilli(arrival.At)
		for _, each := range sent {
			if each.summary == shown.summary[arrival.Sequence] && each.arrival < 0 && !arrived.Before(each.began.Add(-20*time.Millisecond)) && (explains[at] == nil || each.began.After(explains[at].began)) {
				explains[at] = each
			}
		}
		if explains[at] != nil {
			explains[at].arrival = at
		}
	}
	for at, arrival := range own {
		now := histories[at]
		if shown.summary[arrival.Sequence] {
			shown.swaps[arrival.Sequence] = swaps
			s.reached["summaries the model was asked for"]++
			after := at + 1
			for after < len(own) && shown.summary[own[after].Sequence] {
				after++
			}
			request := explains[at]
			if request == nil {
				s.t.Errorf("request %d of the thread %s of %s asks for a summary, and no request for a summary that a Runtime sent the Gateway for that thread before it arrived is without an arrival", arrival.Sequence, thread, session.marker)
				shown.through[arrival.Sequence] = len(all)
				continue
			}
			named := backgroundSummaryRequest.FindStringSubmatch(request.id)
			if owed, holds := partsOfEntries(request.history), partsOfBlocks(now); !slices.Equal(owed, holds) {
				differs := 0
				for differs < len(owed) && differs < len(holds) && owed[differs] == holds[differs] {
					differs++
				}
				sent, held := "nothing", "nothing"
				if differs < len(owed) {
					sent = owed[differs]
				}
				if differs < len(holds) {
					held = holds[differs]
				}
				s.t.Errorf("request %d of the thread %s of %s asks for a summary, which the Runtime sent the Gateway as %s with %d parts of history before its prompt, and holds %d: at place %d it holds %s where the Runtime sent %s",
					arrival.Sequence, thread, session.marker, request.id, len(owed), len(holds), differs+1, held, sent)
				shown.through[arrival.Sequence] = len(all)
				if named == nil {
					continue
				}
			}
			if named != nil {
				shown.through[arrival.Sequence] = len(all)
				var beside *askedOfTheGateway
				for _, each := range sent {
					if each.summary {
						continue
					}
					same := sameEntries(each.history, request.history)
					if each.id == named[1] && !same {
						s.t.Errorf("the Runtime asked for the summary %s of the thread %s of %s beside its request %s with %d entries of history where that request has %d, or with other entries", request.id, thread, session.marker, each.id, len(request.history), len(each.history))
					}
					if same && each.arrival >= 0 && (beside == nil || each.id == named[1]) {
						beside = each
					}
				}
				if beside == nil {
					s.reached["summaries asked beside a request that did not reach the model"]++
					s.note("summary", "request %d of %s asks for a summary beside the request %s, and no request with that history reached the model", arrival.Sequence, session.marker, named[1])
					continue
				}
				pair := histories[beside.arrival]
				differs := 0
				for differs < len(now) && differs < len(pair) && now[differs].whole == pair[differs].whole {
					differs++
				}
				if differs < len(now) || differs < len(pair) {
					holds, held := "nothing", "nothing"
					if differs < len(now) {
						holds = now[differs].whole
					}
					if differs < len(pair) {
						held = pair[differs].whole
					}
					s.t.Errorf("request %d of the thread %s of %s asks for a summary in the background, which the Runtime sent the Gateway as %s with the %d entries of history of the request that arrived as request %d, and is owed that request's history: of its %d blocks the summary's request holds %d, and at place %d it holds %s where that request holds %s",
						arrival.Sequence, thread, session.marker, request.id, len(request.history), own[beside.arrival].Sequence, len(pair), len(now), differs+1, holds, held)
					continue
				}
				s.reached["summaries asked beside a request with that request's history"]++
				if beside.arrival < at {
					s.reached["summaries asked beside a request that arrived before them"]++
				} else {
					s.reached["summaries asked beside a request that arrived after them"]++
				}
				continue
			}
			if !synchronousSummaryRequest.MatchString(request.id) {
				s.t.Errorf("request %d of the thread %s of %s asks for a summary that the Runtime sent the Gateway as %s, the name of neither a background summary nor a synchronous one", arrival.Sequence, thread, session.marker, request.id)
				shown.through[arrival.Sequence] = len(all)
				continue
			}
			goesOn, _ := beginsWith(now, before)
			switch {
			case !goesOn:
				shown.through[arrival.Sequence] = len(all)
				if cut, differs := beginsWith(before, now); !cut {
					s.t.Errorf("request %d of the thread %s of %s asks for a summary and holds at place %d of its history %s; the request before it held %s there", arrival.Sequence, thread, session.marker, differs+1, now[differs].whole, before[differs].whole)
					continue
				}
				if after == len(own) {
					s.reached["summaries asked of a shortened history that no request followed"]++
					asked++
					continue
				}
				kept, place, lost := keptIn(histories[after][0].text), 0, false
				for _, block := range before[len(now):] {
					if block.same == "" {
						continue
					}
					if place >= len(kept) || kept[place].same != block.same {
						keeps := "nothing"
						if place < len(kept) {
							keeps = kept[place].same
						}
						s.t.Errorf("request %d of the thread %s of %s asks for a summary without %s, which the request before it held; the summary that replaces the history in request %d keeps %s at place %d of its recent part: a request for a summary may leave out only what is kept beside the summary", arrival.Sequence, thread, session.marker, block.whole, own[after].Sequence, keeps, place+1)
						lost = true
						break
					}
					place++
				}
				if lost {
					continue
				}
				s.reached["summaries asked of a history without its kept part"]++
				if len(now) == 0 {
					s.reached["summaries asked of nothing but the prompt, all the history being kept"]++
				}
				asked++
				continue
			case len(now) == len(before) && at > 0:
				s.reached["summaries asked with the history of the request before them"]++
			}
		}
		shown.replaced[arrival.Sequence] = replaces(now)
		goesOn, differs := beginsWith(now, before)
		fresh := now[min(len(before), len(now)):]
		if !goesOn {
			if !session.summarized || len(now) == 0 || !strings.HasPrefix(now[0].text, checkpointOpens) || !strings.Contains(now[0].text, "The work of "+session.marker+".") {
				holds := "nothing"
				if differs < len(now) {
					holds = now[differs].whole
				}
				s.t.Errorf("request %d of the thread %s of %s holds at place %d of its history %s; the request before it held %s there", arrival.Sequence, thread, session.marker, differs+1, holds, before[differs].whole)
				return all, shown
			}
			kept := keptIn(now[0].text)
			seen, after := seenOf(kept, all)
			rest := now[1:]
			if after > 0 && len(rest) >= after && slices.EqualFunc(rest[:after], all[len(all)-after:], func(block, earlier spokenBlock) bool { return block.same == earlier.same }) {
				rest = rest[after:]
			}
			fresh = append(kept[seen:], rest...)
			swaps++
			s.reached["histories a summary replaced"]++
			if seen > 0 {
				s.reached["summaries that kept what a request had shown"]++
			}
			s.note("summary", "request %d of %s holds a summary that keeps %d parts, %d of them of requests before it, and %d blocks after it", arrival.Sequence, session.marker, len(kept), seen, len(now)-1)
		}
		for _, block := range fresh {
			if block.same != "" {
				all = append(all, block)
			}
		}
		shown.through[arrival.Sequence], shown.swaps[arrival.Sequence] = len(all), swaps
		before = now
		asked++
	}
	s.reached["requests whose history holds the one before it"] += asked
	var open []string
	for at := range all {
		block := &all[at]
		switch {
		case block.kind == "tool_use" && block.id == "":
			block.id = fmt.Sprintf("kept call %d", at)
			open = append(open, block.id)
		case block.kind == "tool_use":
			open = append(open, block.id)
		case block.kind == "tool_result" && block.id == "" && len(open) > 0:
			block.id, open = open[0], open[1:]
		case block.kind == "tool_result":
			open = slices.DeleteFunc(open, func(id string) bool { return id == block.id })
		}
	}
	return all, shown
}

func TestAStormOfScriptsLosesItsRuntimeItsScriptHostAndItsTurnsAndEveryScriptEndsOnceAsItsStateAtTheLossDemands(t *testing.T) {
	t.Parallel()
	seeds := stormSeedsOf(t, scriptStormSeeds)
	outcomes := make([]*scriptStormOutcome, len(seeds))
	t.Run("seeds", func(t *testing.T) {
		for at, seed := range seeds {
			of := &scriptStormOutcome{}
			outcomes[at] = of
			t.Run(fmt.Sprintf("seed %d", seed), func(t *testing.T) {
				defer func() { of.failed = t.Failed() }()
				aStormOfScripts(t, seed, of)
			})
		}
	})
	reached := map[string]int{}
	var failed []uint64
	for at, of := range outcomes {
		if of.failed {
			failed = append(failed, seeds[at])
		}
		if at < len(scriptStormSeeds) {
			for what, count := range of.reached {
				reached[what] += count
			}
		}
	}
	var summary []string
	for _, what := range scriptStormMustReach() {
		summary = append(summary, fmt.Sprintf("%s=%d", what, reached[what]))
	}
	t.Logf("the storms of scripts of the own seeds %v reached: %s", scriptStormSeeds, strings.Join(summary, ", "))
	for at := len(scriptStormSeeds); at < len(seeds); at++ {
		var none []string
		for _, what := range scriptStormMustReach() {
			if outcomes[at].reached[what] == 0 {
				none = append(none, what)
			}
		}
		t.Logf("the blind seed %d was held to every rule; of what the own seeds must reach it had no %v", seeds[at], none)
	}
	if len(failed) != 0 {
		t.Logf("the storms of the seeds %v failed: the counts above hold what each seed reached before it ended", failed)
		return
	}
	for _, what := range scriptStormMustReach() {
		if reached[what] == 0 {
			t.Errorf("the storms of scripts of the own seeds %v had no %s; want each at least once", scriptStormSeeds, what)
		}
	}
}
