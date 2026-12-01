package integration

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net"
	"regexp"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"github.com/tetral-ai/tetral/internal/id"
	"github.com/tetral-ai/tetral/internal/sessionrpc"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
	agentruntimev1 "github.com/tetral-ai/tetral/services/agent-runtime/gen/tetral/agent_runtime/v1"
)

type recordedLoad struct {
	context *agentcontrollerv1.LoadContextResponse
	pages   []*agentcontrollerv1.ReadInputContentResponse
}

type recordedCommand struct {
	request *agentruntimev1.AcceptInputRequest
	loads   []recordedLoad
	seen    string
}

type playedRuntime struct {
	agentruntimev1.UnimplementedAgentRuntimeServiceServer
	c        *engineChain
	id       string
	process  string
	api      agentcontrollerv1.AgentControllerServiceClient
	as       context.Context
	commands chan recordedCommand

	mu       sync.Mutex
	loaded   map[string]bool
	draining bool
	report   func() error
}

func (c *engineChain) playRuntime() *playedRuntime {
	c.t.Helper()
	runtimeID := id.New("runtime_")
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		c.t.Fatal(err)
	}
	r := &playedRuntime{c: c, id: runtimeID, process: "process_" + runtimeID, commands: make(chan recordedCommand, 16), loaded: map[string]bool{}}
	r.api, r.as = c.runtimeAPIAs(runtimeID)
	server := grpc.NewServer(grpc.MaxRecvMsgSize(sessionrpc.MaxRuntimeCommandGRPCMessageBytes))
	agentruntimev1.RegisterAgentRuntimeServiceServer(server, r)
	go func() { _ = server.Serve(listener) }()
	registered, err := r.api.RegisterRuntimeProcess(r.as, &agentcontrollerv1.RegisterRuntimeProcessRequest{RuntimeProcessId: r.process, Address: listener.Addr().String(), Capacity: 4})
	if err != nil {
		c.t.Fatalf("the played Runtime registers: %v", err)
	}
	report := func() error {
		r.mu.Lock()
		phase := agentcontrollerv1.RuntimeProcessPhase_RUNTIME_PROCESS_PHASE_ACCEPTING
		if r.draining {
			phase = agentcontrollerv1.RuntimeProcessPhase_RUNTIME_PROCESS_PHASE_DRAINING
		}
		r.mu.Unlock()
		_, err := r.api.ReportRuntimeProcess(r.as, &agentcontrollerv1.ReportRuntimeProcessRequest{RuntimeProcessId: r.process, RegistrationReceipt: registered.GetRegistrationReceipt(), Phase: phase})
		return err
	}
	r.report = report
	if err := report(); err != nil {
		c.t.Fatalf("the played Runtime reports: %v", err)
	}
	stop, stopped := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(stopped)
		for {
			select {
			case <-stop:
				return
			case <-time.After(time.Second):
				_ = report()
			}
		}
	}()
	c.t.Cleanup(func() {
		close(stop)
		<-stopped
		server.Stop()
	})
	return r
}

func (r *playedRuntime) drain() {
	r.c.t.Helper()
	r.mu.Lock()
	r.draining = true
	r.mu.Unlock()
	if err := r.report(); err != nil {
		r.c.t.Fatalf("the played Runtime reports that it drains: %v", err)
	}
}

func (r *playedRuntime) scope(workspaceID, sessionID, threadID, bindingID string, generation int64) *agentcontrollerv1.RuntimeScope {
	return &agentcontrollerv1.RuntimeScope{WorkspaceId: workspaceID, SessionId: sessionID, SessionThreadId: threadID,
		Binding: &agentcontrollerv1.RuntimeBindingRef{BindingId: bindingID, BindingGeneration: generation, TargetRuntimeId: r.id, RuntimeProcessId: r.process}}
}

func (r *playedRuntime) load(scope *agentcontrollerv1.RuntimeScope) (recordedLoad, error) {
	large := grpc.MaxCallRecvMsgSize(sessionrpc.MaxAgentControllerGRPCMessageBytes)
	loaded, err := r.api.LoadContext(r.as, &agentcontrollerv1.LoadContextRequest{Scope: scope}, large)
	if err != nil {
		return recordedLoad{}, err
	}
	out := recordedLoad{context: loaded}
	for continuation := loaded.GetContinuation(); continuation != ""; {
		page, err := r.api.ReadInputContent(r.as, &agentcontrollerv1.ReadInputContentRequest{Scope: scope, Continuation: continuation}, large)
		if err != nil {
			return out, err
		}
		out.pages = append(out.pages, page)
		continuation = page.GetPage().GetContinuation()
	}
	return out, nil
}

func (r *playedRuntime) AcceptInput(_ context.Context, request *agentruntimev1.AcceptInputRequest) (*agentruntimev1.AcceptInputResponse, error) {
	command := recordedCommand{request: request}
	if err := r.c.admin.QueryRow(`SELECT COALESCE((SELECT earlier.status || ' ' || coalesce(earlier.rejection_reason_code, '-')
		  FROM session_runtime_inbox earlier JOIN session_runtime_inbox arrived
		    ON arrived.session_id = earlier.session_id AND arrived.accept_order > earlier.accept_order
		 WHERE arrived.session_id = $1 AND arrived.runtime_input_id = $2
		 ORDER BY earlier.accept_order DESC LIMIT 1), '')`, request.GetSessionId(), request.GetRuntimeInputId()).Scan(&command.seen); err != nil {
		return nil, err
	}
	r.mu.Lock()
	first := !r.loaded[request.GetBindingId()]
	r.loaded[request.GetBindingId()] = true
	r.mu.Unlock()
	if first {
		load, err := r.load(r.scope(request.GetWorkspaceId(), request.GetSessionId(), request.GetSessionThreadId(), request.GetBindingId(), request.GetBindingGeneration()))
		if err != nil {
			return nil, err
		}
		command.loads = append(command.loads, load)
	}
	r.commands <- command
	return &agentruntimev1.AcceptInputResponse{Outcome: &agentruntimev1.AcceptInputResponse_Accepted{Accepted: &agentruntimev1.AcceptInputAccepted{}}}, nil
}

func (r *playedRuntime) next(what string) recordedCommand {
	r.c.t.Helper()
	select {
	case command := <-r.commands:
		return command
	case <-time.After(time.Minute):
		r.c.t.Fatalf("the played Runtime was not sent %s", what)
		return recordedCommand{}
	}
}

func (r *playedRuntime) runAndIdle(session string, inputs ...string) {
	r.c.t.Helper()
	bound, ok := r.c.binding(session)
	if !ok || bound.runtimeID != r.id {
		r.c.t.Fatalf("the Session's binding %+v is not the played Runtime's", bound)
	}
	scope := r.scope(r.c.workspaceOf(session), session, r.c.mainThread(session), bound.bindingID, bound.generation)
	running, err := r.api.WriteEvent(r.as, &agentcontrollerv1.WriteEventRequest{Scope: scope, RuntimeWriteId: id.New("rwrite_"), EventType: "session.status_running",
		PayloadJson: `{"type":"session.status_running"}`, RunInputIds: inputs})
	if err != nil || running.GetCommitted() == nil {
		r.c.t.Fatalf("the running event: %v, %v", running, err)
	}
	for _, input := range inputs {
		if committed, err := r.api.CommitInputs(r.as, &agentcontrollerv1.CommitInputsRequest{Scope: scope, RuntimeInputId: input}); err != nil || committed.GetCommitted() == nil {
			r.c.t.Fatalf("the commit of %s: %v, %v", input, committed, err)
		}
	}
	idle, err := r.api.FinishIdle(r.as, &agentcontrollerv1.FinishIdleRequest{Scope: scope, RunId: running.GetCommitted().GetEventId(), StopReason: &agentcontrollerv1.IdleStopReason{Type: "end_turn"}})
	if err != nil || idle.GetCommitted() == nil {
		r.c.t.Fatalf("the idle: %v, %v", idle, err)
	}
}

func (r *playedRuntime) release(session string) {
	r.c.t.Helper()
	bound, ok := r.c.binding(session)
	if !ok {
		r.c.t.Fatal("the Session has no binding to release")
	}
	released, err := r.api.ReleaseRuntimeBinding(r.as, &agentcontrollerv1.ReleaseRuntimeBindingRequest{WorkspaceId: r.c.workspaceOf(session), SessionId: session,
		BindingId: bound.bindingID, BindingGeneration: bound.generation, RuntimeProcessId: r.process, OperationId: id.New("release_")})
	if err != nil || released.GetHandoffId() == "" {
		r.c.t.Fatalf("the played Runtime releases its binding: %v, %v", released, err)
	}
}

type replayInput struct {
	Role           string `json:"role"`
	RuntimeInputID string `json:"runtime_input_id"`
}

type replayLoad struct {
	Context json.RawMessage   `json:"context"`
	Pages   []json.RawMessage `json:"pages,omitempty"`
}

type replayStep struct {
	Command     json.RawMessage `json:"command,omitempty"`
	Loads       []replayLoad    `json:"loads,omitempty"`
	Undelivered string          `json:"undelivered,omitempty"`
}

type replayVector struct {
	Inputs []replayInput `json:"inputs"`
	Steps  []replayStep  `json:"steps"`
}

func (v *replayVector) name(role, input string) {
	v.Inputs = append(v.Inputs, replayInput{Role: role, RuntimeInputID: input})
}

func (v *replayVector) record(t *testing.T, command recordedCommand) {
	t.Helper()
	step := replayStep{Command: vectorJSON(t, command.request)}
	for _, load := range command.loads {
		recorded := replayLoad{Context: vectorJSON(t, load.context)}
		for _, page := range load.pages {
			recorded.Pages = append(recorded.Pages, vectorJSON(t, page))
		}
		step.Loads = append(step.Loads, recorded)
	}
	v.Steps = append(v.Steps, step)
}

var (
	anyTime         = regexp.MustCompile(`\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d+)?Z`)
	anyContinuation = regexp.MustCompile(`"continuation":"[^"]+"`)
)

func numberTimes(value []byte) []byte {
	times := map[string]string{}
	return anyTime.ReplaceAllFunc(value, func(found []byte) []byte {
		if _, ok := times[string(found)]; !ok {
			times[string(found)] = fmt.Sprintf("2026-01-01T00:00:%02dZ", len(times)+1)
		}
		return []byte(times[string(found)])
	})
}

func numberContinuations(value []byte) []byte {
	count := 0
	return anyContinuation.ReplaceAllFunc(value, func([]byte) []byte {
		count++
		return []byte(fmt.Sprintf(`"continuation":"continuation-%d"`, count))
	})
}

func vectorJSON(t *testing.T, message proto.Message) json.RawMessage {
	t.Helper()
	if loaded, ok := message.(*agentcontrollerv1.LoadContextResponse); ok {
		loaded = proto.Clone(loaded).(*agentcontrollerv1.LoadContextResponse)
		loaded.RuntimeBindingToken = ""
		message = loaded
	}
	encoded, err := protojson.MarshalOptions{UseProtoNames: true}.Marshal(message)
	if err != nil {
		t.Fatal(err)
	}
	decoder := json.NewDecoder(bytes.NewReader(encoded))
	decoder.UseNumber()
	var tree any
	if err := decoder.Decode(&tree); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	encoder := json.NewEncoder(&out)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(fillRuns(tree)); err != nil {
		t.Fatal(err)
	}
	return bytes.TrimSpace(out.Bytes())
}

const (
	longVectorString = 4096
	longestFillUnit  = 64
	shortestFill     = 256
)

func fillRuns(value any) any {
	switch typed := value.(type) {
	case map[string]any:
		for key, field := range typed {
			typed[key] = fillRuns(field)
		}
		return typed
	case []any:
		for index, item := range typed {
			typed[index] = fillRuns(item)
		}
		return typed
	case string:
		if len(typed) <= longVectorString {
			return typed
		}
		digest := sha256.Sum256([]byte(typed))
		return map[string]any{"bytes": len(typed), "sha256": hex.EncodeToString(digest[:]), "runs": repeatedRuns(typed)}
	default:
		return value
	}
}

func repeatedRuns(text string) []any {
	var runs []any
	literal := 0
	for at := 0; at < len(text); {
		unit, count := 0, 0
		for period := 1; period <= longestFillUnit && at+2*period <= len(text); period++ {
			end := at + period
			for end < len(text) && text[end] == text[end-period] {
				end++
			}
			if repeats := (end - at) / period; repeats*period >= shortestFill && repeats*period > unit*count {
				unit, count = period, repeats
			}
		}
		if unit == 0 {
			at++
			continue
		}
		if literal < at {
			runs = append(runs, text[literal:at])
		}
		runs = append(runs, map[string]any{"repeat": text[at : at+unit], "count": count})
		at += unit * count
		literal = at
	}
	if literal < len(text) {
		runs = append(runs, text[literal:])
	}
	return runs
}
