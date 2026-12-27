package integration

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/integration/enginetest"
	providergatewayv1 "github.com/tetral-ai/tetral/services/gateway/gen/tetral/provider_gateway/v1"
)

const (
	stormSeedSetting = "TETRAL_CHAOS_SEED"
	stormRounds      = 3
	stormReschedules = 3
	stormChildren    = 3
	stormPokes       = 40
	stormPokeTime    = time.Minute
)

type stormProvider struct {
	id, model, named, url string
}

func (p stormProvider) key() string { return "test-" + p.id + "-key-of-the-developer" }

var stormProviders = []stormProvider{
	{"anthropic", anthropicModel, "claude-opus-5-5", "https://api.anthropic.com/v1/messages"},
	{"openai", "openai/gpt-6.2-astra", "gpt-6.2-astra", "https://api.openai.com/v1/responses"},
	{"deepseek", "deepseek/deepseek-flash", "deepseek-flash", "https://api.deepseek.com/chat/completions"},
	{"moonshotai", "moonshotai/kimi-k3.1-pro", "kimi-k3.1-pro", "https://api.moonshot.cn/v1/chat/completions"},
	{"zai", "zai/glm-5.4", "glm-5.4", "https://api.z.ai/api/paas/v4/chat/completions"},
	{"stepfun", "stepfun/step-5", "step-5", "https://api.stepfun.com/v1/chat/completions"},
	{"minimax", "minimax/minimax-m4", "MiniMax-M4", "https://api.minimax.cn/anthropic/v1/messages"},
}

var stormProcesses = map[string]struct{ process, plural string }{
	"the gateway":          {"gateway", "gateways"},
	"the entry":            {"entry", "entries"},
	"the Agent Controller": {"agent-controller", "Agent Controllers"},
	"the script host":      {"script-host", "script hosts"},
}

var stormSeeds = []uint64{20261203, 3133080948, 918273645}

func stormSeedsOf(t *testing.T, own []uint64) []uint64 {
	t.Helper()
	seeds := slices.Clone(own)
	setting := os.Getenv(stormSeedSetting)
	if strings.TrimSpace(setting) == "" {
		return seeds
	}
	given := strings.FieldsFunc(setting, func(r rune) bool { return r == ',' || r == ' ' })
	if len(given) == 0 {
		t.Fatalf("%s holds %q, which names no seed", stormSeedSetting, setting)
	}
	for _, text := range given {
		seed, err := strconv.ParseUint(text, 10, 64)
		if err != nil {
			t.Fatalf("%s holds %q, which is no seed: %v", stormSeedSetting, text, err)
		}
		if !slices.Contains(seeds, seed) {
			seeds = append(seeds, seed)
		}
	}
	return seeds
}

var stormSubAgentTools = []string{"spawn_agent", "send_message", "wait_agent", "interrupt_agent", "close_agent", "resume_agent", "list_agents"}

func stormMustReach() []string {
	reach := []string{
		"calls sent to a machine", "requests the model answered with calls", "turns the model finished", "answers taken", "interrupts",
		"Runtimes killed", "Runtimes stopped", "refused requests", "reads of a Session from what is stored",
		"ephemeral machines claimed", "ephemeral machines made ready", "ephemeral machines failed", "calls sent to an ephemeral machine",
	}
	for _, tool := range stormSubAgentTools {
		reach = append(reach, "calls of "+tool)
	}
	for _, provider := range stormProviders {
		reach = append(reach, "requests of "+provider.id+" the model answered")
	}
	for _, lost := range []string{"the gateway", "the entry", "the Agent Controller", "the script host"} {
		reach = append(reach, stormProcesses[lost].plural+" killed", stormProcesses[lost].plural+" stopped")
	}
	reach = append(reach, stormBesideMustReach()...)
	return append(reach, "answers taken for a call of a sub-agent", "messages sent right after an interrupt", "pairs of interrupts",
		"gateways lost with a model request on its way", "entries lost with a call open at a machine", "Agent Controllers lost with a call open at a machine")
}

type stormSession struct {
	listed, unlisted         []map[string]any
	listedTo                 string
	stored                   int
	marker, id, computer     string
	tools                    []string
	sent                     int
	leads, ephemeral, silent bool
	reviewed, denied         bool
	asksBeforeAnEdit         bool
	machine                  *connectedMachine
	provider                 stormProvider
	refused                  map[string]bool
	asked                    int
	messagedAfter            map[string]bool
}

type stormClaim struct {
	machine claimedMachine
	session *stormSession
	nth     int
}

type stormCall struct {
	instruction toolInstruction
	session     *stormSession
	machine     *connectedMachine
	followed    *enginetest.Reactions
	thread      string
	command     string
	running     bool
	reviewers   bool
	kept        bool
	keptSaid    bool
	tries       int
}

type stormWait struct {
	use, child string
}

type storm struct {
	losses   []runtimeSignal
	t        *testing.T
	v        *conversation
	c        *engineChain
	seed     uint64
	random   *rand.Rand
	machines []*connectedMachine
	sessions []*stormSession
	open     []*stormCall
	cancels  map[string]toolInstruction
	executed map[string]string
	ranFor   map[string]string
	inputs   map[string]bool
	ended    map[string]bool
	claimed  map[string]stormClaim
	lines    []string
	hits     map[string]int
	reached  map[string]int
	beside   *besideTheStorm
	broken   []string
	reviews  *stormReviews
	failing  int
	feeds    reconciliation
	targets  *targetedLosses
	signaled func()
	poked    int
}

func (s *storm) note(action, format string, args ...any) {
	s.hits[action]++
	s.lines = append(s.lines, fmt.Sprintf("%03d %s: %s", len(s.lines)+1, action, fmt.Sprintf(format, args...)))
}

func (s *storm) breaks(format string, args ...any) {
	s.broken = append(s.broken, fmt.Sprintf(format, args...))
	s.note("broken", format, args...)
}

func (s *storm) sessionOf(id any) *stormSession {
	for _, session := range s.sessions {
		if session.id == id {
			return session
		}
	}
	return nil
}

func (s *storm) spoken() *stormSession {
	for {
		if session := s.sessions[s.random.IntN(len(s.sessions))]; !session.silent {
			return session
		}
	}
}

func decodedTool(t *testing.T, event enginetest.Event) toolInstruction {
	t.Helper()
	var envelope struct {
		Type      string         `json:"type"`
		MessageID string         `json:"message_id"`
		Payload   map[string]any `json:"payload"`
	}
	if err := json.Unmarshal(event.Data, &envelope); err != nil {
		t.Fatalf("the machine's instruction %s is no JSON: %v", event.Data, err)
	}
	return toolInstruction{event: event, kind: envelope.Type, message: envelope.MessageID, payload: envelope.Payload}
}

func (s *storm) takesWhatTheMachinesWereSent() {
	s.t.Helper()
	for _, machine := range slices.Clone(s.machines) {
		for more := true; more; {
			select {
			case event := <-machine.tools:
				s.arrives(machine, decodedTool(s.t, event))
			default:
				more = false
			}
		}
	}
}

func (s *storm) openOn(task string) *stormCall {
	for _, call := range s.open {
		if held, _ := call.instruction.payload["task_id"].(string); held == task {
			return call
		}
	}
	return nil
}

func (s *storm) arrives(machine *connectedMachine, instruction toolInstruction) {
	s.t.Helper()
	session := s.sessionOf(instruction.payload["session_id"])
	task, _ := instruction.payload["task_id"].(string)
	if session == nil {
		s.breaks("a machine was sent %s for a Session the storm has not: %s", instruction.kind, instruction.event.Data)
		return
	}
	if session.machine != machine {
		s.breaks("%s of %s was sent to a machine that is not the one of its computer", instruction.kind, session.marker)
		return
	}
	if instruction.payload["binding_id"] != machine.preparedFor(session.id) {
		s.breaks("the machine was sent %s of %s under another Session's preparation", instruction.kind, session.marker)
	}
	switch instruction.kind {
	case "tool.cancel":
		s.cancels[task] = instruction
		s.reviews.cancels = append(s.reviews.cancels, s.reviews.tasks[task])
		s.note("arrives", "tool.cancel for a call of %s", session.marker)
	case "tool.stdin":
		if s.inputs[instruction.message] {
			s.note("arrives", "an input of %s again, under its identity", session.marker)
			return
		}
		s.inputs[instruction.message] = true
		s.takesInput(session, machine, s.openOn(task), instruction)
	case "tool.execute":
		use, _ := instruction.payload["tool_use_event_id"].(string)
		if earlier, seen := s.executed[use]; seen {
			if earlier != instruction.message {
				s.breaks("the call %s of %s was sent to the machine under two instructions", use, session.marker)
			}
			s.note("arrives", "an instruction of %s again, under its identity", session.marker)
			return
		}
		s.executed[use] = instruction.message
		s.reviews.tasks[task] = use
		tool, _ := instruction.payload["tool"].(string)
		input, _ := instruction.payload["input"].(map[string]any)
		ran, _ := json.Marshal(input)
		s.ranFor[use] = ranCall(session.id, tool, ran)
		call := &stormCall{instruction: instruction, session: session, machine: machine}
		call.reviewers = s.takesAReviewedCall(session, use, tool, instruction)
		if !call.reviewers {
			s.reached["calls sent to a machine"]++
			if session.ephemeral {
				s.reached["calls sent to an ephemeral machine"]++
			}
		}
		if err := s.c.admin.QueryRow(`SELECT session_thread_id FROM session_tool_calls WHERE session_id = $1 AND tool_use_event_id = $2`, session.id, use).Scan(&call.thread); err != nil {
			s.t.Fatalf("the thread of the call %s of %s: %v", use, session.marker, err)
		}
		call.command, _ = input["cmd"].(string)
		what := call.command
		if tool != "exec_command" {
			what, _ = input["path"].(string)
		}
		s.note("arrives", "%s of %s: %q", tool, session.marker, what)
		if tool == "edit" {
			for _, open := range s.open {
				held, _ := open.instruction.payload["task_id"].(string)
				if open.thread == call.thread && !open.running && !s.cancelled(held) {
					s.breaks("the edit %s of %s reached the machine while the command %q of its thread had reported nothing and was not cancelled", what, session.marker, open.command)
				}
			}
		}
		switch tool {
		case "edit":
			if s.cancelled(task) {
				s.note("machine", "the edit of %s was cancelled before the machine made it; it is left unanswered", session.marker)
				return
			}
			machine.edits(instruction)
		case "view_image":
			if s.cancelled(task) {
				s.note("machine", "the view of %s was cancelled before the machine made it; it is left unanswered", session.marker)
				return
			}
			machine.views(instruction, picture(s.t, uint8(len(s.executed))), nil)
		default:
			followed, err := machine.machine.PlayAny(enginetest.CaseEnded, enginetest.CaseRanThenEnded, enginetest.CaseRejected, enginetest.CaseCancelled,
				enginetest.CaseCancelledEarly, enginetest.CaseTookInput, enginetest.CaseOutputRead)
			if err == nil {
				err = followed.Event(instruction.event)
			}
			if err != nil {
				s.t.Fatal(err)
			}
			call.followed = followed
			s.open = append(s.open, call)
			if call.reviewers {
				call.tries = len(s.executed)
				call.kept = s.rollOf(call, 0x4e97) < 30
				s.works(call, false)
			}
		}
	default:
		s.breaks("the machine was sent %s, which no call of the storm asks for: %s", instruction.kind, instruction.event.Data)
	}
}

func (s *storm) takesInput(session *stormSession, machine *connectedMachine, call *stormCall, input toolInstruction) {
	s.t.Helper()
	task, _ := input.payload["task_id"].(string)
	chars, _ := input.payload["chars"].(string)
	switch {
	case call == nil && !s.ended[task]:
		s.breaks("an input of %s came for a command its machine never had", session.marker)
		return
	case call == nil:
		s.refusesInput(session, machine, input, "the machine has ended")
		return
	case !call.running:
		s.breaks("an input of %s came for the command %q, which had reported nothing", session.marker, call.command)
		return
	case s.cancelled(task):
		s.refusesInput(session, machine, input, "was cancelled")
		return
	}
	if err := call.followed.Event(input.event); err != nil {
		s.t.Fatal(err)
	}
	var took map[string]any
	if chars != "" {
		took = map[string]any{"written_bytes": len(chars)}
	}
	s.reports(call, "an answered input", controlReply(call.machine.machine.ConnectionID, call.instruction, input,
		commandState("stdin", "running", task, nil, "took "+strconv.Quote(chars)+"\n", took), nil))
	s.note("input", "%q to the running command %q of %s", chars, call.command, session.marker)
	s.finishes(call, 2, "ended "+call.command)
}

func (s *storm) refusesInput(session *stormSession, machine *connectedMachine, input toolInstruction, why string) {
	s.t.Helper()
	task, _ := input.payload["task_id"].(string)
	more, fault := map[string]any(nil), map[string]any{"code": "result_unavailable", "message": "the task's output is no longer kept"}
	if chars, _ := input.payload["chars"].(string); chars != "" {
		more, fault = map[string]any{"written_bytes": 0}, map[string]any{"code": "stdin_closed", "message": "task stdin is closed or not accepting input"}
	}
	report := controlReply(machine.machine.ConnectionID, input, input, commandState("stdin", "error", task, nil, "", more), fault)
	answer, err := machine.machine.CLI.Post(context.Background(), "/v1/client/tool-status", report)
	if err == nil {
		_, err = answer.Acknowledgement()
	}
	if err != nil {
		s.t.Fatalf("the machine's answer to an input of %s for a command that %s: %d %s: %v", session.marker, why, answer.Status, answer.Body, err)
	}
	s.note("input refused", "an input of %s came for a command that %s; the machine answers %v", session.marker, why, fault["code"])
}

func (s *storm) cancelled(task string) bool {
	s.t.Helper()
	var cancelled bool
	if err := s.c.admin.QueryRow(`SELECT EXISTS (SELECT 1 FROM session_tool_dispatches WHERE task_id = $1 AND type = 'tool.cancel')`, task).Scan(&cancelled); err != nil {
		s.t.Fatal(err)
	}
	return cancelled
}

func (s *storm) reports(call *stormCall, what string, report []byte) {
	s.t.Helper()
	answer, err := call.followed.Report(report)
	if err == nil {
		_, err = answer.Acknowledgement()
	}
	if err != nil {
		s.t.Fatalf("the machine's report of %s for %s (%q): %d %s: %v", what, call.session.marker, call.command, answer.Status, answer.Body, err)
	}
}

func (s *storm) ends(call *stormCall, how string) {
	s.t.Helper()
	played, err := call.followed.End()
	if err != nil {
		s.t.Fatalf("the call %q of %s: %v", call.command, call.session.marker, err)
	}
	s.open = slices.DeleteFunc(s.open, func(open *stormCall) bool { return open == call })
	s.ended[fmt.Sprint(call.instruction.payload["task_id"])] = true
	s.note("machine", "%q of %s ends as %s%s", call.command, call.session.marker, played, how)
}

func (s *storm) rollOf(call *stormCall, salt uint64) int {
	return rand.New(rand.NewPCG(s.seed^salt, uint64(len(call.command))<<32|uint64(call.tries))).IntN(100) //nolint:gosec
}

func (s *storm) finishes(call *stormCall, seq int, words string) {
	s.t.Helper()
	task := call.instruction.payload["task_id"]
	text, shape, asItsMachineWrites := words+"\n", "plain words", false
	var driveSync map[string]any
	switch roll := s.rollOf(call, 0x5eed); {
	case roll < 40:
	case roll < 50:
		text, shape = "", "nothing"
	case roll < 60:
		text, shape = "\x1b[1;32m"+words+"\x1b[0m\n", "colours"
	case roll < 70:
		text, shape = words+"\r\nand a second line\r\n", "lines that end with a carriage return"
	case roll < 80:
		text, shape, asItsMachineWrites = words+" <b>R&D &amp; more</b>\n", "the marks & < >", true
	case roll < 90:
		text, shape = strings.Repeat(words+"\n", 1+48<<10/(len(words)+1)), "48 KiB"
	default:
		shape, asItsMachineWrites = "changes of a drive under a path with the marks & < >", true
		driveSync = map[string]any{"committed": 1, "deleted": 0, "not_synced": []any{},
			"rejected": []any{map[string]any{"path": "/drives/work/R&D/<" + call.session.marker + ">.txt", "change": "write", "reason": "conflict"}}}
	}
	ended := commandEnded(task, 0, text, "")
	if driveSync != nil {
		ended["drive_sync"] = driveSync
	}
	report := call.instruction.report(call.machine.machine.ConnectionID, "terminal", seq, ended)
	if asItsMachineWrites {
		report = asItsMachineWritesIt(report)
	}
	s.reports(call, "a command that ended", report)
	s.hits["output of "+shape]++
	s.ends(call, ", with an output of "+shape)
}

func (s *storm) works(call *stormCall, finish bool) {
	s.t.Helper()
	task, _ := call.instruction.payload["task_id"].(string)
	connection := call.machine.machine.ConnectionID
	if s.cancelled(task) {
		var cancel toolInstruction
		s.c.eventually(fmt.Sprintf("the cancel of %q reaches the machine", call.command), 30*time.Second, func() (bool, string) {
			s.takesWhatTheMachinesWereSent()
			var arrived bool
			cancel, arrived = s.cancels[task]
			return arrived, call.session.marker
		})
		if s.openOn(task) != call {
			return
		}
		if err := call.followed.Event(cancel.event); err != nil {
			s.t.Fatal(err)
		}
		s.reports(call, "an answered cancel", controlReply(connection, call.instruction, cancel,
			commandState("cancel", "success", task, nil, "", map[string]any{"cancelled": true, "was_running": true}), nil))
		killed := commandState("exec_command", "success", task, nil, "", map[string]any{"cancelled": true, "signal": "killed"})
		killed["metrics"] = map[string]any{"wall_time_ms": 2000, "queued_ms": 0, "drive_wait_ms": 0, "run_ms": 2000, "sync_ms": 0}
		seq := 1
		if call.running {
			seq = 2
		}
		s.reports(call, "a cancelled command's end", call.instruction.report(connection, "terminal", seq, killed))
		s.ends(call, "")
		return
	}
	if call.running {
		if finish {
			s.finishes(call, 2, "ended "+call.command)
		}
		return
	}
	if call.kept && !finish {
		if !call.keptSaid {
			s.note("machine", "%q of %s is left open until it is cancelled", call.command, call.session.marker)
			call.keptSaid = true
		}
		return
	}
	if strings.HasPrefix(call.command, "serve") {
		s.reports(call, "a command that keeps running", call.instruction.report(connection, "running", 1, commandState("exec_command", "running", task, nil, "up "+call.command+"\n", nil)))
		call.running = true
		s.note("machine", "%q of %s keeps running", call.command, call.session.marker)
		return
	}
	roll := s.rollOf(call, 0)
	call.tries++
	switch {
	case finish || roll < 60:
		s.finishes(call, 1, "did "+call.command)
	case roll < 75:
		s.reports(call, "a rejected command", call.instruction.rejection(connection))
		s.ends(call, "")
	default:
		s.note("machine", "%q of %s is left open", call.command, call.session.marker)
	}
}

func (s *storm) theMachinesWork(finish bool) {
	s.t.Helper()
	s.takesWhatTheMachinesWereSent()
	for _, call := range slices.Clone(s.open) {
		if s.openOn(fmt.Sprint(call.instruction.payload["task_id"])) == call && (!call.running || finish) {
			s.works(call, finish)
		}
	}
}

func (s *storm) eventsSoFar(session *stormSession) []map[string]any {
	s.t.Helper()
	stored := s.c.count(`SELECT count(*) FROM session_events WHERE session_id = $1`, session.id)
	if stored == session.stored {
		return append(slices.Clone(session.listed), session.unlisted...)
	}
	for {
		query := url.Values{"limit": {"100"}}
		if session.listedTo != "" {
			query.Set("page", session.listedTo)
		}
		answer := s.c.call(http.MethodGet, "/v1/sessions/"+session.id+"/events?"+query.Encode(), apiKey(s.v.key), nil)
		if answer.status != http.StatusOK {
			s.t.Fatalf("list events: %d %s", answer.status, answer.body)
		}
		listed := answer.json(s.t)
		data, _ := listed["data"].([]any)
		page := make([]map[string]any, 0, len(data))
		for _, item := range data {
			event, _ := item.(map[string]any)
			page = append(page, event)
		}
		next, _ := listed["next_page"].(string)
		if next == "" {
			session.unlisted, session.stored = page, stored
			return append(slices.Clone(session.listed), page...)
		}
		session.listed, session.listedTo = append(session.listed, page...), next
	}
}

func (s *storm) waiting(session *stormSession) []stormWait {
	s.t.Helper()
	return s.waitingIn(session, s.eventsSoFar(session))
}

func (s *storm) waitingIn(session *stormSession, events []map[string]any) []stormWait {
	s.t.Helper()
	var asked []stormWait
	settled := map[string]bool{}
	for _, event := range events {
		switch event["type"] {
		case "agent.tool_use":
			if event["evaluated_permission"] == "ask" {
				use, _ := event["id"].(string)
				child, _ := event["session_thread_id"].(string)
				asked = append(asked, stormWait{use: use, child: child})
			}
		case "user.tool_confirmation", "agent.tool_result":
			use, _ := event["tool_use_id"].(string)
			settled[use] = true
		}
	}
	ofChildren := map[string]map[string]bool{}
	var waits []stormWait
	for _, wait := range asked {
		if settled[wait.use] {
			continue
		}
		if wait.child != "" {
			if ofChildren[wait.child] == nil {
				ofChildren[wait.child] = map[string]bool{}
				for _, event := range s.c.threadEvents(s.v.key, session.id, wait.child) {
					if event["type"] == "agent.tool_result" {
						ofChildren[wait.child][fmt.Sprint(event["tool_use_id"])] = true
					}
				}
			}
			if ofChildren[wait.child][wait.use] {
				continue
			}
		}
		waits = append(waits, wait)
	}
	return waits
}

func (s *storm) answers(session *stormSession, wait stormWait, result string, words *string, times int) {
	s.t.Helper()
	statuses := make([]int, times)
	for at := range statuses {
		statuses[at] = s.c.answerCall(s.v.key, session.id, wait.use, result, words).status
		if statuses[at] >= http.StatusInternalServerError {
			s.breaks("the answer %s to a call of %s was answered %d", result, session.marker, statuses[at])
		}
	}
	whose := "its main thread"
	if wait.child != "" {
		whose = "a sub-agent"
	}
	if statuses[0] == http.StatusOK {
		s.reached["answers taken"]++
		if wait.child != "" {
			s.reached["answers taken for a call of a sub-agent"]++
		}
	} else if session.refused[wait.use] {
		return
	} else {
		session.refused[wait.use] = true
	}
	s.note("answer", "%s to a call of %s of %s: %v", result, whose, session.marker, statuses)
}

func (s *storm) theEphemeralMachinesWork() int {
	s.t.Helper()
	c, key := s.c, s.v.key
	claimed := make([]string, 0, len(s.claimed))
	for request := range s.claimed {
		claimed = append(claimed, request)
	}
	slices.Sort(claimed)
	for _, request := range claimed {
		claim := s.claimed[request]
		delete(s.claimed, request)
		session := claim.session
		if claim.nth == 1 && (s.failing == 0 || rand.New(rand.NewPCG(s.seed, 0xc10d<<8|uint64(session.marker[len(session.marker)-1]))).IntN(100) < 50) { //nolint:gosec
			s.failing++
			ended := c.call(http.MethodPost, "/v1/instance_requests/"+request+"/fail", apiKey(key), nil)
			if ended.status >= http.StatusInternalServerError {
				s.breaks("the failure of machine %d asked for %s was answered %d", claim.nth, session.marker, ended.status)
			}
			if ended.status == http.StatusOK {
				s.reached["ephemeral machines failed"]++
			}
			s.note("ephemeral", "machine %d asked for %s cannot be provided: %d", claim.nth, session.marker, ended.status)
			continue
		}
		session.machine = c.connectMachineAs("ephemeral of "+session.marker, claim.machine.instance, claim.machine.credential, claim.machine.connectionKey)
		s.machines = append(s.machines, session.machine)
		s.reached["ephemeral machines made ready"]++
		s.note("ephemeral", "machine %d asked for %s connects", claim.nth, session.marker)
	}
	asked := c.instanceRequests(key)
	for _, request := range asked {
		session := s.sessionOf(request.session)
		if session == nil || !session.ephemeral {
			s.breaks("a machine is asked for the Session %s, which has no ephemeral computer", request.session)
			continue
		}
		answer := c.call(http.MethodPost, "/v1/instance_requests/"+request.id+"/claim", apiKey(key), map[string]any{"worker_id": "storm-worker"})
		if answer.status != http.StatusOK {
			if answer.status >= http.StatusInternalServerError {
				s.breaks("the claim of a machine asked for %s was answered %d", session.marker, answer.status)
			}
			s.note("ephemeral", "a machine asked for %s is claimed: %d", session.marker, answer.status)
			continue
		}
		session.asked++
		claim := stormClaim{session: session, nth: session.asked}
		bootstrap, _ := answer.json(s.t)["bootstrap"].(map[string]any)
		claim.machine.instance, _ = bootstrap["instance_id"].(string)
		claim.machine.credential, _ = bootstrap["credential_id"].(string)
		claim.machine.connectionKey, _ = bootstrap["connection_key"].(string)
		if claim.machine.instance == "" || claim.machine.credential == "" || claim.machine.connectionKey == "" {
			s.breaks("the claim of machine %d asked for %s gave an instance: %v, a credential: %v, a connection key: %v; want all three",
				claim.nth, session.marker, claim.machine.instance != "", claim.machine.credential != "", claim.machine.connectionKey != "")
			continue
		}
		s.claimed[request.id] = claim
		s.reached["ephemeral machines claimed"]++
		s.note("ephemeral", "machine %d asked for %s is claimed", claim.nth, session.marker)
	}
	return len(claimed) + len(asked)
}

func (s *storm) rests() (bool, string) {
	s.t.Helper()
	s.arrived()
	s.takesWhatTheMachinesWereSent()
	if len(s.open) != 0 {
		return false, fmt.Sprintf("%d calls are open on the machines", len(s.open))
	}
	if asked := s.c.instanceRequests(s.v.key); len(asked)+len(s.claimed) != 0 {
		return false, fmt.Sprintf("%d machines are asked for and %d are claimed", len(asked), len(s.claimed))
	}
	for _, session := range s.sessions {
		events := s.eventsSoFar(session)
		last := ""
		for i := len(events) - 1; i >= 0 && last == ""; i-- {
			if kind, _ := events[i]["type"].(string); strings.HasPrefix(kind, "session.status_") {
				reason, _ := events[i]["stop_reason"].(map[string]any)
				last = fmt.Sprintf("%s %v", kind, reason["type"])
			}
		}
		if session.sent > 0 && last != "session.status_idle end_turn" && (last != "" || !s.everyMessageWasCancelled(session)) {
			return false, fmt.Sprintf("%s stands at %q: %s", session.marker, last, s.stored(session))
		}
		if state := s.c.inputs(session.id); !strings.Contains(state, "owed=0") {
			return false, fmt.Sprintf("%s: %s", session.marker, state)
		}
		if left := s.leftOf(session); left != "" {
			return false, fmt.Sprintf("%s: %s", session.marker, left)
		}
	}
	for _, session := range s.sessions {
		if s.c.holdsAChangeOfCredentials(session.id) {
			return false, session.marker + " rests and may still not change its credentials"
		}
	}
	return true, ""
}

func (s *storm) everyMessageWasCancelled(session *stormSession) bool {
	s.t.Helper()
	return s.c.count(`SELECT count(*) FROM session_runtime_inbox WHERE session_id = $1 AND input_kind = 'messages' AND status <> 'cancelled'`, session.id) == 0
}

func (s *storm) leftOf(session *stormSession) string {
	s.t.Helper()
	var calls, results, tasks, inputs, atWork int
	if err := s.c.admin.QueryRow(`SELECT
		(SELECT count(*) FROM session_tool_calls WHERE session_id = $1 AND result_event_id IS NULL),
		(SELECT count(*) FROM session_runtime_tool_results WHERE session_id = $1 AND execution_state IN ('pending', 'terminal_unconsumed')),
		(SELECT count(*) FROM session_background_tasks WHERE session_id = $1 AND status = 'running'),
		(SELECT count(*) FROM session_runtime_inbox i WHERE i.session_id = $1 AND i.status NOT IN ('committed', 'cancelled') AND NOT EXISTS (
			SELECT 1 FROM session_threads t WHERE t.session_id = i.session_id AND t.id = i.session_thread_id AND t.status = 'closed_for_runtime')),
		(SELECT count(*) FROM session_threads WHERE session_id = $1 AND status IN ('running', 'rescheduling'))`, session.id).Scan(&calls, &results, &tasks, &inputs, &atWork); err != nil {
		s.t.Fatal(err)
	}
	if calls+results+tasks+inputs+atWork == 0 {
		return ""
	}
	return fmt.Sprintf("%d calls without a result, %d machine results not read, %d commands running, %d inputs not taken, %d threads at work: %s", calls, results, tasks, inputs, atWork, s.stored(session))
}

func (s *storm) stored(session *stormSession) string {
	s.t.Helper()
	var open, unread, untaken, threads, bound string
	if err := s.c.admin.QueryRow(`SELECT
		(SELECT COALESCE(string_agg(tool_name || ' ' || status || ' ' || COALESCE(decision, 'undecided') || ' ' || tool_use_event_id, '; ' ORDER BY created_at), '')
			FROM session_tool_calls WHERE session_id = $1 AND result_event_id IS NULL),
		(SELECT COALESCE(string_agg(tool_name || ' ' || tool_kind || ' ' || execution_state || ' ' || tool_use_event_id, '; ' ORDER BY created_at), '')
			FROM session_runtime_tool_results WHERE session_id = $1 AND execution_state IN ('pending', 'terminal_unconsumed')),
		(SELECT COALESCE(string_agg(input_kind || ' ' || status || ', delivery tried ' || delivery_tries || ' times, refused: ' || delivery_refused::text, '; ' ORDER BY accept_order), '')
			FROM session_runtime_inbox WHERE session_id = $1 AND status NOT IN ('committed', 'cancelled')),
		(SELECT COALESCE(string_agg(COALESCE(task_name, 'main') || ' ' || status || ' stopped by ' || COALESCE(stop_reason, 'nothing') || ', in a run: ' || (run_id IS NOT NULL)::text
			|| ', recovered ' || recovery_tries || ' times, turn error ' || COALESCE(turn_error, 'none')
			|| ', retry ' || COALESCE(round(extract(epoch FROM retry_at - now()))::text || ' s from now', 'none')
			|| ', last request ' || COALESCE((SELECT request_kind || ' ' || state || ' ' || COALESCE(error_kind, '') || ' ' || round(extract(epoch FROM now() - started_at))::text || ' s ago'
				FROM session_model_requests request WHERE request.session_id = thread.session_id AND request.session_thread_id = thread.id ORDER BY start_sequence DESC LIMIT 1), 'none'), '; ' ORDER BY created_at), '')
			FROM session_threads thread WHERE session_id = $1),
		(SELECT COALESCE((SELECT 'bound at generation ' || binding.binding_generation || ' to a process that is ' || CASE WHEN process.is_current THEN 'current' ELSE 'not current' END || ' and ' || process.phase
			FROM session_runtime_bindings binding JOIN runtime_processes process USING (runtime_id, runtime_process_id) WHERE binding.session_id = $1), 'unbound'))`, session.id).Scan(&open, &unread, &untaken, &threads, &bound); err != nil {
		s.t.Fatal(err)
	}
	return fmt.Sprintf("the calls without a result [%s], the machine results not read [%s], the inputs not taken [%s], the threads [%s], %s; it waits for %v", open, unread, untaken, threads, bound, s.waiting(session))
}

func (s *storm) watchesTheSubAgents() {
	s.t.Helper()
	for _, session := range s.sessions {
		if !session.leads {
			continue
		}
		if open := s.c.count(`SELECT count(*) FROM session_threads WHERE session_id = $1 AND role = 'subagent' AND status NOT IN ('closed_for_runtime', 'terminated', 'failed')`, session.id); open > stormChildren {
			s.breaks("%s has %d sub-agents open: %s; want at most %d", session.marker, open, s.c.storedChildren(session.id), stormChildren)
		}
	}
}

func (s *storm) arrived() int {
	s.t.Helper()
	arrived, violations, err := s.v.provider.counts()
	if err != nil {
		s.t.Fatal(err)
	}
	if violations != 0 {
		state, err := s.v.provider.stateWithoutBodies()
		s.t.Fatalf("the fake provider recorded %q, %v", state.Violations, err)
	}
	return arrived
}

func (s *storm) eventsStored() int {
	s.t.Helper()
	return s.c.count(`SELECT count(*) FROM session_events`)
}

func (s *storm) atRest(sessions ...*stormSession) bool {
	s.t.Helper()
	for _, session := range sessions {
		if s.c.count(`SELECT (SELECT count(*) FROM session_model_requests WHERE session_id = $1 AND state = 'open')
			+ (SELECT count(*) FROM session_runtime_inbox WHERE session_id = $1 AND status IN ('queued', 'delivering', 'accepted'))`, session.id) != 0 {
			return false
		}
	}
	return true
}

func (s *storm) until(what string, limit time.Duration, check func() (bool, string)) {
	s.t.Helper()
	for deadline := time.Now().Add(limit); ; time.Sleep(20 * time.Millisecond) {
		ok, state := check()
		if ok {
			return
		}
		if time.Now().After(deadline) {
			s.t.Fatalf("%s within %s; last state: %s", what, limit, state)
		}
	}
}

func (s *storm) sessionWith(id string) *stormSession {
	for _, session := range s.sessions {
		if session.id == id {
			return session
		}
	}
	return nil
}

func (s *storm) interrupts(key, session string) {
	s.t.Helper()
	s.c.expectsAStartToCrossTheInterruptOf(session, "")
	s.c.interrupt(key, session)
}

func (s *storm) pokes() {
	s.t.Helper()
	s.poked++
	s.targets.disarmsBut(nil)
	s.targets.arms()
	if s.targets.armed["AdmitChildInterrupt"] != nil {
		lead := s.theReviewedLead()
		if open := s.openChildrenOf(lead); len(open) > 0 {
			s.expectsChildCall(lead, "interrupt_agent", open[0])
		} else {
			s.expectsChildCall(lead, "spawn_agent", fmt.Sprintf("kid-interrupt-%d", s.poked))
		}
		s.sends(lead, 0)
		return
	}
	var speaking []*stormSession
	for _, session := range s.sessions {
		if !session.silent {
			speaking = append(speaking, session)
		}
	}
	s.sends(speaking[s.poked%len(speaking)], 0)
}

func (s *storm) strikes() {
	s.t.Helper()
	s.targets.arms()
	target := s.targets.arrived()
	if target == nil || !s.strike(target) {
		return
	}
	if session := s.sessionWith(target.seen.session); session != nil && !session.silent {
		s.sends(session, 0)
	}
}

func (s *storm) strike(target *targetedLoss) bool {
	s.t.Helper()
	strike, problem := s.targets.judges(target)
	if problem != "" {
		s.breaks("%s", problem)
	}
	if !strike {
		return false
	}
	s.targets.disarmsBut(target)
	s.signaled = target.hold.lose
	s.loses("a loss held at "+target.String(), target.signal)
	s.signaled = nil
	s.targets.struck(target)
	s.reached["Runtimes lost at a held call"]++
	return true
}

func (s *storm) losesTheRuntimeAtPromptStorageAndChildCreation(signal syscall.Signal) {
	s.t.Helper()
	lose := func(method string, session *stormSession) {
		s.t.Helper()
		target := s.targets.only(method, beforeItsAnswer, signal)
		if !s.sends(session, 0) {
			s.t.Fatalf("the opening message to %s was refused before %s", session.marker, target)
		}
		target.hold.await(30 * time.Second)
		if !s.strike(target) && !s.targets.book.has(target) {
			s.t.Fatalf("the opening call did not write at %s", target)
		}
	}
	plain := slices.IndexFunc(s.sessions, func(session *stormSession) bool { return !session.silent && !session.leads })
	if plain < 0 {
		s.t.Fatal("the storm needs a Session that takes messages without leading sub-agents")
	}
	lose("StoreThreadPrompt", s.sessions[plain])

	lead := s.theReviewedLead()
	s.expectsChildCall(lead, "spawn_agent", "kid-opening")
	lose("CreateSubagentThread", lead)
}

func (s *storm) expectsChildCall(lead *stormSession, tool, child string) {
	s.t.Helper()
	message := stormMessages[0](lead.marker, lead.sent+1)
	call := about(tool, child)
	if tool == "spawn_agent" {
		work := named(child, "do a part of the work of "+lead.marker)
		call = callOf(tool, map[string]any{"task_name": child, "prompt": work, "fork_turns": "none"})
	}
	s.v.provider.expect(providerExpectation{ID: tool + " for " + message, Thread: "main", Contains: message, Decision: tool + " " + child, Answer: calls(call)})
}

func (s *storm) pauses() {
	s.t.Helper()
	arrived, stored, still := s.arrived(), s.eventsStored(), time.Now()
	deadline := time.Now().Add(400 * time.Millisecond)
	defer s.targets.disarmsBut(nil)
	for time.Now().Before(deadline) {
		s.strikes()
		s.takesWhatTheMachinesWereSent()
		if s.arrived() != arrived {
			return
		}
		if events := s.eventsStored(); events != stored {
			stored, still = events, time.Now()
		} else if time.Since(still) > 40*time.Millisecond {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
}

var stormMessages = []func(marker string, n int) string{
	func(marker string, n int) string { return fmt.Sprintf("message %d of %s", n, marker) },
	func(marker string, n int) string {
		return fmt.Sprintf("message %d of %s\n%s", n, marker, strings.Repeat("long words ", 6000))
	},
	func(marker string, n int) string {
		return fmt.Sprintf("message %d of %s \u202e \U0001F9EA \"quoted\" \\ </tag>", n, marker)
	},
}

func (s *storm) sends(session *stormSession, shape int) bool {
	s.t.Helper()
	answer := s.c.call(http.MethodPost, "/v1/sessions/"+session.id+"/events", apiKey(s.v.key), map[string]any{"events": []any{map[string]any{
		"type": "user.message", "content": []any{map[string]any{"type": "text", "text": stormMessages[shape](session.marker, session.sent+1)}},
	}}})
	switch {
	case answer.status == http.StatusOK:
		session.sent++
		s.note("message", "message %d to %s, shape %d", session.sent, session.marker, shape)
		return true
	case answer.status == http.StatusConflict && strings.Contains(string(answer.body), "session has a pending approval"):
		s.note("message refused", "%s waits for an answer", session.marker)
	case answer.status == http.StatusConflict && strings.Contains(string(answer.body), "session is terminated"):
		s.t.Fatalf("a message to %s was answered %d %s; no Session of the storm may end, and it shows:\n\t%s", session.marker, answer.status, answer.body,
			strings.Join(timeless(transcript(s.c.sessionEvents(s.v.key, session.id))), "\n\t"))
	default:
		s.breaks("a message to %s was answered %d %s", session.marker, answer.status, answer.body)
	}
	return false
}

func (s *storm) losesAProcess(action string) {
	s.t.Helper()
	verb, named, _ := strings.Cut(action, " ")
	lost := stormProcesses[named]
	signal, done := syscall.SIGKILL, "killed"
	if verb == "stop" {
		signal, done = syscall.SIGTERM, "stopped"
	}
	s.takesWhatTheMachinesWereSent()
	if lost.process == "gateway" {
		asked := false
		for round := 0; round < 6 && !asked; round++ {
			if _, asked = s.besideAReview(0, nil, nil); !asked {
				_, asked = s.besideAReview(4*time.Second, s.aReviewed(), func(open openReview) bool { return open.lasting })
			}
		}
		if !asked {
			s.note(action+" missed", "no review is asked; the gateway is lost all the same")
		}
	}
	onItsWay, open := s.requestsOnTheirWay(), len(s.open)
	machines := slices.Clone(s.machines)
	for _, session := range s.sessions {
		if session.machine != nil && !slices.Contains(machines, session.machine) {
			machines = append(machines, session.machine)
		}
	}
	if lost.process == "entry" {
		for _, machine := range machines {
			machine.away.Store(true)
		}
	}
	lostAt := s.clock()
	pid := s.c.replaces(lost.process, signal)
	loss := runtimeSignal{kind: lost.process, before: s.clock(), after: lostAt}
	if lost.process == "gateway" {
		s.reviews.signals = append(s.reviews.signals, loss)
	}
	if lost.process == "gateway" || lost.process == "agent-controller" {
		s.losses = append(s.losses, loss)
	}
	if lost.process == "agent-controller" {
		s.reviews.controllers = append(s.reviews.controllers, loss)
	}
	if lost.process == "entry" {
		for _, machine := range machines {
			machine.resumesItsStream()
			machine.away.Store(false)
		}
		for session, streams := range s.reviews.streams {
			s.reviews.streams[session] = append(streams, s.c.followFeed(s.v.key, session))
		}
	}
	s.reached[lost.plural+" "+done]++
	switch {
	case lost.process == "gateway" && onItsWay > 0:
		s.reached["gateways lost with a model request on its way"]++
	case (lost.process == "entry" || lost.process == "agent-controller") && open > 0:
		s.reached[lost.plural+" lost with a call open at a machine"]++
	}
	s.note(action, "process %d at %s, with %d model requests on their way and %d calls open on the machines; another is started", pid, lostAt.Format(time.RFC3339Nano), onItsWay, open)
	if lost.process == "gateway" || lost.process == "agent-controller" {
		s.beside.goesOnAfter(action)
	}
}

func (s *storm) requestsArrivedWhileHeld(held string) int {
	s.t.Helper()
	state, err := s.v.provider.stateWithoutBodies()
	if err != nil {
		s.t.Fatal(err)
	}
	since := -1
	for _, arrival := range state.Arrivals {
		if arrival.Expectation == held {
			since = arrival.Sequence
		}
	}
	if since < 0 {
		s.t.Fatalf("the provider holds no arrival of %q", held)
	}
	var on int
	for _, arrival := range state.Arrivals {
		if arrival.Sequence > since && !strings.HasPrefix(arrival.Expectation, "beside the storm ") {
			on++
		}
	}
	return on
}

func (s *storm) requestsOnTheirWay() int {
	s.t.Helper()
	state, err := s.v.provider.stateWithoutBodies()
	if err != nil {
		s.t.Fatal(err)
	}
	var on int
	for _, arrival := range state.Arrivals {
		if !arrival.Finished && !arrival.Disconnected {
			on++
		}
	}
	return on
}

func (s *storm) acts(action string) {
	s.t.Helper()
	c, key := s.c, s.v.key
	if s.actsOnReviews(action) {
		return
	}
	session := s.sessions[s.random.IntN(len(s.sessions))]
	switch action {
	case "message":
		shape := 0
		if roll := s.random.IntN(10); roll >= 8 {
			shape = roll - 7
		}
		s.sends(s.spoken(), shape)
	case "message to a lead":
		var leads []*stormSession
		for _, session := range s.sessions {
			if session.leads {
				leads = append(leads, session)
			}
		}
		s.sends(leads[s.random.IntN(len(leads))], 0)
	case "machine":
		s.theMachinesWork(false)
	case "end":
		s.takesWhatTheMachinesWereSent()
		var running []*stormCall
		for _, call := range s.open {
			if call.running {
				running = append(running, call)
			}
		}
		if len(running) == 0 {
			s.note(action+" missed", "no command is running")
			return
		}
		s.works(running[s.random.IntN(len(running))], true)
	case "answer":
		var waits []stormWait
		for _, at := range s.random.Perm(len(s.sessions)) {
			if waits = s.waiting(s.sessions[at]); len(waits) != 0 {
				session = s.sessions[at]
				break
			}
		}
		if len(waits) == 0 {
			s.note(action+" missed", "no call waits for an answer")
			return
		}
		wait, result := waits[s.random.IntN(len(waits))], "allow"
		var words *string
		switch s.random.IntN(4) {
		case 2:
			result = "deny"
		case 3:
			result = "deny"
			said := "not this one, " + session.marker
			words = &said
		}
		times := 1
		if s.random.IntN(4) == 0 {
			times = 2
		}
		s.answers(session, wait, result, words, times)
	case "interrupt":
		s.interrupts(key, session.id)
		s.reached["interrupts"]++
		s.note(action, "%s", session.marker)
	case "interrupt and message":
		session = s.spoken()
		s.interrupts(key, session.id)
		s.reached["interrupts"]++
		s.note(action, "%s", session.marker)
		if s.sends(session, 0) {
			s.reached["messages sent right after an interrupt"]++
		}
	case "two interrupts":
		s.interrupts(key, session.id)
		s.interrupts(key, session.id)
		s.reached["interrupts"] += 2
		s.reached["pairs of interrupts"]++
		s.note(action, "%s", session.marker)
	case "kill":
		s.loses(action, syscall.SIGKILL)
	case "stop":
		s.loses(action, syscall.SIGTERM)
	case "kill the gateway", "stop the gateway", "kill the entry", "stop the entry", "kill the Agent Controller", "stop the Agent Controller", "kill the script host", "stop the script host":
		s.losesAProcess(action)
	case "rotate beside the storm":
		s.beside.rotates(action)
	case "renew beside the storm":
		s.beside.renews(action)
	case "cool beside the storm":
		s.beside.cools(action)
	case "resume":
		s.takesWhatTheMachinesWereSent()
		machine := s.machines[s.random.IntN(len(s.machines))]
		machine.resumesItsStream()
		s.note(action, "the stream of one of %d machines, with %d calls open on them", len(s.machines), len(s.open))
	case "ephemeral":
		if s.theEphemeralMachinesWork() == 0 {
			s.note(action+" missed", "no machine is asked for")
		}
	case "refused":
		requests := []struct {
			what, method, path string
			body               map[string]any
		}{
			{"a message to a Session that is not", http.MethodPost, "/v1/sessions/sesn_0000000000000000/events", map[string]any{"events": []any{map[string]any{"type": "user.message", "content": []any{map[string]any{"type": "text", "text": "nobody"}}}}}},
			{"an event of no known type", http.MethodPost, "/v1/sessions/" + session.id + "/events", map[string]any{"events": []any{map[string]any{"type": "user.unknown"}}}},
			{"an answer to a call that is not", http.MethodPost, "/v1/sessions/" + session.id + "/events", map[string]any{"events": []any{map[string]any{"type": "user.tool_confirmation", "tool_use_id": "evt_0000000000000000", "result": "allow"}}}},
			{"a message with no content", http.MethodPost, "/v1/sessions/" + session.id + "/events", map[string]any{"events": []any{map[string]any{"type": "user.message", "content": []any{}}}}},
			{"a message that holds a NUL", http.MethodPost, "/v1/sessions/" + session.id + "/events", map[string]any{"events": []any{map[string]any{"type": "user.message", "content": []any{map[string]any{"type": "text", "text": "a\x00b"}}}}}},
			{"no events", http.MethodPost, "/v1/sessions/" + session.id + "/events", map[string]any{"events": []any{}}},
		}
		request := requests[s.random.IntN(len(requests))]
		answer := c.callMeantToBeRefused(request.method, request.path, apiKey(key), request.body)
		if answer.status < http.StatusBadRequest || answer.status >= http.StatusInternalServerError {
			s.breaks("%s for %s was answered %d %s; want a refusal of the request", request.what, session.marker, answer.status, answer.body)
		}
		s.reached["refused requests"]++
		s.note(action, "%s for %s: %d", request.what, session.marker, answer.status)
	}
}

func TestAStormOfMessagesAnswersInterruptsRefusedRequestsAndLostRuntimesLeavesEveryCallWithOneResultAndNothingHeld(t *testing.T) {
	t.Parallel()
	seeds := stormSeedsOf(t, stormSeeds)
	reached := map[string]int{}
	var facts []reviewFacts
	var failed []uint64
	own := len(stormSeeds)
	outcomes := make([]*stormOutcome, len(seeds))
	book := newTargetedLossBook(inTheStormOfMessages)
	t.Run("seeds", func(t *testing.T) {
		for at, seed := range seeds {
			of := &stormOutcome{}
			outcomes[at] = of
			kept := book
			if at >= own {
				kept = newTargetedLossBook(inTheStormOfMessages)
			}
			t.Run(fmt.Sprintf("seed %d", seed), func(t *testing.T) {
				besideOtherTests(t)
				defer func() { of.failed = t.Failed() }()
				aStormOf(t, seed, kept, of)
			})
		}
	})
	for at, of := range outcomes {
		if of.failed {
			failed = append(failed, seeds[at])
		}
		if at < own {
			for what, count := range of.reached {
				reached[what] += count
			}
			if of.judged {
				facts = append(facts, of.reviews)
			}
		}
	}
	summary := []string{}
	for _, what := range append(append(stormMustReach(), stormReviewsMustReach()...), stormOutOfRetries) {
		summary = append(summary, fmt.Sprintf("%s=%d", what, reached[what]))
	}
	t.Logf("the storms of the own seeds %v reached: %s", stormSeeds, strings.Join(summary, ", "))
	for at := own; at < len(seeds); at++ {
		t.Logf("the blind seed %d was held to every rule; of what the own seeds must reach it had no %v", seeds[at], stormUnreached(outcomes[at].reached))
	}
	if len(failed) != 0 {
		t.Logf("the storms of the seeds %v failed: the counts above hold what each seed reached before it ended, and neither the counts over the own seeds nor the verifier of the reviews were judged", failed)
		return
	}
	for _, what := range stormUnreached(reached) {
		t.Errorf("the storms of the own seeds %v had no %s; want each at least once", stormSeeds, what)
	}
	for _, left := range book.unstruck() {
		t.Errorf("no storm of the own seeds %v lost its Runtime at %s; want each loss held at a call once", stormSeeds, left)
	}
	if t.Failed() {
		return
	}
	t.Run("the verifier of the reviews turns red on what it must catch", func(t *testing.T) { theReviewVerifierCatches(t, facts, reached) })
	t.Run("the reconciliation of the feeds and what the Gateway, the provider and the machines received turns red on what it must catch", func(t *testing.T) {
		theReconciliationCatches(t, outcomes[0].feeds)
	})
}

type stormOutcome struct {
	reached map[string]int
	reviews reviewFacts
	feeds   reconciliation
	judged  bool
	failed  bool
}

func aStormOf(t *testing.T, seed uint64, book *targetedLossBook, outcome *stormOutcome) {
	t.Helper()
	every := []string{"edit", "exec_command", "view_image", "write_stdin", "execute", "wait"}
	asksBeforeAnEdit := map[string]map[string]any{"edit": {"permission_policy": map[string]any{"type": "always_ask"}}}
	withoutImages := map[string]map[string]any{"view_image": {"enabled": false}}
	anthropic, openai, deepseek, kimi, zai, stepfun, minimax := stormProviders[0], stormProviders[1], stormProviders[2], stormProviders[3], stormProviders[4], stormProviders[5], stormProviders[6]
	shapes := []struct {
		toolset                  map[string]any
		tools                    []string
		provider                 stormProvider
		leads, ephemeral, silent bool
		reviewed, denied         bool
		asksBeforeAnEdit         bool
	}{
		{toolset: toolset("auto", nil), tools: every, provider: anthropic, reviewed: true},
		{toolset: toolset("auto", asksBeforeAnEdit), tools: every, provider: openai, reviewed: true, asksBeforeAnEdit: true},
		{toolset: toolset("auto", nil), tools: every, provider: deepseek, leads: true, reviewed: true},
		{toolset: toolset("auto", nil), tools: every, provider: kimi, reviewed: true, denied: true},
		{toolset: toolset("always_allow", nil), tools: every, provider: stepfun},
		{toolset: toolset("always_ask", nil), tools: every, provider: openai},
		{toolset: toolset("always_allow", asksBeforeAnEdit), tools: every, provider: deepseek},
		{toolset: toolset("always_allow", withoutImages), tools: []string{"edit", "exec_command", "write_stdin", "execute", "wait"}, provider: zai},
		{toolset: toolset("always_allow", nil), tools: every, provider: kimi, leads: true},
		{toolset: toolset("always_ask", nil), tools: every, provider: openai, leads: true},
		{toolset: toolset("always_allow", nil), tools: every, provider: deepseek, ephemeral: true},
		{toolset: toolset("always_allow", nil), tools: every, provider: anthropic, ephemeral: true},
		{toolset: toolset("always_allow", nil), tools: every, provider: kimi, silent: true},
		{toolset: toolset("always_allow", nil), tools: every, provider: minimax},
	}
	reviews := &stormReviews{policy: filepath.Join(t.TempDir(), "policy.md"), version: 1, streams: map[string][]*followedEvents{}, tasks: map[string]string{}, released: map[int]bool{}, allReleased: map[*stormSession]int{}}
	if err := os.WriteFile(reviews.policy, []byte(fmt.Sprintf(stormPolicyWords, 1)+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	v := newRelayedConversationPreparedBy(t, withThePlatformPool, len(shapes)+besidePlaces, "TETRAL_RUNTIME_THREAD_IDLE_MS=600", "TETRAL_RUNTIME_THREAD_SWEEP_INTERVAL_MS=150", "TETRAL_RUNTIME_DRAIN_TIMEOUT_MS=1000",
		fmt.Sprintf("TETRAL_RUNTIME_APPROVAL_REVIEW_TIMEOUT_MS=%d", stormReviewLimit.Milliseconds()), fmt.Sprintf("TETRAL_RUNTIME_APPROVAL_REVIEW_MAX_DENIALS_PER_TURN=%d", stormDenials),
		"TETRAL_RUNTIME_APPROVAL_REVIEWER_POLICY_FILE="+reviews.policy, "TETRAL_LOG_BURST=1000")
	c := v.c
	laptop := c.connectMachine(v.key, "laptop")
	s := &storm{t: t, v: v, c: c, seed: seed, random: rand.New(rand.NewPCG(seed, seed)), machines: []*connectedMachine{laptop}, reviews: reviews, //nolint:gosec
		cancels: map[string]toolInstruction{}, executed: map[string]string{}, ranFor: map[string]string{}, inputs: map[string]bool{}, ended: map[string]bool{}, claimed: map[string]stormClaim{}, hits: map[string]int{}, reached: map[string]int{}}
	outcome.reached = s.reached
	t.Cleanup(func() {
		t.Logf("the storm of seed %d, %d steps:\n%s", seed, len(s.lines), strings.Join(s.lines, "\n"))
	})
	made := func(what string, answer publicAnswer) map[string]any {
		t.Helper()
		if answer.status != http.StatusOK && answer.status != http.StatusCreated {
			t.Fatalf("%s = %d %s", what, answer.status, answer.body)
		}
		return answer.json(t)
	}
	vault, _ := made("create the vault", c.call(http.MethodPost, "/v1/vaults", apiKey(v.key), map[string]any{"display_name": "the developer's own keys"}))["id"].(string)
	credentials := map[string]string{}
	for _, provider := range stormProviders {
		credentials[provider.id], _ = made("store the developer's own key of "+provider.id, c.call(http.MethodPost, "/v1/vaults/"+vault+"/credentials", apiKey(v.key), map[string]any{
			"auth": map[string]any{"type": "provider_api_key", "provider_id": provider.id, "access_mode": "user_api_key", "token": provider.key()},
		}))["id"].(string)
	}
	for index, shape := range shapes {
		session := &stormSession{marker: fmt.Sprintf("storm-session-%d", index+1), tools: shape.tools, leads: shape.leads, ephemeral: shape.ephemeral, silent: shape.silent, provider: shape.provider,
			reviewed: shape.reviewed, denied: shape.denied, asksBeforeAnEdit: shape.asksBeforeAnEdit, refused: map[string]bool{}, messagedAfter: map[string]bool{}}
		agent := map[string]any{"name": session.marker, "model": shape.provider.model, "tools": []any{shape.toolset}}
		if session.leads {
			agent["multiagent"] = subAgents("enabled")
		}
		computer := map[string]any{}
		if !session.ephemeral {
			session.machine = laptop
			computer = map[string]any{"instance_id": laptop.instance, "working_directory": "/home/dev/" + session.marker}
		}
		created := made("create the Session of "+session.marker, c.call(http.MethodPost, "/v1/sessions", apiKey(v.key), map[string]any{
			"agent": c.createAgentAs(v.key, agent), "vault_ids": []any{vault}, "providers": map[string]any{shape.provider.id: map[string]any{"credential_id": credentials[shape.provider.id]}},
			"computers": []any{computer},
		}))
		session.id, _ = created["id"].(string)
		held, _ := created["computers"].([]any)
		if len(held) != 1 {
			t.Fatalf("the Session of %s holds the computers %v; want one", session.marker, created["computers"])
		}
		session.computer, _ = held[0].(map[string]any)["id"].(string)
		reviews.streams[session.id] = []*followedEvents{c.followFeed(v.key, session.id)}
		s.sessions = append(s.sessions, session)
	}
	s.beside = s.besideTheStorm()
	told := map[string]any{"seed": strconv.FormatUint(seed, 10), "max_tool_rounds": stormRounds, "rate_limit_percent": 6, "cut_percent": 6, "usage": map[string]any{"input_tokens": 1200, "output_tokens": 34},
		"reviewer": map[string]any{"credential": openaiPlatformKey, "held_percent": stormHeldPercent}}
	var sessions []any
	for _, session := range s.sessions {
		told := map[string]any{"marker": session.marker, "tools": session.tools, "credential": session.provider.key(), "model": session.provider.named, "url": session.provider.url, "sub_agents": session.leads,
			"reviewed": session.reviewed, "denied": session.denied, "edits_first": session.reviewed && session.asksBeforeAnEdit}
		if session.reviewed && (session.leads || session.asksBeforeAnEdit) {
			told["held_percent"] = stormHeldLonger
		}
		if session.reviewed && session.leads {
			told["holds_reviews_of"] = besideAFinalAnswer
		}
		sessions = append(sessions, told)
	}
	told["sessions"] = sessions
	if status, body := v.provider.control(http.MethodPost, "/model", told, nil); status != http.StatusOK {
		t.Fatalf("tell the fake provider its model: %d %s", status, body)
	}

	plan := []string{}
	for action, count := range map[string]int{"message": 30, "message to a lead": 14, "machine": 40, "end": 10, "answer": 26, "interrupt": 8, "interrupt and message": 5, "two interrupts": 4,
		"kill": 2, "stop": 1, "resume": 2, "refused": 5, "ephemeral": 12,
		"kill the gateway": 1, "stop the gateway": 1, "kill the entry": 1, "stop the entry": 1, "kill the Agent Controller": 1, "stop the Agent Controller": 1,
		"kill the script host": 1, "stop the script host": 1, "rotate beside the storm": 1, "renew beside the storm": 1, "cool beside the storm": 1,
		"message to a reviewed": 26, "release": 30, "policy": 4, "answer beside a review": 10, "interrupt beside a review": 6, "withdraw beside a review": 5,
		"message beside a review": 6, "resume beside a review": 3, "mail beside a review": 10, "final answer beside a review": 1, "kill beside a review": 1, "stop beside a review": 1} {
		for range count {
			plan = append(plan, action)
		}
	}
	slices.Sort(plan)
	s.random.Shuffle(len(plan), func(i, j int) { plan[i], plan[j] = plan[j], plan[i] })
	s.targets = c.targetedLosses(v.controller, book, func(id string) bool { return s.sessionWith(id) != nil })
	switch seed {
	case stormSeeds[0]:
		s.losesTheRuntimeAtPromptStorageAndChildCreation(syscall.SIGKILL)
	case stormSeeds[1]:
		s.losesTheRuntimeAtPromptStorageAndChildCreation(syscall.SIGTERM)
	}
	for _, session := range s.sessions {
		if !session.silent {
			s.sends(session, 0)
		}
	}
	for _, action := range plan {
		s.acts(action)
		s.watchesTheSubAgents()
		s.pauses()
		c.followsTheInterruptCrossings()
	}

	s.note("quiet", "the storm ends; what waits is answered, the machines asked for connect and what runs is ended")
	settles := func() (bool, string) {
		for _, session := range s.sessions {
			events := s.eventsSoFar(session)
			for _, wait := range s.waitingIn(session, events) {
				s.answers(session, wait, "allow", nil, 1)
			}
			s.messagesWhatRanOutOfRetries(session, events)
		}
		s.theEphemeralMachinesWork()
		s.theMachinesWork(true)
		s.releases(100)
		s.watchesTheSubAgents()
		s.strikes()
		c.followsTheInterruptCrossings()
		return s.rests()
	}
	quiet := time.Now()
	s.until("every Session of the storm rests with nothing left", 3*time.Minute, settles)
	rested := time.Since(quiet)
	for left := book.unstruck(); len(left) != 0 && s.poked < stormPokes && time.Since(quiet)-rested < stormPokeTime; left = book.unstruck() {
		s.pokes()
		s.until(fmt.Sprintf("every Session of the storm rests with nothing left after poke %d for the losses held at %s", s.poked, strings.Join(left, ", ")), 3*time.Minute, settles)
	}
	s.note("rest", "the storm rested %s after it went quiet, then %d pokes for the losses held at a call took %s", rested.Round(time.Second), s.poked, (time.Since(quiet) - rested).Round(time.Second))
	s.targets.disarmsBut(nil)
	c.followsTheInterruptCrossings()
	outcome.reviews = s.verifiesTheReviews()
	s.verifies()
	outcome.feeds = s.feeds
	outcome.judged = true
}

const stormOutOfRetries = "turns out of retries at the loss of a Runtime"

type outOfRetries struct {
	session, thread          string
	turns, spanned, provided int
	workedAfter              bool
	interrupted              []time.Time
	shown                    []string
}

var stillOpen = time.Date(9999, time.January, 1, 0, 0, 0, 0, time.UTC)

func turnsAnInterruptEnded(events []map[string]any, status string, interrupts []time.Time) []time.Time {
	var ended []time.Time
	var began time.Time
	failed, open := false, false
	within := func(end time.Time) bool {
		return slices.ContainsFunc(interrupts, func(at time.Time) bool { return at.After(began) && !at.After(end) })
	}
	for _, event := range events {
		switch event["type"] {
		case "session.error":
			failed = true
		case status + "idle":
			stamp, _ := event["processed_at"].(string)
			at, _ := time.Parse(time.RFC3339Nano, stamp)
			reason, _ := event["stop_reason"].(map[string]any)
			if !failed && reason["type"] == "end_turn" && within(at) {
				ended = append(ended, at)
			}
			began, failed, open = at, false, false
			continue
		case "user.interrupt":
			continue
		}
		open = true
	}
	if open && !failed && within(stillOpen) {
		ended = append(ended, stillOpen)
	}
	return ended
}

const (
	statusOfASession = "session.status_"
	statusOfAThread  = "session.thread_status_"
)

func turnsOutOfRetries(events []map[string]any, status string, inALoss func(failed []string) bool) (turns, spanned, provided int, workedAfter bool, problems []string) {
	rescheduled, afterAFailedRequest, owesItsIdle, answered, ofTheLoss, byTheProvider := 0, false, false, false, false, false
	var failedOfTheReply []string
	workedAfter = true
	for _, event := range events {
		kind, _ := event["type"].(string)
		failed := kind == "span.model_request_end" && event["is_error"] == true
		switch kind {
		case "span.model_request_end":
			answered = answered || !failed
			if started, _ := event["model_request_start_id"].(string); failed {
				failedOfTheReply = append(failedOfTheReply, started)
			} else {
				rescheduled, failedOfTheReply = 0, nil
			}
		case status + "rescheduled":
			if rescheduled++; rescheduled == stormReschedules+1 {
				problems = append(problems, fmt.Sprintf("shows more than %d rescheduled attempts for one reply", stormReschedules))
			}
		case "session.error":
			failure, _ := event["error"].(map[string]any)
			retry, _ := failure["retry_status"].(map[string]any)
			said := fmt.Sprintf("%v: %v (%v)", failure["type"], failure["message"], retry["type"])
			ofTheLoss = retry["type"] == "exhausted" && afterAFailedRequest && inALoss != nil && inALoss(failedOfTheReply)
			byTheProvider = retry["type"] == "exhausted" && failure["type"] == "model_request_failed_error" && !ofTheLoss
			switch {
			case said != "unknown_error: internal error (exhausted)" && !ofTheLoss && !byTheProvider:
				problems = append(problems, "shows the error "+said+", which is not that of a turn out of retries")
			case !afterAFailedRequest:
				problems = append(problems, "shows a turn out of retries with no failed request right before its error")
			case rescheduled != stormReschedules:
				problems = append(problems, fmt.Sprintf("shows a turn out of retries after %d rescheduled attempts; want %d", rescheduled, stormReschedules))
			case owesItsIdle:
				problems = append(problems, "shows two errors of a turn out of retries with no rest between them")
			}
			owesItsIdle = true
		case status + "idle":
			reason, _ := event["stop_reason"].(map[string]any)
			outOf := reason["type"] == "retries_exhausted"
			switch {
			case owesItsIdle && outOf && ofTheLoss:
				spanned, workedAfter, answered = spanned+1, false, false
			case owesItsIdle && outOf && byTheProvider:
				provided, workedAfter, answered = provided+1, false, false
			case owesItsIdle && outOf:
				turns, workedAfter, answered = turns+1, false, false
			case owesItsIdle != outOf:
				problems = append(problems, fmt.Sprintf("rests as %v after an error: %t; want the rest of a turn out of retries right after its error and nowhere else", reason["type"], owesItsIdle))
			case reason["type"] == "end_turn" && answered:
				workedAfter = true
			}
			if outOf || reason["type"] == "end_turn" {
				rescheduled, failedOfTheReply = 0, nil
			}
			owesItsIdle = false
		}
		rest, _ := event["stop_reason"].(map[string]any)
		waitsForAnAnswer := kind == status+"running" || kind == status+"idle" && rest["type"] == "requires_action"
		if kind != "agent.tool_result" && !strings.HasPrefix(kind, "user.") && !waitsForAnAnswer {
			afterAFailedRequest = failed
		}
	}
	if owesItsIdle {
		problems = append(problems, "shows the error of a turn out of retries and no rest after it")
	}
	return turns, spanned, provided, workedAfter, problems
}

func errorsOfTheSessionItself(feed, ofTheMain []map[string]any) []string {
	main := map[any]bool{}
	for _, event := range ofTheMain {
		main[event["id"]] = true
	}
	var problems []string
	for _, event := range feed {
		if _, ofAChild := event["session_thread_id"].(string); event["type"] != "session.error" || ofAChild || main[event["id"]] {
			continue
		}
		failure, _ := event["error"].(map[string]any)
		retry, _ := failure["retry_status"].(map[string]any)
		problems = append(problems, fmt.Sprintf("shows the error %v: %v (%v) of no thread, which is not that of a turn out of retries", failure["type"], failure["message"], retry["type"]))
	}
	return problems
}

func turnsTheProviderEndedBeyondItsFailures(provided map[string]int, arrivals []providerArrival) []string {
	failed := map[string]int{}
	for _, arrival := range arrivals {
		if arrival.Role != "reviewer" && (arrival.Decision == "rate limit" || strings.HasPrefix(arrival.Decision, "cut")) {
			failed[arrival.Session]++
		}
	}
	var problems []string
	for marker, turns := range provided {
		if turns > failed[marker] {
			problems = append(problems, fmt.Sprintf("%s ran out of retries %d times at a failure of its provider, which failed %d of its requests", marker, turns, failed[marker]))
		}
	}
	slices.Sort(problems)
	return problems
}

func notesInAStorm(r reconciliation) []string {
	notes, requests := 0, 0
	for _, request := range r.asked {
		if request.notes > 0 {
			notes, requests = notes+request.notes, requests+1
		}
	}
	if notes == 0 {
		return nil
	}
	return []string{fmt.Sprintf("the stored facts call for %d media notes in %d model requests, and the storm's media stay within their lifetime, the models' media types and every limit of the Gateway", notes, requests)}
}

func lossesNoTurnAccountsFor(ranOut []outOfRetries, records []map[string]any) []string {
	type thread struct{ session, thread string }
	left, spanned := map[thread]int{}, map[thread]int{}
	interrupted := map[thread][]time.Time{}
	shown := map[thread][]string{}
	for _, out := range ranOut {
		left[thread{out.session, out.thread}] += out.turns
		spanned[thread{out.session, out.thread}] += out.spanned
		interrupted[thread{out.session, out.thread}] = append(interrupted[thread{out.session, out.thread}], out.interrupted...)
		shown[thread{out.session, out.thread}] = out.shown
	}
	var problems []string
	for _, record := range records {
		if record["event.original"] == "session.internal_error" {
			problems = append(problems, fmt.Sprintf("Agent Controller held back %v internal errors %v between %v and %v, so no turn can be held to them", record["suppressed.count"], record["error.code"], record["first_seen"], record["last_seen"]))
			continue
		}
		if record["msg"] != "session.internal_error" {
			continue
		}
		session, _ := record["session.id"].(string)
		of, _ := record["thread.id"].(string)
		lost := thread{session, of}
		stamp, _ := record["time"].(string)
		at, _ := time.Parse(time.RFC3339Nano, stamp)
		ended := slices.IndexFunc(interrupted[lost], func(end time.Time) bool { return !end.Before(at) })
		switch {
		case record["error.code"] == "runtime_lost" && left[lost] > 0:
			left[lost]--
		case record["error.code"] == "runtime_lost" && ended >= 0:
			interrupted[lost] = slices.Delete(interrupted[lost], ended, ended+1)
		case record["error.code"] == "runtime_lost" && spanned[lost] > 0:
			spanned[lost]--
		default:
			problems = append(problems, fmt.Sprintf("Agent Controller recorded the internal error %v for the thread %s of %s, and no turn out of retries of that thread nor a turn an interrupt ended before it showed an error accounts for it; the thread shows:\n\t%s", record["error.code"], of, session, strings.Join(shown[lost], "\n\t")))
		}
	}
	for of, turns := range left {
		if turns != 0 {
			problems = append(problems, fmt.Sprintf("%d turns of the thread %s of %s ran out of retries and Agent Controller recorded no lost Runtime for them", turns, of.thread, of.session))
		}
	}
	slices.Sort(problems)
	return problems
}

func (s *storm) messagesWhatRanOutOfRetries(session *stormSession, events []map[string]any) {
	s.t.Helper()
	var last map[string]any
	for _, event := range events {
		if kind, _ := event["type"].(string); strings.HasPrefix(kind, statusOfASession) {
			last = event
		}
	}
	reason, _ := last["stop_reason"].(map[string]any)
	id, _ := last["id"].(string)
	_, _, _, workedAfter, _ := turnsOutOfRetries(events, statusOfASession, nil)
	if !workedAfter && last["type"] == "session.status_idle" && reason["type"] != "requires_action" && !session.messagedAfter[id] && s.sends(session, 0) {
		session.messagedAfter[id] = true
		s.note("message", "%s ran out of retries and is sent a message, which a turn that works must end", session.marker)
	}
}

func (s *storm) pairsEveryCallWithOneResult(whose string, events []map[string]any) {
	s.t.Helper()
	uses, results := map[string]int{}, map[string]int{}
	for _, event := range events {
		switch event["type"] {
		case "agent.tool_use":
			if _, ofAChild := event["session_thread_id"].(string); ofAChild && !strings.Contains(whose, "sub-agent") {
				continue
			}
			id, _ := event["id"].(string)
			uses[id]++
		case "agent.tool_result":
			id, _ := event["tool_use_id"].(string)
			results[id]++
			if uses[id] != 1 {
				s.t.Errorf("%s shows a result of the call %s, which it showed %d times before it", whose, id, uses[id])
			}
		}
	}
	for id := range uses {
		if results[id] != 1 {
			s.t.Errorf("%s shows %d results of its call %s; want one", whose, results[id], id)
		}
	}
}

func (s *storm) judgesTheErrorsOf(whose, session, thread string, events []map[string]any, status string) outOfRetries {
	s.t.Helper()
	ran := map[string][2]time.Time{}
	failed, err := s.c.admin.Query(`SELECT start_event_id, started_at, ended_at FROM session_model_requests
		WHERE session_id = $1 AND session_thread_id = $2 AND state = 'failed'`, session, thread)
	if err != nil {
		s.t.Fatal(err)
	}
	for failed.Next() {
		var started string
		var span [2]time.Time
		if err := failed.Scan(&started, &span[0], &span[1]); err != nil {
			s.t.Fatal(err)
		}
		ran[started] = span
	}
	if err := errors.Join(failed.Err(), failed.Close()); err != nil {
		s.t.Fatal(err)
	}
	metALoss := func(requests []string) bool {
		var first, last time.Time
		for _, started := range requests {
			span, found := ran[started]
			if !found {
				continue
			}
			if first.IsZero() || span[0].Before(first) {
				first = span[0]
			}
			if span[1].After(last) {
				last = span[1]
			}
		}
		return !first.IsZero() && slices.ContainsFunc(s.losses, func(loss runtimeSignal) bool {
			return !first.After(loss.before) && !last.Before(loss.after)
		})
	}
	turns, inALoss, provided, workedAfter, problems := turnsOutOfRetries(events, status, metALoss)
	rows, err := s.c.admin.Query(`SELECT committed_at FROM session_runtime_inbox
		WHERE session_id = $1 AND session_thread_id = $2 AND input_kind = 'interrupt_control' AND status = 'committed'`, session, thread)
	if err != nil {
		s.t.Fatal(err)
	}
	var interrupts []time.Time
	for rows.Next() {
		var at time.Time
		if err := rows.Scan(&at); err != nil {
			s.t.Fatal(err)
		}
		interrupts = append(interrupts, at)
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		s.t.Fatal(err)
	}
	for _, problem := range problems {
		s.t.Errorf("%s %s", whose, problem)
	}
	if status == statusOfASession && !workedAfter {
		s.t.Errorf("%s ran out of retries %d times and ended no turn after the last of them with a request that its model answered", whose, turns)
	}
	if len(problems) != 0 || turns != 0 {
		s.t.Logf("what %s (the thread %s of %s) shows, with %d turns out of retries:\n\t%s", whose, thread, session, turns, strings.Join(timeless(transcript(events)), "\n\t"))
	}
	return outOfRetries{
		session: session, thread: thread, turns: turns, spanned: inALoss, provided: provided, workedAfter: workedAfter,
		interrupted: turnsAnInterruptEnded(events, status, interrupts), shown: timeless(transcript(events)),
	}
}

func (s *storm) verifies() {
	s.t.Helper()
	t, c, v := s.t, s.c, s.v
	state, err := v.provider.state()
	if err != nil {
		t.Fatal(err)
	}
	if len(state.Violations) != 0 {
		t.Errorf("the fake provider recorded %q", state.Violations)
	}
	decisions := map[string]int{}
	for _, arrival := range state.Arrivals {
		if arrival.Role == "reviewer" {
			decisions["reviews"]++
			continue
		}
		if strings.HasPrefix(arrival.Expectation, "beside the storm ") {
			decisions["beside the storm"]++
			continue
		}
		for _, session := range s.sessions {
			if session.marker == arrival.Session && arrival.Decision != "" {
				s.reached["requests of "+session.provider.id+" the model answered"]++
			}
		}
		kind := "calls"
		switch {
		case arrival.Decision == "finish object" || arrival.Decision == "rate limit":
			kind = arrival.Decision
		case strings.HasPrefix(arrival.Decision, "finish"):
			kind = "finish"
		case strings.HasPrefix(arrival.Decision, "cut"):
			kind = "cut"
		}
		decisions[kind]++
	}
	s.reached["requests the model answered with calls"] = decisions["calls"]
	s.reached["turns the model finished"] = decisions["finish"]
	children := 0
	var ranOut []outOfRetries
	provided := map[string]int{}
	for _, session := range s.sessions {
		events := c.sessionEvents(v.key, session.id)
		s.pairsEveryCallWithOneResult(session.marker, events)
		messages := 0
		for _, event := range events {
			switch event["type"] {
			case "agent.tool_use":
				name, _ := event["name"].(string)
				if _, ofAChild := event["session_thread_id"].(string); !ofAChild && slices.Contains(stormSubAgentTools, name) {
					s.reached["calls of "+name]++
				}
			case "user.message":
				messages++
			}
		}
		ofTheMain := c.mainThreadEvents(v.key, session.id)
		judged := s.judgesTheErrorsOf(session.marker, session.id, c.mainThread(session.id), ofTheMain, statusOfASession)
		ranOut, provided[session.marker] = append(ranOut, judged), provided[session.marker]+judged.provided
		for _, problem := range errorsOfTheSessionItself(events, ofTheMain) {
			t.Errorf("%s %s", session.marker, problem)
		}
		if session.sent > 0 && s.everyMessageWasCancelled(session) {
			s.hits["Sessions whose every message an interrupt cancelled"]++
		}
		if session.leads {
			main := c.mainThread(session.id)
			for _, thread := range c.threads(v.key, session.id) {
				if id, _ := thread["id"].(string); id != main {
					children++
					whose, ofTheChild := fmt.Sprintf("the sub-agent %v of %s", thread["task_name"], session.marker), c.threadEvents(v.key, session.id, id)
					s.pairsEveryCallWithOneResult(whose, ofTheChild)
					judged := s.judgesTheErrorsOf(whose, session.id, id, ofTheChild, statusOfAThread)
					ranOut, provided[session.marker] = append(ranOut, judged), provided[session.marker]+judged.provided
				}
			}
		}
		if messages != session.sent {
			t.Errorf("%s shows %d of the %d messages it was sent", session.marker, messages, session.sent)
		}
		if shown, _ := c.sessionShows(v.key, session.id); shown != "idle" {
			t.Errorf("%s shows status %q; want idle", session.marker, shown)
		}
		s.reached["reads of a Session from what is stored"] += len(v.loadsOf(session.id))
	}
	c.awaitNoThreadInMemory()
	feeds := make([]watchedFeed, 0, len(s.sessions))
	for _, session := range s.sessions {
		feeds = append(feeds, watchedFeed{id: session.id, marker: session.marker, streams: s.reviews.streams[session.id]})
	}
	s.feeds = c.reconciles(v.key, feeds, v.gateway, state.Arrivals, s.ranFor)
	for _, problem := range slices.Concat(judgeTheFeeds(s.feeds), notesInAStorm(s.feeds)) {
		t.Errorf("%s", problem)
	}
	for _, problem := range lossesNoTurnAccountsFor(ranOut, c.logRecords("agent-controller")) {
		t.Errorf("%s", problem)
	}
	for _, problem := range turnsTheProviderEndedBeyondItsFailures(provided, state.Arrivals) {
		t.Errorf("%s", problem)
	}
	for _, out := range ranOut {
		s.reached[stormOutOfRetries] += out.turns
	}
	if s.failing != 0 && s.reached["ephemeral machines failed"] == 0 {
		t.Errorf("the storm failed %d claimed machines and the Engine took the failure of none", s.failing)
	}
	for _, problem := range s.broken {
		t.Errorf("the storm broke a rule: %s", problem)
	}
	count := func(of map[string]int) []string {
		kinds := make([]string, 0, len(of))
		for kind, count := range of {
			kinds = append(kinds, fmt.Sprintf("%s=%d", kind, count))
		}
		slices.Sort(kinds)
		return kinds
	}
	t.Logf("seed %d: %d requests to the model %v; %d sub-agents; %d machines; steps %v; reached %v",
		s.seed, len(state.Arrivals), decisions, children, len(s.machines), count(s.hits), count(s.reached))
	for _, session := range s.sessions {
		var decided []string
		for _, arrival := range state.Arrivals {
			if arrival.Session == session.marker {
				decided = append(decided, fmt.Sprintf("%d %s: %s", arrival.Sequence, arrival.Thread, arrival.Decision))
			}
		}
		t.Logf("what the model decided for %s, by the order in which its requests arrived:\n\t%s", session.marker, strings.Join(decided, "\n\t"))
	}
}

func TestTheStormTakesATurnOutOfRetriesOnlyAfterThreeRescheduledAttemptsWithOneLostRuntimeRecordedForItsThreadAndATurnThatWorksAfterIt(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	session := c.createSession(v.key, v.agent)
	for _, id := range []string{"down once", "down twice", "down a third time"} {
		v.provider.expect(providerExpectation{ID: id, Contains: "the lost message", Answer: providerAnswer{Kind: "error", Status: 500, Message: "the provider broke"}})
	}
	v.provider.holds("the last retry", "the lost message", "a reply nobody reads")
	c.sendMessage(v.key, session, "the lost message")
	v.provider.reached("the last retry", "arrived", 60*time.Second)
	v.killRuntime()
	v.startRuntime()
	shown := []string{"session.thread_created", "user.message the lost message", "session.status_running"}
	for range stormReschedules {
		shown = append(append(shown, failedRequest()...), "session.status_rescheduled")
	}
	shown = append(append(shown, failedRequest()...), "session.error unknown_error: internal error", "session.status_idle retries_exhausted")
	c.awaitTranscript(v.key, session, 60*time.Second, shown...)

	thread := c.mainThread(session)
	events := c.sessionEvents(v.key, session)
	var records []map[string]any
	for _, record := range c.logRecords("agent-controller") {
		if record["msg"] == "session.internal_error" {
			records = append(records, record)
		}
	}
	if len(records) != 1 || records[0]["error.code"] != "runtime_lost" || records[0]["session.id"] != session || records[0]["thread.id"] != thread {
		t.Fatalf("Agent Controller recorded the internal errors %v; want one lost Runtime of the thread %s of %s", records, thread, session)
	}
	copied := func(of []map[string]any) []map[string]any {
		data, err := json.Marshal(of)
		if err != nil {
			t.Fatal(err)
		}
		var again []map[string]any
		if err := json.Unmarshal(data, &again); err != nil {
			t.Fatal(err)
		}
		return again
	}
	at := func(of []map[string]any, kind string, nth int) int {
		for i, event := range of {
			if event["type"] == kind {
				if nth == 0 {
					return i
				}
				nth--
			}
		}
		t.Fatalf("the Session shows no %s where the test needs one: %q", kind, transcript(of))
		return 0
	}
	judged := func(of []map[string]any, logged []map[string]any, interrupts ...time.Time) (int, bool, []string) {
		turns, _, _, workedAfter, problems := turnsOutOfRetries(of, statusOfASession, nil)
		ended := turnsAnInterruptEnded(of, statusOfASession, interrupts)
		return turns, workedAfter, append(problems, lossesNoTurnAccountsFor([]outOfRetries{{session: session, thread: thread, turns: turns, interrupted: ended}}, logged)...)
	}
	if turns, workedAfter, problems := judged(events, records); turns != 1 || workedAfter || len(problems) != 0 {
		t.Fatalf("the turn that ran out of retries is judged as %d turns out of retries, worked after: %t, with the problems %q; want one such turn, no turn that worked after it and no problem", turns, workedAfter, problems)
	}
	ofTheMain := c.mainThreadEvents(v.key, session)
	ofItsOwn := slices.Insert(copied(events), at(events, "session.status_idle", 0)+1, map[string]any{"id": "sevt_of_the_session", "type": "session.error",
		"error": map[string]any{"type": "computer_preparation_error", "message": "the machine could not be prepared", "retry_status": map[string]any{"type": "retrying"}}})
	if asItIs, withItsOwn := errorsOfTheSessionItself(events, ofTheMain), errorsOfTheSessionItself(ofItsOwn, ofTheMain); len(asItIs) != 0 || len(withItsOwn) != 1 ||
		!strings.Contains(withItsOwn[0], "computer_preparation_error: the machine could not be prepared (retrying) of no thread") {
		t.Errorf("the storm's judge of what the Session shows of its own reported %q on the Session with the error of its main thread and %q with an error of no thread added; want none and one that names that error", asItIs, withItsOwn)
	}

	shows := []struct {
		what    string
		doctor  func(of []map[string]any) []map[string]any
		problem string
	}{
		{"an error of another kind", func(of []map[string]any) []map[string]any {
			of[at(of, "session.error", 0)]["error"].(map[string]any)["type"] = "model_overloaded_error"
			return of
		}, "shows the error model_overloaded_error: internal error (exhausted), which is not that of a turn out of retries"},
		{"an error with other words", func(of []map[string]any) []map[string]any {
			of[at(of, "session.error", 0)]["error"].(map[string]any)["message"] = "the provider broke"
			return of
		}, "shows the error unknown_error: the provider broke (exhausted), which is not that of a turn out of retries"},
		{"an error that is not one of retries spent", func(of []map[string]any) []map[string]any {
			of[at(of, "session.error", 0)]["error"].(map[string]any)["retry_status"] = map[string]any{"type": "terminal"}
			return of
		}, "shows the error unknown_error: internal error (terminal), which is not that of a turn out of retries"},
		{"two rescheduled attempts", func(of []map[string]any) []map[string]any {
			return slices.Delete(of, at(of, "session.status_rescheduled", 1), at(of, "session.status_rescheduled", 1)+1)
		}, "shows a turn out of retries after 2 rescheduled attempts; want 3"},
		{"four rescheduled attempts", func(of []map[string]any) []map[string]any {
			return slices.Insert(of, at(of, "session.status_rescheduled", 1), of[at(of, "session.status_rescheduled", 1)])
		}, "shows a turn out of retries after 4 rescheduled attempts; want 3"},
		{"no failed request before the error", func(of []map[string]any) []map[string]any {
			return slices.Delete(of, at(of, "session.error", 0)-1, at(of, "session.error", 0))
		}, "shows a turn out of retries with no failed request right before its error"},
		{"a turn that ends as any other after the error", func(of []map[string]any) []map[string]any {
			of[at(of, "session.status_idle", 0)]["stop_reason"] = map[string]any{"type": "end_turn"}
			return of
		}, "rests as end_turn after an error: true"},
		{"no rest after the error", func(of []map[string]any) []map[string]any {
			return slices.Delete(of, at(of, "session.status_idle", 0), at(of, "session.status_idle", 0)+1)
		}, "shows the error of a turn out of retries and no rest after it"},
		{"a rest out of retries with no error", func(of []map[string]any) []map[string]any {
			return slices.Delete(of, at(of, "session.error", 0), at(of, "session.error", 0)+1)
		}, "rests as retries_exhausted after an error: false"},
	}
	for _, doctored := range shows {
		_, _, problems := judged(doctored.doctor(copied(events)), records)
		if !slices.ContainsFunc(problems, func(problem string) bool { return strings.Contains(problem, doctored.problem) }) {
			t.Errorf("with %s the storm's judge reported %q; want a problem that holds %q", doctored.what, problems, doctored.problem)
		}
	}
	last, _ := events[at(events, "session.error", 0)-1]["model_request_start_id"].(string)
	first, _ := events[at(events, "span.model_request_end", 0)]["model_request_start_id"].(string)
	meets := func(request string) func([]string) bool {
		return func(failed []string) bool { return slices.Contains(failed, request) }
	}
	for _, doctored := range shows[:2] {
		if turns, _, _, _, problems := turnsOutOfRetries(doctored.doctor(copied(events)), statusOfASession, meets(last)); turns != 0 || len(problems) != 0 {
			t.Errorf("with %s in a run that a lost gateway or Agent Controller spans the storm's judge counted %d turns out of retries at the loss of a Runtime and reported %q; want none and no problem", doctored.what, turns, problems)
		}
	}
	if turns, _, _, _, problems := turnsOutOfRetries(copied(events), statusOfASession, meets(last)); turns != 0 || len(problems) != 0 {
		t.Errorf("with the turn out of retries in a run that a lost gateway or Agent Controller spans the storm's judge counted %d turns out of retries at the loss of a Runtime and reported %q; want none and no problem", turns, problems)
	}
	if turns, _, _, _, problems := turnsOutOfRetries(copied(events), statusOfASession, meets("sevt_of_another_turn")); turns != 1 || len(problems) != 0 {
		t.Errorf("with a loss that spans the failed requests of another turn than the one out of retries the storm's judge counted %d turns out of retries at the loss of a Runtime and reported %q; want one and no problem", turns, problems)
	}
	resting := slices.Insert(copied(events), at(events, "session.status_rescheduled", 0)+1,
		map[string]any{"type": "session.status_idle", "stop_reason": map[string]any{"type": "requires_action"}}, map[string]any{"type": "user.tool_confirmation"}, map[string]any{"type": "session.status_running"})
	if turns, _, _, _, problems := turnsOutOfRetries(resting, statusOfASession, meets(first)); turns != 0 || len(problems) != 0 {
		t.Errorf("with the turn out of retries resting for an answer after its first failed request, which a lost gateway or Agent Controller spans, the storm's judge counted %d turns out of retries at the loss of a Runtime and reported %q; want none and no problem", turns, problems)
	}
	closing := slices.Insert(copied(events), at(events, "session.error", 0), map[string]any{"type": "user.message"}, map[string]any{"type": "agent.tool_result", "is_error": true})
	if turns, _, _, _, problems := turnsOutOfRetries(closing, statusOfASession, nil); turns != 1 || len(problems) != 0 {
		t.Errorf("with a developer's message and the result of a call the failed request left open between that request and the error the storm's judge counted %d turns out of retries and reported %q; want one and no problem", turns, problems)
	}
	answeredLate := slices.Insert(copied(events), at(events, "session.error", 0),
		map[string]any{"type": "session.status_idle", "stop_reason": map[string]any{"type": "requires_action"}}, map[string]any{"type": "user.tool_confirmation"},
		map[string]any{"type": "session.status_running"}, map[string]any{"type": "agent.tool_result"})
	if turns, _, _, _, problems := turnsOutOfRetries(answeredLate, statusOfASession, nil); turns != 1 || len(problems) != 0 {
		t.Errorf("with a rest for the developer's answer to a call the failed request declared between that request and the error the storm's judge counted %d turns out of retries and reported %q; want one and no problem", turns, problems)
	}
	byTheProvider := copied(events)
	byTheProvider[at(byTheProvider, "session.error", 0)]["error"] = map[string]any{"type": "model_request_failed_error", "message": "Provider stream failed.", "retry_status": map[string]any{"type": "exhausted"}}
	if turns, _, provided, _, problems := turnsOutOfRetries(byTheProvider, statusOfASession, nil); turns != 0 || provided != 1 || len(problems) != 0 {
		t.Errorf("with the last attempt of the turn out of retries failed by its provider the storm's judge counted %d turns out of retries at the loss of a Runtime and %d at a failure of the provider and reported %q; want none, one and no problem", turns, provided, problems)
	}
	failures := []providerArrival{{Session: "a", Decision: "cut after 2 of edit"}, {Session: "a", Decision: "finish"}, {Session: "b", Decision: "rate limit"}, {Session: "c", Role: "reviewer", Decision: "cut after 1 of a review"}}
	for _, ended := range []struct {
		provided map[string]int
		problems int
	}{{map[string]int{"a": 1, "b": 1}, 0}, {map[string]int{"a": 2}, 1}, {map[string]int{"c": 1}, 1}, {map[string]int{"d": 1, "b": 2}, 2}} {
		if problems := turnsTheProviderEndedBeyondItsFailures(ended.provided, failures); len(problems) != ended.problems {
			t.Errorf("with %v turns out of retries at a failure of the provider and the arrivals %v the storm's judge reported %q; want %d problems", ended.provided, failures, problems, ended.problems)
		}
	}
	answeredBetween := slices.Insert(copied(events), at(events, "session.error", 0), map[string]any{"type": "span.model_request_end", "is_error": false}, map[string]any{"type": "agent.tool_result"})
	if _, _, _, _, problems := turnsOutOfRetries(answeredBetween, statusOfASession, nil); !slices.ContainsFunc(problems, func(problem string) bool {
		return strings.Contains(problem, "shows a turn out of retries with no failed request right before its error")
	}) {
		t.Errorf("with an answered request and its call's result between the failed request and the error the storm's judge reported %q; want that no failed request stands right before the error", problems)
	}
	recovered := []map[string]any{{"type": "span.model_request_start"}, {"type": "span.model_request_end", "is_error": true}, {"type": "session.status_rescheduled"},
		{"type": "span.model_request_start"}, {"type": "span.model_request_end", "is_error": false}, {"type": "agent.tool_result"}}
	afterAnother := slices.Insert(copied(events), at(events, "span.model_request_start", 0), recovered...)
	if turns, _, _, _, problems := turnsOutOfRetries(afterAnother, statusOfASession, nil); turns != 1 || len(problems) != 0 {
		t.Errorf("with a reply that arrived after one rescheduled attempt before the one out of retries the storm's judge counted %d turns out of retries and reported %q; want one and no problem", turns, problems)
	}
	if turns, _, _, _, problems := turnsOutOfRetries(afterAnother, statusOfASession, meets(first)); turns != 0 || len(problems) != 0 {
		t.Errorf("with a loss that spans the failed requests of the reply out of retries, which follows another, the storm's judge counted %d turns out of retries at the loss of a Runtime and reported %q; want none and no problem", turns, problems)
	}
	oneTooMany := slices.Concat(slices.Repeat(recovered[:3], stormReschedules+1), recovered[3:5], []map[string]any{{"type": "session.status_idle", "stop_reason": map[string]any{"type": "end_turn"}}})
	if _, _, _, _, problems := turnsOutOfRetries(oneTooMany, statusOfASession, nil); !slices.Equal(problems, []string{"shows more than 3 rescheduled attempts for one reply"}) {
		t.Errorf("with a reply that arrived after four rescheduled attempts the storm's judge reported %q; want the one attempt too many", problems)
	}
	if _, _, _, _, problems := turnsOutOfRetries(slices.Concat(recovered, recovered, recovered, recovered), statusOfASession, nil); len(problems) != 0 {
		t.Errorf("with four replies that each arrived after one rescheduled attempt the storm's judge reported %q; want no problem", problems)
	}
	spannedTurn := func(logged []map[string]any) []string {
		turns, spanned, _, _, problems := turnsOutOfRetries(copied(events), statusOfASession, meets(last))
		return append(problems, lossesNoTurnAccountsFor([]outOfRetries{{session: session, thread: thread, turns: turns, spanned: spanned}}, logged)...)
	}
	if problems := spannedTurn(copied(records)); len(problems) != 0 {
		t.Errorf("with the turn out of retries in a run that a lost gateway or Agent Controller spans and its Runtime lost once more the storm's judge reported %q; want no problem", problems)
	}
	if problems := spannedTurn(nil); len(problems) != 0 {
		t.Errorf("with the turn out of retries in a run that a lost gateway or Agent Controller spans and no lost Runtime recorded the storm's judge reported %q; want no problem", problems)
	}
	if problems := spannedTurn(append(copied(records), records[0])); len(problems) != 1 || !strings.Contains(problems[0], "no turn out of retries of that thread nor a turn an interrupt ended before it showed an error accounts for it") {
		t.Errorf("with the turn out of retries in a run that a lost gateway or Agent Controller spans and two lost Runtimes recorded for it the storm's judge reported %q; want that no turn accounts for one of them", problems)
	}
	logs := []struct {
		what    string
		doctor  func(logged []map[string]any) []map[string]any
		problem string
	}{
		{"an internal error of another cause", func(logged []map[string]any) []map[string]any {
			logged[0]["error.code"] = "delivery_exhausted"
			return logged
		}, "recorded the internal error delivery_exhausted for the thread " + thread},
		{"a lost Runtime of another thread", func(logged []map[string]any) []map[string]any {
			logged[0]["thread.id"] = "thread_of_another"
			return logged
		}, "1 turns of the thread " + thread + " of " + session + " ran out of retries and Agent Controller recorded no lost Runtime for them"},
		{"a lost Runtime of another Session", func(logged []map[string]any) []map[string]any {
			logged[0]["session.id"] = "session_of_another"
			return logged
		}, "recorded the internal error runtime_lost for the thread " + thread + " of session_of_another"},
		{"no lost Runtime recorded", func(logged []map[string]any) []map[string]any {
			return nil
		}, "ran out of retries and Agent Controller recorded no lost Runtime for them"},
		{"two lost Runtimes recorded for the one turn", func(logged []map[string]any) []map[string]any {
			return append(logged, logged[0])
		}, "recorded the internal error runtime_lost for the thread " + thread + " of " + session + ", and no turn out of retries of that thread nor a turn an interrupt ended before it showed an error accounts for it"},
		{"a lost Runtime held back by the log's limiter", func(logged []map[string]any) []map[string]any {
			return append(logged, map[string]any{"msg": "diagnostic.suppressed", "event.original": "session.internal_error", "error.code": "runtime_lost", "suppressed.count": 1, "session.id": session, "thread.id": thread, "first_seen": logged[0]["time"], "last_seen": logged[0]["time"]})
		}, "Agent Controller held back 1 internal errors runtime_lost between"},
	}
	for _, doctored := range logs {
		_, _, problems := judged(copied(events), doctored.doctor(copied(records)))
		if !slices.ContainsFunc(problems, func(problem string) bool { return strings.Contains(problem, doctored.problem) }) {
			t.Errorf("with %s the storm's judge reported %q; want a problem that holds %q", doctored.what, problems, doctored.problem)
		}
	}
	if problems := lossesNoTurnAccountsFor(nil, records); len(problems) != 1 || !strings.Contains(problems[0], "no turn out of retries of that thread nor a turn an interrupt ended before it showed an error accounts for it") {
		t.Errorf("with a lost Runtime recorded and no turn out of retries shown the storm's judge reported %q; want that no turn accounts for the record", problems)
	}
	stamp, _ := records[0]["time"].(string)
	recorded, err := time.Parse(time.RFC3339Nano, stamp)
	if err != nil {
		t.Fatalf("the record of the lost Runtime holds no time: %v", err)
	}
	stopped := copied(events)
	stopped = slices.Delete(stopped, at(stopped, "session.error", 0), at(stopped, "session.error", 0)+1)
	rest := stopped[at(stopped, "session.status_idle", 0)]
	rest["stop_reason"] = map[string]any{"type": "end_turn"}
	rest["processed_at"] = recorded.Add(time.Second).Format(time.RFC3339Nano)
	interrupts := []struct {
		what    string
		at      []time.Time
		problem string
	}{
		{"an interrupt committed in the turn after the record", []time.Time{recorded.Add(time.Second / 2)}, ""},
		{"no interrupt of the thread", nil, "no turn out of retries of that thread nor a turn an interrupt ended before it showed an error accounts for it"},
		{"an interrupt committed after the turn rested", []time.Time{recorded.Add(2 * time.Second)}, "no turn out of retries of that thread nor a turn an interrupt ended before it showed an error accounts for it"},
	}
	for _, interrupt := range interrupts {
		_, _, problems := judged(copied(stopped), records, interrupt.at...)
		if interrupt.problem == "" && len(problems) != 0 || interrupt.problem != "" && !slices.ContainsFunc(problems, func(problem string) bool { return strings.Contains(problem, interrupt.problem) }) {
			t.Errorf("with a lost Runtime recorded, a turn that rested as end_turn with no error and %s the storm's judge reported %q; want a problem that holds %q", interrupt.what, problems, interrupt.problem)
		}
	}
	closed := slices.Delete(copied(stopped), at(stopped, "session.status_idle", 0), at(stopped, "session.status_idle", 0)+1)
	if _, _, problems := judged(closed, records, recorded.Add(time.Second/2)); len(problems) != 0 {
		t.Errorf("with a lost Runtime recorded and a turn that shows no rest and no error after an interrupt committed in it, as a closed sub-agent's, the storm's judge reported %q; want no problem", problems)
	}

	v.provider.answers("next", "the next message", "the next reply")
	c.sendMessage(v.key, session, "the next message")
	c.awaitTranscript(v.key, session, 30*time.Second, append(shown, answered("the next message", "the next reply")...)...)
	if turns, workedAfter, problems := judged(c.sessionEvents(v.key, session), records); turns != 1 || !workedAfter || len(problems) != 0 {
		t.Fatalf("once the next turn is answered the Session is judged as %d turns out of retries, worked after: %t, with the problems %q; want the one turn, a turn that worked after it and no problem", turns, workedAfter, problems)
	}
}

func (c *engineChain) mainThreadEvents(key, session string) []map[string]any {
	c.t.Helper()
	return c.threadEvents(key, session, c.mainThread(session))
}

func TestAMainThreadThatRunsOutOfRetriesWhileItsChildRunsRestsOnItsOwnStreamWhileTheSessionRunsOnAndTheStormJudgesItsTurnThere(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t)
	c := v.c
	session := c.createSession(v.key, c.createAgentAs(v.key, map[string]any{"name": "lead", "model": leadModel, "multiagent": subAgents("enabled")}))
	v.provider.expect(providerExpectation{ID: "splits", Thread: "main", Contains: "split the work", Answer: calls(spawn("worker", nil))})
	v.provider.expect(providerExpectation{ID: "works", Thread: "worker", Held: true, Answer: textReply("Done by worker.")})
	v.provider.expect(providerExpectation{ID: "down before", Thread: "main", Contains: "do the part of worker", Answer: providerAnswer{Kind: "error", Status: 500, Message: "the provider broke"}})
	v.provider.expect(providerExpectation{ID: "goes on", Thread: "main", Contains: "do the part of worker", Answer: textReply("Going on.")})
	for _, id := range []string{"down once", "down twice", "down a third time", "down a last time"} {
		v.provider.expect(providerExpectation{ID: id, Thread: "main", Contains: "try again", Answer: providerAnswer{Kind: "error", Status: 500, Message: "the provider broke"}})
	}
	c.sendMessage(v.key, session, "split the work")
	v.provider.reached("works", "arrived", 60*time.Second)
	v.provider.reached("goes on", "finished", 60*time.Second)
	main := c.mainThread(session)
	ofTheMain := func() string { return strings.Join(transcript(c.threadEvents(v.key, session, main)), "\n") }
	c.eventually("the main thread rests from the turn it answered after one rescheduled attempt", 30*time.Second, func() (bool, string) {
		shown := ofTheMain()
		return strings.HasSuffix(shown, "\nagent.message Going on.\nspan.model_request_end is_error=false\nsession.status_idle end_turn"), shown
	})
	c.sendMessage(v.key, session, "try again")
	v.provider.reached("down a last time", "finished", 60*time.Second)
	c.eventually("the main thread rests out of retries on its own stream", 30*time.Second, func() (bool, string) {
		shown := ofTheMain()
		return strings.HasSuffix(shown, "\nsession.status_idle retries_exhausted"), shown
	})
	shown := transcript(c.sessionEvents(v.key, session))
	failed := slices.IndexFunc(shown, func(line string) bool { return strings.HasPrefix(line, "session.error ") })
	if status, _ := c.sessionShows(v.key, session); status != "running" || failed < 0 || slices.ContainsFunc(shown[failed:], func(line string) bool { return strings.HasPrefix(line, "session.status_idle") }) {
		t.Fatalf("with its child at work and its main thread at rest out of retries the Session shows %q and\n%s\nwant it running, with the main thread's error and no rest after it", status, strings.Join(shown, "\n"))
	}

	v.provider.answers("next", "the next message", "the next reply")
	c.sendMessage(v.key, session, "the next message")
	v.provider.reached("next", "finished", 30*time.Second)
	v.provider.expect(providerExpectation{ID: "notes", Thread: "main", Contains: "Done by worker.", Answer: textReply("Noted.")})
	v.provider.release("works")
	v.provider.reached("notes", "finished", 60*time.Second)
	c.awaitRest(v.key, session)
	turns, _, provided, workedAfter, problems := turnsOutOfRetries(c.mainThreadEvents(v.key, session), statusOfASession, nil)
	problems = append(problems, errorsOfTheSessionItself(c.sessionEvents(v.key, session), c.mainThreadEvents(v.key, session))...)
	if turns != 0 || provided != 1 || !workedAfter || len(problems) != 0 {
		t.Fatalf("the storm's judge takes the main thread as %d turns out of retries at a loss and %d at a failure of its provider, worked after: %t, with the problems %q; want the one turn its provider ended after three rescheduled attempts, a turn that worked after it and no problem; the Session shows\n%s\nand the main thread\n%s",
			turns, provided, workedAfter, problems, strings.Join(transcript(c.sessionEvents(v.key, session)), "\n"), ofTheMain())
	}
}

var compactionStormSeeds = []uint64{20261208, 918273645}

const compactionStormTurns = 32

const compactionStormStages = 5

type compactionStorm struct {
	t       *testing.T
	v       *conversation
	random  *rand.Rand
	lines   []string
	sidecar int
}

type compactingSession struct {
	name   string
	id     string
	stages [compactionStormStages]func()
	ends   func()
}

func (s *compactionStorm) note(format string, args ...any) {
	s.lines = append(s.lines, fmt.Sprintf(format, args...))
}

func (s *compactionStorm) between(low, high int) int {
	return low + s.random.IntN(high-low+1)
}

func (s *compactionStorm) summariesAre(x *compactingSession, want ...string) {
	s.t.Helper()
	if got := s.v.c.summariesOf(x.id); !slices.Equal(got, want) {
		s.t.Errorf("the Session %s stored the summaries %q; want %q", x.name, got, want)
	}
}

func (s *compactionStorm) awaitsTheSummaries(x *compactingSession, what string, want ...string) {
	s.t.Helper()
	s.v.c.eventually(x.name+" "+what, 30*time.Second, func() (bool, string) {
		got := s.v.c.summariesOf(x.id)
		return slices.Equal(got, want), fmt.Sprint(got)
	})
}

func (s *compactionStorm) asks(name, id, contains string, held bool, answer providerAnswer) {
	s.v.provider.expect(providerExpectation{ID: name + " " + id, Route: "anthropic-messages", Thread: name, Contains: contains, Held: held, Answer: answer})
}

func (s *compactionStorm) thirdTurn(x *compactingSession) func() {
	return func() {
		s.asks(x.name, "third", "third of "+x.name, false, textReply("done "+x.name))
		s.v.c.sendMessage(s.v.key, x.id, named(x.name, "third of "+x.name))
		s.v.provider.reached(x.name+" third", "finished", 30*time.Second)
		s.v.c.awaitIdle(s.v.key, x.id, 3)
	}
}

func (s *compactionStorm) summarizesInTheBackground(name string) *compactingSession {
	v, c := s.v, s.v.c
	window := []int{56_000, 60_000, 64_000}[s.random.IntN(3)]
	ceiling := window - 16_000
	reported := s.between(ceiling*85/100+200, ceiling-2_000)
	interrupted := s.random.IntN(2) == 0
	s.note("%s summarizes in the background: window %d, reported %d, interrupted after the store %t", name, window, reported, interrupted)
	x := &compactingSession{name: name}
	x.stages = [compactionStormStages]func(){
		func() {
			x.id = c.createSession(v.key, c.createAgentWithAWindow(v.key, name, anthropicModel, window))
			s.asks(name, "first", "first of "+name, false, reportedReply("noted first of "+name, reported))
			c.sendMessage(v.key, x.id, named(name, "first of "+name))
		},
		func() { c.awaitIdle(v.key, x.id, 1) },
		func() {
			s.asks(name, "summary", firstSummaryPrompt, false, textReply("## Objective\nThe work of "+name+"."))
			s.asks(name, "second", "second of "+name, true, textReply("went on "+name))
			c.sendMessage(v.key, x.id, named(name, "second of "+name))
		},
		func() {
			s.awaitsTheSummaries(x, "stores its background summary", "background stored")
			v.provider.reached(name+" second", "arrived", 30*time.Second)
			if interrupted {
				c.interrupt(v.key, x.id)
				v.provider.reached(name+" second", "disconnected", 30*time.Second)
			} else {
				v.provider.release(name + " second")
			}
			c.awaitIdle(v.key, x.id, 2)
		},
		s.thirdTurn(x),
	}
	x.ends = func() { s.summariesAre(x, "background swapped") }
	return x
}

func (s *compactionStorm) summarizesBeforeARequest(name string) *compactingSession {
	v, c := s.v, s.v.c
	window := []int{32_000, 40_000, 48_000}[s.random.IntN(3)]
	ceiling := window - 16_000
	reported := ceiling + s.between(200, 2_000)
	held := s.random.IntN(2) == 0
	s.note("%s summarizes before a request: window %d, reported %d, summary held %t", name, window, reported, held)
	x := &compactingSession{name: name}
	x.stages = [compactionStormStages]func(){
		func() {
			x.id = c.createSession(v.key, c.createAgentWithAWindow(v.key, name, anthropicModel, window))
			s.asks(name, "first", "first of "+name, false, reportedReply("notes of "+name+" "+strings.Repeat("n", 2*ceiling), reported))
			c.sendMessage(v.key, x.id, named(name, "first of "+name))
		},
		func() { c.awaitIdle(v.key, x.id, 1) },
		func() {
			s.asks(name, "summary", firstSummaryPrompt, held, textReply("## Objective\nThe notes of "+name+"."))
			s.asks(name, "second", "second of "+name, false, textReply("went on "+name))
			c.sendMessage(v.key, x.id, named(name, "second of "+name))
		},
		func() {
			if held {
				v.provider.reached(name+" summary", "arrived", 30*time.Second)
				v.provider.release(name + " summary")
			}
			v.provider.reached(name+" second", "finished", 30*time.Second)
			c.awaitIdle(v.key, x.id, 2)
		},
		s.thirdTurn(x),
	}
	x.ends = func() { s.summariesAre(x, "sync swapped") }
	return x
}

func (s *compactionStorm) stopsItsChild(name string) *compactingSession {
	v, c := s.v, s.v.c
	kid := name + "kid"
	const window = 64_000
	ceiling := window - 16_000
	reported := ceiling + s.between(200, 2_000)
	duringTheSummary := s.random.IntN(2) == 0
	s.note("%s stops its child: the child reports %d, interrupted while its summary is out %t", name, reported, duringTheSummary)
	x := &compactingSession{name: name}
	x.stages = [compactionStormStages]func(){
		func() {
			x.id = c.createSession(v.key, c.createAgentAs(v.key, map[string]any{"name": name, "model": modelOf(leadModel, window), "multiagent": subAgents("enabled", map[string]any{"type": "self"})}))
			work := "split the work of " + name
			s.asks(name, "spawns", work, false, calls(spawn(kid, map[string]any{"fork_turns": "none"})))
			s.asks(name, "interrupts", work, true, calls(about("interrupt_agent", kid)))
			s.asks(name, "closes", work, false, calls(about("close_agent", kid)))
			s.asks(name, "rests", work, false, textReply("The work of "+name+" rests."))
			first := calls(callOf("exec_command", map[string]any{"cmd": "ls", "computer_id": "cmp_missing"}))
			first.Events = append([]providerReplyEvent{{Type: "text", Text: "notes of " + kid + " " + strings.Repeat("k", 2*ceiling)}}, first.Events...)
			first.Usage = &providerUsage{InputTokens: 1_000, OutputTokens: 20}
			second := calls(callOf("exec_command", map[string]any{"cmd": "pwd", "computer_id": "cmp_missing"}))
			second.Usage = &providerUsage{InputTokens: reported, OutputTokens: 20}
			s.asks(kid, "first", "do the part of "+kid, false, first)
			s.asks(kid, "second", "do the part of "+kid, false, second)
			v.provider.expect(providerExpectation{ID: kid + " summary", Route: "anthropic-messages", Contains: "notes of " + kid, Held: true, Answer: textReply("## Objective\n" + named(kid, "The part of "+kid+"."))})
			c.sendMessage(v.key, x.id, named(name, work))
		},
		func() {
			v.provider.reached(kid+" summary", "arrived", 30*time.Second)
			v.provider.reached(name+" interrupts", "arrived", 30*time.Second)
		},
		func() {
			if duringTheSummary {
				v.provider.release(name + " interrupts")
				v.provider.reached(kid+" summary", "disconnected", 30*time.Second)
				return
			}
			s.asks(kid, "done", "The part of "+kid+".", false, textReply(kid+" done"))
			v.provider.release(kid + " summary")
			v.provider.reached(kid+" done", "finished", 30*time.Second)
			c.awaitMailsTakenByTheMainThread(x.id, 1)
			v.provider.release(name + " interrupts")
		},
		func() {
			c.awaitStoredChildren(x.id, kid+" closed_for_runtime")
		},
		func() { c.awaitRest(v.key, x.id) },
	}
	x.ends = func() {
		if duringTheSummary {
			s.summariesAre(x)
			return
		}
		s.summariesAre(x, "sync swapped")
	}
	return x
}

func (s *compactionStorm) isReviewed(name string) *compactingSession {
	v, c := s.v, s.v.c
	x := &compactingSession{name: name}
	var r *reviewedCommands
	var madeOne toolInstruction
	var beside heldReview
	const trunk = "judged trunk summary"
	oneOutput := "one done " + strings.Repeat("b", 200_000) + " second end"
	x.stages = [compactionStormStages]func(){
		func() {
			laptop := c.connectMachine(v.key, "laptop")
			session, computers := c.createSessionOn(v.key, c.createAgentWithTools(v.key, name, "auto"), onTheLaptop(laptop))
			r = &reviewedCommands{v: v, laptop: laptop, session: session, computer: computers[0]}
			x.id = session
			one := r.reviewed("sudo make one")
			one["max_output_tokens"] = 90_000
			r.willBeAnswered(one, allowing())
			r.asks(name+" first", "first end", callOf("exec_command", one))
			c.sendMessage(v.key, session, "first words "+strings.Repeat("a", 760_000)+" first end")
		},
		func() {
			madeOne = r.atTheMachine(30*time.Second, "sudo make one")
			two, three := r.reviewed("sudo make two"), r.reviewed("sudo make three")
			v.provider.expect(providerExpectation{ID: trunk, Route: reviewerRoute, Credential: openaiPlatformKey, Contains: firstSummaryPrompt, Held: true, Answer: textReply("## Objective\nMake the parts.")})
			r.asks(name+" second", "second end", callOf("exec_command", two))
			r.asks(name+" after the deadline", "did not finish before its deadline", callOf("exec_command", three))
			beside = r.willBeAnswered(three, allowing())
			v.provider.expect(providerExpectation{ID: name + " made three", Route: "anthropic-messages", Contains: "three done", Held: true, Answer: textReply("Made three.")})
			r.laptop.ends(madeOne, 0, oneOutput+"\n", "")
		},
		func() {
			v.provider.reached(trunk, "arrived", 30*time.Second)
			v.provider.reached(beside.id, "finished", 30*time.Second)
			r.laptop.ends(r.atTheMachine(30*time.Second, "sudo make three"), 0, "three done\n", "")
			v.provider.reached(name+" made three", "arrived", 30*time.Second)
			state, err := v.provider.state()
			if err != nil {
				s.t.Fatalf("read the state of the fake provider: %v", err)
			}
			summarizing := slices.ContainsFunc(state.Arrivals, func(arrival providerArrival) bool {
				return arrival.Expectation == trunk && !arrival.Finished && !arrival.Disconnected
			})
			besideTheTrunk := 0
			for _, request := range v.requestsOfTheSession(x.id) {
				if request.GetRequestKind() == providergatewayv1.ProviderRequestKind_PROVIDER_REQUEST_KIND_APPROVAL_REVIEWER && strings.HasPrefix(request.GetSessionThreadId(), "thrd_aprv_sidecar_") {
					besideTheTrunk++
				}
			}
			ensured := len(v.controller.callsOf("EnsureApprovalReviewerSidecar"))
			s.note("%s: the trunk summarizes %t, %d reviews beside it, %d temporary reviewers ensured", name, summarizing, besideTheTrunk, ensured)
			if summarizing && besideTheTrunk == 1 && ensured == 1 {
				s.sidecar++
			}
		},
		func() {
			v.provider.release(trunk)
			s.awaitsTheSummaries(x, "swaps the trunk's summary in", "sync swapped")
			v.provider.release(name + " made three")
			v.provider.reached(name+" made three", "finished", 30*time.Second)
			c.awaitIdle(v.key, x.id, 1)
		},
		func() {
			four := r.reviewed("sudo make four")
			back := r.willBeAnswered(four, allowing())
			r.asks(name+" third", "third words", callOf("exec_command", four))
			c.sendMessage(v.key, x.id, "third words")
			v.provider.reached(back.id, "finished", 30*time.Second)
			r.runs("sudo make four", "four done", "Made four.")
			c.awaitIdle(v.key, x.id, 2)
		},
	}
	x.ends = func() {
		s.summariesAre(x, "sync swapped")
		r.hasTheResults("ok "+ran(oneOutput), "error "+pastTheDeadline, "ok "+ran("three done"), "ok "+ran("four done"))
		r.nothingOfAReviewIsLeftOpen()
	}
	return x
}

func TestAShortStormOfSessionsThatSummarizeInTheBackgroundAndBeforeTheirRequestsWhileChildrenAreStoppedAndATemporaryReviewerTakesCallsBesideTheTrunksSummary(t *testing.T) {
	t.Parallel()
	seeds := stormSeedsOf(t, compactionStormSeeds)
	for _, seed := range seeds {
		t.Run(fmt.Sprintf("seed %d", seed), func(t *testing.T) {
			besideOtherTests(t)
			aCompactionStormOf(t, seed)
		})
	}
}

func aCompactionStormOf(t *testing.T, seed uint64) {
	t.Helper()
	v := newRelayedConversationWithPlacesFor(t, 6,
		reviewsEndAfterTwoSeconds, fmt.Sprintf("TETRAL_PROVIDER_GATEWAY_MAX_CONCURRENT_TURNS=%d", compactionStormTurns),
		"TETRAL_RUNTIME_THREAD_IDLE_MS=300", "TETRAL_RUNTIME_THREAD_SWEEP_INTERVAL_MS=100",
		"TETRAL_RUNTIME_APPROVAL_REVIEW_MESSAGE_ENTRY_TOKENS=200000", "TETRAL_RUNTIME_APPROVAL_REVIEW_MESSAGE_TOTAL_TOKENS=300000",
		"TETRAL_RUNTIME_APPROVAL_REVIEW_TOOL_ENTRY_TOKENS=200000", "TETRAL_RUNTIME_APPROVAL_REVIEW_TOOL_TOTAL_TOKENS=300000")
	c := v.c
	if limit := c.measured(13, "providergateway_turns_limit"); limit != compactionStormTurns {
		t.Fatalf("the Gateway admits %v turns at once; want the storm's %d, more than its threads can have out together, two requests each", limit, compactionStormTurns)
	}
	began := time.Now()
	s := &compactionStorm{t: t, v: v, random: rand.New(rand.NewPCG(seed, seed^0xc0a1))} //nolint:gosec
	defer func() {
		t.Logf("the compaction storm of seed %d ran %s after its processes started:\n%s", seed, time.Since(began).Round(time.Millisecond), strings.Join(s.lines, "\n"))
	}()
	another := func(name string) *compactingSession {
		if s.random.IntN(2) == 0 {
			return s.summarizesInTheBackground(name)
		}
		return s.summarizesBeforeARequest(name)
	}
	sessions := []*compactingSession{
		s.summarizesInTheBackground("early"), s.summarizesBeforeARequest("full"), s.stopsItsChild("lead"), s.isReviewed("judged"),
		another("fifth"), another("sixth"),
	}
	for stage := range compactionStormStages {
		order := s.random.Perm(len(sessions))
		names := make([]string, len(order))
		for i, at := range order {
			names[i] = sessions[at].name
		}
		s.note("stage %d in the order %s", stage, strings.Join(names, ", "))
		for _, at := range order {
			sessions[at].stages[stage]()
		}
	}

	counts := map[string]int{"sidecar_during_compaction": s.sidecar}
	for _, x := range sessions {
		c.awaitRest(v.key, x.id)
		c.eventually("the Session "+x.name+" may change its credentials", 30*time.Second, func() (bool, string) {
			return !c.holdsAChangeOfCredentials(x.id), ""
		})
		for _, line := range transcript(c.sessionEvents(v.key, x.id)) {
			if strings.HasPrefix(line, "session.error") {
				counts["session.error"]++
				t.Errorf("the Session %s shows %q", x.name, line)
			}
		}
		var terminated int
		if err := c.admin.QueryRow(`SELECT count(*) FROM session_model_requests WHERE session_id = $1 AND error_kind = 'runtime_terminated'`, x.id).Scan(&terminated); err != nil {
			t.Fatal(err)
		}
		counts["runtime_terminated"] += terminated
		rows, err := c.admin.Query(`SELECT s.path, t.role FROM session_thread_summaries s JOIN session_threads t ON t.id = s.session_thread_id
			WHERE s.session_id = $1 AND s.state = 'swapped'`, x.id)
		if err != nil {
			t.Fatal(err)
		}
		for rows.Next() {
			var path, role string
			if err := rows.Scan(&path, &role); err != nil {
				t.Fatal(err)
			}
			switch {
			case role == "approval_reviewer":
				counts["reviewer_compactions"]++
			case path == "background":
				counts["background_compactions"]++
			default:
				counts["sync_compactions"]++
			}
		}
		if err := errors.Join(rows.Err(), rows.Close()); err != nil {
			t.Fatal(err)
		}
		x.ends()
	}
	s.note("counts %v", counts)
	for _, what := range []string{"background_compactions", "sync_compactions", "reviewer_compactions", "sidecar_during_compaction"} {
		if counts[what] < 1 {
			t.Errorf("the storm of seed %d had %d %s; want at least 1", seed, counts[what], what)
		}
	}
	for _, what := range []string{"session.error", "runtime_terminated"} {
		if counts[what] != 0 {
			t.Errorf("the storm of seed %d had %d %s; want none", seed, counts[what], what)
		}
	}
}
