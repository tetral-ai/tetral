package integration

import (
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/integration/enginetest"
)

const (
	stormSeedSetting = "TETRAL_CHAOS_SEED"
	stormSeed        = 20261203
	stormRounds      = 3
	stormKey         = "test-anthropic-key-of-the-developer"
)

type stormSession struct {
	marker, id, computer string
	tools                []string
	sent                 int
}

type stormCall struct {
	instruction toolInstruction
	session     *stormSession
	followed    *enginetest.Reactions
	command     string
	running     bool
	tries       int
}

type storm struct {
	t        *testing.T
	v        *conversation
	c        *engineChain
	seed     uint64
	random   *rand.Rand
	machine  *connectedMachine
	sessions []*stormSession
	open     []*stormCall
	cancels  map[string]toolInstruction
	executed map[string]string
	answered int
	lines    []string
	hits     map[string]int
	broken   []string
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

func (s *storm) takesWhatTheMachineWasSent() {
	s.t.Helper()
	for {
		select {
		case event := <-s.machine.tools:
			s.arrives(decodedTool(s.t, event))
		default:
			return
		}
	}
}

func (s *storm) arrives(instruction toolInstruction) {
	s.t.Helper()
	session := s.sessionOf(instruction.payload["session_id"])
	task, _ := instruction.payload["task_id"].(string)
	if session == nil {
		s.breaks("the machine was sent %s for a Session the storm has not: %s", instruction.kind, instruction.event.Data)
		return
	}
	if instruction.payload["binding_id"] != s.machine.preparedFor(session.id) {
		s.breaks("the machine was sent %s of %s under another Session's preparation", instruction.kind, session.marker)
	}
	switch instruction.kind {
	case "tool.cancel":
		s.cancels[task] = instruction
		s.note("arrives", "tool.cancel for a call of %s", session.marker)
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
		tool, _ := instruction.payload["tool"].(string)
		input, _ := instruction.payload["input"].(map[string]any)
		call := &stormCall{instruction: instruction, session: session}
		call.command, _ = input["cmd"].(string)
		what := call.command
		if tool != "exec_command" {
			what, _ = input["path"].(string)
		}
		s.note("arrives", "%s of %s: %s", tool, session.marker, what)
		if tool == "edit" {
			for _, open := range s.open {
				held, _ := open.instruction.payload["task_id"].(string)
				if open.session == session && !open.running && !s.cancelled(held) {
					s.breaks("the edit %s of %s reached the machine while its command %s had reported nothing and was not cancelled", what, session.marker, open.command)
				}
			}
		}
		switch tool {
		case "edit":
			if s.cancelled(task) {
				s.note("machine", "the edit of %s was cancelled before the machine made it; it is left unanswered", session.marker)
				return
			}
			s.machine.edits(instruction)
		case "view_image":
			if s.cancelled(task) {
				s.note("machine", "the view of %s was cancelled before the machine made it; it is left unanswered", session.marker)
				return
			}
			s.machine.views(instruction, picture(s.t, uint8(len(s.executed))), nil)
		default:
			followed, err := s.machine.machine.PlayAny(enginetest.CaseEnded, enginetest.CaseRanThenEnded, enginetest.CaseRejected, enginetest.CaseCancelled, enginetest.CaseCancelledEarly)
			if err == nil {
				err = followed.Event(instruction.event)
			}
			if err != nil {
				s.t.Fatal(err)
			}
			call.followed = followed
			s.open = append(s.open, call)
		}
	default:
		s.breaks("the machine was sent %s, which no call of the storm asks for: %s", instruction.kind, instruction.event.Data)
	}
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
		s.t.Fatalf("the machine's report of %s for %s (%s): %d %s: %v", what, call.session.marker, call.command, answer.Status, answer.Body, err)
	}
}

func (s *storm) ends(call *stormCall) {
	s.t.Helper()
	played, err := call.followed.End()
	if err != nil {
		s.t.Fatalf("the call %s of %s: %v", call.command, call.session.marker, err)
	}
	s.open = slices.DeleteFunc(s.open, func(open *stormCall) bool { return open == call })
	s.note("machine", "%s of %s ends as %s", call.command, call.session.marker, played)
}

func (s *storm) works(call *stormCall, finish bool) {
	s.t.Helper()
	task, _ := call.instruction.payload["task_id"].(string)
	connection := s.machine.machine.ConnectionID
	if s.cancelled(task) {
		var cancel toolInstruction
		s.c.eventually("the cancel of "+call.command+" reaches the machine", 30*time.Second, func() (bool, string) {
			s.takesWhatTheMachineWasSent()
			var arrived bool
			cancel, arrived = s.cancels[task]
			return arrived, call.session.marker
		})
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
		s.ends(call)
		return
	}
	if call.running {
		if finish {
			s.reports(call, "a command that ended", call.instruction.report(connection, "terminal", 2, commandEnded(task, 0, "ended "+call.command+"\n", "")))
			s.ends(call)
		}
		return
	}
	if strings.HasPrefix(call.command, "serve") {
		s.reports(call, "a command that keeps running", call.instruction.report(connection, "running", 1, commandState("exec_command", "running", task, nil, "up "+call.command+"\n", nil)))
		call.running = true
		s.note("machine", "%s of %s keeps running", call.command, call.session.marker)
		return
	}
	roll := rand.New(rand.NewPCG(s.seed, uint64(len(call.command))<<32|uint64(call.tries))).IntN(100) //nolint:gosec
	call.tries++
	switch {
	case finish || roll < 60:
		s.reports(call, "a command that ended", call.instruction.report(connection, "terminal", 1, commandEnded(task, 0, "did "+call.command+"\n", "")))
		s.ends(call)
	case roll < 75:
		s.reports(call, "a rejected command", call.instruction.rejection(connection))
		s.ends(call)
	default:
		s.note("machine", "%s of %s is left open", call.command, call.session.marker)
	}
}

func (s *storm) theMachineWorks(finish bool) {
	s.t.Helper()
	s.takesWhatTheMachineWasSent()
	for _, call := range slices.Clone(s.open) {
		if !call.running || finish {
			s.works(call, finish)
		}
	}
}

func (s *storm) waiting(session *stormSession) []string {
	s.t.Helper()
	events := s.c.sessionEvents(s.v.key, session.id)
	for i := len(events) - 1; i >= 0; i-- {
		kind, _ := events[i]["type"].(string)
		if !strings.HasPrefix(kind, "session.status_") {
			continue
		}
		reason, _ := events[i]["stop_reason"].(map[string]any)
		if kind != "session.status_idle" || reason["type"] != "requires_action" {
			return nil
		}
		var ids []string
		listed, _ := reason["event_ids"].([]any)
		for _, id := range listed {
			text, _ := id.(string)
			ids = append(ids, text)
		}
		return ids
	}
	return nil
}

func (s *storm) rests() (bool, string) {
	s.t.Helper()
	if state, err := s.v.provider.state(); err != nil || len(state.Violations) != 0 {
		s.t.Fatalf("the fake provider recorded %q, %v", state.Violations, err)
	}
	s.takesWhatTheMachineWasSent()
	if len(s.open) != 0 {
		return false, fmt.Sprintf("%d calls are open on the machine", len(s.open))
	}
	for _, session := range s.sessions {
		events := s.c.sessionEvents(s.v.key, session.id)
		last := ""
		for i := len(events) - 1; i >= 0 && last == ""; i-- {
			if kind, _ := events[i]["type"].(string); strings.HasPrefix(kind, "session.status_") {
				reason, _ := events[i]["stop_reason"].(map[string]any)
				last = fmt.Sprintf("%s %v", kind, reason["type"])
			}
		}
		if session.sent > 0 && last != "session.status_idle end_turn" {
			return false, fmt.Sprintf("%s stands at %q", session.marker, last)
		}
		if state := s.c.inputs(session.id); !strings.Contains(state, "owed=0") {
			return false, fmt.Sprintf("%s: %s", session.marker, state)
		}
		if left := s.leftOf(session); left != "" {
			return false, fmt.Sprintf("%s: %s", session.marker, left)
		}
	}
	return true, ""
}

func (s *storm) leftOf(session *stormSession) string {
	s.t.Helper()
	var calls, results, tasks, inputs int
	if err := s.c.admin.QueryRow(`SELECT
		(SELECT count(*) FROM session_tool_calls WHERE session_id = $1 AND result_event_id IS NULL),
		(SELECT count(*) FROM session_runtime_tool_results WHERE session_id = $1 AND execution_state IN ('pending', 'terminal_unconsumed')),
		(SELECT count(*) FROM session_background_tasks WHERE session_id = $1 AND status = 'running'),
		(SELECT count(*) FROM session_runtime_inbox WHERE session_id = $1 AND status NOT IN ('committed', 'cancelled'))`, session.id).Scan(&calls, &results, &tasks, &inputs); err != nil {
		s.t.Fatal(err)
	}
	if calls+results+tasks+inputs == 0 {
		return ""
	}
	var open string
	if err := s.c.admin.QueryRow(`SELECT COALESCE(string_agg(tool_name || ' ' || status || ' ' || COALESCE(decision, 'undecided') || ' ' || tool_use_event_id, '; ' ORDER BY created_at), '')
		FROM session_tool_calls WHERE session_id = $1 AND result_event_id IS NULL`, session.id).Scan(&open); err != nil {
		s.t.Fatal(err)
	}
	return fmt.Sprintf("%d calls without a result (%s), %d machine results not read, %d commands running, %d inputs not taken; it waits for %v", calls, open, results, tasks, inputs, s.waiting(session))
}

func (s *storm) pauses() {
	s.t.Helper()
	before := len(s.v.provider.arrivals())
	deadline := time.Now().Add(400 * time.Millisecond)
	for time.Now().Before(deadline) {
		s.takesWhatTheMachineWasSent()
		if len(s.v.provider.arrivals()) != before {
			return
		}
		time.Sleep(20 * time.Millisecond)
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

func (s *storm) sends(session *stormSession, shape int) {
	s.t.Helper()
	answer := s.c.call(http.MethodPost, "/v1/sessions/"+session.id+"/events", apiKey(s.v.key), map[string]any{"events": []any{map[string]any{
		"type": "user.message", "content": []any{map[string]any{"type": "text", "text": stormMessages[shape](session.marker, session.sent+1)}},
	}}})
	switch {
	case answer.status == http.StatusOK:
		session.sent++
		s.note("message", "message %d to %s, shape %d", session.sent, session.marker, shape)
	case answer.status == http.StatusConflict && strings.Contains(string(answer.body), "session has a pending approval"):
		s.note("message refused", "%s waits for an answer", session.marker)
	default:
		s.breaks("a message to %s was answered %d %s", session.marker, answer.status, answer.body)
	}
}

func (s *storm) acts(action string) {
	s.t.Helper()
	c, key := s.c, s.v.key
	session := s.sessions[s.random.IntN(len(s.sessions))]
	switch action {
	case "message":
		shape := 0
		if roll := s.random.IntN(10); roll >= 8 {
			shape = roll - 7
		}
		s.sends(session, shape)
	case "machine":
		s.theMachineWorks(false)
	case "end":
		s.takesWhatTheMachineWasSent()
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
		var waits []string
		for _, at := range s.random.Perm(len(s.sessions)) {
			if waits = s.waiting(s.sessions[at]); len(waits) != 0 {
				session = s.sessions[at]
				break
			}
		}
		if len(waits) == 0 {
			s.note(action+" missed", "no Session waits for an answer")
			return
		}
		use, result := waits[s.random.IntN(len(waits))], "allow"
		var words *string
		switch s.random.IntN(4) {
		case 2:
			result = "deny"
		case 3:
			result = "deny"
			said := "not this one, " + session.marker
			words = &said
		}
		first := c.answerCall(key, session.id, use, result, words)
		statuses := []int{first.status}
		if s.random.IntN(4) == 0 {
			statuses = append(statuses, c.answerCall(key, session.id, use, result, words).status)
		}
		for _, status := range statuses {
			if status >= http.StatusInternalServerError {
				s.breaks("the answer %s to a call of %s was answered %d", result, session.marker, status)
			}
		}
		if first.status == http.StatusOK {
			s.answered++
		}
		s.note(action, "%s to a call of %s: %v", result, session.marker, statuses)
	case "interrupt":
		c.interrupt(key, session.id)
		s.note(action, "%s", session.marker)
	case "kill", "stop":
		signal := syscall.SIGKILL
		if action == "stop" {
			signal = syscall.SIGTERM
		}
		s.takesWhatTheMachineWasSent()
		stand := make([]string, len(s.sessions))
		for at, each := range s.sessions {
			if err := c.admin.QueryRow(`SELECT status FROM sessions WHERE id = $1`, each.id).Scan(&stand[at]); err != nil {
				s.t.Fatal(err)
			}
		}
		s.v.runtime.signal(signal)
		s.v.runtime.awaitExit(30 * time.Second)
		s.v.startRuntime()
		s.note(action, "the Runtime, with the Sessions at %v, %d calls open on the machine and %d requests at the model; another Runtime is started", stand, len(s.open), len(s.v.provider.arrivals()))
	case "resume":
		s.takesWhatTheMachineWasSent()
		s.machine.resumesItsStream()
		s.note(action, "the machine's stream, with %d calls open on it", len(s.open))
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
		s.note(action, "%s for %s: %d", request.what, session.marker, answer.status)
	}
}

func TestAStormOfMessagesAnswersInterruptsRefusedRequestsAndLostRuntimesLeavesEveryCallWithOneResultAndNothingHeld(t *testing.T) {
	seed := uint64(stormSeed)
	if given := os.Getenv(stormSeedSetting); given != "" {
		parsed, err := strconv.ParseUint(given, 10, 64)
		if err != nil {
			t.Fatalf("%s=%q is no seed: %v", stormSeedSetting, given, err)
		}
		seed = parsed
	}
	v := newRelayedConversation(t, "TETRAL_RUNTIME_THREAD_IDLE_MS=600", "TETRAL_RUNTIME_THREAD_SWEEP_INTERVAL_MS=150", "TETRAL_RUNTIME_DRAIN_TIMEOUT_MS=1000")
	c := v.c
	s := &storm{t: t, v: v, c: c, seed: seed, random: rand.New(rand.NewPCG(seed, seed)), machine: c.connectMachine(v.key, "laptop"), //nolint:gosec
		cancels: map[string]toolInstruction{}, executed: map[string]string{}, hits: map[string]int{}}
	t.Cleanup(func() {
		t.Logf("the storm of seed %d, %d steps:\n%s", seed, len(s.lines), strings.Join(s.lines, "\n"))
	})
	every := []string{"edit", "exec_command", "view_image", "write_stdin"}
	asksBeforeAnEdit := map[string]map[string]any{"edit": {"permission_policy": map[string]any{"type": "always_ask"}}}
	withoutImages := map[string]map[string]any{"view_image": {"enabled": false}}
	made := func(what string, answer publicAnswer) map[string]any {
		t.Helper()
		if answer.status != http.StatusOK && answer.status != http.StatusCreated {
			t.Fatalf("%s = %d %s", what, answer.status, answer.body)
		}
		return answer.json(t)
	}
	vault, _ := made("create the vault", c.call(http.MethodPost, "/v1/vaults", apiKey(v.key), map[string]any{"display_name": "the developer's own keys"}))["id"].(string)
	credential, _ := made("store the developer's own key", c.call(http.MethodPost, "/v1/vaults/"+vault+"/credentials", apiKey(v.key), map[string]any{
		"auth": map[string]any{"type": "provider_api_key", "provider_id": "anthropic", "access_mode": "user_api_key", "token": stormKey},
	}))["id"].(string)
	for index, shape := range []struct {
		toolset map[string]any
		tools   []string
	}{
		{toolset("always_allow", nil), every},
		{toolset("always_ask", nil), every},
		{toolset("always_allow", asksBeforeAnEdit), every},
		{toolset("always_allow", withoutImages), []string{"edit", "exec_command", "write_stdin"}},
	} {
		session := &stormSession{marker: fmt.Sprintf("storm-session-%d", index+1), tools: shape.tools}
		agent := c.createAgentWithToolset(v.key, session.marker, shape.toolset)
		created := made("create the Session of "+session.marker, c.call(http.MethodPost, "/v1/sessions", apiKey(v.key), map[string]any{
			"agent": agent, "vault_ids": []any{vault}, "providers": map[string]any{"anthropic": map[string]any{"credential_id": credential}},
			"computers": []any{map[string]any{"type": "user", "instance_id": s.machine.instance, "working_directory": "/home/dev/" + session.marker}},
		}))
		session.id, _ = created["id"].(string)
		held, _ := created["computers"].([]any)
		if len(held) != 1 {
			t.Fatalf("the Session of %s holds the computers %v; want one", session.marker, created["computers"])
		}
		session.computer, _ = held[0].(map[string]any)["id"].(string)
		s.sessions = append(s.sessions, session)
	}
	told := map[string]any{"seed": seed, "max_tool_rounds": stormRounds, "rate_limit_percent": 6, "cut_percent": 6, "usage": map[string]any{"input_tokens": 1200, "output_tokens": 34}}
	var sessions []any
	for _, session := range s.sessions {
		sessions = append(sessions, map[string]any{"marker": session.marker, "tools": session.tools, "credential": stormKey})
	}
	told["sessions"] = sessions
	if status, body := v.provider.control(http.MethodPost, "/model", told, nil); status != http.StatusOK {
		t.Fatalf("tell the fake provider its model: %d %s", status, body)
	}

	plan := []string{}
	for action, count := range map[string]int{"message": 22, "machine": 30, "end": 8, "answer": 16, "interrupt": 5, "kill": 2, "stop": 1, "resume": 2, "refused": 5} {
		for range count {
			plan = append(plan, action)
		}
	}
	slices.Sort(plan)
	s.random.Shuffle(len(plan), func(i, j int) { plan[i], plan[j] = plan[j], plan[i] })
	for _, session := range s.sessions {
		s.sends(session, 0)
	}
	for _, action := range plan {
		s.acts(action)
		s.pauses()
	}

	s.note("quiet", "the storm ends; what waits is answered and what runs is ended")
	c.eventually("every Session of the storm rests with nothing left", 2*time.Minute, func() (bool, string) {
		for _, session := range s.sessions {
			for _, use := range s.waiting(session) {
				status := c.answerCall(v.key, session.id, use, "allow", nil).status
				if status == http.StatusOK {
					s.answered++
				}
				s.note("quiet", "allow to a call of %s: %d", session.marker, status)
			}
		}
		s.theMachineWorks(true)
		return s.rests()
	})
	s.verifies()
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
		kind := "calls"
		switch {
		case strings.HasPrefix(arrival.Decision, "finish"), arrival.Decision == "rate limit":
			kind = arrival.Decision
		case strings.HasPrefix(arrival.Decision, "cut"):
			kind = "cut"
		}
		decisions[kind]++
	}
	for _, session := range s.sessions {
		uses, results, errors := map[string]int{}, map[string]int{}, []string{}
		messages := 0
		for _, event := range c.sessionEvents(v.key, session.id) {
			switch event["type"] {
			case "agent.tool_use":
				id, _ := event["id"].(string)
				uses[id]++
			case "agent.tool_result":
				id, _ := event["tool_use_id"].(string)
				results[id]++
				if uses[id] != 1 {
					t.Errorf("%s shows a result of the call %s, which it showed %d times before it", session.marker, id, uses[id])
				}
			case "session.error":
				failure, _ := event["error"].(map[string]any)
				errors = append(errors, fmt.Sprintf("%v: %v", failure["type"], failure["message"]))
			case "user.message":
				messages++
			}
		}
		for id := range uses {
			if results[id] != 1 {
				t.Errorf("%s shows %d results of its call %s; want one", session.marker, results[id], id)
			}
		}
		if messages != session.sent {
			t.Errorf("%s shows %d of the %d messages it was sent", session.marker, messages, session.sent)
		}
		if len(errors) != 0 {
			t.Errorf("%s shows the errors %q; want none", session.marker, errors)
		}
		if shown, _ := c.sessionShows(v.key, session.id); shown != "idle" {
			t.Errorf("%s shows status %q; want idle", session.marker, shown)
		}
	}
	c.awaitNoThreadInMemory()
	var internal int
	for _, record := range c.logRecords("agent-controller") {
		if record["msg"] == "session.internal_error" {
			internal++
		}
	}
	if internal != 0 {
		t.Errorf("Agent Controller recorded %d internal errors", internal)
	}
	for _, problem := range s.broken {
		t.Errorf("the storm broke a rule: %s", problem)
	}
	kinds := make([]string, 0, len(s.hits))
	for kind, count := range s.hits {
		kinds = append(kinds, fmt.Sprintf("%s=%d", kind, count))
	}
	slices.Sort(kinds)
	loads := 0
	for _, session := range s.sessions {
		loads += len(v.loadsOf(session.id))
	}
	t.Logf("seed %d: %d requests to the model %v; %d calls sent to the machine; %d answers taken; %d reads of a Session from what is stored; steps %v",
		s.seed, len(state.Arrivals), decisions, len(s.executed), s.answered, loads, kinds)
	for _, session := range s.sessions {
		var decided []string
		for _, arrival := range state.Arrivals {
			if arrival.Session == session.marker {
				decided = append(decided, fmt.Sprintf("%d %s", arrival.Sequence, arrival.Decision))
			}
		}
		t.Logf("what the model decided for %s, by the order in which its requests arrived:\n\t%s", session.marker, strings.Join(decided, "\n\t"))
	}
	for what, count := range map[string]int{
		"calls sent to the machine": len(s.executed), "requests the model answered with calls": decisions["calls"], "turns the model finished": decisions["finish"],
		"answers taken": s.answered, "interrupts": s.hits["interrupt"], "Runtimes killed": s.hits["kill"], "Runtimes stopped": s.hits["stop"],
		"refused requests": s.hits["refused"], "reads of a Session from what is stored": loads,
	} {
		if count == 0 {
			t.Errorf("the storm had no %s; want each at least once", what)
		}
	}
}
