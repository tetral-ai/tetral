package enginetest

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"path"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/protocol"
)

type machineStub struct {
	mu          sync.Mutex
	paths       []string
	unavailable int
	dropped     int
}

func (s *machineStub) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/v1/client/events" {
		s.mu.Lock()
		s.paths = append(s.paths, r.URL.Path)
		refused := r.URL.Path == "/v1/client/heartbeat" && s.unavailable > 0
		if refused {
			s.unavailable--
		}
		dropped := r.URL.Path == "/v1/client/heartbeat" && !refused && s.dropped > 0
		if dropped {
			s.dropped--
		}
		s.mu.Unlock()
		if dropped {
			connection, _, err := w.(http.Hijacker).Hijack()
			if err == nil {
				_ = connection.Close()
			}
			return
		}
		if refused {
			w.Header().Set("Retry-After", "1")
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		acknowledge(w, r)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	_, _ = io.WriteString(w, connected+event("msg_hb_1", "heartbeat", `{"heartbeat_seq":1}`)+event("msg_prepare", "session.prepare", prepare))
	w.(http.Flusher).Flush()
	<-r.Context().Done()
}

func (s *machineStub) sent() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return strings.Join(s.paths, " ")
}

func stubMachine(t *testing.T) (*Machine, *machineStub) {
	stub := &machineStub{}
	server := httptest.NewServer(stub)
	t.Cleanup(server.Close)
	cli := NewCLI(t)
	cli.BaseURL, cli.InstanceID, cli.CredentialID, cli.Key = server.URL, "inst_example", "ccred_example", "tetral_ck_"+strings.Repeat("Q", 43)
	machine := NewMachine(cli, protocol.Capabilities{})
	t.Cleanup(machine.Close)
	return machine, stub
}

func TestTheMachineRunsItsScriptAndLetsATestReplaceAStep(t *testing.T) {
	machine, stub := stubMachine(t)
	if err := machine.Connect(t.Context()); err != nil {
		t.Fatal(err)
	}
	instruction := <-machine.Events
	if _, ok := instruction.Envelope.Payload.(protocol.SessionPreparePayload); !ok {
		t.Fatalf("event %s; want the session.prepare, the heartbeat consumed", instruction.Data)
	}
	if answer, err := machine.Report(instruction); err != nil || answer.Status != http.StatusOK {
		t.Fatalf("prepared report = %d, %v", answer.Status, err)
	}
	if got, want := stub.sent(), "/v1/client/ready /v1/client/heartbeat /v1/client/session-status"; got != want {
		t.Fatalf("requests %q; want %q", got, want)
	}

	silent, stub := stubMachine(t)
	silent.Heartbeat = nil
	if err := silent.Connect(t.Context()); err != nil {
		t.Fatal(err)
	}
	beat := <-silent.Events
	if _, ok := beat.Envelope.Payload.(protocol.HeartbeatPayload); !ok {
		t.Fatalf("event %s; want the heartbeat handed to the test", beat.Data)
	}
	if got := stub.sent(); got != "/v1/client/ready" {
		t.Fatalf("requests %q; want the ready alone", got)
	}
}

func TestTheMachineSendsAHeartbeatThatEngineCouldNotTakeAgainAfterItsRetryAfter(t *testing.T) {
	t.Parallel()
	machine, stub := stubMachine(t)
	stub.unavailable = 1
	stub.dropped = 1
	if err := machine.Connect(t.Context()); err != nil {
		t.Fatal(err)
	}
	if instruction := <-machine.Events; !isPrepare(instruction) {
		t.Fatalf("event %s; want the session.prepare, the heartbeat consumed", instruction.Data)
	}
	if got, want := stub.sent(), "/v1/client/ready /v1/client/heartbeat /v1/client/heartbeat /v1/client/heartbeat"; got != want {
		t.Fatalf("requests %q; want %q", got, want)
	}
}

func isPrepare(instruction Event) bool {
	_, ok := instruction.Envelope.Payload.(protocol.SessionPreparePayload)
	return ok
}

func TestAReactionIsHeldToItsCase(t *testing.T) {
	machine, stub := stubMachine(t)
	if err := machine.Connect(t.Context()); err != nil {
		t.Fatal(err)
	}
	instruction := <-machine.Events
	report := func(change func(*protocol.SessionStatus)) []byte {
		status := SessionReport(machine.ConnectionID, instruction, "prepared")
		change(&status)
		return protocol.Encode(status)
	}
	asIs := func(*protocol.SessionStatus) {}
	for _, row := range []struct {
		name, held string
		reports    [][]byte
		refusal    string
	}{
		{"the case's report", CasePrepared, [][]byte{report(asIs)}, ""},
		{"another status", CasePrepared, [][]byte{report(func(s *protocol.SessionStatus) { s.Status = "closed" })}, "/status"},
		{"another instruction's id", CasePrepared, [][]byte{report(func(s *protocol.SessionStatus) { s.RequestMessageID = "msg_another" })}, "/request_message_id"},
		{"another binding", CasePrepared, [][]byte{report(func(s *protocol.SessionStatus) { s.BindingID = "bind_another" })}, "/binding_id"},
		{"two reports where the case has one", CasePrepared, [][]byte{report(asIs), report(asIs)}, "out of the case's order"},
		{"no report", CasePrepared, nil, "has 2 steps; the test played 1"},
		{"an instruction that is not the case's trigger", CaseClosed, [][]byte{report(asIs)}, "is not step 1"},
		{"an Engine-direction case", "a_ready_is_accepted_once", [][]byte{report(asIs)}, "no CLI-direction case"},
	} {
		before := stub.sent()
		_, err := machine.React(row.held, instruction, row.reports...)
		switch {
		case row.refusal == "" && err != nil:
			t.Errorf("%s: %v; want it sent", row.name, err)
		case row.refusal != "" && (err == nil || !strings.Contains(err.Error(), row.refusal)):
			t.Errorf("%s: %v; want a refusal naming %q", row.name, err, row.refusal)
		case row.refusal != "" && stub.sent() != before:
			t.Errorf("%s: the refused report was sent", row.name)
		}
	}
}

func TestTheMachineNamesEveryCLIDirectionCaseAndTheStepsItsNamePromises(t *testing.T) {
	file, err := LoadBehaviourCases()
	if err != nil {
		t.Fatal(err)
	}
	promised := map[string]string{
		CaseReady:          "connected > ready",
		CaseHeartbeat:      "heartbeat > heartbeat",
		CasePrepared:       "session.prepare > session-status",
		CasePrepareFailed:  "session.prepare > session-status",
		CaseClosed:         "session.close > session-status",
		CaseApplied:        "session.drives > session-status",
		CaseEnded:          "tool.execute > tool-status",
		CaseRanThenEnded:   "tool.execute > tool-status > tool-status",
		CaseEdited:         "tool.execute > tool-status",
		CaseViewed:         "tool.execute > tool-status",
		CaseTookInput:      "tool.execute > tool-status > tool.stdin > tool-status > tool-status",
		CaseOutputRead:     "tool.execute > tool-status > tool.stdin > tool-status > tool-status",
		CaseTookInPart:     "tool.execute > tool-status > tool.stdin > tool-status > tool.stdin > tool-status > tool.stdin > tool-status > tool-status",
		CaseCancelled:      "tool.execute > tool-status > tool.cancel > tool-status > tool-status",
		CaseCancelledEarly: "tool.execute > tool.cancel > tool-status > tool-status",
		CaseRejected:       "tool.execute > tool-status",
		CaseNotIsolated:    "tool.execute > tool-status",
		CaseDeliveredAgain: "tool.execute > tool-status > tool.execute > tool-status",
		CaseDriveChanges:   "tool.execute > tool-status",
		CaseDriveRejection: "tool.execute > tool-status > drive-sync",
	}
	stated := map[string]string{}
	for _, c := range file.Cases {
		if c.Direction != "cli" {
			continue
		}
		var steps []string
		for _, step := range c.Steps {
			switch {
			case step.Expect != nil && step.Expect.Request != nil:
				steps = append(steps, path.Base(step.Expect.Request.Path))
			case step.Expect != nil:
				event, _ := step.Expect.Event.(map[string]any)
				steps = append(steps, fmt.Sprint(event["type"]))
			default:
				steps = append(steps, "neither an event nor a report")
			}
		}
		stated[c.Name] = strings.Join(steps, " > ")
	}
	if !maps.Equal(promised, stated) {
		t.Fatalf("the machine's names promise the steps\n%v\nthe case file states\n%v", promised, stated)
	}
	machine, _ := stubMachine(t)
	for name := range promised {
		if _, err := machine.Play(name); err != nil {
			t.Errorf("the case %s cannot be played: %v", name, err)
		}
	}
}

type scriptedEngine struct {
	mu     sync.Mutex
	passed []string
	stream chan string
}

func (s *scriptedEngine) opened() chan string {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.stream = make(chan string)
	return s.stream
}

func (s *scriptedEngine) newest() chan string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.stream
}

func (s *scriptedEngine) note(what string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.passed = append(s.passed, what)
}

func (s *scriptedEngine) log() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.passed)
}

func (s *scriptedEngine) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/v1/client/events" {
		body, _ := io.ReadAll(r.Body)
		var report struct {
			Kind  string `json:"kind"`
			Phase string `json:"phase"`
		}
		_ = json.Unmarshal(body, &report)
		s.note(strings.TrimSpace("report " + strings.TrimPrefix(r.URL.Path, "/v1/client/") + " " + report.Kind + " " + report.Phase))
		r.Body = io.NopCloser(bytes.NewReader(body))
		acknowledge(w, r)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	first := connected
	if r.URL.Query().Get("resume") == "true" {
		first = resumed
	}
	frames := s.opened()
	_, _ = io.WriteString(w, first)
	w.(http.Flusher).Flush()
	for {
		select {
		case frame := <-frames:
			_, _ = io.WriteString(w, frame)
			w.(http.Flusher).Flush()
		case <-r.Context().Done():
			return
		}
	}
}

func (s *scriptedEngine) sends(t *testing.T, machine *Machine, messageID, kind, payload string) Event {
	t.Helper()
	s.note("event " + kind)
	late := time.After(10 * time.Second)
	select {
	case s.newest() <- event(messageID, kind, payload):
	case <-late:
		t.Fatalf("the test server's newest stream took no %s", kind)
	}
	select {
	case sent := <-machine.Events:
		return sent
	case <-late:
		t.Fatalf("the machine was handed no %s", kind)
		return Event{}
	}
}

func scriptedMachine(t *testing.T) (*Machine, *scriptedEngine) {
	engine := &scriptedEngine{}
	server := httptest.NewServer(engine)
	t.Cleanup(server.Close)
	cli := NewCLI(t)
	cli.BaseURL, cli.InstanceID, cli.CredentialID, cli.Key = server.URL, "inst_example", "ccred_example", "tetral_ck_"+strings.Repeat("Q", 43)
	machine := NewMachine(cli, protocol.Capabilities{})
	t.Cleanup(machine.Close)
	if err := machine.Connect(t.Context()); err != nil {
		t.Fatal(err)
	}
	return machine, engine
}

const (
	address      = `"session_id":"sess_example","binding_id":"bind_example","task_id":"task_example"`
	policy       = `{"schema_version":1,"filesystem":{"rules":[{"path":"/","access":"read"}]},"network":{"mode":"disabled"}}`
	runCommand   = `{` + address + `,"tool_use_event_id":"evt_command","tool":"exec_command","input":{"cmd":"cat"},"sandbox_policy":` + policy + `}`
	makeEdit     = `{` + address + `,"tool_use_event_id":"evt_command","tool":"edit","input":{"path":"a.txt","old_string":"a","new_string":"b"},"sandbox_policy":` + policy + `}`
	writeInput   = `{` + address + `,"tool_use_event_id":"evt_write","chars":"x","write_seq":1}`
	noOutput     = `{"text":"","total_bytes":0,"total_lines":0,"returned_bytes":0,"truncated":false}`
	stillRuns    = `"result":{"task_id":"task_example","exit_code":null,"signal":null,"timed_out":false,"stdout":` + noOutput + `,"stderr":` + noOutput + `,"duration_ms":12`
	runningBody  = `{"schema_version":1,"tool":"exec_command","status":"running","truncated":false,"error":null,` + stillRuns + `}}`
	endedBody    = `{"schema_version":1,"tool":"exec_command","status":"success","truncated":false,"error":null,"result":{"task_id":"task_example","exit_code":0,"signal":null,"timed_out":false,"stdout":` + noOutput + `,"stderr":` + noOutput + `,"duration_ms":12},"metrics":{"wall_time_ms":20,"queued_ms":1,"drive_wait_ms":0,"run_ms":12,"sync_ms":0}}`
	wroteBody    = `{"schema_version":1,"tool":"stdin","status":"running","truncated":false,"error":null,` + stillRuns + `,"written_bytes":1}}`
	stillUploads = `{"schema_version":1,"tool":"exec_command","status":"success","truncated":false,"error":null,"result":{"task_id":"task_example","exit_code":0,"signal":null,"timed_out":false,"stdout":` + noOutput + `,"stderr":` + noOutput + `,"duration_ms":12},"metrics":{"wall_time_ms":30020,"queued_ms":1,"drive_wait_ms":0,"run_ms":12,"sync_ms":30000},"drive_sync":{"committed":0,"deleted":0,"rejected":[],"not_synced":[{"path":"/tetral/sessions/sess_example/drives/drive_team_ai/a.txt","reason":"uploading"}]}}`
	driveNotice  = `{"protocol_version":1,"connection_id":"conn_example","message_id":"notice_1","session_id":"sess_example","binding_id":"bind_example","drive_sync":{"committed":0,"deleted":0,"rejected":[{"path":"/tetral/sessions/sess_example/drives/drive_team_ai/a.txt","change":"write","reason":"conflict","current_version_id":"ver_example","current_writer":{"type":"api_actor","api_key_id":"key_example"}}],"not_synced":[]}}`
)

func reportOf(instruction, use, id, shape string) []byte {
	return fmt.Appendf(nil, `{"protocol_version":1,"connection_id":"conn_example","message_id":%q,"request_message_id":%q,%s,"tool_use_event_id":%q,%s}`,
		id, instruction, address, use, shape)
}

func running(instruction string) []byte {
	return reportOf(instruction, "evt_command", "report_running", `"kind":"execution","phase":"running","report_seq":1,"result":`+runningBody)
}

func ended(instruction string, seq int) []byte {
	return reportOf(instruction, "evt_command", "report_ended", fmt.Sprintf(`"kind":"execution","phase":"terminal","report_seq":%d,"result":%s`, seq, endedBody))
}

func played(t *testing.T, machine *Machine, name string) *Reaction {
	t.Helper()
	reaction, err := machine.Play(name)
	if err != nil {
		t.Fatal(err)
	}
	return reaction
}

func sent(t *testing.T, reaction *Reaction, report []byte) {
	t.Helper()
	if answer, err := reaction.Report(report); err != nil || answer.Status != http.StatusOK {
		t.Fatalf("the report %s = %d, %v; want it sent", report, answer.Status, err)
	}
}

func refused(t *testing.T, engine *scriptedEngine, err error, naming ...string) {
	t.Helper()
	if err == nil {
		t.Fatalf("the step was taken; want a refusal naming %q", naming)
	}
	for _, name := range naming {
		if !strings.Contains(err.Error(), name) {
			t.Fatalf("the refusal %q does not name %q", err, name)
		}
	}
}

func TestACaseIsPlayedInTheOrderOfItsStepsWithEnginesEventsBetweenItsReports(t *testing.T) {
	machine, engine := scriptedMachine(t)
	reaction := played(t, machine, CaseTookInput)
	command := engine.sends(t, machine, "msg_command", "tool.execute", runCommand)
	if err := reaction.Event(command); err != nil {
		t.Fatal(err)
	}
	sent(t, reaction, running("msg_command"))
	if err := reaction.End(); err == nil || !strings.Contains(err.Error(), "has 5 steps; the test played 2") {
		t.Fatalf("the end of a case with steps left = %v; want a refusal that counts them", err)
	}
	write := engine.sends(t, machine, "msg_write", "tool.stdin", writeInput)
	if err := reaction.Event(write); err != nil {
		t.Fatal(err)
	}
	sent(t, reaction, reportOf("msg_write", "evt_write", "reply_write", `"kind":"control","result":`+wroteBody))
	sent(t, reaction, ended("msg_command", 2))
	if err := reaction.End(); err != nil {
		t.Fatal(err)
	}
	want := []string{"report ready", "event tool.execute", "report tool-status execution running", "event tool.stdin",
		"report tool-status control", "report tool-status execution terminal"}
	if got := engine.log(); !slices.Equal(got, want) {
		t.Fatalf("the test server saw %q; want %q", got, want)
	}
	refused(t, engine, reaction.Event(write), "has no step left")
	_, err := reaction.Report(ended("msg_command", 2))
	refused(t, engine, err, "out of the case's order")
	if got := engine.log(); !slices.Equal(got, want) {
		t.Fatalf("after the case's end the test server saw %q; want %q", got, want)
	}
}

func TestACallFollowedThroughSeveralCasesEndsAsTheOneItsStepsTurnOutToBeAndAStepOfNoneIsRefusedAndNotSent(t *testing.T) {
	machine, engine := scriptedMachine(t)
	followed, err := machine.PlayAny(CaseEnded, CaseRanThenEnded, CaseCancelled)
	if err != nil {
		t.Fatal(err)
	}
	command := engine.sends(t, machine, "msg_command", "tool.execute", runCommand)
	if err := followed.Event(command); err != nil {
		t.Fatal(err)
	}
	if answer, err := followed.Report(running("msg_command")); err != nil || answer.Status != http.StatusOK {
		t.Fatalf("the running report = %d, %v; want it sent as a step of two of the cases", answer.Status, err)
	}
	if name, err := followed.End(); err == nil {
		t.Fatalf("with the command still running the call ended as %s; want no case played to its end", name)
	}
	write := engine.sends(t, machine, "msg_write", "tool.stdin", writeInput)
	refused(t, engine, followed.Event(write), "is the next step of none of the cases followed")
	_, err = followed.Report(running("msg_command"))
	refused(t, engine, err, "is the next step of none of the cases followed")
	if answer, err := followed.Report(ended("msg_command", 2)); err != nil || answer.Status != http.StatusOK {
		t.Fatalf("the end report = %d, %v; want it sent", answer.Status, err)
	}
	if name, err := followed.End(); err != nil || name != CaseRanThenEnded {
		t.Fatalf("the call ended as %q, %v; want %s", name, err, CaseRanThenEnded)
	}
	want := []string{"report ready", "event tool.execute", "report tool-status execution running", "event tool.stdin", "report tool-status execution terminal"}
	if got := engine.log(); !slices.Equal(got, want) {
		t.Fatalf("the test server saw %q; want %q", got, want)
	}
}

func TestAReportThatNoInstructionAskedForIsSentWhereItsCaseStatesItWithNoEventBeforeIt(t *testing.T) {
	machine, engine := scriptedMachine(t)
	reaction := played(t, machine, CaseDriveRejection)
	_, err := reaction.Report([]byte(driveNotice))
	refused(t, engine, err, "is step 3, out of the case's order at step 1")
	command := engine.sends(t, machine, "msg_command", "tool.execute", runCommand)
	if err := reaction.Event(command); err != nil {
		t.Fatal(err)
	}
	sent(t, reaction, reportOf("msg_command", "evt_command", "report_ended", `"kind":"execution","phase":"terminal","report_seq":1,"result":`+stillUploads))
	sent(t, reaction, []byte(driveNotice))
	if err := reaction.End(); err != nil {
		t.Fatal(err)
	}
	want := []string{"report ready", "event tool.execute", "report tool-status execution terminal", "report drive-sync"}
	if got := engine.log(); !slices.Equal(got, want) {
		t.Fatalf("the test server saw %q; want %q", got, want)
	}
}

func TestAnEventThatDiffersFromItsStepInAStatedFieldFailsTheStepWithTheFieldsName(t *testing.T) {
	machine, engine := scriptedMachine(t)
	reaction := played(t, machine, CaseEnded)
	edit := engine.sends(t, machine, "msg_edit", "tool.execute", makeEdit)
	refused(t, engine, reaction.Event(edit), "is not step 1", "/payload/tool")
	_, err := reaction.Report(ended("msg_edit", 1))
	refused(t, engine, err, "is step 2, out of the case's order at step 1")
	command := engine.sends(t, machine, "msg_command", "tool.execute", runCommand)
	if err := reaction.Event(command); err != nil {
		t.Fatalf("after a refused event the case's own event: %v", err)
	}
	sent(t, reaction, ended("msg_command", 1))
	if err := reaction.End(); err != nil {
		t.Fatal(err)
	}
}

func TestAReportTheCaseDoesNotStateAndAReportOutOfItsOrderAreRefusedAndNotSent(t *testing.T) {
	machine, engine := scriptedMachine(t)
	reaction := played(t, machine, CaseRanThenEnded)
	_, err := reaction.Report(running("msg_command"))
	refused(t, engine, err, "is step 2, out of the case's order at step 1")
	_, err = reaction.Report([]byte(driveNotice))
	refused(t, engine, err, "does not state the report", "at step 1")
	command := engine.sends(t, machine, "msg_command", "tool.execute", runCommand)
	if err := reaction.Event(command); err != nil {
		t.Fatal(err)
	}
	before := engine.log()
	_, err = reaction.Report(ended("msg_command", 2))
	refused(t, engine, err, "is step 3, out of the case's order at step 2")
	_, err = reaction.Report(ended("msg_command", 1))
	refused(t, engine, err, "is not step 2", "/phase")
	_, err = reaction.Report(running("msg_another"))
	refused(t, engine, err, "is not step 2", "/request_message_id")
	_, err = reaction.Report([]byte(driveNotice))
	refused(t, engine, err, "is not step 2")
	refused(t, engine, reaction.Event(command), "step 2 is a request", "out of the case's order")
	if got := engine.log(); !slices.Equal(got, before) {
		t.Fatalf("the test server saw %q; want no refused report, %q", got, before)
	}
	sent(t, reaction, running("msg_command"))
	_, err = reaction.Report(running("msg_command"))
	refused(t, engine, err, "is step 2, out of the case's order at step 3")
	sent(t, reaction, ended("msg_command", 2))
	if err := reaction.End(); err != nil {
		t.Fatal(err)
	}
	if got, want := engine.log(), append(before, "report tool-status execution running", "report tool-status execution terminal"); !slices.Equal(got, want) {
		t.Fatalf("the test server saw %q; want %q", got, want)
	}
}

func TestAnInstructionDeliveredAgainIsTakenOnlyAsTheSameInstructionAndBothDeliveriesAreRecorded(t *testing.T) {
	machine, engine := scriptedMachine(t)
	reaction := played(t, machine, CaseDeliveredAgain)
	first := engine.sends(t, machine, "msg_command", "tool.execute", runCommand)
	if err := reaction.Event(first); err != nil {
		t.Fatal(err)
	}
	sent(t, reaction, running("msg_command"))
	another := engine.sends(t, machine, "msg_another", "tool.execute", runCommand)
	refused(t, engine, reaction.Event(another), "is not step 3", "/message_id")
	if err := machine.Resume(t.Context()); err != nil {
		t.Fatal(err)
	}
	again := engine.sends(t, machine, "msg_command", "tool.execute", runCommand)
	if err := reaction.Event(again); err != nil {
		t.Fatal(err)
	}
	sent(t, reaction, ended("msg_command", 2))
	if err := reaction.End(); err != nil {
		t.Fatal(err)
	}
	var deliveries []string
	for _, delivery := range reaction.Deliveries {
		deliveries = append(deliveries, delivery.Envelope.MessageID)
	}
	if want := []string{"msg_command", "msg_command"}; !slices.Equal(deliveries, want) {
		t.Fatalf("the case recorded the deliveries %q; want %q", deliveries, want)
	}
	want := []string{"report ready", "event tool.execute", "report tool-status execution running", "event tool.execute", "event tool.execute",
		"report tool-status execution terminal"}
	if got := engine.log(); !slices.Equal(got, want) {
		t.Fatalf("the test server saw %q; want %q", got, want)
	}
}
