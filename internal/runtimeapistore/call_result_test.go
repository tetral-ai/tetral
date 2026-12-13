package runtimeapistore

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"reflect"
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/tetral-ai/tetral/internal/protocol"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/runtimefixture"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

func countedResults(t *testing.T) map[string]float64 {
	t.Helper()
	metrics, err := runtimecontrol.MachineCallResultMetrics()(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	counted := map[string]float64{}
	for _, metric := range metrics {
		counted[metric.Labels[0].Value+" "+metric.Labels[1].Value] = metric.Value
	}
	return counted
}

func (h *heldThread) settles(toolUse string) (*agentcontrollerv1.SettleMachineCallResultResponse, error) {
	return h.store.SettleMachineCallResult(h.caller, &agentcontrollerv1.SettleMachineCallResultRequest{Scope: h.scope, ToolUseEventId: toolUse})
}

func (h *heldThread) awaits(ctx context.Context, toolUse string) (*agentcontrollerv1.AwaitToolCallResponse, error) {
	return h.store.AwaitToolCall(ctx, &agentcontrollerv1.AwaitToolCallRequest{Scope: h.scope, ToolUseEventId: toolUse})
}

func (h *heldThread) storedResult(toolUse string) (string, string) {
	h.t.Helper()
	var event, part string
	if err := h.admin.QueryRowContext(h.ctx, `SELECT event.payload_json, part.data_json FROM session_events event
		 JOIN session_tool_calls call ON call.workspace_id = event.workspace_id AND call.session_id = event.session_id AND call.result_event_id = event.event_id
		 JOIN session_message_parts part ON part.workspace_id = call.workspace_id AND part.model_tool_call_id = call.model_tool_call_id AND part.part_kind = 'tool_result'
		 JOIN session_messages message ON message.workspace_id = part.workspace_id AND message.message_id = part.message_id AND message.session_id = call.session_id
		WHERE call.session_id = $1 AND call.tool_use_event_id = $2`, h.session, toolUse).Scan(&event, &part); err != nil {
		h.t.Fatalf("the stored result of %s: %v", toolUse, err)
	}
	return event, part
}

func refusedAs(err error, code codes.Code) bool { return status.Code(err) == code }

func TestAMachineCallHasOneResultThatTheSettlementOfItsCallWritesOnceAndNoOtherWriterWrites(t *testing.T) {
	h := newEngineBench(t).threadOf("results")
	h.startRun(h.say("build and test"))
	uses := h.askedWith(
		commandOn(h.laptop.ComputerID, "toolu_built", "make", "allow"),
		commandOn(h.laptop.ComputerID, "toolu_refused", "make test", "allow"),
		commandOn(h.laptop.ComputerID, "toolu_sent", "make lint", "allow"),
		commandOn(h.laptop.ComputerID, "toolu_unadmitted", "make docs", "allow"),
	)
	built, refused, sent, unadmitted := uses[0], uses[1], uses[2], uses[3]
	builtTask := h.admit(built, h.laptop.ComputerID, "make")
	h.admit(refused, h.laptop.ComputerID, "make test")
	h.admit(sent, h.laptop.ComputerID, "make lint")
	builtSent, refusedSent := h.instructions(built)[0], h.instructions(refused)[0]

	h.reports(commandReport("terminal", builtTask, 1, 0, "built\n"), builtSent, built)
	h.reports(commandReport("terminal", builtTask, 1, 0, "built\n"), builtSent, built)
	h.reports(commandReport("running", builtTask, 2, nil, "late\n"), builtSent, built)
	h.reports(map[string]any{"kind": "execution", "phase": "rejected", "error": map[string]any{"code": "invalid_input", "message": "invalid input"}}, refusedSent, refused)

	settledUnread := callRows{Call: "resolving allow", Machine: "terminal_unconsumed", Record: true, Task: ""}
	if rows := h.rowsOf(built); !reflect.DeepEqual(rows, settledUnread) {
		t.Fatalf("after its machine's reports the call is %+v; want %+v", rows, settledUnread)
	}
	answered, err := h.awaits(h.caller, built)
	if err != nil || answered.GetSettled() == nil || proto.Size(answered.GetSettled()) != 0 {
		t.Fatalf("the wait for a settled call answered %v, %v; want that it is settled, with no field", answered, err)
	}
	written, err := h.store.SettleToolResult(h.caller, &agentcontrollerv1.SettleToolResultRequest{Scope: h.scope,
		Settlement: &agentcontrollerv1.RuntimeToolSettlement{ToolUseEventId: built, OutputJson: new(`"written by the Runtime"`)}})
	if !refusedAs(err, codes.FailedPrecondition) {
		t.Fatalf("the Runtime's own result for a machine call answered %v, %v; want FailedPrecondition", written, err)
	}
	if rows := h.rowsOf(built); !reflect.DeepEqual(rows, settledUnread) {
		t.Fatalf("after the refused result of the Runtime the call is %+v; want %+v", rows, settledUnread)
	}

	before := countedResults(t)
	first, err := h.settles(built)
	if err != nil || first.GetSettled() == nil {
		t.Fatalf("the result of the built command: %v, %v", first, err)
	}
	again, err := h.settles(built)
	if err != nil || !proto.Equal(again.GetSettled().GetResult(), first.GetSettled().GetResult()) {
		t.Fatalf("the result asked again is %v, %v; want the stored one %v", again, err, first.GetSettled().GetResult())
	}
	rows := h.rowsOf(built)
	rows.Results[0] = wallTime.ReplaceAllString(rows.Results[0], "Wall time: N seconds")
	rows.ResultIDs = nil
	if want := (callRows{Call: "resolved allow", Machine: "consumed", Consumed: true, Parts: 1,
		Results: []string{"ok text:Wall time: N seconds\nProcess exited with code 0\nStdout:\nbuilt\n"}}); !reflect.DeepEqual(rows, want) {
		t.Fatalf("after its result the call is %+v; want %+v", rows, want)
	}
	if answered, err := h.awaits(h.caller, built); !refusedAs(err, codes.FailedPrecondition) {
		t.Fatalf("the wait for a call whose result is written answered %v, %v; want FailedPrecondition", answered, err)
	}
	if settled, err := h.settles(refused); err != nil || settled.GetSettled().GetResult().GetOutputJson() != `"The tool call was not executed: invalid input"` || !settled.GetSettled().GetResult().GetIsError() {
		t.Fatalf("the result of the refused command: %v, %v", settled, err)
	}
	after := countedResults(t)
	if success, rejected := after["exec_command success"]-before["exec_command success"], after["exec_command rejected"]-before["exec_command rejected"]; success != 1 || rejected != 1 {
		t.Fatalf("the results counted are %v success and %v rejected (%v, before %v); want one of each", success, rejected, after, before)
	}

	for name, call := range map[string]string{"whose instruction is sent": sent, "that was not admitted": unadmitted} {
		was := h.rowsOf(call)
		if settled, err := h.settles(call); !refusedAs(err, codes.FailedPrecondition) {
			t.Fatalf("the result of a call %s answered %v, %v; want FailedPrecondition", name, settled, err)
		}
		if rows := h.rowsOf(call); !reflect.DeepEqual(rows, was) || len(rows.Results) != 0 {
			t.Fatalf("the refused result of a call %s left %+v; want %+v", name, rows, was)
		}
	}
}

func TestAnAdmissionTheDatabaseRefusesForGoodIsAnsweredInternalWithAnErrorRecordAndOneItMayMeetOnAskingAgainIsAnsweredUnavailableAndNeitherSendsAnything(t *testing.T) {
	t.Parallel()
	h := newEngineBench(t).threadOf("refused")
	var logged bytes.Buffer
	h.store.Logger = slog.New(slog.NewJSONHandler(&logged, nil))
	if _, err := h.admin.ExecContext(h.ctx, `CREATE FUNCTION refuse_dispatch() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF NEW.tool_use_event_id = TG_ARGV[0] THEN
    RAISE EXCEPTION 'refused' USING ERRCODE = TG_ARGV[1], TABLE = TG_ARGV[2];
  END IF;
  RETURN NEW;
END $$`); err != nil {
		t.Fatal(err)
	}
	for i, refusal := range []struct {
		state, table string
		want         codes.Code
		records      int
	}{
		{state: "23514", table: "session_tool_dispatches", want: codes.Internal, records: 1},
		{state: "23505", table: "session_runtime_tool_results", want: codes.Unavailable},
		{state: "40001", want: codes.Unavailable},
	} {
		use := h.askedWith(commandOn(h.laptop.ComputerID, fmt.Sprintf("toolu_refused_%d", i), "make", "allow"))[0]
		trigger := fmt.Sprintf("refuse_%d", i)
		if _, err := h.admin.ExecContext(h.ctx, fmt.Sprintf(`CREATE TRIGGER %s BEFORE INSERT ON session_tool_dispatches FOR EACH ROW EXECUTE FUNCTION refuse_dispatch('%s', '%s', '%s')`,
			trigger, use, refusal.state, refusal.table)); err != nil {
			t.Fatal(err)
		}
		was := h.rowsOf(use)
		command := commandFor(use, h.laptop.ComputerID, "make")
		command.Scope = h.scope
		admitted, err := h.store.AdmitToolCall(h.caller, command)
		if status.Code(err) != refusal.want {
			t.Fatalf("an admission refused by the database with %s answered %v, %v; want %v", refusal.state, admitted, err, refusal.want)
		}
		if records := failuresOf(t, &logged, use); records != refusal.records {
			t.Fatalf("an admission refused by the database with %s wrote %d failure records; want %d", refusal.state, records, refusal.records)
		}
		if now := h.rowsOf(use); !reflect.DeepEqual(now, was) {
			t.Fatalf("an admission refused by the database with %s left the call as %+v; want %+v", refusal.state, now, was)
		}
		if sent := h.instructions(use); len(sent) != 0 {
			t.Fatalf("an admission refused by the database with %s sent %+v; want nothing", refusal.state, sent)
		}
		if _, err := h.admin.ExecContext(h.ctx, `DROP TRIGGER `+trigger+` ON session_tool_dispatches`); err != nil {
			t.Fatal(err)
		}
		h.admit(use, h.laptop.ComputerID, "make")
		if sent := h.instructions(use); len(sent) != 1 {
			t.Fatalf("the admission of %s once the database takes it sent %+v; want one instruction", refusal.state, sent)
		}
	}
}

func failuresOf(t *testing.T, logged *bytes.Buffer, use string) int {
	t.Helper()
	count := 0
	for _, line := range strings.Split(strings.TrimSpace(logged.String()), "\n") {
		if line == "" {
			continue
		}
		var record map[string]any
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			t.Fatalf("a record %q: %v", line, err)
		}
		if record["msg"] == "runtimeapi.machine_call.failed" && record["tool.use.event.id"] == use {
			if record["level"] != "ERROR" || record["error.code"] != "internal_error" || record["operation"] != "admit_tool_call" {
				t.Fatalf("the failure record of %s is %v; want an ERROR internal_error of admit_tool_call", use, record)
			}
			count++
		}
	}
	return count
}

func TestARuntimeThatLostItsSessionIsAnsweredStaleForEveryCallRequestAndChangesNothing(t *testing.T) {
	t.Parallel()
	h := newEngineBench(t).threadOf("lost")
	task := h.commandThatKeepsRunning()
	uses := h.askedWith(
		commandOn(h.laptop.ComputerID, "toolu_built", "make", "allow"),
		commandOn(h.laptop.ComputerID, "toolu_next", "make test", "allow"),
		declared{Model: "toolu_write", Tool: "write_stdin", Input: `{"chars":"y\n","session_id":1000}`, Permission: "allow", Route: "machine_control"},
	)
	built, next, write := uses[0], uses[1], uses[2]
	builtTask := h.admit(built, h.laptop.ComputerID, "make")
	h.reports(commandReport("terminal", builtTask, 1, 0, "built\n"), h.instructions(built)[0], built)
	was := []callRows{h.rowsOf(built), h.rowsOf(next), h.rowsOf(write)}

	runtimefixture.Unbind(h.ctx, t, h.client, "default", h.session, h.binding)
	if held := runtimefixture.Bind(h.ctx, t, h.client, "default", h.session); held.BindingGeneration == h.binding.BindingGeneration {
		t.Fatalf("the Session is bound again at the generation %d it was held at", held.BindingGeneration)
	}

	settled, err := h.settles(built)
	if err != nil || settled.GetStale() == nil {
		t.Fatalf("the result asked by the Runtime that lost the Session answered %v, %v; want stale", settled, err)
	}
	waited, err := h.awaits(h.caller, built)
	if err != nil || waited.GetStale() == nil {
		t.Fatalf("its wait answered %v, %v; want stale", waited, err)
	}
	command := commandFor(next, h.laptop.ComputerID, "make test")
	command.Scope = h.scope
	admitted, err := h.store.AdmitToolCall(h.caller, command)
	if err != nil || admitted.GetStale() == nil {
		t.Fatalf("its admission of a command answered %v, %v; want stale", admitted, err)
	}
	control, err := h.store.AdmitToolControl(h.caller, &agentcontrollerv1.AdmitToolControlRequest{Scope: h.scope, ToolUseEventId: write, TaskId: task, Chars: "y\n"})
	if err != nil || control.GetStale() == nil {
		t.Fatalf("its admission of a write answered %v, %v; want stale", control, err)
	}
	for _, stale := range []proto.Message{settled.GetStale(), waited.GetStale(), admitted.GetStale(), control.GetStale()} {
		if proto.Size(stale) != 0 {
			t.Fatalf("a stale answer holds %v; want no field of the call", stale)
		}
	}
	if now := []callRows{h.rowsOf(built), h.rowsOf(next), h.rowsOf(write)}; !reflect.DeepEqual(now, was) {
		t.Fatalf("the requests of the Runtime that lost the Session left the calls as %+v; want %+v", now, was)
	}
	if sent := append(h.instructions(next), h.instructions(write)...); len(sent) != 0 {
		t.Fatalf("the requests of the Runtime that lost the Session sent the instructions %+v; want none", sent)
	}
}

func TestAnImageResultIsStoredAsItsReferenceAndOneThatStillCarriesBytesOfAnImageIsStoredAsAnError(t *testing.T) {
	var logged bytes.Buffer
	usual := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&logged, nil)))
	t.Cleanup(func() { slog.SetDefault(usual) })

	h := newEngineBench(t).threadOf("images")
	h.startRun(h.say("look at the pictures"))
	image := func(model, path string) declared {
		return declared{Model: model, Tool: "view_image", Input: `{"path":"` + path + `","computer_id":"` + h.laptop.ComputerID + `"}`, Permission: "allow", Route: "machine_tool"}
	}
	uses := h.askedWith(image("toolu_referred", "a.png"), image("toolu_carried", "b.png"))
	referred := func(received protocol.ReceivedToolStatus) (protocol.ReceivedToolStatus, error) {
		return received.WithAttachment([]byte(`{"attachment_id":"att_1","media_type":"image/png","size_bytes":5}`))
	}
	alone := map[string]any{"mime": "image/png", "size_bytes": 5, "data_base64": "aW1hZ2U="}
	withPreview := map[string]any{"mime": "image/png", "size_bytes": 5, "data_base64": "aW1hZ2U=", "preview": map[string]any{"scale": 2, "data_base64": "aW1hZ2U="}}
	answers := map[string]*agentcontrollerv1.RuntimeContextToolResult{}
	for index, use := range uses {
		h.admitted(&agentcontrollerv1.AdmitToolCallRequest{ToolUseEventId: use, ComputerId: h.laptop.ComputerID, Tool: "view_image",
			InputJson: `{"path":"` + []string{"a.png", "b.png"}[index] + `"}`, SandboxPolicyJson: sandboxOfTheProject})
		report := map[string]any{"kind": "execution", "phase": "terminal", "report_seq": 1, "result": map[string]any{
			"schema_version": 1, "tool": "view_image", "status": "success", "truncated": false, "error": nil,
			"result":  []map[string]any{alone, withPreview}[index],
			"metrics": map[string]any{"wall_time_ms": 12, "queued_ms": 1, "drive_wait_ms": 0, "run_ms": 10, "sync_ms": 0}}}
		h.reports(report, h.instructions(use)[0], use, referred)
		settled, err := h.settles(use)
		if err != nil || settled.GetSettled() == nil {
			t.Fatalf("the result of the image %d: %v, %v", index, settled, err)
		}
		answers[use] = settled.GetSettled().GetResult()
	}
	referredEvent, referredPart := h.storedResult(uses[0])
	carriedEvent, carriedPart := h.storedResult(uses[1])
	for _, stored := range []string{referredEvent, referredPart, carriedEvent, carriedPart, answers[uses[0]].String(), answers[uses[1]].String()} {
		if strings.Contains(stored, "data_base64") || strings.Contains(stored, "aW1hZ2U") {
			t.Fatalf("a stored result or an answer holds bytes of an image: %s", stored)
		}
	}
	if want := `{"content":[{"source":{"attachment_id":"att_1","media_type":"image/png","size_bytes":5,"type":"attachment"},"type":"image"}],"is_error":false,"tool_use_id":"` + uses[0] + `","type":"agent.tool_result"}`; referredEvent != want || !strings.Contains(referredPart, `"attachmentRef":"att_1"`) || answers[uses[0]].GetIsError() {
		t.Fatalf("the image that was referred to is stored as the event %s and the part %s (%v); want the event %s", referredEvent, referredPart, answers[uses[0]], want)
	}
	if !answers[uses[1]].GetIsError() || answers[uses[1]].GetOutputJson() != `"The tool returned an invalid result."` {
		t.Fatalf("the result that carried the bytes of an image is %v; want the error that the tool returned an invalid result", answers[uses[1]])
	}
	if records := strings.Count(logged.String(), `"tool_result.bytes_rejected"`); records != 1 || !strings.Contains(logged.String(), uses[1]) {
		t.Fatalf("the log holds %d records of rejected bytes: %s; want one, for the call %s", records, logged.String(), uses[1])
	}
}
