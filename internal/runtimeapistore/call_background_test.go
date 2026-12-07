package runtimeapistore

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/tetral-ai/tetral/internal/deliverystore"
	"github.com/tetral-ai/tetral/internal/runtimeinput"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

type backgroundCommand struct {
	use  string
	task string
	sent sentInstruction
}

func (h *heldThread) unannounced() backgroundCommand {
	h.t.Helper()
	use, task, sent := h.commandAt(h.laptop, "allow")
	h.reports(commandReport("running", task, 1, nil, "started\n"), sent, use)
	return backgroundCommand{use, task, sent}
}

func (h *heldThread) announced() backgroundCommand {
	h.t.Helper()
	command := h.unannounced()
	if session := h.settled(command.use).GetModelSessionId(); session != 1000 {
		h.t.Fatalf("the command that keeps running is the model's session %d; want 1000", session)
	}
	return command
}

func (h *heldThread) processEnds(command backgroundCommand) {
	h.t.Helper()
	h.reports(commandReport("terminal", command.task, 2, 0, "started\nended\n"), command.sent, command.use)
}

func (h *heldThread) jobOf(command backgroundCommand) string {
	h.t.Helper()
	var status string
	var session sql.NullInt64
	var notice sql.NullString
	if err := h.admin.QueryRowContext(h.ctx, `SELECT task.status, task.model_session_id,
		(SELECT inbox.status FROM session_runtime_inbox inbox WHERE inbox.session_id = task.session_id AND inbox.runtime_input_id = $3)
		FROM session_background_tasks task WHERE task.session_id = $1 AND task.task_id = $2`,
		h.session, command.task, runtimeinput.TaskNotificationID(command.task)).Scan(&status, &session, &notice); err != nil {
		h.t.Fatalf("the job of %s: %v", command.task, err)
	}
	owed := false
	for _, input := range h.owed() {
		owed = owed || input.RuntimeInputID == runtimeinput.TaskNotificationID(command.task)
	}
	var cancels int
	if err := h.admin.QueryRowContext(h.ctx, `SELECT count(*) FROM session_tool_dispatches WHERE session_id = $1 AND task_id = $2 AND type = 'tool.cancel'`, h.session, command.task).Scan(&cancels); err != nil {
		h.t.Fatal(err)
	}
	picture := status + ", session "
	if session.Valid {
		picture += fmt.Sprint(session.Int64)
	} else {
		picture += "none"
	}
	picture += ", notice " + map[bool]string{true: notice.String, false: "none"}[notice.Valid]
	if owed {
		picture += ", owed to the Runtime"
	}
	return picture + fmt.Sprintf(", %d cancels", cancels)
}

func (h *heldThread) takes(command backgroundCommand) {
	h.t.Helper()
	for _, owed := range h.owed() {
		if owed.RuntimeInputID == runtimeinput.TaskNotificationID(command.task) {
			if result := h.carry(owed); result.Status != deliverystore.RuntimeDeliveryAccepted {
				h.t.Fatalf("the delivery of the notice of %s ended %+v", command.task, result)
			}
			return
		}
	}
	h.t.Fatalf("the Session is owed %+v; want the notice of %s", h.owed(), command.task)
}

func (h *heldThread) tells(command backgroundCommand) (*agentcontrollerv1.CommitTaskNotificationResultResponse, error) {
	h.t.Helper()
	input := runtimeinput.TaskNotificationID(command.task)
	if h.run == "" {
		running, err := h.store.WriteEvent(h.caller, &agentcontrollerv1.WriteEventRequest{Scope: h.scope, RuntimeWriteId: "run:" + input,
			EventType: "session.status_running", PayloadJson: `{"type":"session.status_running"}`, RunInputIds: []string{input}})
		if err != nil || running.GetCommitted() == nil {
			h.t.Fatalf("the start of the run of the notice: %v, %v", running, err)
		}
		h.run = running.GetCommitted().GetEventId()
	}
	return h.store.CommitTaskNotificationResult(h.caller, &agentcontrollerv1.CommitTaskNotificationResultRequest{Scope: h.scope, RuntimeInputId: input})
}

func (h *heldThread) entries() int {
	h.t.Helper()
	var entries int
	if err := h.admin.QueryRowContext(h.ctx, `SELECT count(*) FROM session_messages WHERE session_id = $1`, h.session).Scan(&entries); err != nil {
		h.t.Fatal(err)
	}
	return entries
}

func TestEachEventLeavesACommandInTheBackgroundAsItsStateSays(t *testing.T) {
	t.Parallel()
	bench := newEngineBench(t)
	thread := 0
	on := func(t *testing.T) *heldThread {
		thread++
		h := bench.threadOf(fmt.Sprintf("background_%d", thread))
		h.t = t
		return h
	}
	is := func(t *testing.T, h *heldThread, command backgroundCommand, when, want string) {
		t.Helper()
		if job := h.jobOf(command); job != want {
			t.Fatalf("%s the command is: %s; want: %s", when, job, want)
		}
	}
	const (
		unannounced      = "running, session none, notice none, 0 cancels"
		running          = "running, session 1000, notice none, 0 cancels"
		endedUnannounced = "completed, session none, notice queued, 0 cancels"
		endedOwed        = "completed, session 1000, notice queued, owed to the Runtime, 0 cancels"
		lostUnannounced  = "unknown_outcome, session none, notice queued, 0 cancels"
		lostOwed         = "unknown_outcome, session 1000, notice queued, owed to the Runtime, 0 cancels"
		taken            = "completed, session 1000, notice accepted, 0 cancels"
	)

	t.Run("the result of a command that runs tells its session, and the result of one that ended tells its end and cancels the notice", func(t *testing.T) {
		h := on(t)
		command := h.unannounced()
		is(t, h, command, "before its result", unannounced)
		settled := h.settled(command.use)
		if result := wallTime.ReplaceAllString(settled.GetResult().GetOutputJson(), "Wall time: N seconds"); result != `"Wall time: N seconds\nProcess running with session ID 1000\nStdout:\nstarted\n"` || settled.GetModelSessionId() != 1000 {
			t.Fatalf("the result of a command that runs is %v; want its output so far and the session 1000", settled)
		}
		is(t, h, command, "after its result", running)

		h = on(t)
		command = h.unannounced()
		h.processEnds(command)
		is(t, h, command, "after it ended with no result written", endedUnannounced)
		settled = h.settled(command.use)
		if settled.ModelSessionId != nil || wallTime.ReplaceAllString(settled.GetResult().GetOutputJson(), "Wall time: N seconds") != `"Wall time: N seconds\nProcess exited with code 0\nStdout:\nstarted\nended\n"` {
			t.Fatalf("the result of a command that ended before its result was written is %v; want its end and no session", settled)
		}
		is(t, h, command, "after the result of the ended command", "completed, session none, notice cancelled, 0 cancels")
	})

	t.Run("the end of the process makes a notice that is owed only once the call has its result", func(t *testing.T) {
		h := on(t)
		command := h.announced()
		h.processEnds(command)
		is(t, h, command, "after the announced command ended", endedOwed)
		h.processEnds(command)
		is(t, h, command, "after its end was reported again", endedOwed)
	})

	t.Run("the end of the machine's connection ends a command with an unknown outcome", func(t *testing.T) {
		h := on(t)
		command := h.unannounced()
		h.endConnection(command.sent.Connection)
		is(t, h, command, "after the connection of the unannounced command ended", lostUnannounced)
		settled := h.settled(command.use)
		if settled.ModelSessionId != nil || !settled.GetResult().GetIsError() || settled.GetResult().GetOutputJson() != `"computer offline, result unknown: the call may have run; check effects before retrying."` {
			t.Fatalf("the result of a command whose machine was lost before its result was written is %v; want the unknown outcome and no session", settled)
		}
		is(t, h, command, "after its result", "unknown_outcome, session none, notice cancelled, 0 cancels")

		h = on(t)
		command = h.announced()
		h.endConnection(command.sent.Connection)
		is(t, h, command, "after the connection of the announced command ended", lostOwed)

		h = on(t)
		command = h.announced()
		h.processEnds(command)
		h.endConnection(command.sent.Connection)
		is(t, h, command, "after the connection of an ended command ended", endedOwed)

		h = on(t)
		command = h.unannounced()
		h.processEnds(command)
		h.endConnection(command.sent.Connection)
		is(t, h, command, "after the connection of an ended and unannounced command ended", endedUnannounced)
	})

	t.Run("the commit of the notice writes one entry that the server words, and a repeat answers that entry", func(t *testing.T) {
		for name, lose := range map[string]bool{"of a command that ended": false, "of a command whose machine was lost": true} {
			h := on(t)
			command := h.announced()
			if lose {
				h.endConnection(command.sent.Connection)
			} else {
				h.processEnds(command)
			}
			h.rest("end_turn")
			if delivered := h.deliver(); len(delivered) != 1 || !strings.HasPrefix(delivered[0], "task_notification ") {
				t.Fatalf("delivered %q; want the notice %s", delivered, name)
			}
			before := h.entries()
			told, err := h.tells(command)
			if err != nil || told.GetCommitted() == nil || told.GetCommitted().GetTaskId() != command.task {
				t.Fatalf("the commit of the notice %s answered %v, %v", name, told, err)
			}
			text := map[bool]string{
				false: "Process with session ID 1000 has ended.\nWall time: N seconds\nProcess exited with code 0\nStdout:\nstarted\nended\n",
				true:  "Process with session ID 1000 ended with an unknown outcome because its machine connection ended.",
			}[lose]
			entry := told.GetCommitted().GetCommittedEntry()
			encoded, _ := json.Marshal(map[string]string{"text": text, "type": "text"})
			if entry.GetKind() != "runtime_notification" || entry.GetInputKey() != runtimeinput.TaskNotificationID(command.task) || len(entry.GetPartsJson()) != 1 || wallTime.ReplaceAllString(entry.GetPartsJson()[0], "Wall time: N seconds") != string(encoded) {
				t.Fatalf("the entry of the notice %s is %v; want a notification of the Runtime with the text %q", name, entry, text)
			}
			again, err := h.tells(command)
			if err != nil || !proto.Equal(again.GetCommitted(), told.GetCommitted()) {
				t.Fatalf("the commit of the notice %s asked again answered %v, %v; want the stored entry %v", name, again, err, told.GetCommitted())
			}
			if after := h.entries(); after != before+1 {
				t.Fatalf("the commits of the notice %s left %d entries; want %d", name, after, before+1)
			}
			want := map[bool]string{false: "completed", true: "unknown_outcome"}[lose] + ", session 1000, notice committed, 0 cancels"
			is(t, h, command, "after the commit of its notice", want)
		}
	})

	t.Run("an interrupt and the end of the turn after the call has its result leave the command as it is", func(t *testing.T) {
		h := on(t)
		command := h.announced()
		h.interrupt()
		is(t, h, command, "after an interrupt", running)
		h.processEnds(command)
		is(t, h, command, "after it then ended", endedOwed)

		h = on(t)
		command = h.announced()
		h.processEnds(command)
		h.interrupt()
		is(t, h, command, "after an interrupt that met its queued notice", endedOwed)

		h = on(t)
		command = h.announced()
		h.processEnds(command)
		h.keeps = true
		h.interrupt()
		is(t, h, command, "after the delivery of an interrupt that the Runtime has yet to commit", "completed, session 1000, notice queued, 0 cancels")
		if err := h.commitsTheInterrupt(h.kept); err != nil {
			t.Fatalf("the commit of the interrupt: %v", err)
		}
		is(t, h, command, "after the commit of that interrupt", endedOwed)

		h = on(t)
		command = h.announced()
		h.processEnds(command)
		h.takes(command)
		is(t, h, command, "after the Runtime took its notice during the run", taken)
		h.interrupt()
		is(t, h, command, "after an interrupt that met the notice the Runtime holds", taken)
		if told, err := h.tells(command); err != nil || told.GetCommitted().GetTaskId() != command.task {
			t.Fatalf("the commit of the notice the interrupt left answered %v, %v", told, err)
		}
		is(t, h, command, "after the commit of the notice the interrupt left", "completed, session 1000, notice committed, 0 cancels")
	})

	t.Run("a termination leaves a running command running and cancels the notice of its end", func(t *testing.T) {
		h := on(t)
		command := h.announced()
		h.terminate()
		is(t, h, command, "after the termination", running)
		h.processEnds(command)
		is(t, h, command, "after it ended on the terminated thread", "completed, session 1000, notice cancelled, 0 cancels")

		h = on(t)
		command = h.announced()
		h.processEnds(command)
		h.terminate()
		is(t, h, command, "after the termination met its queued notice", "completed, session 1000, notice cancelled, 0 cancels")
	})
}
