package integration

import (
	"slices"
	"testing"

	"github.com/tetral-ai/tetral/integration/enginetest"
	"github.com/tetral-ai/tetral/internal/queue"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/sessionfixture"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
)

type childTask struct {
	f        *machineTools
	s, c     *toolSession
	task     string
	terminal func()
}

func childWithBackgroundTask(t *testing.T, options ...machineToolsOption) childTask {
	t.Helper()
	f := newMachineTools(t, options...)
	s := f.session()
	c, _ := s.child("worker")
	computerID, stream := s.preparedUserComputer("laptop")
	use, task := c.admitted(computerID, "sleep 600")
	instruction, _ := stream.execute()
	running := execution(stream.connectionID, "report_running", instruction, "running", 1, execEnvelope("running", task, ""))
	terminal := execution(stream.connectionID, "report_terminal", instruction, "terminal", 2, execEnvelope("success", task, "done"))
	stream.held(enginetest.CaseRanThenEnded, instruction, running, terminal)
	stream.acked(running, "report_running")
	settled, err := f.runtime.Bridge.SettleToolResult(f.ctx, sessionfixture.BridgeToolSettlementRequestForTest(c.scope,
		sessionfixture.BridgeCompletedToolSettlementForTest(use, "running in the background")))
	if err != nil {
		t.Fatal(err)
	}
	sessionfixture.BridgeRequireToolSettlementOutcomeForTest(t, settled, "committed")
	ended, err := f.runtime.Bridge.WriteRequestEnd(f.ctx, &bridgev1.WriteRequestEndRequest{Scope: c.scope, RuntimeWriteId: "rwrite_end_" + c.request,
		ModelRequestId: c.request, FinishReason: "stop"})
	if err != nil || ended.GetCommitted() == nil {
		t.Fatalf("end the child's model request = %v, %v", ended, err)
	}
	return childTask{f: f, s: s, c: c, task: task, terminal: func() { stream.acked(terminal, "report_terminal") }}
}

func (b childTask) notification(t *testing.T) (string, []string) {
	t.Helper()
	input := queue.FormatTaskNotificationRuntimeInputID(b.task)
	if n := b.f.count(`SELECT count(*) FROM session_runtime_inbox WHERE runtime_input_id=$1 AND session_thread_id=$2`, input, b.c.thread); n != 1 {
		t.Fatalf("%d task notifications of the child; want 1", n)
	}
	status := b.f.row(`SELECT status FROM session_runtime_inbox WHERE runtime_input_id=$1`, input)["status"].(string)
	rows, err := b.f.admin.QueryContext(b.f.ctx, `SELECT status FROM queue_jobs WHERE kind=$1 AND payload_json::jsonb->>'runtime_input_id'=$2 ORDER BY created_at`, queue.KindRuntimeInput, input)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	var jobs []string
	for rows.Next() {
		var job string
		if err := rows.Scan(&job); err != nil {
			t.Fatal(err)
		}
		jobs = append(jobs, job)
	}
	return status, jobs
}

func TestAnInterruptThatDoesNotCloseAChildLeavesItsTaskNotificationDeliverable(t *testing.T) {
	interrupt := func(t *testing.T, b childTask) {
		t.Helper()
		source := "evt_interrupt_" + b.c.thread
		seedBridgeAPIEvent(t, b.f.admin, string(b.f.ws), b.s.id, b.s.thread, source, sessionfixture.NextBridgeAPIEventSequenceForTest(t, b.f.admin, b.s.id, b.s.thread),
			"agent.tool_use", `{"type":"agent.tool_use","name":"interrupt_agent","input":{"task_name":"task_`+b.c.thread+`"}}`)
		b.f.exec(`UPDATE session_events SET visibility='public',session_visible=true WHERE session_id=$1 AND event_id=$2`, b.s.id, source)
		sessionfixture.SeedBridgeAPIAllowedToolRoute(t, b.f.admin, string(b.f.ws), b.s.id, b.s.thread, source)
		admitted, err := b.f.runtime.Bridge.AdmitChildInterrupt(b.f.ctx, &bridgev1.AdmitChildInterruptRequest{Scope: b.s.scope, SourceToolUseEventId: source,
			TargetChildThreadId: b.c.thread, Action: bridgev1.ChildControlAction_CHILD_CONTROL_ACTION_INTERRUPT})
		if err != nil || admitted.GetCommitted().GetControlOperationId() == "" {
			t.Fatalf("admit the interrupt = %v, %v", admitted, err)
		}
	}
	requireDeliverable := func(t *testing.T, b childTask, when string) {
		t.Helper()
		if status, jobs := b.notification(t); status != "queued" || !slices.Equal(jobs, []string{queue.StatusPending}) {
			t.Fatalf("the task notification %s = %s with jobs %v; want queued with its one pending job", when, status, jobs)
		}
	}

	t.Run("the task ended before the interrupt", func(t *testing.T) {
		b := childWithBackgroundTask(t)
		b.terminal()
		requireDeliverable(t, b, "before the interrupt")
		interrupt(t, b)
		requireDeliverable(t, b, "after the interrupt's admission")
	})
	t.Run("the task ends while the interrupt waits for its commit", func(t *testing.T) {
		b := childWithBackgroundTask(t)
		interrupt(t, b)
		b.terminal()
		requireDeliverable(t, b, "written while the interrupt waits")
	})
}
