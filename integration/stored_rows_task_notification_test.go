package integration

import (
	"testing"
	"time"

	"github.com/tetral-ai/tetral/integration/enginetest"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/queue"
	agentruntimev1 "github.com/tetral-ai/tetral/services/agent-runtime/gen/tetral/agent_runtime/v1"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
	jobrunner "github.com/tetral-ai/tetral/services/job-runner"
	tetralqueue "github.com/tetral-ai/tetral/services/queue"
)

func TestAReloadAfterATaskNotificationsCommitInAnOpenRunNamesTheRun(t *testing.T) {
	f := newMachineTools(t)
	s := f.session()
	computerID, stream := s.preparedUserComputer("laptop")
	_, task := s.admitted(computerID, "sleep 60")
	instruction, _ := stream.execute()
	runningReport := execution(stream.connectionID, "report_running", instruction, "running", 1, execEnvelope("running", task, ""))
	terminalReport := execution(stream.connectionID, "report_terminal", instruction, "terminal", 2, execEnvelope("success", task, "done"))
	stream.held(enginetest.CaseRanThenEnded, instruction, runningReport, terminalReport)
	stream.acked(runningReport, "report_running")
	stream.acked(terminalReport, "report_terminal")

	input := queue.FormatTaskNotificationRuntimeInputID(task)
	runtimePod := &recordingRuntimeCommandSender{result: jobrunner.RuntimeDeliveryResult{Status: jobrunner.RuntimeDeliveryAccepted}}
	runner := &jobrunner.JobRunner{Queue: tetralqueue.NewServer(queue.NewPostgreSQLStore(f.owner), nil),
		Deliverer: jobrunner.RuntimePodDirectDeliverer{Store: fixtureRuntimeDeliveryStore(dbconnect.NewClientForTesting(f.workloads.DB), f.admin, 9090), Sender: runtimePod},
		Config:    jobrunner.JobRunnerConfig{LeaseOwner: "task-notification-reload", MaxJobs: 1, LeaseDuration: time.Minute, HeartbeatInterval: time.Hour}}
	if active, err := acquireAndJoinJobRunnerActive(f.ctx, runner); err != nil || !active {
		t.Fatalf("deliver the notification = active %t, %v", active, err)
	}
	if len(runtimePod.requests) != 1 {
		t.Fatalf("Runtime requests = %#v; want one", runtimePod.requests)
	}
	accepted, ok := runtimePod.requests[0].(*agentruntimev1.AcceptTaskNotificationRequest)
	if !ok || accepted.GetRuntimeInputId() != input {
		t.Fatalf("Runtime request = %#v; want the task notification", runtimePod.requests[0])
	}
	committed, err := f.runtime.Bridge.CommitTaskNotificationResult(f.ctx, &bridgev1.CommitTaskNotificationResultRequest{RuntimeInputId: input, Scope: s.scope})
	if err != nil || committed.GetCommitted() == nil {
		t.Fatalf("commit the notification = %v, %v", committed, err)
	}

	loaded, err := f.runtime.Bridge.LoadContext(f.ctx, &bridgev1.LoadContextRequest{Scope: s.scope})
	if err != nil {
		t.Fatalf("reload the thread: %v", err)
	}
	if loaded.GetThread().GetRunId() != s.turn {
		t.Fatalf("reloaded run = %q; want the open run %q", loaded.GetThread().GetRunId(), s.turn)
	}
	var entries []*bridgev1.LoadedEntry
	for _, entry := range loaded.GetEntries() {
		if entry.GetInputKey() == input {
			entries = append(entries, entry)
		}
	}
	if len(entries) != 1 || entries[0].GetKind() != "runtime_notification" || entries[0].GetSequence() != committed.GetCommitted().GetAssignedContextSequences()[0] {
		t.Fatalf("reloaded entries of the notification = %v; want one runtime_notification at %v", entries, committed.GetCommitted().GetAssignedContextSequences())
	}
	var inputs []*bridgev1.LoadedInput
	for _, loadedInput := range loaded.GetInputs() {
		if loadedInput.GetRuntimeInputId() == input {
			inputs = append(inputs, loadedInput)
		}
	}
	if len(inputs) != 1 || inputs[0].GetStatus() != "committed" || inputs[0].GetInputKind() != "task_notification" || inputs[0].GetRunId() != s.turn {
		t.Fatalf("reloaded mailbox rows of the notification = %v; want one committed task_notification named by the open run %q", inputs, s.turn)
	}
}
