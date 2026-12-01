package integration

import (
	"fmt"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/queue"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
)

func (s *rowsSession) inputRows(inputIDs ...string) string {
	s.t.Helper()
	var out string
	for _, inputID := range inputIDs {
		var status, runID, job string
		if err := s.admin.QueryRowContext(s.ctx, `SELECT inbox.status, COALESCE(inbox.run_id,''), COALESCE((SELECT string_agg(job.status, ',' ORDER BY job.created_at) FROM queue_jobs job
			WHERE job.kind='runtime_input' AND job.dedupe_key='runtime_input:default:' || inbox.session_id || ':' || inbox.runtime_input_id),'')
			FROM session_runtime_inbox inbox WHERE inbox.workspace_id='default' AND inbox.session_id=$1 AND inbox.runtime_input_id=$2`, s.sessionID, inputID).Scan(&status, &runID, &job); err != nil {
			s.t.Fatal(err)
		}
		out += fmt.Sprintf("[%s run=%t job=%s]", status, runID != "", job)
	}
	return out
}

func (s *rowsSession) userEntryCount(threadID string) int {
	s.t.Helper()
	return s.count(`SELECT count(*) FROM session_messages WHERE workspace_id='default' AND session_id=$1 AND session_thread_id=$2 AND kind='user'`, threadID)
}

func TestAnInterruptAcrossARuntimeLossCancelsOnlyWhatNoRunTook(t *testing.T) {
	for _, runtimeLost := range []bool{true, false} {
		name := "the runtime lost and repaired"
		if !runtimeLost {
			name = "the runtime alive and the second input accepted by the Runtime"
		}
		t.Run(name, func(t *testing.T) {
			s := newRowsSession(t)
			first := s.message("first")
			s.acceptByTheRuntime(first)
			runID := s.running(s.mainID, first)
			second := s.message("second")
			if !runtimeLost {
				s.acceptByTheRuntime(second)
			}
			interrupt := s.interrupt(s.mainID)
			if row := s.threadRow(s.mainID); row.Status != "running" || !row.RunID.Valid {
				t.Fatalf("the thread before the interrupt's delivery = %+v; want its run open", row)
			}

			if runtimeLost {
				s.loseTheRuntime()
				if got, want := s.inputRows(first, second, interrupt), "[queued run=true job=acknowledged,pending][queued run=false job=pending][queued run=false job=pending]"; got != want {
					t.Fatalf("the rows after the repair = %s; want %s", got, want)
				}
			}

			leased := s.leaseInput(interrupt)
			job := s.runtimeJob(leased)
			if _, found, err := s.runner.ReplayRuntimeDeliveryFinalization(s.ctx, job); err != nil || found {
				t.Fatalf("Job Runner's replay of the interrupt's job = %t, %v; want the cancellation alone", found, err)
			}
			if runtimeLost {
				if got, want := s.inputRows(first, second), "[queued run=true job=acknowledged,pending][cancelled run=false job=cancelled]"; got != want {
					t.Fatalf("the rows after the Queue's cancellation = %s; want %s", got, want)
				}
			} else if got := s.mailbox(second); got != "accepted" {
				t.Fatalf("the second input after the Queue's cancellation = %s; want accepted", got)
			}
			s.prepareInterrupt(leased)

			loaded := s.load(s.mainID)
			inputs := map[string]*bridgev1.LoadedInput{}
			for _, input := range loaded.GetInputs() {
				inputs[input.GetRuntimeInputId()] = input
			}
			if input := inputs[first]; input == nil || input.GetRunId() != runID {
				t.Fatalf("the cold load's first input = %v; want it named by the open run %s", input, runID)
			}
			if inputs[interrupt] == nil {
				t.Fatalf("the cold load's inputs = %v; want the interrupt's row", loaded.GetInputs())
			}

			before := s.userEntryCount(s.mainID)
			for range 2 {
				if committed, err := s.bridge.CommitInputs(s.ctx, commitInterruptRequest(s, interrupt, interruptLease(leased))); err != nil || committed.GetCommitted() == nil {
					t.Fatalf("the interrupt's commit = %v, %v", committed, err)
				}
				if got := s.userEntryCount(s.mainID); got != before+1 {
					t.Fatalf("user entries after the interrupt's commit = %d; want the first input's one", got-before)
				}
			}
			if acked, err := s.queue.Ack(s.ctx, queue.AckRequest{WorkspaceID: leased.WorkspaceID, JobID: leased.ID, LeaseToken: leased.LeaseToken, Now: time.Now().UTC()}); err != nil || !acked {
				t.Fatalf("the interrupt's ACK = %t, %v", acked, err)
			}
			for inputID, want := range map[string]string{first: "committed", second: "cancelled", interrupt: "committed"} {
				if got := s.mailbox(inputID); got != want {
					t.Fatalf("the row of %s = %s; want %s", inputID, got, want)
				}
			}

			if idle := s.idle(s.mainID, runID, "end_turn"); idle.GetCommitted() == nil {
				t.Fatalf("the interrupted run's idle = %v", idle)
			}
			if row := s.threadRow(s.mainID); row.Status != "idle" || row.StopReason.String != "end_turn" || row.RunID.Valid {
				t.Fatalf("the thread after the idle = %+v; want idle with end_turn", row)
			}
			if runtimeLost {
				handedBack := s.leaseInput(first)
				plan, err := s.runner.PrepareRuntimeCommand(s.ctx, s.runtimeJob(handedBack))
				if err != nil || plan.AcceptInput != nil {
					t.Fatalf("the handed-back first input after its commit = %+v, %v; want no delivery", plan, err)
				}
				s.ack(handedBack)
			}
			later := s.message("third")
			s.acceptByTheRuntime(later)
			if next := s.running(s.mainID, later); next == runID {
				t.Fatalf("the later input's run = %s; want a new run", next)
			}
			if row := s.threadRow(s.mainID); row.Status != "running" || row.RunInterrupted {
				t.Fatalf("the thread after the later input = %+v; want the next run", row)
			}
		})
	}
}
