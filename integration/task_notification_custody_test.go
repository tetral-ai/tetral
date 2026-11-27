package integration

import (
	"context"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/queue"
	"github.com/tetral-ai/tetral/internal/workspace"
	agentruntimev1 "github.com/tetral-ai/tetral/services/agent-runtime/gen/tetral/agent_runtime/v1"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
	jobrunner "github.com/tetral-ai/tetral/services/job-runner"
	tetralqueue "github.com/tetral-ai/tetral/services/queue"
)

func (b childTask) claimNotification(t *testing.T) string {
	t.Helper()
	running, err := b.f.runtime.Bridge.WriteEvent(b.f.ctx, &bridgev1.WriteEventRequest{Scope: b.c.scope, RuntimeWriteId: "rwrite_running_notification_" + b.c.thread,
		EventType: "session.status_running", PayloadJson: `{"type":"session.status_running"}`, RunInputIds: []string{queue.FormatTaskNotificationRuntimeInputID(b.task)}})
	if err != nil || running.GetCommitted() == nil {
		t.Fatalf("the child's running event = %v, %v", running, err)
	}
	return running.GetCommitted().GetEventId()
}

func (b childTask) runner(sender jobrunner.RuntimeCommandSender) *jobrunner.JobRunner {
	fast := queue.NewPostgreSQLStoreWithRetryPolicy(b.f.owner, queue.RetryPolicy{BaseDelay: time.Millisecond, MaxDelay: time.Millisecond, RandomInt64: func(bound int64) int64 { return bound - 1 }})
	return &jobrunner.JobRunner{Queue: tetralqueue.NewServer(fast, nil),
		Deliverer: jobrunner.RuntimePodDirectDeliverer{Store: fixtureRuntimeDeliveryStore(dbconnect.NewClientForTesting(b.f.workloads.DB), b.f.admin, 9090), Sender: sender},
		Config:    jobrunner.JobRunnerConfig{LeaseOwner: "task-notification-custody", MaxJobs: 1, LeaseDuration: time.Minute, HeartbeatInterval: time.Hour}}
}

func (b childTask) exhaustionErrors() int {
	return b.f.count(`SELECT count(*) FROM session_events WHERE session_thread_id=$1 AND type='session.error'`, b.c.thread)
}

func TestATaskNotificationWhoseDeliveriesRunOutStaysWithTheRunThatTookItAndIsDeadLetteredOtherwise(t *testing.T) {
	for _, claimed := range []bool{false, true} {
		name := "no run took the notification"
		if claimed {
			name = "the child's run took the notification and its acceptance answer was lost"
		}
		t.Run(name, func(t *testing.T) {
			b := childWithBackgroundTask(t)
			b.terminal()
			b.c.finishIdle()
			input := queue.FormatTaskNotificationRuntimeInputID(b.task)
			lost := &recordingRuntimeCommandSender{err: status.Error(codes.Unavailable, "the acceptance answer is lost")}
			runner := b.runner(lost)
			if dispatched, err := acquireAndJoinJobRunnerJobs(b.f.ctx, runner, 1); err != nil || dispatched != 1 || len(lost.requests) != 1 {
				t.Fatalf("the first delivery = %d jobs, %d requests, %v", dispatched, len(lost.requests), err)
			}
			if state := b.notificationState(t); state.status != "delivering" {
				t.Fatalf("the task notification after the lost answer = %+v; want delivering", state)
			}
			run := ""
			if claimed {
				run = b.claimNotification(t)
			}
			dedupe := queue.FormatRuntimeInputDedupeKey(workspace.ID(b.f.ws), b.s.id, input)
			for deadline := time.Now().Add(time.Minute); b.f.count(`SELECT count(*) FROM queue_jobs WHERE dedupe_key=$1 AND status='dead_lettered'`, dedupe) == 0; {
				if time.Now().After(deadline) {
					t.Fatalf("the notification's job did not run out of deliveries: %+v", b.notificationState(t))
				}
				if _, err := acquireAndJoinJobRunnerJobs(b.f.ctx, runner, 1); err != nil {
					t.Fatalf("Job Runner: %v", err)
				}
			}
			ended := b.notificationState(t)
			if !claimed {
				want := notificationState{status: "dead_lettered", jobs: []string{queue.StatusDeadLettered}, entries: "0:", events: "0:"}
				if !reflect.DeepEqual(ended, want) || b.exhaustionErrors() != 1 {
					t.Fatalf("the unclaimed notification after its deliveries ran out = %+v with %d session.error; want %+v and one", ended, b.exhaustionErrors(), want)
				}
				_, err := b.commitResult(b.c.scope)
				if status.Code(err) != codes.FailedPrecondition || !reflect.DeepEqual(b.notificationState(t), ended) || b.exhaustionErrors() != 1 {
					t.Fatalf("the holder's commit of the dead-lettered notification = %v; want FailedPrecondition and nothing changed", err)
				}
				return
			}
			want := notificationState{status: "delivering", runID: run, jobs: []string{queue.StatusDeadLettered}, entries: "0:", events: "0:"}
			if !reflect.DeepEqual(ended, want) || b.exhaustionErrors() != 0 {
				t.Fatalf("the claimed notification after its deliveries ran out = %+v with %d session.error; want %+v and none", ended, b.exhaustionErrors(), want)
			}
			committed, err := b.commitResult(b.c.scope)
			if err != nil || len(committed.GetCommitted().GetAssignedContextSequences()) != 1 {
				t.Fatalf("the run's commit of the notification = %v, %v; want committed with one entry", committed, err)
			}
			got := b.notificationState(t)
			if got.status != "committed" || got.runID != run || !strings.HasPrefix(got.entries, "1:") || !strings.HasPrefix(got.events, "1:") || got.terminalEvent == "" {
				t.Fatalf("the claimed notification after the run's commit = %+v; want committed by the run %s with one entry and one event", got, run)
			}
			if repeated, err := b.commitResult(b.c.scope); err != nil || !slices.Equal(repeated.GetCommitted().GetAssignedContextSequences(), committed.GetCommitted().GetAssignedContextSequences()) {
				t.Fatalf("the repeated commit = %v, %v; want the stored answer %v", repeated, err, committed)
			}
			if after := b.notificationState(t); !reflect.DeepEqual(after, got) || b.exhaustionErrors() != 0 {
				t.Fatalf("the repeated commit changed the notification from %+v to %+v", got, after)
			}
		})
	}
}

type admittingRuntimeCommandSender struct {
	*recordingRuntimeCommandSender
	beforeAnswer func()
}

func (s *admittingRuntimeCommandSender) AcceptTaskNotification(ctx context.Context, target jobrunner.RuntimePodTarget, request *agentruntimev1.AcceptTaskNotificationRequest) (*agentruntimev1.AcceptTaskNotificationResponse, error) {
	s.beforeAnswer()
	return s.recordingRuntimeCommandSender.AcceptTaskNotification(ctx, target, request)
}

func TestAChildCloseAdmittedBeforeTheAcceptanceOfATaskNotificationLeavesAClaimedOneToItsRunAndParksAnUnclaimedOne(t *testing.T) {
	closeAction := bridgev1.ChildControlAction_CHILD_CONTROL_ACTION_CLOSE
	for _, claimed := range []bool{false, true} {
		name := "no run took the notification"
		if claimed {
			name = "the child's run took the notification"
		}
		t.Run(name, func(t *testing.T) {
			b := childWithBackgroundTask(t)
			b.terminal()
			b.c.finishIdle()
			run, control := "", ""
			runtimePod := &admittingRuntimeCommandSender{recordingRuntimeCommandSender: &recordingRuntimeCommandSender{result: jobrunner.RuntimeDeliveryResult{Status: jobrunner.RuntimeDeliveryAccepted}}}
			runtimePod.beforeAnswer = func() {
				if claimed {
					run = b.claimNotification(t)
				}
				control = b.admitStop(t, closeAction)
			}
			if dispatched, err := acquireAndJoinJobRunnerJobs(b.f.ctx, b.runner(runtimePod), 1); err != nil || dispatched != 1 || len(runtimePod.requests) != 1 {
				t.Fatalf("the delivery = %d jobs, %d requests, %v", dispatched, len(runtimePod.requests), err)
			}
			recorded := b.notificationState(t)
			if !claimed {
				want := notificationState{status: "parked", jobs: []string{queue.StatusAcknowledged}, entries: "0:", events: "0:"}
				if !reflect.DeepEqual(recorded, want) {
					t.Fatalf("the unclaimed notification after its delivery during the close = %+v; want %+v", recorded, want)
				}
				if got := b.finishStop(t, closeAction, control); !reflect.DeepEqual(got, want) {
					t.Fatalf("the unclaimed notification after the close = %+v; want %+v", got, want)
				}
				return
			}
			want := notificationState{status: "accepted", runID: run, jobs: []string{queue.StatusAcknowledged}, entries: "0:", events: "0:"}
			if !reflect.DeepEqual(recorded, want) {
				t.Fatalf("the claimed notification after its acceptance during the close = %+v; want %+v", recorded, want)
			}
			got := b.finishStop(t, closeAction, control)
			if got.status != "committed" || got.runID != run || !slices.Equal(got.jobs, []string{queue.StatusAcknowledged}) ||
				!strings.HasPrefix(got.entries, "1:") || !strings.HasPrefix(got.events, "1:") || got.terminalEvent == "" {
				t.Fatalf("the claimed notification after the close = %+v; want committed by the run %s with one entry and one event", got, run)
			}
			if after := b.notificationState(t); !reflect.DeepEqual(after, got) {
				t.Fatalf("the end of the close changed the notification from %+v to %+v", got, after)
			}
		})
	}
}
