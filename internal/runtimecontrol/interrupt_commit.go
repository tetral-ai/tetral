package runtimecontrol

import (
	"context"
	"slices"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

type InterruptCallCloseout func(waiting bool) error

type InterruptCommit struct {
	StateBefore              string
	CancelledRuntimeInputIDs []string
	CommittedInputs          []CommittedInput
	IdleEventID              string
	ThreadClosed             bool
}

func InterruptStopsRun(state string) bool {
	switch state {
	case ThreadRunRequestOpen, ThreadRescheduling, ThreadRunErrorOwed, ThreadRunCallsOut, ThreadRunStopPending:
		return true
	}
	return false
}

func InterruptEndsWait(state string) bool {
	switch state {
	case ThreadAnswerAccepted, ThreadWaitDirect, ThreadWaitDirectError, ThreadContinuationDue, ThreadClosingDue, ThreadWaitStopPending:
		return true
	}
	return false
}

func CommitInterruptTx(
	ctx context.Context,
	tx *dbconnect.Tx,
	scope *agentcontrollerv1.RuntimeScope,
	interrupt MailboxRow,
	closeCalls InterruptCallCloseout,
	sessionIdle time.Duration,
	now time.Time,
) (InterruptCommit, error) {
	if interrupt.InputKind != "interrupt_control" || interrupt.SessionThreadID != scope.GetSessionThreadId() {
		return InterruptCommit{}, status.Error(codes.FailedPrecondition, "runtime input is not an interrupt of the thread")
	}
	switch interrupt.Status {
	case "queued", "delivering", "accepted":
	default:
		return InterruptCommit{}, errRuntimeInputNotDeliverable
	}
	thread, err := LockThreadRowTx(ctx, tx, scope)
	if err != nil {
		return InterruptCommit{}, err
	}
	facts, err := ThreadFactsTx(ctx, tx, scope, thread)
	if err != nil {
		return InterruptCommit{}, err
	}
	commit := InterruptCommit{StateBefore: facts.State()}
	command, err := childCommandOfInputTx(ctx, tx, scope.GetWorkspaceId(), scope.GetSessionId(), interrupt.RuntimeInputID)
	if err != nil {
		return InterruptCommit{}, err
	}
	completesClose := false
	if command.Action == ChildCommandClose {
		pending, err := childCommandHasAnotherUnfinishedTargetTx(ctx, tx, scope.GetWorkspaceId(), scope.GetSessionId(), command, interrupt.RuntimeInputID)
		if err != nil {
			return InterruptCommit{}, err
		}
		completesClose = !pending
	}
	switch {
	case InterruptStopsRun(commit.StateBefore):
		if err := InterruptThreadRunTx(ctx, tx, scope, interrupt.RuntimeInputID, now); err != nil {
			return InterruptCommit{}, err
		}
		requests, err := ThreadModelRequestsTx(ctx, tx, scope.GetWorkspaceId(), scope.GetSessionId(), []string{scope.GetSessionThreadId()}, ModelRequestOpen, true)
		if err != nil {
			return InterruptCommit{}, err
		}
		for _, request := range requests {
			if _, err := EndModelRequestTx(ctx, tx, ModelRequestEnd{
				Scope: scope, Thread: thread.MutationScope(), ModelRequestID: request.ModelRequestID,
				State: ModelRequestInterrupted, Now: now,
			}); err != nil {
				return InterruptCommit{}, err
			}
		}
		if err := closeCalls(false); err != nil {
			return InterruptCommit{}, err
		}
		if commit.CommittedInputs, err = CommitClaimedInputsTx(ctx, tx, scope, thread.RunID, now); err != nil {
			return InterruptCommit{}, err
		}
	case InterruptEndsWait(commit.StateBefore):
		if err := closeCalls(true); err != nil {
			return InterruptCommit{}, err
		}
		if err := ClearTurnErrorTx(ctx, tx, scope, now); err != nil {
			return InterruptCommit{}, err
		}
		if !completesClose {
			if commit.IdleEventID, err = WriteThreadIdleTx(ctx, tx, ThreadIdle{
				Scope: scope, Thread: thread, StopReason: StopReasonEndTurn, RuntimeWriteID: interrupt.RuntimeInputID, SessionIdle: sessionIdle, Now: now,
			}); err != nil {
				return InterruptCommit{}, err
			}
			if err := WriteFurtherSessionIdleTx(ctx, tx, scope.GetWorkspaceId(), scope.GetSessionId(), now); err != nil {
				return InterruptCommit{}, err
			}
		}
	}
	if commit.StateBefore == ThreadDeleted {
		return commit, nil
	}
	if commit.CancelledRuntimeInputIDs, err = CancelInterruptedAcceptedInputsTx(ctx, tx, scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), interrupt.RuntimeInputID, now); err != nil {
		return InterruptCommit{}, err
	}
	if _, err := CommitInputRowTx(ctx, tx, scope, interrupt.RuntimeInputID, "", now); err != nil {
		return InterruptCommit{}, err
	}
	if err := MarkEventsProcessedTx(ctx, tx, scope.GetWorkspaceId(), scope.GetSessionId(), interrupt.EventIDs, now); err != nil {
		return InterruptCommit{}, err
	}
	if completesClose {
		closed, err := closeCommandTargetsTx(ctx, tx, scope, command, sessionIdle, now)
		if err != nil {
			return InterruptCommit{}, err
		}
		commit.ThreadClosed = slices.Contains(closed.ClosedThreadIDs, scope.GetSessionThreadId())
		commit.CancelledRuntimeInputIDs = append(commit.CancelledRuntimeInputIDs, closed.CancelledRuntimeInputIDs...)
		if InterruptEndsWait(commit.StateBefore) {
			if err := WriteFurtherSessionIdleTx(ctx, tx, scope.GetWorkspaceId(), scope.GetSessionId(), now); err != nil {
				return InterruptCommit{}, err
			}
		}
	}
	if err := NotifyChildCommandWaitersTx(ctx, tx, scope.GetWorkspaceId(), scope.GetSessionId(), []string{scope.GetSessionThreadId()}); err != nil {
		return InterruptCommit{}, err
	}
	return commit, nil
}
