package runtimecontrol

import (
	"context"
	"slices"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/id"
	"github.com/tetral-ai/tetral/internal/sessioneventwrite"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

func (r ThreadRow) MutationScope() ThreadMutationScope {
	return ThreadMutationScope{Visibility: r.Visibility, Role: r.Role, Status: r.Status, TaskName: r.TaskName}
}

type ThreadEvent struct {
	Scope          *agentcontrollerv1.RuntimeScope
	Thread         ThreadMutationScope
	Type           string
	PayloadJSON    string
	RuntimeWriteID string
	ModelRequestID string
	ToolUseEventID string
	Now            time.Time
}

func InsertThreadEventTx(ctx context.Context, tx *dbconnect.Tx, event ThreadEvent) (string, error) {
	visibility, sessionVisible := event.Thread.PublicProjection(event.Type)
	eventID := id.New("evt_")
	sequence, err := NextSessionEventSequenceTx(ctx, tx, event.Scope)
	if err != nil {
		return "", err
	}
	_, err = sessioneventwrite.InsertInitialTx(ctx, tx, sessioneventwrite.InitialEvent{
		WorkspaceID: event.Scope.GetWorkspaceId(), SessionID: event.Scope.GetSessionId(),
		SessionThreadID: event.Scope.GetSessionThreadId(), EventID: eventID, Sequence: sequence, Type: event.Type,
		PayloadJSON: event.PayloadJSON, Visibility: visibility, SessionVisible: sessionVisible,
		RuntimeWriteID: event.RuntimeWriteID, ModelRequestID: event.ModelRequestID, ToolUseEventID: event.ToolUseEventID,
		CreatedAt: event.Now, ProcessedAt: &event.Now,
	})
	return eventID, err
}

type ThreadIdle struct {
	Scope          *agentcontrollerv1.RuntimeScope
	Thread         ThreadRow
	StopReason     string
	EventIDs       []string
	RuntimeWriteID string
	SessionIdle    time.Duration
	Now            time.Time
}

func WriteThreadIdleTx(ctx context.Context, tx *dbconnect.Tx, idle ThreadIdle) (string, error) {
	stopReasonJSON, err := StopReasonJSON(idle.StopReason, idle.EventIDs)
	if err != nil {
		return "", err
	}
	if idle.Thread.HasOpenRun() {
		if err := commitHeldQueuedInputsTx(ctx, tx, idle.Scope, idle.Thread.RunID, idle.Now); err != nil {
			return "", err
		}
	}
	eventType := "session.status_idle"
	payloadJSON := ""
	if idle.Thread.Role == "main" {
		payloadJSON, err = IdleStatusPayloadJSON(stopReasonJSON)
	} else {
		eventType = "session.thread_status_idle"
		payloadJSON, err = ThreadStatusPayloadJSON(eventType, idle.Scope, idle.Thread.MutationScope(), stopReasonJSON)
	}
	if err != nil {
		return "", err
	}
	eventID, err := InsertThreadEventTx(ctx, tx, ThreadEvent{
		Scope: idle.Scope, Thread: idle.Thread.MutationScope(), Type: eventType, PayloadJSON: payloadJSON,
		RuntimeWriteID: idle.RuntimeWriteID, Now: idle.Now,
	})
	if err != nil {
		return "", err
	}
	if err := WriteThreadIdleRowTx(ctx, tx, idle.Scope, idle.StopReason, idle.EventIDs, idle.Now); err != nil {
		return "", err
	}
	if _, err := tx.Exec(ctx,
		`UPDATE session_threads SET last_active_at = $4 WHERE workspace_id = $1 AND session_id = $2 AND id = $3`,
		idle.Scope.GetWorkspaceId(), idle.Scope.GetSessionId(), idle.Scope.GetSessionThreadId(), idle.Now,
	); err != nil {
		return "", err
	}
	if idle.Thread.Role == "main" {
		if _, err := tx.Exec(ctx,
			`UPDATE sessions SET status = CASE WHEN status = 'rescheduling' THEN 'idle' ELSE status END, updated_at = $3
			  WHERE workspace_id = $1 AND id = $2 AND status <> 'terminated'`,
			idle.Scope.GetWorkspaceId(), idle.Scope.GetSessionId(), idle.Now,
		); err != nil {
			return "", err
		}
	}
	if err := RefreshSessionStatusTx(ctx, tx, idle.Scope.GetWorkspaceId(), idle.Scope.GetSessionId(), idle.SessionIdle, idle.Now); err != nil {
		return "", err
	}
	return eventID, nil
}

func AddWaitingCallToIdleTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, toolUseEventID string, sessionIdle time.Duration, now time.Time) error {
	thread, err := LockThreadRowTx(ctx, tx, scope)
	if err != nil {
		return err
	}
	if thread.Status != "idle" || thread.StopReason != StopReasonRequiresAction || slices.Contains(thread.StopReasonEventIDs, toolUseEventID) {
		return nil
	}
	_, err = WriteThreadIdleTx(ctx, tx, ThreadIdle{
		Scope: scope, Thread: thread, StopReason: StopReasonRequiresAction,
		EventIDs:       append(slices.Clone(thread.StopReasonEventIDs), toolUseEventID),
		RuntimeWriteID: StableRuntimeID("waiting_call", toolUseEventID), SessionIdle: sessionIdle, Now: now,
	})
	if err != nil {
		return err
	}
	return WriteFurtherSessionIdleTx(ctx, tx, scope.GetWorkspaceId(), scope.GetSessionId(), now)
}

type TurnClosing struct {
	ErrorEventID string
	IdleEventID  string
}

func WriteTurnClosingTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, runtimeWriteID string, sessionIdle time.Duration, now time.Time) (TurnClosing, error) {
	thread, err := LockThreadRowTx(ctx, tx, scope)
	if err != nil {
		return TurnClosing{}, err
	}
	if !thread.HasTurnError() {
		return TurnClosing{}, status.Error(codes.FailedPrecondition, "thread owes no turn error")
	}
	if thread.HasOpenRun() {
		if _, err := CommitClaimedInputsTx(ctx, tx, scope, thread.RunID, now); err != nil {
			return TurnClosing{}, err
		}
	}
	errorEventID, err := InsertThreadEventTx(ctx, tx, ThreadEvent{
		Scope: scope, Thread: thread.MutationScope(), Type: "session.error", PayloadJSON: thread.TurnError,
		RuntimeWriteID: runtimeWriteID, Now: now,
	})
	if err != nil {
		return TurnClosing{}, err
	}
	idleEventID, err := WriteThreadIdleTx(ctx, tx, ThreadIdle{
		Scope: scope, Thread: thread, StopReason: thread.TurnErrorStopReason, RuntimeWriteID: runtimeWriteID, SessionIdle: sessionIdle, Now: now,
	})
	if err != nil {
		return TurnClosing{}, err
	}
	return TurnClosing{ErrorEventID: errorEventID, IdleEventID: idleEventID}, nil
}
