package runtimecontrol

import (
	"context"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

const (
	ThreadRunRequestOpen  = "run_request_open"
	ThreadRescheduling    = "rescheduling"
	ThreadRunErrorOwed    = "run_error_owed"
	ThreadRunCallsOut     = "run_calls_out"
	ThreadRunStopPending  = "run_stop_pending"
	ThreadRunInterrupted  = "run_interrupted"
	ThreadAnswerAccepted  = "answer_accepted"
	ThreadWaitDirect      = "wait_direct"
	ThreadWaitDirectError = "wait_direct_error"
	ThreadContinuationDue = "continuation_due"
	ThreadClosingDue      = "closing_due"
	ThreadWaitStopPending = "wait_stop_pending"
	ThreadIdleDone        = "idle_done"
	ThreadClosed          = "closed"
	ThreadTerminated      = "terminated"
	ThreadDeleted         = "deleted"
)

type ThreadFacts struct {
	Row                  ThreadRow
	SessionDeleted       bool
	InterruptPending     bool
	OpenRequest          bool
	NamedCallResolving   bool
	NamedCallPending     bool
	RunCallWithoutResult bool
}

func ThreadFactsTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, thread ThreadRow) (ThreadFacts, error) {
	facts := ThreadFacts{Row: thread}
	err := tx.QueryRow(ctx,
		`SELECT
		   EXISTS (SELECT 1 FROM sessions s WHERE s.workspace_id = $1 AND s.id = $2 AND s.lifecycle_state = 'deleted'),
		   EXISTS (SELECT 1 FROM session_runtime_inbox i
		            WHERE i.workspace_id = $1 AND i.session_id = $2 AND i.session_thread_id = $3
		              AND i.input_kind = 'interrupt_control' AND i.status IN ('queued', 'delivering', 'accepted')),
		   EXISTS (SELECT 1 FROM session_model_requests r
		            WHERE r.workspace_id = $1 AND r.session_id = $2 AND r.session_thread_id = $3 AND r.state = 'open'),
		   EXISTS (SELECT 1 FROM session_tool_calls c
		            WHERE c.workspace_id = $1 AND c.session_id = $2 AND c.session_thread_id = $3
		              AND c.tool_use_event_id = ANY($4::text[]) AND c.status = 'resolving'
		              AND EXISTS (SELECT 1 FROM session_runtime_inbox a
		                           WHERE a.workspace_id = c.workspace_id AND a.session_id = c.session_id
		                             AND a.session_thread_id = c.session_thread_id AND a.input_kind IN ('tool_confirmation', 'custom_tool_result')
		                             AND a.status NOT IN ('committed', 'cancelled', 'dead_lettered')
		                             AND COALESCE(a.content_json::jsonb -> 0 ->> 'tool_use_id', a.content_json::jsonb -> 0 ->> 'custom_tool_use_id') = c.tool_use_event_id)),
		   EXISTS (SELECT 1 FROM session_tool_calls c
		            WHERE c.workspace_id = $1 AND c.session_id = $2 AND c.session_thread_id = $3
		              AND c.tool_use_event_id = ANY($4::text[]) AND c.status = 'pending'),
		   EXISTS (SELECT 1 FROM session_tool_calls c
		             JOIN session_model_requests r
		               ON r.workspace_id = c.workspace_id AND r.session_id = c.session_id AND r.model_request_id = c.model_request_id
		            WHERE c.workspace_id = $1 AND c.session_id = $2 AND c.session_thread_id = $3
		              AND r.run_id = $5 AND c.result_event_id IS NULL AND c.status IN ('pending', 'resolving'))`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), thread.StopReasonEventIDs, thread.RunID,
	).Scan(&facts.SessionDeleted, &facts.InterruptPending, &facts.OpenRequest, &facts.NamedCallResolving, &facts.NamedCallPending, &facts.RunCallWithoutResult)
	return facts, err
}

func (f ThreadFacts) State() string {
	thread := f.Row
	switch {
	case f.SessionDeleted:
		return ThreadDeleted
	case thread.Status == "terminated" || thread.Status == "failed":
		return ThreadTerminated
	case thread.HasOpenRun() && thread.RunInterrupted:
		return ThreadRunInterrupted
	case thread.HasOpenRun() && f.InterruptPending:
		return ThreadRunStopPending
	case thread.HasOpenRun() && f.OpenRequest:
		return ThreadRunRequestOpen
	case thread.HasOpenRun() && thread.Status == "rescheduling":
		return ThreadRescheduling
	case thread.HasOpenRun() && thread.HasTurnError():
		return ThreadRunErrorOwed
	case thread.HasOpenRun():
		return ThreadRunCallsOut
	case thread.Status == "closed_for_runtime":
		return ThreadClosed
	case thread.StopReason == StopReasonRequiresAction && f.InterruptPending:
		return ThreadWaitStopPending
	case thread.StopReason == StopReasonRequiresAction && f.NamedCallResolving:
		return ThreadAnswerAccepted
	case thread.StopReason == StopReasonRequiresAction && f.NamedCallPending && thread.HasTurnError():
		return ThreadWaitDirectError
	case thread.StopReason == StopReasonRequiresAction && f.NamedCallPending:
		return ThreadWaitDirect
	case thread.StopReason == StopReasonRequiresAction && thread.HasTurnError():
		return ThreadClosingDue
	case thread.StopReason == StopReasonRequiresAction:
		return ThreadContinuationDue
	default:
		return ThreadIdleDone
	}
}

func (f ThreadFacts) OwesWork() bool {
	if f.Row.Status == "closed_for_runtime" {
		return false
	}
	switch f.State() {
	case ThreadRunRequestOpen, ThreadRescheduling, ThreadRunErrorOwed, ThreadRunCallsOut, ThreadRunStopPending, ThreadRunInterrupted, ThreadContinuationDue, ThreadClosingDue:
		return true
	case ThreadIdleDone:
		return f.Row.Status == "running" || f.Row.Status == "rescheduling"
	}
	return false
}
