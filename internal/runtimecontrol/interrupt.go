package runtimecontrol

import (
	"context"
	"database/sql"
	"errors"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

type ThreadInterruptBarrier struct {
	RuntimeInputID  string
	SessionThreadID string
}

type activeInterruptCustody struct {
	ThreadInterruptBarrier
	acceptOrder int64
	inboxStatus string
}

func LockActiveInputsTx(
	ctx context.Context,
	tx *dbconnect.Tx,
	workspaceID string,
	sessionID string,
	sessionThreadIDs []string,
) error {
	if sessionThreadIDs == nil {
		sessionThreadIDs = []string{}
	}
	rows, err := tx.Query(ctx,
		`SELECT inbox.runtime_input_id
		   FROM session_runtime_inbox inbox
		  WHERE inbox.workspace_id = $1
		    AND inbox.session_id = $2
		    AND inbox.status IN ('queued', 'delivering', 'accepted')
		    AND (cardinality($3::text[]) = 0 OR inbox.session_thread_id = ANY($3::text[]))
		  ORDER BY inbox.accept_order
		  FOR UPDATE OF inbox`,
		workspaceID,
		sessionID,
		sessionThreadIDs,
	)
	if err != nil {
		return err
	}
	for rows.Next() {
	}
	if err := rows.Err(); err != nil {
		return errors.Join(err, rows.Close())
	}
	return rows.Close()
}

func lockActiveInterruptsTx(
	ctx context.Context,
	tx *dbconnect.Tx,
	workspaceID string,
	sessionID string,
	sessionThreadID string,
) ([]activeInterruptCustody, error) {
	rows, err := tx.Query(ctx,
		`SELECT inbox.accept_order, inbox.runtime_input_id, inbox.session_thread_id, inbox.status
		   FROM session_runtime_inbox inbox
		  WHERE inbox.workspace_id = $1
		    AND inbox.session_id = $2
		    AND inbox.input_kind = 'interrupt_control'
		    AND inbox.status IN ('queued', 'delivering', 'accepted')
		    AND ($3 = '' OR inbox.session_thread_id = $3)
		  ORDER BY inbox.accept_order
		  FOR UPDATE OF inbox`,
		workspaceID,
		sessionID,
		sessionThreadID,
	)
	if err != nil {
		return nil, err
	}
	var active []activeInterruptCustody
	for rows.Next() {
		var custody activeInterruptCustody
		if err := rows.Scan(&custody.acceptOrder, &custody.RuntimeInputID, &custody.SessionThreadID, &custody.inboxStatus); err != nil {
			return nil, errors.Join(err, rows.Close())
		}
		active = append(active, custody)
	}
	if err := rows.Err(); err != nil {
		return nil, errors.Join(err, rows.Close())
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}
	return active, nil
}

func RequireModelRequestStartAllowedTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope) error {
	active, err := lockActiveInterruptsTx(ctx, tx, scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId())
	if err != nil {
		return err
	}
	for _, custody := range active {
		if custody.inboxStatus == "delivering" || custody.inboxStatus == "accepted" {
			return ThreadInterruptBarrierStaleError(status.Error(codes.FailedPrecondition, "a model request cannot start while the thread's interrupt is delivered and not committed"))
		}
	}
	return nil
}

type interruptCloseoutContextKey struct{}

type interruptCloseoutAuthority struct {
	workspaceID     string
	sessionID       string
	sessionThreadID string
	runtimeInputID  string
}

func WithInterruptCloseout(ctx context.Context, workspaceID string, sessionID string, sessionThreadID string, runtimeInputID string) context.Context {
	return context.WithValue(ctx, interruptCloseoutContextKey{}, interruptCloseoutAuthority{
		workspaceID: workspaceID, sessionID: sessionID, sessionThreadID: sessionThreadID, runtimeInputID: runtimeInputID,
	})
}

func interruptCloseoutAuthorityFromContext(ctx context.Context) (interruptCloseoutAuthority, bool) {
	authority, ok := ctx.Value(interruptCloseoutContextKey{}).(interruptCloseoutAuthority)
	return authority, ok
}

func ActiveInterruptBarriersTx(
	ctx context.Context,
	tx *dbconnect.Tx,
	workspaceID string,
	sessionID string,
	sessionThreadID string,
) (map[string]ThreadInterruptBarrier, error) {
	rows, err := lockActiveInterruptsTx(ctx, tx, workspaceID, sessionID, sessionThreadID)
	if err != nil {
		return nil, err
	}
	return activeInterruptBarriersFromCustody(rows)
}

func activeInterruptBarriersFromCustody(rows []activeInterruptCustody) (map[string]ThreadInterruptBarrier, error) {
	active := make(map[string]ThreadInterruptBarrier)
	for _, custody := range rows {
		switch custody.inboxStatus {
		case "queued", "delivering", "accepted":
			if _, exists := active[custody.SessionThreadID]; !exists {
				active[custody.SessionThreadID] = custody.ThreadInterruptBarrier
			}
		default:
			return nil, status.Errorf(codes.FailedPrecondition, "interrupt Inbox has invalid custody status %q", custody.inboxStatus)
		}
	}
	return active, nil
}

func ActiveInterruptBarrierTx(
	ctx context.Context,
	tx *dbconnect.Tx,
	workspaceID string,
	sessionID string,
	sessionThreadID string,
) (ThreadInterruptBarrier, bool, error) {
	if sessionThreadID == "" {
		return ThreadInterruptBarrier{}, false, status.Error(codes.InvalidArgument, "interrupt barrier lookup requires a Thread")
	}
	barriers, err := ActiveInterruptBarriersTx(ctx, tx, workspaceID, sessionID, sessionThreadID)
	if err != nil {
		return ThreadInterruptBarrier{}, false, err
	}
	barrier, active := barriers[sessionThreadID]
	return barrier, active, nil
}

func RequireThreadMutationAllowedTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope) error {
	if authority, ok := interruptCloseoutAuthorityFromContext(ctx); ok {
		if authority.workspaceID == scope.GetWorkspaceId() && authority.sessionID == scope.GetSessionId() &&
			authority.sessionThreadID == scope.GetSessionThreadId() && authority.runtimeInputID != "" {
			return nil
		}
		return ThreadInterruptBarrierStaleError(status.Error(codes.FailedPrecondition, "interrupt closeout authority does not own this Thread"))
	}
	_, active, err := ActiveInterruptBarrierTx(
		ctx,
		tx,
		scope.GetWorkspaceId(),
		scope.GetSessionId(),
		scope.GetSessionThreadId(),
	)
	if err != nil || !active {
		return err
	}
	return ThreadInterruptBarrierStaleError(status.Error(codes.FailedPrecondition, "thread interrupt barrier is active"))
}

func ValidateInterruptRefTx(
	ctx context.Context,
	tx *dbconnect.Tx,
	scope *agentcontrollerv1.RuntimeScope,
	runtimeInputID string,
	ref *agentcontrollerv1.InterruptRef,
) error {
	if ref == nil || ref.GetCallId() == "" {
		return status.Error(codes.InvalidArgument, "interrupt closeout call identity is incomplete")
	}
	var inboxStatus string
	var callID, markedBy sql.NullString
	err := tx.QueryRow(ctx,
		`SELECT inbox.status, inbox.delivery_call_id, thread.run_interrupted_by
		   FROM session_runtime_inbox inbox
		   JOIN session_threads thread
		     ON thread.workspace_id = inbox.workspace_id AND thread.session_id = inbox.session_id AND thread.id = inbox.session_thread_id
		  WHERE inbox.workspace_id = $1 AND inbox.session_id = $2 AND inbox.session_thread_id = $3
		    AND inbox.runtime_input_id = $4 AND inbox.input_kind = 'interrupt_control'
		  FOR UPDATE OF inbox`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), runtimeInputID,
	).Scan(&inboxStatus, &callID, &markedBy)
	if dbconnect.IsNoRows(err) {
		return ThreadInterruptBarrierStaleError(status.Error(codes.FailedPrecondition, "interrupt closeout barrier is stale"))
	}
	if err != nil {
		return err
	}
	if !callID.Valid || callID.String != ref.GetCallId() {
		return ThreadInterruptBarrierStaleError(status.Error(codes.FailedPrecondition, "interrupt closeout call is stale"))
	}
	if inboxStatus == "committed" {
		if markedBy.Valid && markedBy.String == runtimeInputID {
			return nil
		}
		return ThreadInterruptBarrierStaleError(status.Error(codes.FailedPrecondition, "interrupt closeout barrier is stale"))
	}
	barrier, active, err := ActiveInterruptBarrierTx(ctx, tx, scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId())
	if err != nil {
		return err
	}
	if !active || barrier.RuntimeInputID != runtimeInputID {
		return ThreadInterruptBarrierStaleError(status.Error(codes.FailedPrecondition, "interrupt closeout barrier is stale"))
	}
	return nil
}
