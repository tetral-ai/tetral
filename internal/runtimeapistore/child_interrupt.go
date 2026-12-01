package runtimeapistore

import (
	"context"
	"encoding/json"
	"log/slog"
	"sort"
	"time"

	"github.com/tetral-ai/tetral/internal/dbnotify"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/tetral-ai/tetral/internal/childcontrol"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/id"
	"github.com/tetral-ai/tetral/internal/internalgrpc"
	"github.com/tetral-ai/tetral/internal/sessioneventwrite"
	"github.com/tetral-ai/tetral/internal/workload"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

type childInterruptEventPayload struct {
	Type                 string `json:"type"`
	SourceToolUseEventID string `json:"source_tool_use_event_id"`
	ControlOperationID   string `json:"control_operation_id"`
	RootChildThreadID    string `json:"root_child_thread_id"`
	Action               string `json:"action"`
	IncludeDescendants   bool   `json:"include_descendants"`
	TargetThreadID       string `json:"target_thread_id"`
	Disposition          string `json:"disposition"`
	RequestedAt          string `json:"requested_at"`
	RuntimeInputID       string `json:"runtime_input_id,omitempty"`
	DeclarationDigest    string `json:"declaration_digest"`
}

type childControlCommand struct {
	scope                *agentcontrollerv1.RuntimeScope
	sourceToolUseEventID string
	controlOperationID   string
	rootChildThreadID    string
	action               agentcontrollerv1.ChildControlAction
	includeDescendants   bool
	declarationDigest    string
}

func (s *PostgreSQLStore) AdmitChildInterrupt(ctx context.Context, request *agentcontrollerv1.AdmitChildInterruptRequest) (*agentcontrollerv1.AdmitChildInterruptResponse, error) {
	if request.GetScope() == nil || request.GetSourceToolUseEventId() == "" || !validActorIdentity(request.GetTargetChildThreadId()) ||
		(request.GetAction() != agentcontrollerv1.ChildControlAction_CHILD_CONTROL_ACTION_INTERRUPT && request.GetAction() != agentcontrollerv1.ChildControlAction_CHILD_CONTROL_ACTION_CLOSE) {
		err := status.Error(codes.InvalidArgument, "child interrupt scope, source, target, and action are required")
		logActorBoundaryRejected(s.Logger, request.GetScope(), "admit_child_interrupt", request.GetSourceToolUseEventId(), "validate", err)
		return nil, err
	}
	if err := validateRuntimeScope(request.GetScope()); err != nil {
		logActorBoundaryRejected(s.Logger, request.GetScope(), "admit_child_interrupt", request.GetSourceToolUseEventId(), "validate", err)
		return nil, err
	}
	now := s.now()
	var targets []*agentcontrollerv1.ChildInterruptTarget
	command, err := declaredChildControlCommand(request.GetScope(), request.GetSourceToolUseEventId(), request.GetTargetChildThreadId(), request.GetAction())
	if err != nil {
		return nil, err
	}
	duplicate := false
	err = s.withScopeTx(ctx, request.GetScope(), "runtimeapi.admit_child_interrupt", func(tx *dbconnect.Tx) error {
		if err := runtimecontrol.LockRuntimeMutationSessionTx(ctx, tx, request.GetScope().GetWorkspaceId(), request.GetScope().GetSessionId()); err != nil {
			return err
		}
		if err := verifyRuntimeDeclarationCaller(ctx, request.GetScope()); err != nil {
			return err
		}
		if err := verifyRuntimeScopeTx(ctx, tx, request.GetScope()); err != nil {
			return err
		}
		if err := validateDeclaredPublicSubagentTargetTx(ctx, tx, request.GetScope(), command.rootChildThreadID); err != nil {
			return err
		}
		stored, operationID, ok, err := readChildInterruptCensusBySourceTx(ctx, tx, request.GetScope(), request.GetSourceToolUseEventId())
		if err != nil {
			return err
		}
		if ok {
			command.controlOperationID = operationID
			if err := validateStoredChildInterruptRequestTx(ctx, tx, command.scope, command.sourceToolUseEventID, command.rootChildThreadID, command.action, command.includeDescendants, command.declarationDigest); err != nil {
				return err
			}
			targets, duplicate = stored, true
			return nil
		}
		if err := lockExecutableToolRouteTx(ctx, tx, request.GetScope(), request.GetSourceToolUseEventId(), childControlRouteCapability(command.action)); err != nil {
			return err
		}
		command.controlOperationID = id.New("ctrl_")
		targetIDs, err := childInterruptTargetIDsTx(ctx, tx, command)
		if err != nil {
			return err
		}
		for _, targetID := range targetIDs {
			if overlap, err := childcontrol.ThreadOrAncestorClosingTx(ctx, tx, request.GetScope().GetWorkspaceId(), request.GetScope().GetSessionId(), targetID); err != nil {
				return err
			} else if overlap {
				return status.Error(codes.FailedPrecondition, "child_control_in_progress")
			}
		}
		for _, targetID := range targetIDs {
			target, err := insertChildInterruptTargetTx(ctx, tx, command, targetID, now)
			if err != nil {
				return err
			}
			targets = append(targets, target)
		}
		if command.action != agentcontrollerv1.ChildControlAction_CHILD_CONTROL_ACTION_CLOSE {
			return nil
		}
		return deferTargetTaskNotificationsTx(ctx, tx, request.GetScope(), targetIDs, now)
	})
	if err != nil {
		logThreadControlFailure(s.Logger, request.GetScope(), request.GetSourceToolUseEventId(), "admission", err)
		return nil, err
	}
	logThreadControlEvent(s.Logger, "thread_interrupt_admitted", request.GetScope(), command.rootChildThreadID, command.controlOperationID, len(targets), 0)
	if duplicate {
		return &agentcontrollerv1.AdmitChildInterruptResponse{Outcome: &agentcontrollerv1.AdmitChildInterruptResponse_Duplicate{Duplicate: &agentcontrollerv1.AdmitChildInterruptDuplicate{ControlOperationId: command.controlOperationID}}}, nil
	}
	return &agentcontrollerv1.AdmitChildInterruptResponse{Outcome: &agentcontrollerv1.AdmitChildInterruptResponse_Committed{Committed: &agentcontrollerv1.AdmitChildInterruptCommitted{ControlOperationId: command.controlOperationID}}}, nil
}

func (s *PostgreSQLStore) AwaitChildInterrupt(ctx context.Context, request *agentcontrollerv1.AwaitChildInterruptRequest) (*agentcontrollerv1.AwaitChildInterruptResponse, error) {
	if request.GetScope() == nil || request.GetControlOperationId() == "" {
		err := status.Error(codes.InvalidArgument, "child interrupt scope and control operation are required")
		logActorBoundaryRejected(s.Logger, request.GetScope(), "await_child_interrupt", request.GetControlOperationId(), "validate", err)
		return nil, err
	}
	var outcomes []*agentcontrollerv1.ChildInterruptTargetOutcome
	err := s.withScopeTx(ctx, request.GetScope(), "runtimeapi.await_child_interrupt", func(tx *dbconnect.Tx) error {
		if err := runtimecontrol.LockRuntimeMutationSessionTx(ctx, tx, request.GetScope().GetWorkspaceId(), request.GetScope().GetSessionId()); err != nil {
			return err
		}
		if err := verifyRuntimeDeclarationCaller(ctx, request.GetScope()); err != nil {
			return err
		}
		if err := verifyRuntimeScopeTx(ctx, tx, request.GetScope()); err != nil {
			return err
		}
		command, err := loadCommittedChildControlCommandTx(ctx, tx, request.GetScope(), request.GetControlOperationId())
		if err != nil {
			return err
		}
		stored, ok, err := readChildInterruptCensusTx(ctx, tx, request.GetScope(), request.GetControlOperationId())
		if err != nil {
			return err
		}
		if !ok {
			return status.Error(codes.FailedPrecondition, "child interrupt census is missing or conflicting")
		}
		if err := validateStoredChildInterruptRequestTx(ctx, tx, command.scope, command.sourceToolUseEventID, command.rootChildThreadID, command.action, command.includeDescendants, command.declarationDigest); err != nil {
			return err
		}
		if terminal, err := childControlSourceTerminalTx(ctx, tx, request.GetScope(), command.sourceToolUseEventID); err != nil {
			return err
		} else if terminal {
			return status.Error(codes.FailedPrecondition, "child_control_source_terminal")
		}
		pending := false
		for _, target := range stored {
			outcome, targetPending, err := childInterruptOutcomeTx(ctx, tx, request.GetScope(), target, command.action)
			if err != nil {
				return err
			}
			pending = pending || targetPending
			outcomes = append(outcomes, outcome)
		}
		if pending {
			return status.Error(codes.DeadlineExceeded, "child interrupt is still pending")
		}
		return nil
	})
	if err != nil {
		if status.Code(err) != codes.DeadlineExceeded {
			logThreadControlFailure(s.Logger, request.GetScope(), request.GetControlOperationId(), "delivery", err)
		}
		return nil, err
	}
	return &agentcontrollerv1.AwaitChildInterruptResponse{Outcome: &agentcontrollerv1.AwaitChildInterruptResponse_Completed{Completed: &agentcontrollerv1.AwaitChildInterruptCompleted{Targets: outcomes}}}, nil
}

func logThreadControlEvent(logger *slog.Logger, event string, scope *agentcontrollerv1.RuntimeScope, threadID, operationID string, targetCount, projectionCount int, durationMS ...int64) {
	if logger == nil || scope == nil {
		return
	}
	defer func() { _ = recover() }()
	attrs := []any{
		slog.String("event.kind", event),
		slog.String("operation", "thread_control"),
		slog.String("operation.id", safeActorDiagnosticIdentity(operationID)),
		slog.String("workspace.id", scope.GetWorkspaceId()),
		slog.String("session.id", scope.GetSessionId()),
		slog.String("thread.id", safeActorDiagnosticIdentity(threadID)),
		slog.Int("target.count", targetCount),
	}
	if event == "thread_interrupt_completed" {
		duration := int64(0)
		if len(durationMS) == 1 && durationMS[0] >= 0 {
			duration = durationMS[0]
		}
		attrs = append(attrs, slog.Int("projection.count", projectionCount), slog.String("outcome", "completed"), slog.Int64("duration.ms", duration))
	}
	if event == "thread_interrupt_stale" {
		attrs = append(attrs, slog.String("stale.reason", "binding_custody_changed"))
	}
	logger.Info("thread control lifecycle advanced", attrs...)
}

func logThreadControlFailure(logger *slog.Logger, scope *agentcontrollerv1.RuntimeScope, operationID, stage string, err error) {
	if logger == nil || scope == nil {
		return
	}
	defer func() { _ = recover() }()
	workload.WriteFailure(context.Background(), logger, "thread_control_failed", internalgrpc.StatusCodeName(status.Code(err)), workload.CauseOf(err),
		slog.String("event.kind", "thread_control_failed"),
		slog.String("operation", "thread_control"),
		slog.String("operation.id", safeActorDiagnosticIdentity(operationID)),
		slog.String("workspace.id", scope.GetWorkspaceId()),
		slog.String("session.id", scope.GetSessionId()),
		slog.String("thread.id", scope.GetSessionThreadId()),
		slog.String("stage", stage),
	)
}

func logActorBoundaryRejected(logger *slog.Logger, scope *agentcontrollerv1.RuntimeScope, operation, operationID, phase string, rejection error) {
	if logger == nil || scope == nil || rejection == nil {
		return
	}
	defer func() { _ = recover() }()
	logger.Warn("actor boundary rejected",
		slog.String("event.kind", "actor_boundary_rejected"),
		slog.String("operation", operation),
		slog.String("operation.id", safeActorDiagnosticIdentity(operationID)),
		slog.String("phase", phase),
		slog.String("reason", status.Code(rejection).String()),
		slog.String("workspace.id", scope.GetWorkspaceId()),
		slog.String("session.id", scope.GetSessionId()),
		slog.String("thread.id", scope.GetSessionThreadId()),
	)
}

func safeActorDiagnosticIdentity(value string) string {
	if !validActorIdentity(value) {
		return "invalid"
	}
	return value
}

func (s *PostgreSQLStore) logCommittedThreadInterrupt(ctx context.Context, request *agentcontrollerv1.CommitInputsRequest, event string, projectionCount int, durationMS int64) {
	if s == nil || s.Logger == nil || request == nil || request.GetRuntimeInputId() == "" {
		return
	}
	var rootID, operationID string
	var targetCount int
	if err := s.withScopeReadOnlyTx(ctx, request.GetScope(), "runtimeapi.interrupt_log_identity", func(tx *dbconnect.Tx) error {
		return tx.QueryRow(ctx, `SELECT control.control_operation_id,
			COALESCE((SELECT target.session_thread_id FROM session_runtime_inbox target
			  JOIN session_threads thread ON thread.workspace_id=target.workspace_id AND thread.session_id=target.session_id AND thread.id=target.session_thread_id
			  JOIN session_tool_calls source ON source.workspace_id=target.workspace_id AND source.session_id=target.session_id
			   AND source.tool_use_event_id=target.control_source_tool_use_event_id AND source.session_thread_id=thread.parent_thread_id
			  WHERE target.workspace_id=control.workspace_id AND target.session_id=control.session_id
			   AND target.control_operation_id=control.control_operation_id LIMIT 1), ''),
			(SELECT count(*) FROM session_runtime_inbox target WHERE target.workspace_id=control.workspace_id AND target.session_id=control.session_id
			   AND target.control_source_tool_use_event_id=control.control_source_tool_use_event_id)
			FROM session_runtime_inbox control
			WHERE control.workspace_id=$1 AND control.session_id=$2 AND control.session_thread_id=$3 AND control.runtime_input_id=$4
			  AND control.control_operation_id IS NOT NULL`,
			request.GetScope().GetWorkspaceId(), request.GetScope().GetSessionId(), request.GetScope().GetSessionThreadId(), request.GetRuntimeInputId(),
		).Scan(&operationID, &rootID, &targetCount)
	}); err != nil {
		return
	}
	logThreadControlEvent(s.Logger, event, request.GetScope(), rootID, operationID, targetCount, projectionCount, durationMS)
}

func childInterruptTargetIDsTx(ctx context.Context, tx *dbconnect.Tx, command childControlCommand) ([]string, error) {
	if command.includeDescendants {
		return childLifecycleSubtreeIDsTx(ctx, tx, command.scope, command.rootChildThreadID)
	}
	var parentID string
	if err := tx.QueryRow(ctx, `SELECT parent_thread_id FROM session_threads WHERE workspace_id=$1 AND session_id=$2 AND id=$3 AND role <> 'main' FOR SHARE`,
		command.scope.GetWorkspaceId(), command.scope.GetSessionId(), command.rootChildThreadID).Scan(&parentID); dbconnect.IsNoRows(err) {
		return nil, status.Error(codes.NotFound, "child thread not found")
	} else if err != nil {
		return nil, err
	}
	if parentID != command.scope.GetSessionThreadId() {
		return nil, status.Error(codes.FailedPrecondition, "child interrupt target is not owned by the parent thread")
	}
	return []string{command.rootChildThreadID}, nil
}

func declaredChildControlCommand(scope *agentcontrollerv1.RuntimeScope, sourceID, targetID string, action agentcontrollerv1.ChildControlAction) (childControlCommand, error) {
	if scope == nil || !validActorIdentity(sourceID) || !validActorIdentity(targetID) {
		return childControlCommand{}, status.Error(codes.InvalidArgument, "child control declaration identities are invalid")
	}
	includeDescendants := false
	switch action {
	case agentcontrollerv1.ChildControlAction_CHILD_CONTROL_ACTION_INTERRUPT:
	case agentcontrollerv1.ChildControlAction_CHILD_CONTROL_ACTION_CLOSE:
		includeDescendants = true
	default:
		return childControlCommand{}, status.Error(codes.InvalidArgument, "child control declaration action is invalid")
	}
	return childControlCommand{
		scope: scope, sourceToolUseEventID: sourceID, rootChildThreadID: targetID,
		action: action, includeDescendants: includeDescendants,
		declarationDigest: runtimecontrol.RequestHash("child_control", sourceID, targetID, action.String()),
	}, nil
}

func validateDeclaredPublicSubagentTargetTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, targetID string) error {
	var role, visibility, parentThreadID string
	if err := tx.QueryRow(ctx, `SELECT role,visibility,COALESCE(parent_thread_id,'') FROM session_threads
		WHERE workspace_id=$1 AND session_id=$2 AND id=$3 FOR SHARE`,
		scope.GetWorkspaceId(), scope.GetSessionId(), targetID).Scan(&role, &visibility, &parentThreadID); dbconnect.IsNoRows(err) {
		return status.Error(codes.NotFound, "child control target is missing")
	} else if err != nil {
		return err
	}
	if role != "subagent" || visibility != "public" || parentThreadID != scope.GetSessionThreadId() {
		return status.Error(codes.FailedPrecondition, "child control target is not a public sub-agent owned by the parent")
	}
	return nil
}

func loadCommittedChildControlCommandTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, operationID string) (childControlCommand, error) {
	rows, err := readChildControlRowsTx(ctx, tx, scope, "target.control_operation_id=$4", operationID)
	if err != nil {
		return childControlCommand{}, err
	}
	if len(rows) == 0 {
		return childControlCommand{}, status.Error(codes.FailedPrecondition, "child interrupt control operation is unknown")
	}
	root, ok := childControlRoot(rows)
	if !ok {
		return childControlCommand{}, status.Error(codes.FailedPrecondition, "child interrupt control operation is malformed")
	}
	action, err := childControlActionFromName(root.action)
	if err != nil {
		return childControlCommand{}, err
	}
	command, err := declaredChildControlCommand(scope, root.sourceID, root.threadID, action)
	if err != nil {
		return childControlCommand{}, err
	}
	command.controlOperationID = operationID
	return command, nil
}

type childControlRow struct {
	threadID       string
	runtimeInputID string
	disposition    string
	action         string
	sourceID       string
	operationID    string
	eventIDs       []string
	sequence       int64
	root           bool
}

func readChildControlRowsTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, filter string, value string) ([]childControlRow, error) {
	rows, err := tx.Query(ctx, `SELECT target.session_thread_id, target.runtime_input_id, target.control_disposition, target.control_action,
		target.control_source_tool_use_event_id, target.control_operation_id, target.event_ids_json, COALESCE(target.sequence_from, 0),
		thread.parent_thread_id IS NOT DISTINCT FROM $3
		FROM session_runtime_inbox target
		JOIN session_threads thread
		  ON thread.workspace_id=target.workspace_id AND thread.session_id=target.session_id AND thread.id=target.session_thread_id
		WHERE target.workspace_id=$1 AND target.session_id=$2 AND target.input_kind='interrupt_control'
		 AND EXISTS (SELECT 1 FROM session_tool_calls source WHERE source.workspace_id=target.workspace_id AND source.session_id=target.session_id
		   AND source.session_thread_id=$3 AND source.tool_use_event_id=target.control_source_tool_use_event_id)
		 AND `+filter+`
		ORDER BY target.session_thread_id FOR UPDATE OF target`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), value)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []childControlRow
	for rows.Next() {
		var row childControlRow
		var eventIDsJSON string
		if err := rows.Scan(&row.threadID, &row.runtimeInputID, &row.disposition, &row.action, &row.sourceID, &row.operationID, &eventIDsJSON, &row.sequence, &row.root); err != nil {
			return nil, err
		}
		if err := json.Unmarshal([]byte(eventIDsJSON), &row.eventIDs); err != nil || len(row.eventIDs) != 1 {
			return nil, status.Error(codes.FailedPrecondition, "stored child interrupt census is invalid")
		}
		out = append(out, row)
	}
	return out, rows.Err()
}

func childControlRoot(rows []childControlRow) (childControlRow, bool) {
	var root childControlRow
	roots := 0
	for _, row := range rows {
		if row.action != rows[0].action || row.sourceID != rows[0].sourceID || row.operationID != rows[0].operationID {
			return childControlRow{}, false
		}
		if row.root {
			root, roots = row, roots+1
		}
	}
	return root, roots == 1
}

func childControlSourceTerminalTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, sourceID string) (bool, error) {
	var terminal bool
	err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM session_tool_calls WHERE workspace_id=$1 AND session_id=$2 AND session_thread_id=$3 AND tool_use_event_id=$4 AND result_event_id IS NOT NULL)`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), sourceID).Scan(&terminal)
	return terminal, err
}

func insertChildInterruptTargetTx(ctx context.Context, tx *dbconnect.Tx, command childControlCommand, targetID string, now time.Time) (*agentcontrollerv1.ChildInterruptTarget, error) {
	var threadStatus string
	if err := tx.QueryRow(ctx, `SELECT status FROM session_threads WHERE workspace_id=$1 AND session_id=$2 AND id=$3 FOR UPDATE`,
		command.scope.GetWorkspaceId(), command.scope.GetSessionId(), targetID).Scan(&threadStatus); err != nil {
		return nil, err
	}
	disposition := agentcontrollerv1.ChildInterruptDisposition_CHILD_INTERRUPT_DISPOSITION_PENDING_CONTROL
	dispositionName := "pending_control"
	switch threadStatus {
	case "closed_for_runtime":
		disposition, dispositionName = agentcontrollerv1.ChildInterruptDisposition_CHILD_INTERRUPT_DISPOSITION_ALREADY_CLOSED, "already_closed"
	case "failed":
		disposition, dispositionName = agentcontrollerv1.ChildInterruptDisposition_CHILD_INTERRUPT_DISPOSITION_PRESERVED_FAILED, "preserved_failed"
	case "terminated":
		disposition, dispositionName = agentcontrollerv1.ChildInterruptDisposition_CHILD_INTERRUPT_DISPOSITION_PRESERVED_TERMINATED, "preserved_terminated"
	}
	eventID := runtimecontrol.StableRuntimeID("child_interrupt_event", command.scope.GetWorkspaceId(), command.scope.GetSessionId(), command.sourceToolUseEventID, targetID)
	runtimeInputID := runtimecontrol.StableRuntimeID("child_interrupt_input", command.scope.GetWorkspaceId(), command.scope.GetSessionId(), command.sourceToolUseEventID, targetID)
	sequence, err := runtimecontrol.NextSessionEventSequenceTx(ctx, tx, runtimecontrol.ScopeForThread(command.scope, targetID))
	if err != nil {
		return nil, err
	}
	payload := childInterruptEventPayload{
		Type: runtimecontrol.ChildInterruptRequestedEventType, SourceToolUseEventID: command.sourceToolUseEventID,
		ControlOperationID: command.controlOperationID,
		RootChildThreadID:  command.rootChildThreadID, Action: childControlActionName(command.action),
		IncludeDescendants: command.includeDescendants, TargetThreadID: targetID,
		Disposition: dispositionName, RequestedAt: now.UTC().Format(time.RFC3339Nano),
		DeclarationDigest: command.declarationDigest,
	}
	if disposition == agentcontrollerv1.ChildInterruptDisposition_CHILD_INTERRUPT_DISPOSITION_PENDING_CONTROL {
		payload.RuntimeInputID = runtimeInputID
	}
	payloadJSON, err := runtimecontrol.MarshalJSON(payload)
	if err != nil {
		return nil, err
	}
	processedAt := &now
	if disposition == agentcontrollerv1.ChildInterruptDisposition_CHILD_INTERRUPT_DISPOSITION_PENDING_CONTROL {
		processedAt = nil
	}
	if _, err := sessioneventwrite.InsertInitialTx(ctx, tx, sessioneventwrite.InitialEvent{
		WorkspaceID: command.scope.GetWorkspaceId(), SessionID: command.scope.GetSessionId(), SessionThreadID: targetID,
		EventID: eventID, Sequence: sequence, Type: runtimecontrol.ChildInterruptRequestedEventType, PayloadJSON: payloadJSON,
		Visibility: "internal", SessionVisible: false, RuntimeWriteID: eventID, CreatedAt: now, ProcessedAt: processedAt,
	}); err != nil {
		return nil, err
	}
	target := &agentcontrollerv1.ChildInterruptTarget{ChildThreadId: targetID, Disposition: disposition}
	eventIDs, _ := json.Marshal([]string{eventID})
	if err := runtimecontrol.InsertChildControlInputTx(ctx, tx, runtimecontrol.ChildControlInput{
		WorkspaceID: command.scope.GetWorkspaceId(), SessionID: command.scope.GetSessionId(), TargetThreadID: targetID,
		RuntimeInputID: runtimeInputID, EventIDsJSON: string(eventIDs), Sequence: sequence,
		ControlOperationID: command.controlOperationID, ControlAction: childControlActionName(command.action),
		ControlDisposition: dispositionName, SourceToolUseEventID: command.sourceToolUseEventID,
		Committed: disposition != agentcontrollerv1.ChildInterruptDisposition_CHILD_INTERRUPT_DISPOSITION_PENDING_CONTROL, Now: now,
	}); err != nil {
		return nil, err
	}
	if disposition != agentcontrollerv1.ChildInterruptDisposition_CHILD_INTERRUPT_DISPOSITION_PENDING_CONTROL {
		return target, nil
	}
	target.RuntimeInputId = &runtimeInputID
	target.InterruptEventId = &eventID
	target.InterruptEventSequence = &sequence
	return target, dbnotify.NotifyDeliveryTx(ctx, tx)
}

func readChildInterruptCensusTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, operationID string) ([]*agentcontrollerv1.ChildInterruptTarget, bool, error) {
	rows, err := readChildControlRowsTx(ctx, tx, scope, "target.control_operation_id=$4", operationID)
	if err != nil {
		return nil, false, err
	}
	var targets []*agentcontrollerv1.ChildInterruptTarget
	for _, row := range rows {
		disposition := childInterruptDisposition(row.disposition)
		if disposition == agentcontrollerv1.ChildInterruptDisposition_CHILD_INTERRUPT_DISPOSITION_UNSPECIFIED {
			return nil, false, status.Error(codes.FailedPrecondition, "stored child interrupt disposition is invalid")
		}
		target := &agentcontrollerv1.ChildInterruptTarget{ChildThreadId: row.threadID, Disposition: disposition}
		if disposition == agentcontrollerv1.ChildInterruptDisposition_CHILD_INTERRUPT_DISPOSITION_PENDING_CONTROL {
			runtimeInputID, eventID, sequence := row.runtimeInputID, row.eventIDs[0], row.sequence
			target.RuntimeInputId, target.InterruptEventId, target.InterruptEventSequence = &runtimeInputID, &eventID, &sequence
		}
		targets = append(targets, target)
	}
	return targets, len(targets) > 0, nil
}

func readChildInterruptCensusBySourceTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, sourceID string) ([]*agentcontrollerv1.ChildInterruptTarget, string, bool, error) {
	rows, err := readChildControlRowsTx(ctx, tx, scope, "target.control_source_tool_use_event_id=$4", sourceID)
	if err != nil || len(rows) == 0 {
		return nil, "", false, err
	}
	targets, ok, err := readChildInterruptCensusTx(ctx, tx, scope, rows[0].operationID)
	return targets, rows[0].operationID, ok, err
}

func validateStoredChildInterruptRequestTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, sourceID, rootID string, action agentcontrollerv1.ChildControlAction, descendants bool, declarationDigest string) error {
	rows, err := readChildControlRowsTx(ctx, tx, scope, "target.control_source_tool_use_event_id=$4", sourceID)
	if err != nil {
		return err
	}
	if len(rows) == 0 {
		return status.Error(codes.FailedPrecondition, "stored child interrupt census is missing")
	}
	root, ok := childControlRoot(rows)
	if !ok {
		return status.Error(codes.FailedPrecondition, "stored child interrupt census is invalid")
	}
	stored, err := declaredChildControlCommand(scope, sourceID, root.threadID, action)
	if err != nil {
		return err
	}
	if root.threadID != rootID || root.action != childControlActionName(action) || stored.includeDescendants != descendants || stored.declarationDigest != declarationDigest {
		return status.Error(codes.AlreadyExists, "child interrupt idempotency conflict")
	}
	return nil
}

func childInterruptOutcomeTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, target *agentcontrollerv1.ChildInterruptTarget, action agentcontrollerv1.ChildControlAction) (*agentcontrollerv1.ChildInterruptTargetOutcome, bool, error) {
	outcome := &agentcontrollerv1.ChildInterruptTargetOutcome{ChildThreadId: target.GetChildThreadId()}
	switch target.GetDisposition() {
	case agentcontrollerv1.ChildInterruptDisposition_CHILD_INTERRUPT_DISPOSITION_ALREADY_CLOSED:
		outcome.Outcome = agentcontrollerv1.ChildInterruptOutcome_CHILD_INTERRUPT_OUTCOME_DUPLICATE
		return outcome, false, nil
	case agentcontrollerv1.ChildInterruptDisposition_CHILD_INTERRUPT_DISPOSITION_PRESERVED_FAILED:
		outcome.Outcome = agentcontrollerv1.ChildInterruptOutcome_CHILD_INTERRUPT_OUTCOME_PRESERVED_FAILED
		return outcome, false, nil
	case agentcontrollerv1.ChildInterruptDisposition_CHILD_INTERRUPT_DISPOSITION_PRESERVED_TERMINATED:
		outcome.Outcome = agentcontrollerv1.ChildInterruptOutcome_CHILD_INTERRUPT_OUTCOME_PRESERVED_TERMINATED
		return outcome, false, nil
	}
	var inboxStatus, threadStatus string
	err := tx.QueryRow(ctx, `SELECT inbox.status,thread.status FROM session_runtime_inbox inbox JOIN session_threads thread ON thread.workspace_id=inbox.workspace_id AND thread.session_id=inbox.session_id AND thread.id=inbox.session_thread_id WHERE inbox.workspace_id=$1 AND inbox.session_id=$2 AND inbox.runtime_input_id=$3 FOR UPDATE`,
		scope.GetWorkspaceId(), scope.GetSessionId(), target.GetRuntimeInputId()).Scan(&inboxStatus, &threadStatus)
	if dbconnect.IsNoRows(err) {
		return nil, false, status.Error(codes.FailedPrecondition, "child interrupt inbox is missing")
	}
	if err != nil {
		return nil, false, err
	}
	switch threadStatus {
	case "failed":
		outcome.Outcome = agentcontrollerv1.ChildInterruptOutcome_CHILD_INTERRUPT_OUTCOME_PRESERVED_FAILED
		return outcome, false, nil
	case "terminated":
		outcome.Outcome = agentcontrollerv1.ChildInterruptOutcome_CHILD_INTERRUPT_OUTCOME_PRESERVED_TERMINATED
		return outcome, false, nil
	}
	switch inboxStatus {
	case "committed":
		if action != agentcontrollerv1.ChildControlAction_CHILD_CONTROL_ACTION_CLOSE {
			outcome.Outcome = agentcontrollerv1.ChildInterruptOutcome_CHILD_INTERRUPT_OUTCOME_COMPLETED
			return outcome, false, nil
		}
		active, err := targetHasQueuedTaskNotificationsTx(ctx, tx, scope, target.GetChildThreadId())
		if err != nil {
			return nil, false, err
		}
		if active {
			return outcome, true, nil
		}
		outcome.Outcome = agentcontrollerv1.ChildInterruptOutcome_CHILD_INTERRUPT_OUTCOME_COMPLETED
		return outcome, false, nil
	case "cancelled", "dead_lettered":
		outcome.Outcome = agentcontrollerv1.ChildInterruptOutcome_CHILD_INTERRUPT_OUTCOME_DELIVERY_FAILED
		code := "child_interrupt_delivery_failed"
		outcome.ErrorCode = &code
		return outcome, false, nil
	case "queued", "delivering", "accepted":
		return outcome, true, nil
	default:
		return nil, false, status.Error(codes.FailedPrecondition, "child interrupt inbox status is invalid")
	}
}

func deferTargetTaskNotificationsTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, targetIDs []string, now time.Time) error {
	if len(targetIDs) == 0 {
		return nil
	}
	for _, targetID := range targetIDs {
		inboxRows, err := tx.Query(ctx, `SELECT runtime_input_id FROM session_runtime_inbox
			WHERE workspace_id=$1 AND session_id=$2 AND session_thread_id=$3
			 AND input_kind='task_notification' AND status IN ('queued','delivering','accepted','parked')
			 AND run_id IS NULL
			ORDER BY accept_order FOR UPDATE`, scope.GetWorkspaceId(), scope.GetSessionId(), targetID)
		if err != nil {
			return err
		}
		var runtimeInputIDs []string
		for inboxRows.Next() {
			var runtimeInputID string
			if err := inboxRows.Scan(&runtimeInputID); err != nil {
				_ = inboxRows.Close()
				return err
			}
			runtimeInputIDs = append(runtimeInputIDs, runtimeInputID)
		}
		if err := inboxRows.Close(); err != nil {
			return err
		}
		binding := runtimecontrol.Binding{
			BindingID: scope.GetBinding().GetBindingId(), BindingGeneration: scope.GetBinding().GetBindingGeneration(),
			RuntimeID: scope.GetBinding().GetTargetRuntimeId(),
		}
		for _, runtimeInputID := range runtimeInputIDs {
			parked, err := runtimecontrol.ParkTaskNotificationInboxTx(
				ctx, tx, scope.GetWorkspaceId(), scope.GetSessionId(), targetID, runtimeInputID, binding, now,
			)
			if err != nil {
				return err
			}
			if !parked {
				return status.Error(codes.Aborted, "task notification Inbox authority changed during close admission")
			}
		}
	}
	return nil
}

func targetHasQueuedTaskNotificationsTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, targetID string) (bool, error) {
	var active bool
	err := tx.QueryRow(ctx, `SELECT EXISTS (
		SELECT 1 FROM session_runtime_inbox inbox
		WHERE inbox.workspace_id=$1 AND inbox.session_id=$2 AND inbox.session_thread_id=$3
		 AND inbox.input_kind='task_notification' AND inbox.status='queued')`, scope.GetWorkspaceId(), scope.GetSessionId(), targetID).Scan(&active)
	return active, err
}

func validateChildCloseCensusTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, childThreadID string, subtreeIDs []string, operationID string) error {
	stored, ok, err := readChildInterruptCensusTx(ctx, tx, scope, operationID)
	if err != nil {
		return err
	}
	if !ok {
		return status.Error(codes.FailedPrecondition, "child close requires its frozen interrupt census")
	}
	command, err := loadCommittedChildControlCommandTx(ctx, tx, scope, operationID)
	if err != nil {
		return err
	}
	if command.rootChildThreadID != childThreadID || command.action != agentcontrollerv1.ChildControlAction_CHILD_CONTROL_ACTION_CLOSE || !command.includeDescendants {
		return status.Error(codes.FailedPrecondition, "child close control operation is invalid")
	}
	if err := validateStoredChildInterruptRequestTx(ctx, tx, scope, command.sourceToolUseEventID, childThreadID, agentcontrollerv1.ChildControlAction_CHILD_CONTROL_ACTION_CLOSE, true, command.declarationDigest); err != nil {
		return err
	}
	if terminal, err := childControlSourceTerminalTx(ctx, tx, scope, command.sourceToolUseEventID); err != nil {
		return err
	} else if terminal {
		return status.Error(codes.FailedPrecondition, "child_control_source_terminal")
	}
	frozenIDs := make([]string, 0, len(stored))
	for _, target := range stored {
		frozenIDs = append(frozenIDs, target.GetChildThreadId())
	}
	sort.Strings(frozenIDs)
	sortedSubtree := append([]string(nil), subtreeIDs...)
	sort.Strings(sortedSubtree)
	if len(frozenIDs) != len(sortedSubtree) {
		return status.Error(codes.FailedPrecondition, "child close subtree changed after admission")
	}
	for index := range frozenIDs {
		if frozenIDs[index] != sortedSubtree[index] {
			return status.Error(codes.FailedPrecondition, "child close subtree changed after admission")
		}
	}
	for _, target := range stored {
		outcome, pending, err := childInterruptOutcomeTx(ctx, tx, scope, target, command.action)
		if err != nil {
			return err
		}
		if pending {
			return status.Error(codes.FailedPrecondition, "child close interrupt is still pending")
		}
		if outcome.GetOutcome() == agentcontrollerv1.ChildInterruptOutcome_CHILD_INTERRUPT_OUTCOME_DELIVERY_FAILED {
			return status.Error(codes.FailedPrecondition, "child_close_delivery_failed")
		}
	}
	return nil
}

func childControlActionName(action agentcontrollerv1.ChildControlAction) string {
	if action == agentcontrollerv1.ChildControlAction_CHILD_CONTROL_ACTION_CLOSE {
		return "close"
	}
	return "interrupt"
}

func childControlActionFromName(value string) (agentcontrollerv1.ChildControlAction, error) {
	switch value {
	case "interrupt":
		return agentcontrollerv1.ChildControlAction_CHILD_CONTROL_ACTION_INTERRUPT, nil
	case "close":
		return agentcontrollerv1.ChildControlAction_CHILD_CONTROL_ACTION_CLOSE, nil
	default:
		return agentcontrollerv1.ChildControlAction_CHILD_CONTROL_ACTION_UNSPECIFIED, status.Error(codes.FailedPrecondition, "child control action is invalid")
	}
}

func childControlRouteCapability(action agentcontrollerv1.ChildControlAction) string {
	if action == agentcontrollerv1.ChildControlAction_CHILD_CONTROL_ACTION_CLOSE {
		return "child_close"
	}
	return "child_interrupt"
}

func childInterruptDisposition(value string) agentcontrollerv1.ChildInterruptDisposition {
	switch value {
	case "pending_control":
		return agentcontrollerv1.ChildInterruptDisposition_CHILD_INTERRUPT_DISPOSITION_PENDING_CONTROL
	case "already_closed":
		return agentcontrollerv1.ChildInterruptDisposition_CHILD_INTERRUPT_DISPOSITION_ALREADY_CLOSED
	case "preserved_failed":
		return agentcontrollerv1.ChildInterruptDisposition_CHILD_INTERRUPT_DISPOSITION_PRESERVED_FAILED
	case "preserved_terminated":
		return agentcontrollerv1.ChildInterruptDisposition_CHILD_INTERRUPT_DISPOSITION_PRESERVED_TERMINATED
	default:
		return agentcontrollerv1.ChildInterruptDisposition_CHILD_INTERRUPT_DISPOSITION_UNSPECIFIED
	}
}
