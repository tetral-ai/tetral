package runtimecontrol

import (
	"context"
	"database/sql"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/tetral-ai/tetral/internal/childcontrol"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/id"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

func ReleaseBindingTx(ctx context.Context, tx *dbconnect.Tx, identity ProcessIdentity, request *agentcontrollerv1.ReleaseRuntimeBindingRequest, authority Authority, now time.Time) (*agentcontrollerv1.ReleaseRuntimeBindingResponse, int, error) {
	if request.GetWorkspaceId() == "" || request.GetSessionId() == "" || request.GetBindingId() == "" || request.GetBindingGeneration() <= 0 || request.GetOperationId() == "" || request.GetRuntimeProcessId() != identity.ID {
		return nil, 0, status.Error(codes.InvalidArgument, "runtime release identity is malformed")
	}
	lifecycle, err := LockSessionRuntimeArbitrationTx(ctx, tx, request.GetWorkspaceId(), request.GetSessionId())
	if err != nil {
		return nil, 0, err
	}
	digest := RequestHash(request.GetWorkspaceId(), request.GetSessionId(), request.GetBindingId(), identity.RuntimeID, identity.ID, request.GetOperationId())
	var handoffID, oldRuntimeID, oldProcessID, oldBindingID, oldDigest string
	var oldGeneration int64
	err = tx.QueryRow(ctx, `SELECT handoff_id,runtime_id,runtime_process_id,binding_id,binding_generation,operation_digest
  FROM session_runtime_handoffs WHERE workspace_id=$1 AND session_id=$2 AND operation_id=$3`, request.GetWorkspaceId(), request.GetSessionId(), request.GetOperationId()).Scan(&handoffID, &oldRuntimeID, &oldProcessID, &oldBindingID, &oldGeneration, &oldDigest)
	if err == nil {
		if oldRuntimeID != identity.RuntimeID || oldProcessID != identity.ID || oldBindingID != request.GetBindingId() || oldGeneration != request.GetBindingGeneration() || oldDigest != digest {
			return nil, 0, LifecycleError(codes.AlreadyExists, "RUNTIME_OPERATION_CONFLICT", "runtime release operation conflicts with its receipt")
		}
		response, err := readHandoffReceiptTx(ctx, tx, request, handoffID, identity.RuntimeID)
		return response, 0, err
	}
	if !dbconnect.IsNoRows(err) {
		return nil, 0, err
	}
	var sessionStatus string
	if err := tx.QueryRow(ctx, `SELECT status FROM sessions WHERE workspace_id=$1 AND id=$2`, request.GetWorkspaceId(), request.GetSessionId()).Scan(&sessionStatus); err != nil {
		return nil, 0, err
	}
	binding, found, err := ReadOptionalRuntimeBindingForDeliveryTx(ctx, tx, request.GetWorkspaceId(), request.GetSessionId())
	if err != nil {
		return nil, 0, err
	}
	owesWork := (lifecycle == "active" || lifecycle == "admitted") && sessionStatus != "terminated"
	if !found && !owesWork {
		binding = Binding{BindingID: request.GetBindingId(), BindingGeneration: request.GetBindingGeneration(), RuntimeID: identity.RuntimeID, RuntimeProcessID: identity.ID}
	} else if !found || binding.BindingID != request.GetBindingId() || binding.BindingGeneration != request.GetBindingGeneration() || binding.RuntimeID != identity.RuntimeID || binding.RuntimeProcessID != identity.ID {
		return nil, 0, LifecycleError(codes.FailedPrecondition, "RUNTIME_BINDING_STALE", "runtime release binding is stale")
	}
	process, err := RequireCurrentProcessTx(ctx, tx, identity, authority)
	if err != nil {
		return nil, 0, err
	}
	if process.Phase != ProcessDraining {
		return nil, 0, LifecycleError(codes.FailedPrecondition, "RUNTIME_PROCESS_NOT_DRAINING", "runtime process has not acknowledged draining")
	}
	threads, handedBack := []*agentcontrollerv1.RuntimeHandoffThread{}, 0
	if owesWork {
		threads, err = checkpointThreadsTx(ctx, tx, request.GetWorkspaceId(), request.GetSessionId())
		if err != nil {
			return nil, 0, err
		}
		handedBack, err = HandBackQuiescedRuntimeInputsTx(ctx, tx, request.GetWorkspaceId(), request.GetSessionId(), binding, now)
		if err != nil {
			return nil, 0, err
		}
	}
	handoffID = id.New("handoff_")
	if _, err := tx.Exec(ctx, `INSERT INTO session_runtime_handoffs(workspace_id,session_id,handoff_id,operation_id,operation_digest,binding_id,binding_generation,runtime_id,runtime_process_id)
  VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9)`, request.GetWorkspaceId(), request.GetSessionId(), handoffID, request.GetOperationId(), digest, binding.BindingID, binding.BindingGeneration, identity.RuntimeID, identity.ID); err != nil {
		return nil, 0, err
	}
	for _, thread := range threads {
		var recoveryID sql.NullString
		if thread.Disposition == agentcontrollerv1.RuntimeHandoffDisposition_RUNTIME_HANDOFF_DISPOSITION_RECOVER {
			owedID, err := OweThreadRecoveryTx(ctx, tx, request.GetWorkspaceId(), request.GetSessionId(), thread.SessionThreadId, "", handoffID, now)
			if err != nil {
				return nil, 0, err
			}
			recoveryID = sql.NullString{String: owedID, Valid: true}
			thread.RecoveryId = owedID
		}
		disposition := "idle"
		if recoveryID.Valid {
			disposition = "recover"
		}
		if _, err := tx.Exec(ctx, `INSERT INTO session_runtime_handoff_threads(workspace_id,session_id,handoff_id,session_thread_id,disposition,recovery_id) VALUES($1,$2,$3,$4,$5,$6)`, request.GetWorkspaceId(), request.GetSessionId(), handoffID, thread.SessionThreadId, disposition, recoveryID); err != nil {
			return nil, 0, err
		}
	}
	if found {
		if err := ClearBindingTx(ctx, tx, request.GetWorkspaceId(), request.GetSessionId(), binding, now); err != nil {
			return nil, 0, err
		}
	}
	return &agentcontrollerv1.ReleaseRuntimeBindingResponse{OperationId: request.GetOperationId(), HandoffId: handoffID, ReleasedBinding: &agentcontrollerv1.RuntimeBindingRef{BindingId: binding.BindingID, BindingGeneration: binding.BindingGeneration, TargetRuntimeId: identity.RuntimeID, RuntimeProcessId: identity.ID}, Threads: threads}, handedBack, nil
}

func readHandoffReceiptTx(ctx context.Context, tx *dbconnect.Tx, request *agentcontrollerv1.ReleaseRuntimeBindingRequest, handoffID, runtimeID string) (*agentcontrollerv1.ReleaseRuntimeBindingResponse, error) {
	rows, err := tx.Query(ctx, `SELECT session_thread_id,disposition,recovery_id FROM session_runtime_handoff_threads WHERE workspace_id=$1 AND session_id=$2 AND handoff_id=$3 ORDER BY session_thread_id`, request.GetWorkspaceId(), request.GetSessionId(), handoffID)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	response := &agentcontrollerv1.ReleaseRuntimeBindingResponse{OperationId: request.GetOperationId(), HandoffId: handoffID, ReleasedBinding: &agentcontrollerv1.RuntimeBindingRef{BindingId: request.GetBindingId(), BindingGeneration: request.GetBindingGeneration(), TargetRuntimeId: runtimeID, RuntimeProcessId: request.GetRuntimeProcessId()}, Threads: []*agentcontrollerv1.RuntimeHandoffThread{}}
	for rows.Next() {
		var threadID, disposition string
		var recoveryID sql.NullString
		if err := rows.Scan(&threadID, &disposition, &recoveryID); err != nil {
			return nil, err
		}
		result := &agentcontrollerv1.RuntimeHandoffThread{SessionThreadId: threadID, Disposition: agentcontrollerv1.RuntimeHandoffDisposition_RUNTIME_HANDOFF_DISPOSITION_IDLE}
		if disposition == "recover" {
			result.Disposition = agentcontrollerv1.RuntimeHandoffDisposition_RUNTIME_HANDOFF_DISPOSITION_RECOVER
			result.RecoveryId = recoveryID.String
		}
		response.Threads = append(response.Threads, result)
	}
	return response, rows.Err()
}

func checkpointThreadsTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID string) ([]*agentcontrollerv1.RuntimeHandoffThread, error) {
	rows, err := tx.Query(ctx, `SELECT id FROM session_threads WHERE workspace_id=$1 AND session_id=$2 ORDER BY id FOR UPDATE`, workspaceID, sessionID)
	if err != nil {
		return nil, err
	}
	var threadIDs []string
	for rows.Next() {
		var threadID string
		if err := rows.Scan(&threadID); err != nil {
			_ = rows.Close()
			return nil, err
		}
		threadIDs = append(threadIDs, threadID)
	}
	err = rows.Err()
	if closeErr := rows.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return nil, err
	}
	result := make([]*agentcontrollerv1.RuntimeHandoffThread, 0, len(threadIDs))
	for _, threadID := range threadIDs {
		var openProvider, unownedTool, uncommittedReviewer bool
		err := tx.QueryRow(ctx, `SELECT
   EXISTS(SELECT 1 FROM session_model_requests request WHERE request.workspace_id=$1 AND request.session_id=$2 AND request.session_thread_id=$3 AND request.state='open'),
   EXISTS(SELECT 1 FROM session_tool_calls tool WHERE tool.workspace_id=$1 AND tool.session_id=$2 AND tool.session_thread_id=$3 AND tool.result_event_id IS NULL
    AND NOT (tool.route_capability='custom_tool' AND tool.status='cancelled')
    AND NOT (EXISTS(SELECT 1 FROM session_runtime_inbox interrupt WHERE interrupt.workspace_id=tool.workspace_id AND interrupt.session_id=tool.session_id AND interrupt.session_thread_id=tool.session_thread_id
        AND interrupt.input_kind='interrupt_control' AND interrupt.status IN ('queued','delivering','accepted'))
      AND EXISTS(SELECT 1 FROM session_scripts script WHERE script.workspace_id=tool.workspace_id AND script.session_id=tool.session_id AND script.session_thread_id=tool.session_thread_id AND script.status='running'
        AND (script.execute_tool_use_event_id=tool.tool_use_event_id OR tool.tool_use_event_id=ANY(script.call_event_ids)
          OR (tool.tool_name='wait' AND tool.route_capability='script' AND tool.model_request_id IS NOT NULL AND tool.canonical_execution_input::jsonb ->> 'cell_id' = script.cell_id))))
    AND NOT (tool.tool_name='wait' AND tool.route_capability='script' AND tool.model_request_id IS NOT NULL
      AND NOT EXISTS(SELECT 1 FROM session_scripts script WHERE script.workspace_id=tool.workspace_id AND script.session_id=tool.session_id AND script.session_thread_id=tool.session_thread_id AND script.status='running'
        AND tool.canonical_execution_input::jsonb ->> 'cell_id' = script.cell_id))
    AND NOT (tool.evaluated_permission='ask' AND (tool.status='pending' OR (tool.status='resolving' AND EXISTS(SELECT 1 FROM session_runtime_inbox answer
      WHERE answer.workspace_id=tool.workspace_id AND answer.session_id=tool.session_id AND answer.session_thread_id=tool.session_thread_id
        AND answer.input_kind IN ('tool_confirmation','custom_tool_result') AND answer.status IN ('queued','delivering','accepted') AND answer.run_id IS NULL
        AND COALESCE(answer.content_json::jsonb -> 0 ->> 'tool_use_id', answer.content_json::jsonb -> 0 ->> 'custom_tool_use_id') = tool.tool_use_event_id))))),
   EXISTS(SELECT 1 FROM session_runtime_inbox reviewer WHERE reviewer.workspace_id=$1 AND reviewer.session_id=$2 AND reviewer.session_thread_id=$3 AND reviewer.input_kind='approval_review' AND reviewer.status IN ('delivering','accepted'))`, workspaceID, sessionID, threadID).Scan(&openProvider, &unownedTool, &uncommittedReviewer)
		if err != nil {
			return nil, err
		}
		closing, err := childcontrol.ThreadOrAncestorClosingTx(ctx, tx, workspaceID, sessionID, threadID)
		if err != nil {
			return nil, err
		}
		if openProvider || unownedTool || uncommittedReviewer || closing {
			return nil, LifecycleError(codes.FailedPrecondition, "RUNTIME_NOT_CHECKPOINTED", "runtime Thread has unresolved checkpoint custody")
		}
		scope := SessionScope(workspaceID, sessionID, threadID)
		row, err := ReadThreadRowTx(ctx, tx, scope)
		if err != nil {
			return nil, err
		}
		facts, err := ThreadFactsTx(ctx, tx, scope, row)
		if err != nil {
			return nil, err
		}
		disposition := agentcontrollerv1.RuntimeHandoffDisposition_RUNTIME_HANDOFF_DISPOSITION_IDLE
		if facts.OwesWork() {
			disposition = agentcontrollerv1.RuntimeHandoffDisposition_RUNTIME_HANDOFF_DISPOSITION_RECOVER
		}
		result = append(result, &agentcontrollerv1.RuntimeHandoffThread{SessionThreadId: threadID, Disposition: disposition})
	}
	return result, nil
}
