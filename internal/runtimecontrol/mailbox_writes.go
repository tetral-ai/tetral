package runtimecontrol

import (
	"context"
	"time"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/workload"
)

type AcceptedClientInput struct {
	WorkspaceID, SessionID, SessionThreadID, RuntimeInputID, InputKind string
	EventIDsJSON, ContentJSON                                          string
	SequenceFrom, SequenceTo                                           int64
	Now                                                                time.Time
}

func InsertAcceptedClientInputTx(ctx context.Context, tx *dbconnect.Tx, input AcceptedClientInput) error {
	_, err := tx.Exec(ctx, `INSERT INTO session_runtime_inbox (
		workspace_id,session_id,session_thread_id,runtime_input_id,input_kind,
		event_ids_json,content_json,sequence_from,sequence_to,status,created_at,updated_at,trace_context
	) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,'queued',$10,$10,NULLIF($11,''))`,
		input.WorkspaceID, input.SessionID, input.SessionThreadID, input.RuntimeInputID,
		input.InputKind, input.EventIDsJSON, input.ContentJSON, input.SequenceFrom, input.SequenceTo, input.Now,
		workload.ContextTraceparent(ctx),
	)
	return err
}

type ApprovalReviewInput struct {
	WorkspaceID, SessionID, ReviewerThreadID, RuntimeInputID string
	BindingID, TargetRuntimeID                               string
	BindingGeneration                                        int64
	Now                                                      time.Time
}

func InsertApprovalReviewInputTx(ctx context.Context, tx *dbconnect.Tx, input ApprovalReviewInput) (bool, error) {
	result, err := tx.Exec(ctx, `INSERT INTO session_runtime_inbox (
		workspace_id,session_id,session_thread_id,runtime_input_id,input_kind,event_ids_json,
		status,binding_id,binding_generation,target_runtime_id,created_at,updated_at
	) VALUES ($1,$2,$3,$4,'approval_review','[]','accepted',$5,$6,$7,$8,$8)
	ON CONFLICT (workspace_id,runtime_input_id) DO NOTHING`,
		input.WorkspaceID, input.SessionID, input.ReviewerThreadID, input.RuntimeInputID,
		input.BindingID, input.BindingGeneration, input.TargetRuntimeID, input.Now,
	)
	if err != nil {
		return false, err
	}
	return RowsAffected(result), nil
}

type ChildControlInput struct {
	WorkspaceID, SessionID, TargetThreadID, RuntimeInputID, EventIDsJSON string
	Sequence                                                             int64
	ControlOperationID, ControlAction, ControlDisposition                string
	SourceToolUseEventID                                                 string
	Committed                                                            bool
	Now                                                                  time.Time
}

func InsertChildControlInputTx(ctx context.Context, tx *dbconnect.Tx, input ChildControlInput) error {
	status, committedAt := "queued", (*time.Time)(nil)
	if input.Committed {
		status, committedAt = "committed", &input.Now
	}
	_, err := tx.Exec(ctx, `INSERT INTO session_runtime_inbox (workspace_id,session_id,session_thread_id,runtime_input_id,input_kind,event_ids_json,sequence_from,sequence_to,
		control_operation_id,control_action,control_disposition,control_source_tool_use_event_id,status,created_at,updated_at,committed_at,trace_context)
		VALUES ($1,$2,$3,$4,'interrupt_control',$5,$6,$6,$7,$8,$9,$10,$11,$12,$12,$13,NULLIF($14,''))`,
		input.WorkspaceID, input.SessionID, input.TargetThreadID, input.RuntimeInputID, input.EventIDsJSON, input.Sequence,
		input.ControlOperationID, input.ControlAction, input.ControlDisposition, input.SourceToolUseEventID, status, input.Now, committedAt,
		workload.ContextTraceparent(ctx))
	return err
}

func StoreApprovalReviewContentTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID, runtimeInputID, contentJSON string, now time.Time) error {
	_, err := tx.Exec(ctx,
		`UPDATE session_runtime_inbox SET content_json = $4, updated_at = $5
		  WHERE workspace_id = $1 AND session_id = $2 AND runtime_input_id = $3`,
		workspaceID, sessionID, runtimeInputID, contentJSON, now,
	)
	return err
}

func CancelAcceptedApprovalReviewInputsTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID, parentThreadID string, now time.Time) error {
	_, err := tx.Exec(ctx, `UPDATE session_runtime_inbox inbox
		SET status = 'cancelled', updated_at = $4
		WHERE inbox.workspace_id = $1
		  AND inbox.session_id = $2
		  AND inbox.input_kind = 'approval_review'
		  AND inbox.status = 'accepted'
		  AND EXISTS (
		      SELECT 1 FROM session_threads reviewer
		       WHERE reviewer.workspace_id = inbox.workspace_id
		         AND reviewer.session_id = inbox.session_id
		         AND reviewer.id = inbox.session_thread_id
		         AND reviewer.role = 'approval_reviewer'
		         AND reviewer.parent_thread_id = $3
		  )`,
		workspaceID, sessionID, parentThreadID, now)
	return err
}
