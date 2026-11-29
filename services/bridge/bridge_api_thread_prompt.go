package agentruntimebridge

import (
	"context"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/id"
	"github.com/tetral-ai/tetral/internal/queue"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/sessioneventwrite"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
)

const inputNoticeKeyPrefix = "input:"

func (s *PostgreSQLBridgeAPIStore) StoreThreadPrompt(ctx context.Context, request *bridgev1.StoreThreadPromptRequest) (*bridgev1.StoreThreadPromptResponse, error) {
	if request.GetSystemSegmentsJson() == "" || request.GetToolDefinitionsJson() == "" || request.GetAnnouncedStateJson() == "" {
		return nil, status.Error(codes.InvalidArgument, "thread prompt is incomplete")
	}
	scope := request.GetScope()
	now := s.now()
	var response *bridgev1.StoreThreadPromptResponse
	err := s.withScopeTx(ctx, scope, "agentruntimebridge.store_thread_prompt", func(tx *dbconnect.Tx) error {
		proof, err := lockRuntimeReceiptScopeTx(ctx, tx, scope)
		if err != nil {
			return err
		}
		if err := proof.requireCurrent(tx); err != nil {
			return err
		}
		version, found, err := lockThreadPromptVersionTx(ctx, tx, scope)
		if err != nil {
			return err
		}
		switch {
		case !found && request.ExpectedPromptVersion != nil:
			response = &bridgev1.StoreThreadPromptResponse{Outcome: &bridgev1.StoreThreadPromptResponse_Conflict{Conflict: &bridgev1.StoreThreadPromptConflict{}}}
			return nil
		case found && request.ExpectedPromptVersion == nil:
			response = &bridgev1.StoreThreadPromptResponse{Outcome: &bridgev1.StoreThreadPromptResponse_Exists{Exists: &bridgev1.StoreThreadPromptExists{}}}
			return nil
		case found && request.GetExpectedPromptVersion() != version:
			response = &bridgev1.StoreThreadPromptResponse{Outcome: &bridgev1.StoreThreadPromptResponse_Conflict{Conflict: &bridgev1.StoreThreadPromptConflict{}}}
			return nil
		}
		if _, err := tx.Exec(ctx,
			`INSERT INTO session_thread_prompts (workspace_id, session_id, session_thread_id, prompt_version,
			        system_segments_json, tool_definitions_json, announced_state_json, updated_at)
			 VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
			 ON CONFLICT (workspace_id, session_id, session_thread_id) DO UPDATE
			    SET prompt_version = EXCLUDED.prompt_version,
			        system_segments_json = EXCLUDED.system_segments_json,
			        tool_definitions_json = EXCLUDED.tool_definitions_json,
			        announced_state_json = EXCLUDED.announced_state_json,
			        updated_at = EXCLUDED.updated_at`,
			scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), version+1,
			request.GetSystemSegmentsJson(), request.GetToolDefinitionsJson(), request.GetAnnouncedStateJson(), now,
		); err != nil {
			return err
		}
		response = &bridgev1.StoreThreadPromptResponse{Outcome: &bridgev1.StoreThreadPromptResponse_Stored{Stored: &bridgev1.StoreThreadPromptStored{PromptVersion: version + 1}}}
		return nil
	})
	return response, err
}

func lockThreadPromptVersionTx(ctx context.Context, tx *dbconnect.Tx, scope *bridgev1.RuntimeScope) (int64, bool, error) {
	var version int64
	err := tx.QueryRow(ctx,
		`SELECT prompt_version FROM session_thread_prompts
		  WHERE workspace_id = $1 AND session_id = $2 AND session_thread_id = $3
		  FOR UPDATE`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(),
	).Scan(&version)
	if dbconnect.IsNoRows(err) {
		return 0, false, nil
	}
	return version, err == nil, err
}

type noticeMailboxRow struct {
	threadID  string
	inputKind string
	status    string
}

func lockNoticeMailboxRowTx(ctx context.Context, tx *dbconnect.Tx, scope *bridgev1.RuntimeScope, runtimeInputID string) (noticeMailboxRow, bool, error) {
	var row noticeMailboxRow
	err := tx.QueryRow(ctx,
		`SELECT session_thread_id, input_kind, status FROM session_runtime_inbox
		  WHERE workspace_id = $1 AND session_id = $2 AND runtime_input_id = $3
		  FOR UPDATE`,
		scope.GetWorkspaceId(), scope.GetSessionId(), runtimeInputID,
	).Scan(&row.threadID, &row.inputKind, &row.status)
	if dbconnect.IsNoRows(err) {
		return noticeMailboxRow{}, false, nil
	}
	return row, err == nil, err
}

func (s *PostgreSQLBridgeAPIStore) AppendRuntimeNotification(ctx context.Context, request *bridgev1.AppendRuntimeNotificationRequest) (*bridgev1.AppendRuntimeNotificationResponse, error) {
	key := request.GetNoticeKey()
	if key == "" || request.GetAnnouncedStateJson() == "" || request.GetExpectedPromptVersion() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "runtime notification is incomplete")
	}
	runtimeInputID, inputKey := strings.CutPrefix(key, inputNoticeKeyPrefix)
	if inputKey && runtimeInputID == "" {
		return nil, status.Error(codes.InvalidArgument, "runtime notification key is invalid")
	}
	scope := request.GetScope()
	now := s.now()
	var response *bridgev1.AppendRuntimeNotificationResponse
	err := s.withScopeTx(ctx, scope, "agentruntimebridge.append_runtime_notification", func(tx *dbconnect.Tx) error {
		proof, err := lockRuntimeReceiptScopeTx(ctx, tx, scope)
		if err != nil {
			return err
		}
		if err := proof.requireCurrent(tx); err != nil {
			return err
		}
		var existing int64
		err = tx.QueryRow(ctx,
			`SELECT sequence FROM session_messages
			  WHERE workspace_id = $1 AND session_id = $2 AND session_thread_id = $3 AND notice_key = $4`,
			scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), key,
		).Scan(&existing)
		if err == nil {
			response = &bridgev1.AppendRuntimeNotificationResponse{Outcome: &bridgev1.AppendRuntimeNotificationResponse_Duplicate{Duplicate: &bridgev1.AppendRuntimeNotificationDuplicate{MessageSequence: existing}}}
			return nil
		}
		if !dbconnect.IsNoRows(err) {
			return err
		}
		var mailbox noticeMailboxRow
		var hasMailbox bool
		if inputKey {
			mailbox, hasMailbox, err = lockNoticeMailboxRowTx(ctx, tx, scope, runtimeInputID)
			if err != nil {
				return err
			}
			if !hasMailbox || !queue.IsNonStartingRuntimeInputKind(mailbox.inputKind) {
				return status.Error(codes.FailedPrecondition, "runtime notification input is unknown")
			}
		}
		ownRow := hasMailbox && mailbox.threadID == scope.GetSessionThreadId()
		if request.GetText() == "" && ownRow && mailbox.status == "committed" {
			response = &bridgev1.AppendRuntimeNotificationResponse{Outcome: &bridgev1.AppendRuntimeNotificationResponse_Duplicate{Duplicate: &bridgev1.AppendRuntimeNotificationDuplicate{}}}
			return nil
		}
		version, found, err := lockThreadPromptVersionTx(ctx, tx, scope)
		if err != nil {
			return err
		}
		if !found || version != request.GetExpectedPromptVersion() {
			response = &bridgev1.AppendRuntimeNotificationResponse{Outcome: &bridgev1.AppendRuntimeNotificationResponse_Conflict{Conflict: &bridgev1.AppendRuntimeNotificationConflict{}}}
			return nil
		}
		if hasMailbox && mailbox.inputKind == queue.RuntimeInputKindDriveSync {
			return status.Error(codes.FailedPrecondition, "drive sync notice is not served")
		}
		var sequence int64
		if request.GetText() != "" {
			if sequence, err = appendNoticeEntryTx(ctx, tx, scope, key, request.GetText(), now); err != nil {
				return err
			}
		}
		if ownRow {
			if err := commitNoticeMailboxRowTx(ctx, tx, scope, runtimeInputID, mailbox.status, now); err != nil {
				return err
			}
		}
		if _, err := tx.Exec(ctx,
			`UPDATE session_thread_prompts
			    SET announced_state_json = $4, prompt_version = prompt_version + 1, updated_at = $5
			  WHERE workspace_id = $1 AND session_id = $2 AND session_thread_id = $3`,
			scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), request.GetAnnouncedStateJson(), now,
		); err != nil {
			return err
		}
		response = &bridgev1.AppendRuntimeNotificationResponse{Outcome: &bridgev1.AppendRuntimeNotificationResponse_Committed{Committed: &bridgev1.AppendRuntimeNotificationCommitted{MessageSequence: sequence}}}
		return nil
	})
	return response, err
}

func appendNoticeEntryTx(ctx context.Context, tx *dbconnect.Tx, scope *bridgev1.RuntimeScope, key, text string, now time.Time) (int64, error) {
	payloadJSON, err := runtimecontrol.MarshalJSON(map[string]any{"type": "runtime_notification", "notice_key": key, "text": text})
	if err != nil {
		return 0, err
	}
	eventSequence, err := runtimecontrol.NextSessionEventSequenceTx(ctx, tx, scope)
	if err != nil {
		return 0, err
	}
	if _, err := sessioneventwrite.InsertInitialTx(ctx, tx, sessioneventwrite.InitialEvent{
		WorkspaceID: scope.GetWorkspaceId(), SessionID: scope.GetSessionId(), SessionThreadID: scope.GetSessionThreadId(),
		EventID: id.New("evt_"), Sequence: eventSequence, Type: "runtime_notification", PayloadJSON: payloadJSON,
		Visibility: "internal", RuntimeWriteID: runtimecontrol.StableRuntimeID("runtime_notification", scope.GetSessionThreadId(), key), CreatedAt: now,
	}); err != nil {
		return 0, err
	}
	sequence, _, err := runtimecontrol.InsertHistoryEntryTx(ctx, tx, runtimecontrol.HistoryEntry{
		Scope: scope, Kind: "runtime_notification", NoticeKey: key, Parts: []map[string]any{runtimecontrol.TextPart(text)}, Now: now,
	})
	return sequence, err
}

func commitNoticeMailboxRowTx(ctx context.Context, tx *dbconnect.Tx, scope *bridgev1.RuntimeScope, runtimeInputID, statusValue string, now time.Time) error {
	if _, err := runtimecontrol.CommitInputRowTx(ctx, tx, scope, runtimeInputID, "", now); err != nil {
		return err
	}
	if statusValue != "queued" {
		return nil
	}
	return queue.CancelActiveRuntimeInputJobsTx(ctx, tx, scope.GetWorkspaceId(), scope.GetSessionId(), []string{runtimeInputID}, now)
}

func (s *PostgreSQLBridgeAPIStore) HandBackThreadInputs(ctx context.Context, request *bridgev1.HandBackThreadInputsRequest) (*bridgev1.HandBackThreadInputsResponse, error) {
	scope := request.GetScope()
	now := s.now()
	var handedBack []string
	err := s.withScopeTx(ctx, scope, "agentruntimebridge.hand_back_thread_inputs", func(tx *dbconnect.Tx) error {
		proof, err := lockRuntimeReceiptScopeTx(ctx, tx, scope)
		if err != nil {
			return err
		}
		if err := proof.requireCurrent(tx); err != nil {
			return err
		}
		rows, err := tx.Query(ctx,
			`UPDATE session_runtime_inbox
			    SET status = 'queued', binding_id = NULL, binding_generation = NULL, target_pod_uid = NULL, updated_at = $6
			  WHERE workspace_id = $1 AND session_id = $2 AND session_thread_id = $3
			    AND runtime_input_id = ANY($4) AND input_kind = ANY($5) AND status = 'accepted'
			  RETURNING runtime_input_id, input_kind`,
			scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), request.GetRuntimeInputIds(), queue.NonStartingRuntimeInputKinds(), now,
		)
		if err != nil {
			return err
		}
		var inputs []runtimecontrol.AcceptedRuntimeInput
		for rows.Next() {
			input := runtimecontrol.AcceptedRuntimeInput{SessionThreadID: scope.GetSessionThreadId(), EventIDsJSON: "[]"}
			if err := rows.Scan(&input.RuntimeInputID, &input.InputKind); err != nil {
				_ = rows.Close()
				return err
			}
			inputs = append(inputs, input)
		}
		if err := rows.Close(); err != nil {
			return err
		}
		for _, input := range inputs {
			enqueue, err := runtimecontrol.RuntimeInputEnqueueRequest(scope.GetWorkspaceId(), scope.GetSessionId(), input, now)
			if err != nil {
				return err
			}
			if _, err := queue.EnqueueTx(ctx, tx, enqueue); err != nil {
				return err
			}
			handedBack = append(handedBack, input.RuntimeInputID)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return &bridgev1.HandBackThreadInputsResponse{Outcome: &bridgev1.HandBackThreadInputsResponse_HandedBack{HandedBack: &bridgev1.HandBackThreadInputsHandedBack{RuntimeInputIds: handedBack}}}, nil
}
