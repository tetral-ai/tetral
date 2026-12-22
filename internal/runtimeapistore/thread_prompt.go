package runtimeapistore

import (
	"context"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/id"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/runtimeinput"
	"github.com/tetral-ai/tetral/internal/sessioneventwrite"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

const inputNoticeKeyPrefix = "input:"

func (s *PostgreSQLStore) StoreThreadPrompt(ctx context.Context, request *agentcontrollerv1.StoreThreadPromptRequest) (*agentcontrollerv1.StoreThreadPromptResponse, error) {
	scope := request.GetScope()
	now := s.now()
	var response *agentcontrollerv1.StoreThreadPromptResponse
	err := s.withScopeTx(ctx, scope, "runtimeapi.store_thread_prompt", func(tx *dbconnect.Tx) error {
		proof, err := lockRuntimeReceiptScopeTx(ctx, tx, scope)
		if err != nil {
			return err
		}
		if err := proof.requireCurrent(tx); err != nil {
			return err
		}
		if request.GetSystemSegmentsJson() == "" || request.GetToolDefinitionsJson() == "" || request.GetAnnouncedStateJson() == "" {
			return status.Error(codes.InvalidArgument, "thread prompt is incomplete")
		}
		version, found, err := lockThreadPromptVersionTx(ctx, tx, scope)
		if err != nil {
			return err
		}
		switch {
		case !found && request.ExpectedPromptVersion != nil:
			response = &agentcontrollerv1.StoreThreadPromptResponse{Outcome: &agentcontrollerv1.StoreThreadPromptResponse_Conflict{Conflict: &agentcontrollerv1.StoreThreadPromptConflict{}}}
			return nil
		case found && request.ExpectedPromptVersion == nil:
			response = &agentcontrollerv1.StoreThreadPromptResponse{Outcome: &agentcontrollerv1.StoreThreadPromptResponse_Exists{Exists: &agentcontrollerv1.StoreThreadPromptExists{}}}
			return nil
		case found && request.GetExpectedPromptVersion() != version:
			response = &agentcontrollerv1.StoreThreadPromptResponse{Outcome: &agentcontrollerv1.StoreThreadPromptResponse_Conflict{Conflict: &agentcontrollerv1.StoreThreadPromptConflict{}}}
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
		response = &agentcontrollerv1.StoreThreadPromptResponse{Outcome: &agentcontrollerv1.StoreThreadPromptResponse_Stored{Stored: &agentcontrollerv1.StoreThreadPromptStored{PromptVersion: version + 1}}}
		return nil
	})
	return response, err
}

func lockThreadPromptVersionTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope) (int64, bool, error) {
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

func lockNoticeMailboxRowTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, runtimeInputID string) (noticeMailboxRow, bool, error) {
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

func (s *PostgreSQLStore) AppendRuntimeNotification(ctx context.Context, request *agentcontrollerv1.AppendRuntimeNotificationRequest) (*agentcontrollerv1.AppendRuntimeNotificationResponse, error) {
	key := request.GetNoticeKey()
	runtimeInputID, inputKey := strings.CutPrefix(key, inputNoticeKeyPrefix)
	scope := request.GetScope()
	now := s.now()
	var response *agentcontrollerv1.AppendRuntimeNotificationResponse
	err := s.withScopeTx(ctx, scope, "runtimeapi.append_runtime_notification", func(tx *dbconnect.Tx) error {
		proof, err := lockRuntimeReceiptScopeTx(ctx, tx, scope)
		if err != nil {
			return err
		}
		if err := proof.requireCurrent(tx); err != nil {
			return err
		}
		if key == "" || request.GetAnnouncedStateJson() == "" || request.GetExpectedPromptVersion() <= 0 {
			return status.Error(codes.InvalidArgument, "runtime notification is incomplete")
		}
		if inputKey && runtimeInputID == "" {
			return status.Error(codes.InvalidArgument, "runtime notification key is invalid")
		}
		if strings.HasPrefix(key, scriptCompletedNoticeKeyPrefix) {
			return status.Error(codes.FailedPrecondition, "script completion notice key is reserved")
		}
		var existing int64
		err = tx.QueryRow(ctx,
			`SELECT sequence FROM session_messages
			  WHERE workspace_id = $1 AND session_id = $2 AND session_thread_id = $3 AND notice_key = $4`,
			scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), key,
		).Scan(&existing)
		if err == nil {
			response = &agentcontrollerv1.AppendRuntimeNotificationResponse{Outcome: &agentcontrollerv1.AppendRuntimeNotificationResponse_Duplicate{Duplicate: &agentcontrollerv1.AppendRuntimeNotificationDuplicate{MessageSequence: existing}}}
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
			if !hasMailbox || !runtimeinput.IsNonStarting(mailbox.inputKind) {
				return status.Error(codes.FailedPrecondition, "runtime notification input is unknown")
			}
		}
		ownRow := hasMailbox && mailbox.threadID == scope.GetSessionThreadId()
		if request.GetText() == "" && ownRow && mailbox.status == "committed" {
			response = &agentcontrollerv1.AppendRuntimeNotificationResponse{Outcome: &agentcontrollerv1.AppendRuntimeNotificationResponse_Duplicate{Duplicate: &agentcontrollerv1.AppendRuntimeNotificationDuplicate{}}}
			return nil
		}
		version, found, err := lockThreadPromptVersionTx(ctx, tx, scope)
		if err != nil {
			return err
		}
		if !found || version != request.GetExpectedPromptVersion() {
			response = &agentcontrollerv1.AppendRuntimeNotificationResponse{Outcome: &agentcontrollerv1.AppendRuntimeNotificationResponse_Conflict{Conflict: &agentcontrollerv1.AppendRuntimeNotificationConflict{}}}
			return nil
		}
		text := request.GetText()
		var rendered *string
		if hasMailbox && mailbox.inputKind == runtimeinput.KindDriveSync {
			if !ownRow || text != "" {
				return status.Error(codes.FailedPrecondition, "drive sync report is appended by its thread without a text")
			}
			report, found, err := runtimecontrol.DriveSyncNoticeTextTx(ctx, tx, scope.GetWorkspaceId(), scope.GetSessionId(), runtimeInputID)
			if err != nil {
				return err
			}
			if !found {
				return status.Error(codes.Internal, "drive sync input has no stored report")
			}
			text, rendered = report, &report
		}
		if executionID, scriptKey := strings.CutPrefix(key, scriptNoticeKeyPrefix); scriptKey {
			if text != "" {
				return status.Error(codes.FailedPrecondition, "script notice is appended without a text")
			}
			notice, found, err := runtimecontrol.TakeScriptNoticeTx(ctx, tx, scope, executionID, now)
			if err != nil {
				return err
			}
			if !found {
				return status.Error(codes.FailedPrecondition, "script owes no notice")
			}
			text, rendered = notice, &notice
		}
		var sequence int64
		if text != "" {
			parts := []map[string]any{runtimecontrol.TextPart(text)}
			if sequence, err = appendNoticeEntryTx(ctx, tx, scope, key, text, parts, now); err != nil {
				return err
			}
		}
		if ownRow {
			if err := commitNoticeMailboxRowTx(ctx, tx, scope, runtimeInputID, now); err != nil {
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
		response = &agentcontrollerv1.AppendRuntimeNotificationResponse{Outcome: &agentcontrollerv1.AppendRuntimeNotificationResponse_Committed{Committed: &agentcontrollerv1.AppendRuntimeNotificationCommitted{MessageSequence: sequence, Text: rendered}}}
		return nil
	})
	return response, err
}

func appendNoticeEntryTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, key, text string, parts []map[string]any, now time.Time) (int64, error) {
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
		Scope: scope, Kind: "runtime_notification", NoticeKey: key, Parts: parts, Now: now,
	})
	return sequence, err
}

func commitNoticeMailboxRowTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, runtimeInputID string, now time.Time) error {
	_, err := runtimecontrol.CommitInputRowTx(ctx, tx, scope, runtimeInputID, "", now)
	return err
}
