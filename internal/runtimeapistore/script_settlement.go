package runtimeapistore

import (
	"context"
	"encoding/json"
	"strings"
	"time"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	scriptNoticeKeyPrefix          = "script:"
	scriptCompletedNoticeKeyPrefix = "script_completed:"
	scriptCompletionSourceKind     = "settle_script_completion"
)

func (s *PostgreSQLStore) SettleLostScript(ctx context.Context, request *agentcontrollerv1.SettleLostScriptRequest) (*agentcontrollerv1.SettleLostScriptResponse, error) {
	scope := request.GetScope()
	executionID := request.GetExecutionId()
	cause := ""
	switch request.GetCause() {
	case agentcontrollerv1.ScriptLossCause_SCRIPT_LOSS_CAUSE_TURN_END:
		cause = runtimecontrol.ScriptCauseTurnEnd
	case agentcontrollerv1.ScriptLossCause_SCRIPT_LOSS_CAUSE_LOST:
		cause = runtimecontrol.ScriptCauseLost
	}
	if executionID == "" || cause == "" {
		return nil, status.Error(codes.InvalidArgument, "lost script settlement is incomplete")
	}
	now := s.now()
	response := &agentcontrollerv1.SettleLostScriptResponse{}
	if err := s.withScopeTx(ctx, scope, "runtimeapi.settle_lost_script", func(tx *dbconnect.Tx) error {
		if err := runtimecontrol.LockRuntimeMutationSessionTx(ctx, tx, scope.GetWorkspaceId(), scope.GetSessionId()); err != nil {
			return err
		}
		if err := verifyRuntimeDeclarationCaller(ctx, scope); err != nil {
			return err
		}
		proof, err := lockRuntimeReceiptScopeTx(ctx, tx, scope)
		if err != nil {
			return err
		}
		if err := proof.requireCurrent(tx); err != nil {
			return err
		}
		threadScope, err := runtimecontrol.LockThreadMutationRowTx(ctx, tx, scope)
		if err != nil {
			return err
		}
		running, err := runtimecontrol.ScriptRunningTx(ctx, tx, scope, executionID)
		if err != nil {
			return err
		}
		if running && cause == runtimecontrol.ScriptCauseLost {
			interrupted, err := runtimecontrol.ThreadInterruptAcceptedTx(ctx, tx, scope)
			if err != nil {
				return err
			}
			if interrupted {
				response.Outcome = &agentcontrollerv1.SettleLostScriptResponse_LeftToInterrupt{LeftToInterrupt: &agentcontrollerv1.LostScriptLeftToInterrupt{}}
				return nil
			}
		}
		if _, err := runtimecontrol.CloseScriptTx(ctx, tx, scope, threadScope, executionID, cause, now); err != nil {
			return err
		}
		settled, err := lostScriptSettledTx(ctx, tx, scope, executionID)
		if err != nil {
			return err
		}
		response.Outcome = &agentcontrollerv1.SettleLostScriptResponse_Settled{Settled: settled}
		return nil
	}); err != nil {
		return nil, err
	}
	return response, nil
}

type scriptCompletion struct {
	executionID string
	result      runtimecontrol.ToolResult
	driveSync   *runtimecontrol.ScriptDriveSync
	cut         *runtimecontrol.StatedCut
	requestHash string
}

func declaredScriptCompletion(request *agentcontrollerv1.SettleScriptCompletionRequest) (scriptCompletion, error) {
	invalid := status.Error(codes.InvalidArgument, "script completion is invalid")
	completion := scriptCompletion{executionID: request.GetExecutionId(), driveSync: runtimecontrol.ScriptDriveSyncFromWire(request.GetScriptDriveSync())}
	if completion.executionID == "" || request.GetOutputJson() == "" {
		return scriptCompletion{}, status.Error(codes.InvalidArgument, "script completion is incomplete")
	}
	canonical, err := runtimecontrol.CanonicalRunToolJSON(request.GetOutputJson())
	if err != nil {
		return scriptCompletion{}, invalid
	}
	var items []json.RawMessage
	if json.Unmarshal([]byte(canonical), &items) != nil {
		return scriptCompletion{}, invalid
	}
	if completion.result, err = runtimecontrol.DeclaredScriptResult(request.GetOutputJson(), request.GetIsError()); err != nil {
		return scriptCompletion{}, invalid
	}
	digest := map[string]any{
		"operation_kind": scriptCompletionSourceKind,
		"execution_id":   completion.executionID,
		"output":         json.RawMessage(canonical),
		"is_error":       request.GetIsError(),
		"drive_sync":     completion.driveSync,
	}
	if cut := request.GetScriptOutputCut(); cut != nil {
		stated, fits := statedCutFromWire(cut)
		if !fits || !stated.Marks(completion.result) {
			return scriptCompletion{}, invalid
		}
		completion.cut = stated
		digest["cut"] = statedCutDigest(stated)
	}
	requestJSON, err := json.Marshal(digest)
	if err != nil {
		return scriptCompletion{}, invalid
	}
	completion.requestHash = runtimecontrol.RequestHash(string(requestJSON))
	return completion, nil
}

func (s *PostgreSQLStore) SettleScriptCompletion(
	ctx context.Context,
	request *agentcontrollerv1.SettleScriptCompletionRequest,
) (response *agentcontrollerv1.SettleScriptCompletionResponse, resultErr error) {
	scope := request.GetScope()
	evidence := runtimeDeclarationRejectionEvidence{
		Kind:          "schema",
		Operation:     scriptCompletionSourceKind,
		OperationID:   request.GetExecutionId(),
		MessageOrPart: "tool",
	}
	defer func() { logRuntimeDeclarationRejected(ctx, s.Logger, scope, evidence, resultErr) }()
	completion, err := declaredScriptCompletion(request)
	if err != nil {
		return nil, err
	}
	evidence.Kind = "transaction"
	now := s.now()
	response = &agentcontrollerv1.SettleScriptCompletionResponse{}
	if err := s.withScopeTx(ctx, scope, "runtimeapi.settle_script_completion", func(tx *dbconnect.Tx) error {
		if err := runtimecontrol.LockRuntimeMutationSessionTx(ctx, tx, scope.GetWorkspaceId(), scope.GetSessionId()); err != nil {
			return err
		}
		if err := verifyRuntimeDeclarationCaller(ctx, scope); err != nil {
			return err
		}
		proof, err := lockRuntimeReceiptScopeTx(ctx, tx, scope)
		if err != nil {
			return err
		}
		if err := proof.requireCurrent(tx); err != nil {
			return err
		}
		if existing, found, err := readRuntimeAPIOperationBySourceTx(ctx, tx, scope, runtimeAPIOpSettleToolResult, scriptCompletionSourceKind, completion.executionID); err != nil {
			return err
		} else if found {
			if existing.RequestHash != completion.requestHash {
				return status.Error(codes.AlreadyExists, "script completion idempotency conflict")
			}
			entry, err := scriptCompletionEntryTx(ctx, tx, scope, completion.executionID)
			if err != nil {
				return err
			}
			response.Outcome = &agentcontrollerv1.SettleScriptCompletionResponse_Duplicate{Duplicate: &agentcontrollerv1.ScriptCompletionDuplicate{Entry: entry}}
			return nil
		}
		threadScope, err := runtimecontrol.LockThreadMutationRowTx(ctx, tx, scope)
		if err != nil {
			return err
		}
		evidence.ThreadRole = threadScope.Role
		script, found, err := runtimecontrol.LockScriptTx(ctx, tx, scope, completion.executionID)
		if err != nil {
			return err
		}
		if !found {
			return status.Error(codes.FailedPrecondition, "script is unknown")
		}
		if script.Status != "running" {
			response.Outcome = &agentcontrollerv1.SettleScriptCompletionResponse_AlreadyClosed{AlreadyClosed: &agentcontrollerv1.ScriptCompletionAlreadyClosed{}}
			return nil
		}
		interrupted, err := runtimecontrol.ThreadInterruptAcceptedTx(ctx, tx, scope)
		if err != nil {
			return err
		}
		if interrupted {
			response.Outcome = &agentcontrollerv1.SettleScriptCompletionResponse_LeftToInterrupt{LeftToInterrupt: &agentcontrollerv1.ScriptCompletionLeftToInterrupt{}}
			return nil
		}
		open, err := runtimecontrol.ScriptOpenOwnCallsTx(ctx, tx, scope, completion.executionID)
		if err != nil {
			return err
		}
		if script.CellID == "" || len(open) > 0 {
			return status.Error(codes.FailedPrecondition, "script has an open model-owned call")
		}
		entry, err := writeScriptCompletionTx(ctx, tx, scope, threadScope, script, completion, now)
		if err != nil {
			return err
		}
		response.Outcome = &agentcontrollerv1.SettleScriptCompletionResponse_Committed{Committed: &agentcontrollerv1.ScriptCompletionCommitted{Entry: entry}}
		return nil
	}); err != nil {
		return nil, err
	}
	return response, nil
}

func writeScriptCompletionTx(
	ctx context.Context,
	tx *dbconnect.Tx,
	scope *agentcontrollerv1.RuntimeScope,
	thread runtimecontrol.ThreadMutationScope,
	script runtimecontrol.Script,
	completion scriptCompletion,
	now time.Time,
) (*agentcontrollerv1.LoadedEntry, error) {
	closed, err := runtimecontrol.CloseScriptTx(ctx, tx, scope, thread, script.ExecutionID, runtimecontrol.ScriptCauseEnded, now)
	if err != nil {
		return nil, err
	}
	if !closed {
		return nil, status.Error(codes.FailedPrecondition, "script completion does not fit its script")
	}
	result := completion.result
	if err := runtimecontrol.ResolveResultMediaTx(ctx, tx, scope, &result); err != nil {
		return nil, err
	}
	if err := appendScriptDriveSync(scope, completion.driveSync, &result); err != nil {
		return nil, err
	}
	if scriptEndedBadly(script.CellID, &result) {
		if err := appendScriptCallListTx(ctx, tx, scope, script.ExecutionID, &result); err != nil {
			return nil, err
		}
	}
	runtimecontrol.FitStatedResultText(&result, completion.cut)
	var text strings.Builder
	for _, item := range result.Items {
		if item.Media == nil {
			text.WriteString(item.Text)
		}
	}
	if text.Len() > runtimecontrol.RuntimeToolOutputJSONMaxBytes {
		return nil, status.Error(codes.InvalidArgument, "script completion is larger than a stored result")
	}
	key := scriptCompletedNoticeKeyPrefix + script.ExecutionID
	if _, err := appendNoticeEntryTx(ctx, tx, scope, key, text.String(), runtimecontrol.ResultParts(result), now); err != nil {
		return nil, err
	}
	if err := runtimecontrol.InsertOperationTx(ctx, tx, scope, runtimecontrol.OperationInsert{
		Operation: runtimeAPIOpSettleToolResult, SourceKind: scriptCompletionSourceKind,
		IdempotencyKey: script.ExecutionID, RequestHash: completion.requestHash, AckStatus: runtimecontrol.AckCommitted, Now: now,
	}); err != nil {
		return nil, err
	}
	return scriptCompletionEntryTx(ctx, tx, scope, script.ExecutionID)
}

func scriptEndedBadly(cellID string, result *runtimecontrol.ToolResult) bool {
	line, _, _ := strings.Cut(firstText(result), "\n")
	return result.IsError || line == runtimecontrol.ScriptCellStatus(cellID, runtimecontrol.ScriptStatusFailed) ||
		line == runtimecontrol.ScriptCellStatus(cellID, runtimecontrol.ScriptStatusTerminated)
}

func scriptCompletionEntryTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, executionID string) (*agentcontrollerv1.LoadedEntry, error) {
	var sequence int64
	if err := tx.QueryRow(ctx,
		`SELECT sequence FROM session_messages
		  WHERE workspace_id = $1 AND session_id = $2 AND session_thread_id = $3 AND notice_key = $4`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), scriptCompletedNoticeKeyPrefix+executionID,
	).Scan(&sequence); err != nil {
		return nil, err
	}
	entries, err := loadThreadEntriesTx(ctx, tx, scope, []int64{sequence})
	if err != nil {
		return nil, err
	}
	if len(entries) != 1 {
		return nil, status.Error(codes.Internal, "script completion has no stored entry")
	}
	return entries[0], nil
}

func (s *PostgreSQLStore) ReadRunningScripts(ctx context.Context, request *agentcontrollerv1.ReadRunningScriptsRequest) (*agentcontrollerv1.ReadRunningScriptsResponse, error) {
	scope := request.GetScope()
	var executionIDs []string
	if err := s.withScopeReadOnlyTx(ctx, scope, "runtimeapi.read_running_scripts", func(tx *dbconnect.Tx) error {
		if err := verifyRuntimeScopeReadOnlyTx(ctx, tx, scope); err != nil {
			return err
		}
		var err error
		executionIDs, err = runtimecontrol.ReadRunningScriptsTx(ctx, tx, scope)
		return err
	}); err != nil {
		return nil, err
	}
	return &agentcontrollerv1.ReadRunningScriptsResponse{Outcome: &agentcontrollerv1.ReadRunningScriptsResponse_Running{Running: &agentcontrollerv1.RunningScripts{ExecutionIds: executionIDs}}}, nil
}

func lostScriptSettledTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, executionID string) (*agentcontrollerv1.LostScriptSettled, error) {
	results, notice, found, err := runtimecontrol.ScriptOwnResultsTx(ctx, tx, scope, executionID)
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, status.Error(codes.FailedPrecondition, "script is unknown")
	}
	settled := &agentcontrollerv1.LostScriptSettled{}
	for _, result := range results {
		settled.Results = append(settled.Results, &agentcontrollerv1.ScriptOwnResult{ToolUseEventId: result.ToolUseEventID, Result: result.Result})
	}
	if notice != "" {
		settled.Notice = &notice
	}
	return settled, nil
}

func closeLoadedThreadScriptsTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, now time.Time) error {
	var running bool
	if err := tx.QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM session_scripts
		                 WHERE workspace_id = $1 AND session_id = $2 AND session_thread_id = $3 AND status = 'running')`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(),
	).Scan(&running); err != nil || !running {
		return err
	}
	threadScope, err := runtimecontrol.LockThreadMutationRowTx(ctx, tx, scope)
	if err != nil {
		return err
	}
	_, err = runtimecontrol.CloseLostThreadScriptsTx(ctx, tx, scope, threadScope, now)
	return err
}

func scriptsLeftToInterruptTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope) ([]*agentcontrollerv1.ScriptLeftToInterrupt, error) {
	executionIDs, err := runtimecontrol.RunningScriptsTx(ctx, tx, scope)
	if err != nil {
		return nil, err
	}
	left := make([]*agentcontrollerv1.ScriptLeftToInterrupt, 0, len(executionIDs))
	for _, executionID := range executionIDs {
		open, err := runtimecontrol.ScriptOpenOwnCallsTx(ctx, tx, scope, executionID)
		if err != nil {
			return nil, err
		}
		left = append(left, &agentcontrollerv1.ScriptLeftToInterrupt{ExecutionId: executionID, OpenCallEventIds: open})
	}
	return left, nil
}

func scriptNoticesTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope) ([]*agentcontrollerv1.ScriptNotice, error) {
	notices, err := runtimecontrol.ScriptNoticesTx(ctx, tx, scope)
	if err != nil {
		return nil, err
	}
	wire := make([]*agentcontrollerv1.ScriptNotice, 0, len(notices))
	for _, notice := range notices {
		wire = append(wire, &agentcontrollerv1.ScriptNotice{ExecutionId: notice.ExecutionID, Notice: notice.Notice})
	}
	return wire, nil
}
