package runtimeapistore

import (
	"context"
	"database/sql"
	"log/slog"
	"sync"
	"time"

	"github.com/tetral-ai/tetral/internal/internalgrpc/auth"
	"github.com/tetral-ai/tetral/internal/roletoken"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/sessionrpc"

	"github.com/tetral-ai/tetral/internal/storage"

	"github.com/tetral-ai/tetral/internal/blob"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const MaxProviderRequestAttachments = 32

const (
	MaxStableReasoningPartsPerRequest = 16
	MaxStableReasoningBytesPerRequest = 2 * 1024 * 1024
)

const (
	runtimeAPIOpWriteEvent               = "write_event"
	runtimeAPIOpSettleToolResult         = "settle_tool_result"
	runtimeAPIOpWriteRequestEnd          = "write_request_end"
	runtimeAPIOpFinishIdle               = "finish_idle"
	runtimeAPIOpCreateChildThread        = "create_child_thread"
	runtimeAPIOpDeliverInterAgentMail    = "deliver_inter_agent_mail"
	runtimeAPIOpResolveChildThread       = "resolve_child_thread"
	runtimeAPIOpListChildThreads         = "list_child_threads"
	runtimeAPIOpCloseApprovalReviewer    = "close_approval_reviewer"
	runtimeAPIOpMarkChildThreadActive    = "mark_child_thread_active"
	runtimeAPIOpReadCommandResult        = "read_command_result"
	runtimeAPIOpSendCommandInput         = "send_command_input"
	runtimeAPIOpCancelCommand            = "cancel_command"
	runtimeAPIOpCommitMcpToolResult      = "commit_mcp_tool_result"
	runtimeAPIOpRelinquishMcpToolResult  = "relinquish_mcp_tool_result"
	runtimeAPIOpCommitRuntimeTermination = "commit_runtime_termination"

	runtimeAPIToolKindMCP            = "mcp"
	runtimeAPIToolKindMachineTool    = runtimecontrol.ToolKindMachineTool
	runtimeAPIToolKindMachineControl = runtimecontrol.ToolKindMachineControl

	mcpClaimStatusStored   = "stored"
	mcpClaimStatusInFlight = "in_flight"
	mcpClaimStatusConsumed = "consumed"
	mcpClaimLeaseTTL       = 180 * time.Second
	mcpClaimInFlightCode   = "mcp_claim_in_flight"
	mcpClaimNotOwnedCode   = "mcp_claim_not_owned"

	transientAttachmentMaxBytes  = 10 * 1024 * 1024
	internalToolRepairIDMaxBytes = 128

	defaultRuntimeBindingTokenTTL = 5 * time.Minute

	defaultTransientAttachmentTTL = 15 * time.Minute
	maxRescheduleBackoff          = 120 * time.Second
)

type PostgreSQLStore struct {
	Client                     *dbconnect.Client
	ProcessPolicy              runtimecontrol.ProcessPolicy
	LifecyclePolicy            LifecyclePolicy
	Logger                     *slog.Logger
	Clock                      func() time.Time
	AttachmentBlobStore        blob.BlobStore
	AttachmentLifetime         time.Duration
	RuntimeBindingTokenHMACKey []byte
	RuntimeBindingTokenTTL     time.Duration
	ProviderRescheduleBudget   int64
	CompactionRescheduleBudget int64
	SessionIdleCleanup         time.Duration
	MaxOpenSubagents           int

	loadAnswerLimitBytes   int
	executionResultHubOnce sync.Once
	executionResultHub     *executionResultWakeHub
}

type TransientAttachmentGCResult struct {
	Marked       int
	Deleted      int
	Failed       int
	FirstFailure error
}

type transientAttachmentGCRow struct {
	WorkspaceID    string
	AttachmentRef  string
	BlobPointer    string
	PreviousStatus string
}

func NewPostgreSQLStore(client *dbconnect.Client) *PostgreSQLStore {
	return &PostgreSQLStore{
		Client:                     client,
		ProcessPolicy:              runtimecontrol.DefaultProcessPolicy(),
		LifecyclePolicy:            DefaultLifecyclePolicy(),
		Clock:                      func() time.Time { return storage.Now() },
		RuntimeBindingTokenTTL:     defaultRuntimeBindingTokenTTL,
		ProviderRescheduleBudget:   runtimecontrol.DefaultProviderRescheduleBudget,
		CompactionRescheduleBudget: runtimecontrol.DefaultCompactionRescheduleBudget,
		SessionIdleCleanup:         runtimecontrol.DefaultSessionIdleCleanup,
		MaxOpenSubagents:           DefaultMaxOpenSubagents,
		loadAnswerLimitBytes:       sessionrpc.MaxAgentControllerGRPCMessageBytes,
	}
}

func (s *PostgreSQLStore) withScopeTx(ctx context.Context, scope *agentcontrollerv1.RuntimeScope, operation string, fn func(*dbconnect.Tx) error) error {
	if s == nil || s.Client == nil {
		return status.Error(codes.FailedPrecondition, "runtime API store is unavailable")
	}
	if err := validateRuntimeScope(scope); err != nil {
		return err
	}
	return s.Client.WithWorkspaceTx(ctx, scope.GetWorkspaceId(), operation, fn)
}

func (s *PostgreSQLStore) withScopeReadOnlyTx(ctx context.Context, scope *agentcontrollerv1.RuntimeScope, operation string, fn func(*dbconnect.Tx) error) error {
	if s == nil || s.Client == nil {
		return status.Error(codes.FailedPrecondition, "runtime API store is unavailable")
	}
	if err := validateRuntimeScope(scope); err != nil {
		return err
	}
	return s.Client.WithWorkspaceReadOnlyTx(ctx, scope.GetWorkspaceId(), operation, fn)
}

func (s *PostgreSQLStore) withScopeTxAndCleanup(ctx context.Context, scope *agentcontrollerv1.RuntimeScope, operation string, fn func(*dbconnect.Tx) error, onCommitFailure func()) error {
	if s == nil || s.Client == nil {
		return status.Error(codes.FailedPrecondition, "runtime API store is unavailable")
	}
	if err := validateRuntimeScope(scope); err != nil {
		return err
	}
	return s.Client.WithWorkspaceTxAndCleanup(ctx, scope.GetWorkspaceId(), operation, fn, onCommitFailure)
}

func (s *PostgreSQLStore) now() time.Time {
	if s != nil && s.Clock != nil {
		return s.Clock().UTC()
	}
	return storage.Now()
}

func (s *PostgreSQLStore) providerRescheduleBudget() int64 {
	if s != nil && s.ProviderRescheduleBudget >= 0 {
		return s.ProviderRescheduleBudget
	}
	return runtimecontrol.DefaultProviderRescheduleBudget
}

func (s *PostgreSQLStore) compactionRescheduleBudget() int64 {
	if s != nil && s.CompactionRescheduleBudget >= 0 {
		return s.CompactionRescheduleBudget
	}
	return runtimecontrol.DefaultCompactionRescheduleBudget
}

type runtimeAPIOperation struct {
	RequestHash   string
	AckStatus     string
	ErrorCode     string
	ResultJSON    string
	StdinWriteSeq sql.NullInt64
}

type runtimeAPIDeclarationOperation struct {
	DeclarationDigest string
	ReceiptJSON       string
}

func readRuntimeAPIOperationTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, operation string, key string) (runtimeAPIOperation, bool, error) {
	return readRuntimeAPIOperationBySourceTx(ctx, tx, scope, operation, operation, key)
}

func readRuntimeAPIOperationBySourceTx(
	ctx context.Context,
	tx *dbconnect.Tx,
	scope *agentcontrollerv1.RuntimeScope,
	operation string,
	sourceKind string,
	key string,
) (runtimeAPIOperation, bool, error) {
	row := tx.QueryRow(ctx,
		`SELECT request_hash, ack_status, COALESCE(error_code, ''), result_json, stdin_write_seq
		   FROM session_runtime_operations
		  WHERE workspace_id = $1
		    AND session_id = $2
		    AND session_thread_id = $3
		    AND operation = $4
		    AND source_kind = $5
		    AND idempotency_key = $6
		  FOR UPDATE`,
		scope.GetWorkspaceId(),
		scope.GetSessionId(),
		scope.GetSessionThreadId(),
		operation,
		sourceKind,
		key,
	)
	var existing runtimeAPIOperation
	if err := row.Scan(&existing.RequestHash, &existing.AckStatus, &existing.ErrorCode, &existing.ResultJSON, &existing.StdinWriteSeq); dbconnect.IsNoRows(err) {
		return runtimeAPIOperation{}, false, nil
	} else if err != nil {
		return runtimeAPIOperation{}, false, err
	}
	return existing, true, nil
}

func readRuntimeAPIDeclarationOperationTx(
	ctx context.Context,
	tx *dbconnect.Tx,
	scope *agentcontrollerv1.RuntimeScope,
	operation string,
	sourceKind string,
	sourceID string,
) (runtimeAPIDeclarationOperation, bool, error) {
	row := tx.QueryRow(ctx,
		`SELECT COALESCE(declaration_digest, ''), COALESCE(receipt_json, '')
		   FROM session_runtime_operations
		  WHERE workspace_id = $1
		    AND session_id = $2
		    AND session_thread_id = $3
		    AND operation = $4
		    AND source_kind = $5
		    AND idempotency_key = $6
		  FOR UPDATE`,
		scope.GetWorkspaceId(),
		scope.GetSessionId(),
		scope.GetSessionThreadId(),
		operation,
		sourceKind,
		sourceID,
	)
	var existing runtimeAPIDeclarationOperation
	if err := row.Scan(&existing.DeclarationDigest, &existing.ReceiptJSON); dbconnect.IsNoRows(err) {
		return runtimeAPIDeclarationOperation{}, false, nil
	} else if err != nil {
		return runtimeAPIDeclarationOperation{}, false, err
	}
	return existing, true, nil
}

func insertRuntimeAPIDeclarationOperationTx(
	ctx context.Context,
	tx *dbconnect.Tx,
	scope *agentcontrollerv1.RuntimeScope,
	operation string,
	sourceKind string,
	sourceID string,
	declarationDigest string,
	receiptJSON string,
	now time.Time,
) error {
	return runtimecontrol.InsertOperationTx(ctx, tx, scope, runtimecontrol.OperationInsert{
		Operation: operation, SourceKind: sourceKind, IdempotencyKey: sourceID, RequestHash: declarationDigest,
		AckStatus: runtimecontrol.AckCommitted, RuntimeInputID: sql.NullString{String: sourceID, Valid: true},
		Declaration: sql.NullString{String: declarationDigest, Valid: true},
		ReceiptJSON: sql.NullString{String: receiptJSON, Valid: true}, Now: now,
	})
}

type runtimeToolResult struct {
	ToolKind               string
	NormalizedInputHash    string
	ToolName               string
	InputJSON              string
	AckStatus              string
	ResultJSON             string
	ModelToolCallID        sql.NullString
	ExecutionState         sql.NullString
	TaskID                 sql.NullString
	MCPClaimStatus         sql.NullString
	MCPClaimID             sql.NullString
	MCPClaimLeaseExpiresAt sql.NullString
}

func readRuntimeToolResultTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, toolUseEventID string) (runtimeToolResult, bool, error) {
	return readRuntimeToolResult(ctx, tx, scope, toolUseEventID, true, false)
}

func readRuntimeToolReceiptReadOnlyTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, toolUseEventID string) (runtimeToolResult, bool, error) {
	return readRuntimeToolResult(ctx, tx, scope, toolUseEventID, false, true)
}

const runtimeReceiptBindingPredicate = ` AND EXISTS (SELECT 1 FROM session_runtime_bindings binding JOIN runtime_processes process
 ON (process.runtime_id,process.runtime_process_id)=(binding.runtime_id,binding.runtime_process_id)
 WHERE binding.workspace_id=$1 AND binding.session_id=$2 AND binding.binding_id=$5 AND binding.binding_generation=$6 AND binding.runtime_id=$7 AND binding.runtime_process_id=$8)`

func runtimeReceiptBindingArgs(scope *agentcontrollerv1.RuntimeScope) []any {
	return []any{scope.GetBinding().GetBindingId(), scope.GetBinding().GetBindingGeneration(), scope.GetBinding().GetTargetRuntimeId(), scope.GetBinding().GetRuntimeProcessId()}
}

func readRuntimeToolResult(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, toolUseEventID string, forUpdate bool, receiptProof bool) (runtimeToolResult, bool, error) {
	query := `SELECT tool_kind, normalized_input_hash, tool_name, input_json, ack_status,
	               COALESCE(result_json, ''), model_tool_call_id, execution_state, task_id,
	               mcp_claim_status, mcp_claim_id, mcp_claim_lease_expires_at
		   FROM session_runtime_tool_results
		  WHERE workspace_id = $1
		    AND session_id = $2
		    AND session_thread_id = $3
		    AND tool_use_event_id = $4`
	args := []any{scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), toolUseEventID}
	if receiptProof {
		query += runtimeReceiptBindingPredicate
		args = append(args, runtimeReceiptBindingArgs(scope)...)
	}
	if forUpdate {
		query += `
		  FOR UPDATE`
	}
	row := tx.QueryRow(ctx, query, args...)
	var existing runtimeToolResult
	if err := row.Scan(
		&existing.ToolKind, &existing.NormalizedInputHash, &existing.ToolName, &existing.InputJSON,
		&existing.AckStatus, &existing.ResultJSON, &existing.ModelToolCallID, &existing.ExecutionState, &existing.TaskID,
		&existing.MCPClaimStatus, &existing.MCPClaimID, &existing.MCPClaimLeaseExpiresAt,
	); dbconnect.IsNoRows(err) {
		if receiptProof {
			return runtimeToolResult{}, false, runtimecontrol.ScopeSupersededError(runtimecontrol.LifecycleError(codes.FailedPrecondition, "RUNTIME_BINDING_STALE", "accepted executor receipt or binding is stale"))
		}
		return runtimeToolResult{}, false, nil
	} else if err != nil {
		return runtimeToolResult{}, false, err
	}
	return existing, true, nil
}

func validateRuntimeScope(scope *agentcontrollerv1.RuntimeScope) error {
	if scope == nil || scope.GetWorkspaceId() == "" || scope.GetSessionId() == "" || scope.GetSessionThreadId() == "" || scope.GetBinding() == nil ||
		scope.GetBinding().GetBindingId() == "" || scope.GetBinding().GetBindingGeneration() <= 0 || scope.GetBinding().GetTargetRuntimeId() == "" || scope.GetBinding().GetRuntimeProcessId() == "" {
		return runtimecontrol.CloseoutUnrepairableError(status.Error(codes.InvalidArgument, "invalid runtime scope"))
	}
	return nil
}

func verifyRuntimeScopeTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope) error {
	proof, err := lockRuntimeReceiptScopeTx(ctx, tx, scope)
	if err != nil {
		return err
	}
	return proof.requireCurrent(tx)
}

type lockedRuntimeScope struct {
	tx      *dbconnect.Tx
	process runtimecontrol.Process
}

func lockRuntimeReceiptScopeTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope) (lockedRuntimeScope, error) {
	if err := validateRuntimeScope(scope); err != nil {
		return lockedRuntimeScope{}, err
	}
	if err := verifyRuntimeCaller(ctx, scope); err != nil {
		return lockedRuntimeScope{}, err
	}
	if err := runtimecontrol.LockRuntimeMutationSessionTx(ctx, tx, scope.GetWorkspaceId(), scope.GetSessionId()); err != nil {
		return lockedRuntimeScope{}, err
	}
	if err := verifyRuntimeSessionNonTerminalTx(ctx, tx, scope); err != nil {
		return lockedRuntimeScope{}, err
	}
	process, err := lockRuntimeBindingProcessTx(ctx, tx, scope)
	if err != nil {
		return lockedRuntimeScope{}, err
	}
	return lockedRuntimeScope{tx: tx, process: process}, nil
}

func (proof lockedRuntimeScope) requireCurrent(tx *dbconnect.Tx) error {
	if proof.tx == nil || proof.tx != tx {
		return status.Error(codes.Internal, "runtime scope proof belongs to another transaction")
	}
	if !proof.process.Current || proof.process.RetiredAt.Valid || proof.process.Phase == runtimecontrol.ProcessStarting {
		return runtimecontrol.ScopeSupersededError(runtimecontrol.LifecycleError(codes.FailedPrecondition, "RUNTIME_PROCESS_STALE", "runtime process is stale"))
	}
	return nil
}

func verifyRuntimeReceiptScopeTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope) error {
	_, err := lockRuntimeReceiptScopeTx(ctx, tx, scope)
	return err
}

func requireRuntimeProcessCurrentTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope) error {
	process, err := lockRuntimeBindingProcessTx(ctx, tx, scope)
	if err != nil {
		return err
	}
	if !process.Current || process.RetiredAt.Valid || process.Phase == runtimecontrol.ProcessStarting {
		return runtimecontrol.ScopeSupersededError(runtimecontrol.LifecycleError(codes.FailedPrecondition, "RUNTIME_PROCESS_STALE", "runtime process is stale"))
	}
	return nil
}

func verifyRuntimeSessionNonTerminalTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope) error {
	var sessionStatus string
	if err := tx.QueryRow(ctx,
		`SELECT status
		   FROM sessions
		  WHERE workspace_id = $1
		    AND id = $2`,
		scope.GetWorkspaceId(),
		scope.GetSessionId(),
	).Scan(&sessionStatus); dbconnect.IsNoRows(err) {
		return runtimecontrol.ScopeSupersededError(status.Error(codes.NotFound, "session not found"))
	} else if err != nil {
		return err
	}
	if sessionStatus == "terminated" {
		return runtimecontrol.ScopeSupersededError(status.Error(codes.FailedPrecondition, "runtime session is terminal"))
	}
	return nil
}

func verifyRuntimeBindingTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope) error {
	return requireRuntimeProcessCurrentTx(ctx, tx, scope)
}

func lockRuntimeBindingProcessTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope) (runtimecontrol.Process, error) {
	var identity runtimecontrol.ProcessIdentity
	err := tx.QueryRow(ctx, `SELECT runtime_id, runtime_process_id
	 FROM session_runtime_bindings WHERE workspace_id=$1 AND session_id=$2 AND binding_id=$3 AND binding_generation=$4 FOR UPDATE`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetBinding().GetBindingId(), scope.GetBinding().GetBindingGeneration()).Scan(&identity.RuntimeID, &identity.ID)
	if dbconnect.IsNoRows(err) || (err == nil && (identity.RuntimeID != scope.GetBinding().GetTargetRuntimeId() || identity.ID != scope.GetBinding().GetRuntimeProcessId())) {
		return runtimecontrol.Process{}, runtimecontrol.ScopeSupersededError(runtimecontrol.LifecycleError(codes.FailedPrecondition, "RUNTIME_BINDING_STALE", "runtime binding is stale"))
	}
	if err != nil {
		return runtimecontrol.Process{}, err
	}
	process, standing, err := runtimecontrol.ProcessStandingTx(ctx, tx, identity, runtimecontrol.AuthorityFrom(ctx))
	if err != nil {
		return runtimecontrol.Process{}, err
	}
	if standing == runtimecontrol.ProcessOverdue {
		return runtimecontrol.Process{}, runtimecontrol.RetireThenRefuse(identity, runtimecontrol.AuthorityFrom(ctx), runtimecontrol.ScopeSupersededError(runtimecontrol.LifecycleError(codes.FailedPrecondition, "RUNTIME_PROCESS_STALE", "runtime process is stale")))
	}
	return process, nil
}

func verifyRuntimeDeclarationCaller(ctx context.Context, scope *agentcontrollerv1.RuntimeScope) error {
	if err := validateRuntimeScope(scope); err != nil {
		return err
	}
	return verifyRuntimeCaller(ctx, scope)
}

func verifyRuntimeScopeReadOnlyTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope) error {
	if err := validateRuntimeScope(scope); err != nil {
		return err
	}
	if err := verifyRuntimeCaller(ctx, scope); err != nil {
		return err
	}
	var current bool
	err := tx.QueryRow(ctx, `SELECT process.is_current AND process.retired_at IS NULL AND process.phase IN ('accepting','draining')
	 FROM session_runtime_bindings binding JOIN runtime_processes process
	 ON (process.runtime_id,process.runtime_process_id)=(binding.runtime_id,binding.runtime_process_id)
	 WHERE binding.workspace_id=$1 AND binding.session_id=$2 AND binding.binding_id=$3 AND binding.binding_generation=$4 AND binding.runtime_id=$5 AND binding.runtime_process_id=$6`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetBinding().GetBindingId(), scope.GetBinding().GetBindingGeneration(), scope.GetBinding().GetTargetRuntimeId(), scope.GetBinding().GetRuntimeProcessId()).Scan(&current)
	if dbconnect.IsNoRows(err) || (err == nil && !current) {
		return runtimecontrol.ScopeSupersededError(runtimecontrol.LifecycleError(codes.FailedPrecondition, "RUNTIME_PROCESS_STALE", "runtime scope is stale"))
	}
	return err
}

func verifyRuntimeReceiptScopeReadOnlyTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope) error {
	if err := validateRuntimeScope(scope); err != nil {
		return err
	}
	if err := verifyRuntimeCaller(ctx, scope); err != nil {
		return err
	}
	var exists bool
	err := tx.QueryRow(ctx, `SELECT /* runtime receipt scope validation */ EXISTS(SELECT 1 FROM session_runtime_bindings binding JOIN runtime_processes process
 ON (process.runtime_id,process.runtime_process_id)=(binding.runtime_id,binding.runtime_process_id)
 WHERE binding.workspace_id=$1 AND binding.session_id=$2 AND binding.binding_id=$3 AND binding.binding_generation=$4 AND binding.runtime_id=$5 AND binding.runtime_process_id=$6)`, scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetBinding().GetBindingId(), scope.GetBinding().GetBindingGeneration(), scope.GetBinding().GetTargetRuntimeId(), scope.GetBinding().GetRuntimeProcessId()).Scan(&exists)
	if err != nil {
		return err
	}
	if !exists {
		return runtimecontrol.ScopeSupersededError(runtimecontrol.LifecycleError(codes.FailedPrecondition, "RUNTIME_BINDING_STALE", "runtime binding is stale"))
	}
	return nil
}

func verifyRuntimeThreadScopeTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope) error {
	row := tx.QueryRow(ctx,
		`SELECT id
		   FROM session_threads
		  WHERE workspace_id = $1
		    AND session_id = $2
		    AND id = $3`,
		scope.GetWorkspaceId(),
		scope.GetSessionId(),
		scope.GetSessionThreadId(),
	)
	var threadID string
	if err := row.Scan(&threadID); dbconnect.IsNoRows(err) {
		return runtimecontrol.CloseoutUnrepairableError(status.Error(codes.FailedPrecondition, "runtime thread is stale"))
	} else if err != nil {
		return err
	}
	return nil
}

func nullableSQLString(value string) sql.NullString {
	return sql.NullString{String: value, Valid: value != ""}
}

const DefaultAttachmentLifetime = time.Hour

func verifyRuntimeCaller(ctx context.Context, scope *agentcontrollerv1.RuntimeScope) error {
	identity, ok := auth.IdentityFromContext(ctx)
	if !ok || identity.Role != roletoken.RoleRuntime {
		return nil
	}
	if identity.RuntimeID != scope.GetBinding().GetTargetRuntimeId() {
		return runtimecontrol.ScopeSupersededError(status.Error(codes.PermissionDenied, "runtime caller does not match binding"))
	}
	return nil
}
