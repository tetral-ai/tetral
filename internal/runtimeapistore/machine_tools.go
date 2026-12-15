package runtimeapistore

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/tetral-ai/tetral/internal/computer"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/internalgrpc"
	"github.com/tetral-ai/tetral/internal/protocol"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/workload"
	"github.com/tetral-ai/tetral/internal/workspace"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

func (s *PostgreSQLStore) AdmitToolCall(ctx context.Context, request *agentcontrollerv1.AdmitToolCallRequest) (*agentcontrollerv1.AdmitToolCallResponse, error) {
	lifecycle, policyErr := s.lifecyclePolicy()
	if policyErr != nil {
		return nil, policyErr
	}
	ctx, cancelAdmission := context.WithTimeout(ctx, lifecycle.AdmissionTimeout)
	defer cancelAdmission()
	if err := validateDurableToolTarget(request.GetScope(), request.GetToolUseEventId()); err != nil {
		return nil, err
	}
	scope := request.GetScope()
	ctx = workload.WithFields(ctx, "session.id", scope.GetSessionId(), "computer.id", request.GetComputerId())
	ctx, span := workload.StartSpan(ctx, "tool.admit")
	defer span.End()
	var outcome runtimecontrol.AdmissionOutcome
	var routing *computer.AdmissionRouting
	err := s.withScopeTx(ctx, scope, "runtimeapi.admit_tool_call", func(tx *dbconnect.Tx) error {
		routing = &computer.AdmissionRouting{}
		route := "machine_tool"
		if request.GetTool() == protocol.ToolMCP {
			route = runtimecontrol.RouteMachineMCP
		}
		tool, err := lockMachineToolRouteTx(ctx, tx, scope, request.GetToolUseEventId(), route)
		if err != nil {
			return err
		}
		outcome, err = runtimecontrol.AdmitToolCallTx(ctx, tx, runtimecontrol.ToolCallAdmission{
			Key:               machineToolCallKey(scope, request.GetToolUseEventId()),
			ModelToolCallID:   tool.ModelToolCallID,
			Declared:          tool,
			ComputerID:        request.GetComputerId(),
			Tool:              request.GetTool(),
			InputJSON:         request.GetInputJson(),
			Limits:            visibleLimitsOf(request.GetLimits()),
			Traceparent:       workload.ContextTraceparent(ctx),
			SandboxPolicyJSON: request.GetSandboxPolicyJson(),
		}, routing)
		return err
	})
	if err != nil {
		if runtimecontrol.IsScopeSupersededError(err) {
			span.SetString("outcome", "stale")
			return &agentcontrollerv1.AdmitToolCallResponse{Outcome: &agentcontrollerv1.AdmitToolCallResponse_Stale{Stale: &agentcontrollerv1.ToolCallStale{}}}, nil
		}
		err = s.machineCallError(ctx, "admit_tool_call", scope, request.GetToolUseEventId(), err)
		span.SetFailure("tool_admission_error", internalgrpc.StatusCodeName(status.Code(err)))
		return nil, err
	}
	span.SetString("outcome", outcome.Outcome)
	if outcome.TaskID != "" {
		span.SetString("task.id", outcome.TaskID)
	}
	if routing.Created != nil {
		computer.RecordRequestPhase(ctx, *routing.Created, "request", time.Time{})
	}
	for _, binding := range routing.Issued {
		computer.RecordPreparationStarted(ctx, binding)
	}
	switch outcome.Outcome {
	case runtimecontrol.AdmissionDuplicate:
		return &agentcontrollerv1.AdmitToolCallResponse{Outcome: &agentcontrollerv1.AdmitToolCallResponse_Duplicate{Duplicate: &agentcontrollerv1.ToolCallAdmitted{TaskId: outcome.TaskID}}}, nil
	case runtimecontrol.AdmissionTooLarge:
		return &agentcontrollerv1.AdmitToolCallResponse{Outcome: &agentcontrollerv1.AdmitToolCallResponse_TooLarge{TooLarge: tooLargeOf(outcome)}}, nil
	case runtimecontrol.AdmissionComputerNotAttached:
		return &agentcontrollerv1.AdmitToolCallResponse{Outcome: &agentcontrollerv1.AdmitToolCallResponse_ComputerNotAttached{ComputerNotAttached: &agentcontrollerv1.ToolCallComputerNotAttached{}}}, nil
	}
	return &agentcontrollerv1.AdmitToolCallResponse{Outcome: &agentcontrollerv1.AdmitToolCallResponse_Admitted{Admitted: &agentcontrollerv1.ToolCallAdmitted{TaskId: outcome.TaskID}}}, nil
}

func (s *PostgreSQLStore) AdmitToolControl(ctx context.Context, request *agentcontrollerv1.AdmitToolControlRequest) (*agentcontrollerv1.AdmitToolControlResponse, error) {
	lifecycle, policyErr := s.lifecyclePolicy()
	if policyErr != nil {
		return nil, policyErr
	}
	ctx, cancelAdmission := context.WithTimeout(ctx, lifecycle.AdmissionTimeout)
	defer cancelAdmission()
	if err := validateDurableToolTarget(request.GetScope(), request.GetToolUseEventId()); err != nil {
		return nil, err
	}
	if request.GetTaskId() == "" {
		return nil, status.Error(codes.InvalidArgument, "task id is required")
	}
	scope := request.GetScope()
	var outcome runtimecontrol.AdmissionOutcome
	err := s.withScopeTx(ctx, scope, "runtimeapi.admit_tool_control", func(tx *dbconnect.Tx) error {
		tool, err := lockMachineToolRouteTx(ctx, tx, scope, request.GetToolUseEventId(), "machine_control")
		if err != nil {
			return err
		}
		waitMS := protocol.Nullable[int64]{}
		if request.WaitMs != nil {
			waitMS = protocol.Value(request.GetWaitMs())
		}
		outcome, err = runtimecontrol.AdmitToolControlTx(ctx, tx, runtimecontrol.ToolControlAdmission{
			Key:             machineToolCallKey(scope, request.GetToolUseEventId()),
			ModelToolCallID: tool.ModelToolCallID,
			TaskID:          request.GetTaskId(),
			Chars:           request.GetChars(),
			WaitMS:          waitMS,
			Limits:          visibleLimitsOf(request.GetLimits()),
		})
		return err
	})
	if err != nil {
		if runtimecontrol.IsScopeSupersededError(err) {
			return &agentcontrollerv1.AdmitToolControlResponse{Outcome: &agentcontrollerv1.AdmitToolControlResponse_Stale{Stale: &agentcontrollerv1.ToolCallStale{}}}, nil
		}
		return nil, s.machineCallError(ctx, "admit_tool_control", scope, request.GetToolUseEventId(), err)
	}
	switch outcome.Outcome {
	case runtimecontrol.AdmissionDuplicate:
		return &agentcontrollerv1.AdmitToolControlResponse{Outcome: &agentcontrollerv1.AdmitToolControlResponse_Duplicate{Duplicate: &agentcontrollerv1.ToolCallAdmitted{TaskId: outcome.TaskID}}}, nil
	case runtimecontrol.AdmissionTooLarge:
		return &agentcontrollerv1.AdmitToolControlResponse{Outcome: &agentcontrollerv1.AdmitToolControlResponse_TooLarge{TooLarge: tooLargeOf(outcome)}}, nil
	}
	return &agentcontrollerv1.AdmitToolControlResponse{Outcome: &agentcontrollerv1.AdmitToolControlResponse_Admitted{Admitted: &agentcontrollerv1.ToolCallAdmitted{TaskId: outcome.TaskID}}}, nil
}

func (s *PostgreSQLStore) CancelToolCall(ctx context.Context, request *agentcontrollerv1.CancelToolCallRequest) (*agentcontrollerv1.CancelToolCallResponse, error) {
	if err := validateDurableToolTarget(request.GetScope(), request.GetToolUseEventId()); err != nil {
		return nil, err
	}
	scope := request.GetScope()
	err := s.withScopeTx(ctx, scope, "runtimeapi.cancel_tool_call", func(tx *dbconnect.Tx) error {
		if err := verifyRuntimeScopeTx(ctx, tx, scope); err != nil {
			return err
		}
		if err := lockSandboxExecutionThreadTx(ctx, tx, scope); err != nil {
			return err
		}
		_, err := runtimecontrol.CancelToolCallTx(ctx, tx, machineToolCallKey(scope, request.GetToolUseEventId()), runtimecontrol.CancelTurnEnd)
		return err
	})
	if err != nil {
		if runtimecontrol.IsScopeSupersededError(err) {
			return &agentcontrollerv1.CancelToolCallResponse{Outcome: &agentcontrollerv1.CancelToolCallResponse_Stale{Stale: &agentcontrollerv1.ToolCallStale{}}}, nil
		}
		return nil, s.machineCallError(ctx, "cancel_tool_call", scope, request.GetToolUseEventId(), err)
	}
	return &agentcontrollerv1.CancelToolCallResponse{Outcome: &agentcontrollerv1.CancelToolCallResponse_Cancelled{Cancelled: &agentcontrollerv1.ToolCallCancelled{}}}, nil
}

func lockMachineToolRouteTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, toolUseEventID, routeCapability string) (runtimecontrol.DurableToolExecution, error) {
	proof, err := lockRuntimeReceiptScopeTx(ctx, tx, scope)
	if err != nil {
		return runtimecontrol.DurableToolExecution{}, err
	}
	if err := lockSandboxExecutionThreadTx(ctx, tx, scope); err != nil {
		return runtimecontrol.DurableToolExecution{}, err
	}
	eventType := "agent.tool_use"
	if routeCapability == runtimecontrol.RouteMachineMCP {
		eventType = "agent.mcp_tool_use"
	}
	tool, err := runtimecontrol.LoadDurableToolExecutionTx(ctx, tx, scope, toolUseEventID, eventType, true)
	if err != nil {
		return runtimecontrol.DurableToolExecution{}, err
	}
	if existing, found, err := readRuntimeToolResultTx(ctx, tx, scope, toolUseEventID); err != nil || found && existing.ToolKind == toolKindOfRoute(routeCapability) {
		return tool, err
	}
	if err := proof.requireCurrent(tx); err != nil {
		return runtimecontrol.DurableToolExecution{}, err
	}
	return tool, lockExecutableToolRouteTx(ctx, tx, scope, toolUseEventID, routeCapability)
}

func toolKindOfRoute(routeCapability string) string {
	switch routeCapability {
	case "machine_control":
		return runtimeAPIToolKindMachineControl
	case runtimecontrol.RouteMachineMCP:
		return runtimecontrol.ToolKindMachineMCP
	}
	return runtimeAPIToolKindMachineTool
}

func machineToolCallKey(scope *agentcontrollerv1.RuntimeScope, toolUseEventID string) runtimecontrol.ToolCallKey {
	return runtimecontrol.ToolCallKey{WorkspaceID: workspace.ID(scope.GetWorkspaceId()), SessionID: scope.GetSessionId(),
		SessionThreadID: scope.GetSessionThreadId(), ToolUseEventID: toolUseEventID}
}

func visibleLimitsOf(limits *agentcontrollerv1.ToolVisibleLimits) protocol.Optional[protocol.VisibleLimits] {
	if limits == nil {
		return protocol.Optional[protocol.VisibleLimits]{}
	}
	var value protocol.VisibleLimits
	if limits.VisibleBytes != nil {
		value.VisibleBytes = protocol.Value(limits.GetVisibleBytes())
	}
	if limits.VisibleLines != nil {
		value.VisibleLines = protocol.Value(limits.GetVisibleLines())
	}
	return protocol.Some(value)
}

func tooLargeOf(outcome runtimecontrol.AdmissionOutcome) *agentcontrollerv1.ToolCallTooLarge {
	return &agentcontrollerv1.ToolCallTooLarge{Limit: outcome.Limit, LimitBytes: int64(outcome.LimitBytes)}
}

func (s *PostgreSQLStore) machineCallError(ctx context.Context, operation string, scope *agentcontrollerv1.RuntimeScope, toolUse string, err error) error {
	err = runtimeAPIContextError(ctx, err)
	if _, ok := status.FromError(err); ok && !runtimecontrol.IsRouteChanged(err) {
		return err
	}
	if runtimecontrol.IsRouteChanged(err) || dbconnect.Transient(err) || admittedMeanwhile(err) {
		return status.Error(codes.Unavailable, errors.Join(errors.New("machine tool admission failed"), err).Error())
	}
	workload.WriteFailure(ctx, s.Logger, "runtimeapi.machine_call.failed", "internal_error", workload.CauseOf(err),
		slog.String("operation", operation), slog.String("workspace.id", scope.GetWorkspaceId()),
		slog.String("session.id", scope.GetSessionId()), slog.String("thread.id", scope.GetSessionThreadId()),
		slog.String("tool.use.event.id", toolUse))
	return internalgrpc.StatusWithCause(codes.Internal, "machine tool admission failed", err)
}

func admittedMeanwhile(err error) bool {
	var pgError *pgconn.PgError
	return errors.As(err, &pgError) && pgError.Code == "23505" && pgError.TableName == "session_runtime_tool_results"
}

func (s *PostgreSQLStore) AwaitToolCall(ctx context.Context, request *agentcontrollerv1.AwaitToolCallRequest) (response *agentcontrollerv1.AwaitToolCallResponse, err error) {
	defer func() { err = runtimeAPIContextError(ctx, err) }()
	scope := request.GetScope()
	if err := validateDurableToolTarget(scope, request.GetToolUseEventId()); err != nil {
		return nil, err
	}
	hub := s.executionResultWake()
	key := executionResultKey(scope, request.GetToolUseEventId())
	wake := hub.register(key)
	defer hub.unregister(key)
	var answer *agentcontrollerv1.AwaitToolCallResponse
	var readErr error
	if err := wake.Until(ctx, func() bool {
		var call runtimeToolResult
		var found bool
		err := s.withScopeReadOnlyTx(ctx, scope, "runtimeapi.await_tool_call", func(tx *dbconnect.Tx) error {
			if err := verifyRuntimeReceiptScopeReadOnlyTx(ctx, tx, scope); err != nil {
				return err
			}
			var err error
			call, found, err = readRuntimeToolReceiptReadOnlyTx(ctx, tx, scope, request.GetToolUseEventId())
			return err
		})
		switch {
		case runtimecontrol.IsScopeSupersededError(err):
			answer = &agentcontrollerv1.AwaitToolCallResponse{Outcome: &agentcontrollerv1.AwaitToolCallResponse_Stale{Stale: &agentcontrollerv1.ToolCallStale{}}}
		case err != nil:
			readErr = err
		case !found || (call.ToolKind != runtimeAPIToolKindMachineTool && call.ToolKind != runtimeAPIToolKindMachineControl && call.ToolKind != runtimecontrol.ToolKindMachineMCP):
			readErr = status.Error(codes.FailedPrecondition, "no machine-bound tool call is admitted for this tool use")
		case call.ExecutionState.String == "terminal_unconsumed":
			answer = &agentcontrollerv1.AwaitToolCallResponse{Outcome: &agentcontrollerv1.AwaitToolCallResponse_Settled{
				Settled: &agentcontrollerv1.ToolCallSettled{}}}
		case call.ExecutionState.String == "consumed":
			readErr = status.Error(codes.FailedPrecondition, "the tool call's result is already consumed")
		}
		return answer != nil || readErr != nil
	}); err != nil {
		return nil, status.FromContextError(ctx.Err()).Err()
	}
	return answer, readErr
}
