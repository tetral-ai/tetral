package runtimecontrol

import (
	"context"
	"database/sql"
	"encoding/json"
	"log/slog"
	"sort"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/runtimeinput"
	"github.com/tetral-ai/tetral/internal/workload"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

const firstModelSessionID = 1000

type MachineCallResult struct {
	Result         *agentcontrollerv1.RuntimeContextToolResult
	Script         *StoredScriptCallResult
	ModelSessionID int64
}

type MachineCallResultWrite struct {
	Scope          *agentcontrollerv1.RuntimeScope
	Thread         ThreadMutationScope
	ToolUseEventID string
	CallStatus     string
	RuntimeWriteID string
	Now            time.Time
}

var errNoMachineCall = status.Error(codes.FailedPrecondition, "tool call has no settled machine call")

func SettleMachineCallResultTx(ctx context.Context, tx *dbconnect.Tx, write MachineCallResultWrite) (MachineCallResult, error) {
	scope := write.Scope
	var toolName, inputJSON string
	var resultEventID sql.NullString
	if err := tx.QueryRow(ctx,
		`SELECT tool_name, canonical_execution_input, result_event_id FROM session_tool_calls
		  WHERE workspace_id = $1 AND session_id = $2 AND session_thread_id = $3 AND tool_use_event_id = $4
		  FOR UPDATE`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), write.ToolUseEventID,
	).Scan(&toolName, &inputJSON, &resultEventID); dbconnect.IsNoRows(err) {
		return MachineCallResult{}, errNoMachineCall
	} else if err != nil {
		return MachineCallResult{}, err
	}
	key := MachineCallKey(scope, write.ToolUseEventID)
	call, found, err := readMachineCallTx(ctx, tx, key, true)
	if err != nil {
		return MachineCallResult{}, err
	}
	if !found || (call.Kind != ToolKindMachineTool && call.Kind != ToolKindMachineControl && call.Kind != ToolKindMachineMCP) {
		return MachineCallResult{}, errNoMachineCall
	}
	if resultEventID.Valid {
		if call.ExecutionState != "consumed" {
			return MachineCallResult{}, errNoMachineCall
		}
		settled := MachineCallResult{}
		if script, found, err := StoredScriptCallResultTx(ctx, tx, scope, write.ToolUseEventID); err != nil {
			return MachineCallResult{}, err
		} else if found {
			settled.Script = &script
		} else {
			stored, found, err := StoredToolResultTx(ctx, tx, scope, write.ToolUseEventID)
			if err != nil {
				return MachineCallResult{}, err
			}
			if !found {
				return MachineCallResult{}, errNoMachineCall
			}
			settled.Result = stored
		}
		var err error
		settled.ModelSessionID, err = startedCommandSessionTx(ctx, tx, scope, write.ToolUseEventID)
		return settled, err
	}
	if call.ExecutionState != "terminal_unconsumed" {
		return MachineCallResult{}, errNoMachineCall
	}
	source := MachineResultSource{Tool: toolName, InputJSON: inputJSON, Record: call.ResultJSON, SessionID: scope.GetSessionId()}
	if err := tx.QueryRow(ctx,
		`SELECT created_at FROM session_events WHERE workspace_id = $1 AND session_id = $2 AND event_id = $3`,
		scope.GetWorkspaceId(), scope.GetSessionId(), write.ToolUseEventID,
	).Scan(&source.CallCreatedAt); err != nil {
		return MachineCallResult{}, err
	}
	if err := tx.QueryRow(ctx,
		`SELECT computer_id FROM session_tool_dispatches
		  WHERE workspace_id = $1 AND session_id = $2 AND session_thread_id = $3 AND tool_use_event_id = $4
		  ORDER BY created_at LIMIT 1`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), write.ToolUseEventID,
	).Scan(&source.ComputerID); err != nil && !dbconnect.IsNoRows(err) {
		return MachineCallResult{}, err
	}
	announced := int64(0)
	switch {
	case call.Kind == ToolKindMachineTool && MachineSettlementRunning(call.ResultJSON):
		if announced, source.Record, err = announceCommandTx(ctx, tx, scope, call.TaskID, call.ResultJSON, write.Now); err != nil {
			return MachineCallResult{}, err
		}
		source.ModelSessionID = announced
	case call.Kind == ToolKindMachineControl:
		if err := tx.QueryRow(ctx,
			`SELECT COALESCE(model_session_id, 0), computer_id FROM session_background_tasks
			  WHERE workspace_id = $1 AND session_id = $2 AND session_thread_id = $3 AND task_id = $4`,
			scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), call.TaskID,
		).Scan(&source.ModelSessionID, &source.ComputerID); err != nil && !dbconnect.IsNoRows(err) {
			return MachineCallResult{}, err
		}
	}
	render := RenderMachineResult
	if call.Kind == ToolKindMachineMCP {
		render = func(source MachineResultSource) (RenderedMachineResult, error) {
			return renderLocalMCPResult(source.Record, source.ComputerID)
		}
	}
	rendered, err := render(source)
	if err != nil {
		return MachineCallResult{}, status.Error(codes.Internal, "machine tool settlement record is invalid")
	}
	written, err := WriteToolResultTx(ctx, tx, ToolResultWrite{
		Scope: scope, Thread: write.Thread, ToolUseEventID: write.ToolUseEventID, Result: rendered.Result,
		CallStatus: write.CallStatus, RuntimeWriteID: write.RuntimeWriteID, Script: rendered.Script, DriveSync: rendered.DriveSync,
		NotRun: rendered.Outcome == MachineResultNotExecuted || rendered.Outcome == MachineResultRejected, Now: write.Now,
	})
	if err != nil {
		return MachineCallResult{}, err
	}
	recorded := context.WithoutCancel(ctx)
	tx.AfterCommit(func() {
		countMachineCallResult(toolName, rendered.Outcome)
		if rendered.BytesRejected {
			workload.WriteFailure(recorded, slog.Default(), "tool_result.bytes_rejected", "tool_result_invalid", workload.Cause{},
				slog.String("workspace.id", scope.GetWorkspaceId()), slog.String("session.id", scope.GetSessionId()),
				slog.String("thread.id", scope.GetSessionThreadId()), slog.String("tool_use.id", write.ToolUseEventID))
		}
	})
	return MachineCallResult{Result: written.Result, Script: written.Script, ModelSessionID: announced}, nil
}

func announceCommandTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, taskID string, record string, now time.Time) (int64, string, error) {
	var taskStatus string
	var terminalResult sql.NullString
	var terminalAt sql.NullTime
	if err := tx.QueryRow(ctx,
		`SELECT status, terminal_result_json, terminal_at FROM session_background_tasks
		  WHERE workspace_id = $1 AND session_id = $2 AND session_thread_id = $3 AND task_id = $4
		  FOR UPDATE`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), taskID,
	).Scan(&taskStatus, &terminalResult, &terminalAt); err != nil {
		return 0, "", err
	}
	if taskStatus == "running" {
		var modelSessionID int64
		if err := tx.QueryRow(ctx,
			`UPDATE session_background_tasks task
			    SET model_session_id = (
			        SELECT COALESCE(MAX(other.model_session_id), $5 - 1) + 1 FROM session_background_tasks other
			         WHERE other.workspace_id = $1 AND other.session_id = $2 AND other.session_thread_id = $3),
			        updated_at = $6
			  WHERE task.workspace_id = $1 AND task.session_id = $2 AND task.session_thread_id = $3 AND task.task_id = $4
			RETURNING task.model_session_id`,
			scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), taskID, firstModelSessionID, now,
		).Scan(&modelSessionID); err != nil {
			return 0, "", err
		}
		return modelSessionID, record, nil
	}
	if !terminalResult.Valid || terminalResult.String == "" {
		return 0, "", status.Error(codes.Internal, "ended background command holds no result")
	}
	if _, err := tx.Exec(ctx,
		`UPDATE session_runtime_inbox SET status = 'cancelled', updated_at = $4
		  WHERE workspace_id = $1 AND session_id = $2 AND runtime_input_id = $3
		    AND input_kind = 'task_notification' AND status IN ('queued', 'parked')`,
		scope.GetWorkspaceId(), scope.GetSessionId(), runtimeinput.TaskNotificationID(taskID), now,
	); err != nil {
		return 0, "", err
	}
	if taskStatus == "unknown_outcome" {
		return 0, terminalResult.String, nil
	}
	ended, err := MarshalDataJSON(struct {
		Settlement string          `json:"settlement"`
		Phase      string          `json:"phase"`
		Result     json.RawMessage `json:"result"`
		ReportedAt string          `json:"reported_at"`
	}{"report", "terminal", json.RawMessage(terminalResult.String), terminalAt.Time.UTC().Format(time.RFC3339Nano)})
	return 0, ended, err
}

func startedCommandSessionTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, toolUseEventID string) (int64, error) {
	var modelSessionID int64
	err := tx.QueryRow(ctx,
		`SELECT COALESCE(model_session_id, 0) FROM session_background_tasks
		  WHERE workspace_id = $1 AND session_id = $2 AND source_tool_use_event_id = $3`,
		scope.GetWorkspaceId(), scope.GetSessionId(), toolUseEventID,
	).Scan(&modelSessionID)
	if dbconnect.IsNoRows(err) {
		return 0, nil
	}
	return modelSessionID, err
}

var machineCallResults = struct {
	sync.Mutex
	counts map[[2]string]int64
}{counts: map[[2]string]int64{}}

func countMachineCallResult(tool string, outcome string) {
	machineCallResults.Lock()
	machineCallResults.counts[[2]string{tool, outcome}]++
	machineCallResults.Unlock()
}

func MachineCallResultMetrics() workload.MetricsCollector {
	return func(context.Context) ([]workload.Metric, error) {
		machineCallResults.Lock()
		defer machineCallResults.Unlock()
		keys := make([][2]string, 0, len(machineCallResults.counts))
		for key := range machineCallResults.counts {
			keys = append(keys, key)
		}
		sort.Slice(keys, func(left, right int) bool {
			if keys[left][0] != keys[right][0] {
				return keys[left][0] < keys[right][0]
			}
			return keys[left][1] < keys[right][1]
		})
		metrics := make([]workload.Metric, 0, len(keys))
		for _, key := range keys {
			metrics = append(metrics, workload.Metric{
				Name:   "tetral_agent_controller_machine_call_results_total",
				Help:   "Results written for machine tool calls, by tool and outcome.",
				Type:   "counter",
				Labels: []workload.MetricLabel{{Name: "tool", Value: key[0]}, {Name: "outcome", Value: key[1]}},
				Value:  float64(machineCallResults.counts[key]),
			})
		}
		return metrics, nil
	}
}
