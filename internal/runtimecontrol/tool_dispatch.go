package runtimecontrol

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/id"
	"github.com/tetral-ai/tetral/internal/instance"
	"github.com/tetral-ai/tetral/internal/protocol"
	"github.com/tetral-ai/tetral/internal/workload"
	"github.com/tetral-ai/tetral/internal/workspace"
)

const (
	DispatchExecute = "tool.execute"
	DispatchStdin   = "tool.stdin"
	DispatchCancel  = "tool.cancel"
)

const (
	DispatchWaitingInstance    = "waiting_instance"
	DispatchWaitingPreparation = "waiting_preparation"
	DispatchReady              = "ready"
	DispatchReported           = "reported"
	DispatchEnded              = "ended"
)

const (
	CancelTurnEnd   = "turn_end"
	CancelInterrupt = "interrupt"
	CancelArchive   = "archive"

	MessageOutcomeUnknownTurnEnd   = "Tool execution outcome is unknown because the turn ended."
	MessageOutcomeUnknownInterrupt = "Tool execution outcome is unknown because the Thread was interrupted."
)

const (
	AdmissionAdmitted            = "admitted"
	AdmissionDuplicate           = "duplicate"
	AdmissionTooLarge            = "too_large"
	AdmissionComputerNotAttached = "computer_not_attached"
)

const (
	LimitInput    = "input"
	LimitMetadata = "metadata"
	LimitChars    = "chars"
	LimitStdin    = "stdin"
)

var (
	longestConnectionID = "conn_" + strings.Repeat("0", 32)
	longestBindingID    = "bind_" + strings.Repeat("0", 16)
	longestTraceparent  = "00-" + strings.Repeat("0", 32) + "-" + strings.Repeat("0", 16) + "-00"
	longestWriteSeq     = int64(1<<63 - 1)
)

type ComputerRouting interface {
	EnsureRequest(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, sessionID, computerID string) (requestID string, fresh bool, err error)
	IssuePreparation(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, sessionID, computerID string) (issued bool, err error)
	PrepareAgain(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, sessionID, computerID string) (issued bool, err error)
}

type ToolCallAdmission struct {
	Key               ToolCallKey
	ModelToolCallID   string
	Declared          DurableToolExecution
	ComputerID        string
	Tool              string
	InputJSON         string
	SandboxPolicyJSON string
	Limits            protocol.Optional[protocol.VisibleLimits]
	Traceparent       string
}

type AdmissionOutcome struct {
	Outcome    string
	TaskID     string
	Limit      string
	LimitBytes int
}

type Dispatch struct {
	WorkspaceID     workspace.ID
	SessionID       string
	MessageID       string
	Type            string
	SessionThreadID string
	ToolUseEventID  string
	TaskID          string
	ComputerID      string
	InstanceID      string
	ConnectionID    string
	BindingID       string
	RequestID       string
	PayloadJSON     string
	State           string
	LastWriteSeq    int64
	TraceContext    string
}

func (d Dispatch) key() ToolCallKey {
	return ToolCallKey{WorkspaceID: d.WorkspaceID, SessionID: d.SessionID, SessionThreadID: d.SessionThreadID, ToolUseEventID: d.ToolUseEventID}
}

const dispatchColumns = `workspace_id,session_id,message_id,type,session_thread_id,tool_use_event_id,task_id,computer_id,
	COALESCE(instance_id,''),COALESCE(connection_id,''),COALESCE(binding_id,''),COALESCE(request_id,''),payload_json,state,
	COALESCE(last_write_seq,0),COALESCE(trace_context,'')`

func scanDispatch(row interface{ Scan(...any) error }) (Dispatch, error) {
	var d Dispatch
	var ws string
	err := row.Scan(&ws, &d.SessionID, &d.MessageID, &d.Type, &d.SessionThreadID, &d.ToolUseEventID, &d.TaskID, &d.ComputerID,
		&d.InstanceID, &d.ConnectionID, &d.BindingID, &d.RequestID, &d.PayloadJSON, &d.State, &d.LastWriteSeq, &d.TraceContext)
	d.WorkspaceID = workspace.ID(ws)
	return d, err
}

func queryDispatches(ctx context.Context, tx *dbconnect.Tx, query string, args ...any) ([]Dispatch, error) {
	rows, err := tx.Query(ctx, `SELECT `+dispatchColumns+` FROM session_tool_dispatches `+query, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var dispatches []Dispatch
	for rows.Next() {
		d, err := scanDispatch(rows)
		if err != nil {
			return nil, err
		}
		dispatches = append(dispatches, d)
	}
	return dispatches, rows.Err()
}

type machineCall struct {
	Kind           string
	IdentityHash   string
	TaskID         string
	ExecutionState string
	ResultJSON     string
}

func readMachineCallTx(ctx context.Context, tx *dbconnect.Tx, key ToolCallKey, lock bool) (machineCall, bool, error) {
	query := `SELECT tool_kind,normalized_input_hash,COALESCE(task_id,''),COALESCE(execution_state,''),COALESCE(result_json,'')
		  FROM session_runtime_tool_results
		 WHERE workspace_id=$1 AND session_id=$2 AND session_thread_id=$3 AND tool_use_event_id=$4`
	if lock {
		query += ` FOR UPDATE`
	}
	var call machineCall
	err := tx.QueryRow(ctx, query, string(key.WorkspaceID), key.SessionID, key.SessionThreadID, key.ToolUseEventID).
		Scan(&call.Kind, &call.IdentityHash, &call.TaskID, &call.ExecutionState, &call.ResultJSON)
	if errors.Is(err, sql.ErrNoRows) {
		return machineCall{}, false, nil
	}
	return call, err == nil, err
}

type admittedCall struct {
	input    protocol.RawObject
	policy   protocol.RawObject
	limits   protocol.Optional[protocol.VisibleLimits]
	identity string
}

var removedInputKeys = []string{"computer_id", "sandbox_permissions", "justification"}

func validateToolCall(a ToolCallAdmission) (admittedCall, error) {
	if a.ComputerID == "" {
		return admittedCall{}, status.Error(codes.InvalidArgument, "computer_id is required")
	}
	input, err := protocol.CompactToolInput(a.Tool, []byte(a.InputJSON))
	if err != nil {
		return admittedCall{}, status.Error(codes.InvalidArgument, "tool input does not match the tool's input schema")
	}
	var members map[string]json.RawMessage
	if err := json.Unmarshal(input, &members); err != nil {
		return admittedCall{}, status.Error(codes.InvalidArgument, "tool input is invalid")
	}
	for _, key := range removedInputKeys {
		if _, found := members[key]; found {
			return admittedCall{}, status.Errorf(codes.InvalidArgument, "tool input must not carry %s", key)
		}
	}
	policy, _, err := protocol.CompactSandboxPolicy([]byte(a.SandboxPolicyJSON))
	if err != nil {
		return admittedCall{}, status.Errorf(codes.InvalidArgument, "sandbox policy is invalid: %v", err)
	}
	limits := ""
	if a.Limits.Set {
		limits = string(protocol.Encode(a.Limits.Value))
	}
	return admittedCall{input: input, policy: policy, limits: a.Limits,
		identity: StableRuntimeID(ToolKindMachineTool, a.ComputerID, a.Tool, string(input), string(policy), limits)}, nil
}

func AdmitToolCallTx(ctx context.Context, tx *dbconnect.Tx, a ToolCallAdmission, routing ComputerRouting) (AdmissionOutcome, error) {
	if a.Tool == protocol.ToolMCP {
		return admitMCPCallTx(ctx, tx, a, routing)
	}
	ws := a.Key.WorkspaceID
	call, invalid := validateToolCall(a)
	existing, found, err := readMachineCallTx(ctx, tx, a.Key, true)
	if err != nil {
		return AdmissionOutcome{}, err
	}
	if found {
		if invalid != nil || existing.Kind != ToolKindMachineTool || existing.IdentityHash != call.identity {
			return AdmissionOutcome{}, status.Error(codes.AlreadyExists, "tool use id conflicts with an admitted call")
		}
		return AdmissionOutcome{Outcome: AdmissionDuplicate, TaskID: existing.TaskID}, nil
	}
	if invalid != nil {
		return AdmissionOutcome{}, invalid
	}
	taskID, messageID := id.New("task_"), id.New("msg_")
	payload := protocol.ExecuteInstruction{SessionID: a.Key.SessionID, ToolUseEventID: a.Key.ToolUseEventID, TaskID: taskID,
		Tool: a.Tool, Input: call.input, SandboxPolicy: call.policy, Limits: call.limits}
	if len(call.input) > protocol.ToolInputJSONBytes {
		return AdmissionOutcome{Outcome: AdmissionTooLarge, Limit: LimitInput, LimitBytes: protocol.ToolInputJSONBytes}, nil
	}
	measured := payload
	measured.BindingID, measured.Input = longestBindingID, protocol.RawObject("{}")
	if executeMetadata := len(protocol.Encode(protocol.Downstream{ConnectionID: longestConnectionID, MessageID: messageID,
		Payload: measured, Traceparent: protocol.Some(longestTraceparent)})); executeMetadata > protocol.MetadataJSONBytes {
		return AdmissionOutcome{Outcome: AdmissionTooLarge, Limit: LimitMetadata, LimitBytes: protocol.MetadataJSONBytes}, nil
	}
	computer, attached, err := lockComputerTx(ctx, tx, ws, a.Key.SessionID, a.ComputerID)
	if err != nil {
		return AdmissionOutcome{}, err
	}
	if !attached {
		return AdmissionOutcome{Outcome: AdmissionComputerNotAttached}, nil
	}
	if _, err := tx.Exec(ctx,
		`INSERT INTO session_runtime_tool_results (
			workspace_id, session_id, session_thread_id, tool_use_event_id, tool_kind,
			normalized_input_hash, tool_name, input_json, ack_status, model_tool_call_id,
			execution_state, task_id, created_at, updated_at
		) VALUES ($1,$2,$3,$4,'machine_tool',$5,$6,$7,'committed',NULLIF($8,''),'pending',$9,clock_timestamp(),clock_timestamp())`,
		string(ws), a.Key.SessionID, a.Key.SessionThreadID, a.Key.ToolUseEventID,
		call.identity, a.Tool, string(call.input), a.ModelToolCallID, taskID); err != nil {
		return AdmissionOutcome{}, err
	}
	record := Dispatch{WorkspaceID: ws, SessionID: a.Key.SessionID, MessageID: messageID, Type: DispatchExecute,
		SessionThreadID: a.Key.SessionThreadID, ToolUseEventID: a.Key.ToolUseEventID, TaskID: taskID, ComputerID: a.ComputerID,
		PayloadJSON: string(protocol.Encode(payload)), TraceContext: a.Traceparent}
	return routeAdmittedCallTx(ctx, tx, a, record, computer, routing)
}

func routeAdmittedCallTx(ctx context.Context, tx *dbconnect.Tx, a ToolCallAdmission, record Dispatch, computer lockedComputer, routing ComputerRouting) (AdmissionOutcome, error) {
	ws := a.Key.WorkspaceID
	admitted := AdmissionOutcome{Outcome: AdmissionAdmitted, TaskID: record.TaskID}
	now, err := instance.Now(ctx, tx)
	if err != nil {
		return AdmissionOutcome{}, err
	}
	reviewer, err := isApprovalReviewerThreadTx(ctx, tx, a.Key)
	if err != nil {
		return AdmissionOutcome{}, err
	}
	var connection instance.Connection
	online := false
	if computer.instanceID != "" {
		if connection, online, err = instance.ReadOnlineConnection(ctx, tx, ws, computer.instanceID, now); err != nil {
			return AdmissionOutcome{}, err
		}
	}
	switch {
	case !online && (computer.kind != computerKindEphemeral || reviewer):
		return admitted, settleNotExecutedTx(ctx, tx, a.Key, CodeComputerOffline, MessageComputerOffline)
	case !online:
		requestID, _, err := routing.EnsureRequest(ctx, tx, ws, a.Key.SessionID, a.ComputerID)
		if err != nil {
			return AdmissionOutcome{}, err
		}
		record.State, record.RequestID = DispatchWaitingInstance, requestID
		return admitted, insertDispatchTx(ctx, tx, record)
	}
	binding, err := activeBindingTx(ctx, tx, ws, a.ComputerID, connection.ID)
	if err != nil {
		return AdmissionOutcome{}, err
	}
	record.State, record.InstanceID, record.ConnectionID = DispatchWaitingPreparation, connection.InstanceID, connection.ID
	issued := true
	switch binding.state {
	case "prepared":
		if err := insertDispatchTx(ctx, tx, record); err != nil {
			return AdmissionOutcome{}, err
		}
		return admitted, releaseDispatchTx(ctx, tx, record, binding.id, connection, computer.sandboxed)
	case "failed":
		issued, err = routing.PrepareAgain(ctx, tx, ws, a.Key.SessionID, a.ComputerID)
	case "":
		issued, err = routing.IssuePreparation(ctx, tx, ws, a.Key.SessionID, a.ComputerID)
	}
	if err != nil {
		return AdmissionOutcome{}, err
	}
	if !issued {
		return AdmissionOutcome{}, errRouteChanged
	}
	return admitted, insertDispatchTx(ctx, tx, record)
}

var errRouteChanged = errors.New("the computer's route changed during admission")

func IsRouteChanged(err error) bool { return errors.Is(err, errRouteChanged) }

const computerKindEphemeral = "ephemeral"

type lockedComputer struct {
	kind              string
	sandboxed         bool
	instanceID        string
	currentInstanceID string
}

func lockComputerTx(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, sessionID, computerID string) (lockedComputer, bool, error) {
	var kind, isolation, association string
	var instanceID, currentInstanceID sql.NullString
	err := tx.QueryRow(ctx, `SELECT kind,isolation,association_state,instance_id,current_instance_id FROM computers
		WHERE workspace_id=$1 AND session_id=$2 AND id=$3 FOR NO KEY UPDATE`, string(ws), sessionID, computerID).
		Scan(&kind, &isolation, &association, &instanceID, &currentInstanceID)
	if errors.Is(err, sql.ErrNoRows) {
		return lockedComputer{}, false, nil
	}
	if err != nil {
		return lockedComputer{}, false, err
	}
	computer := lockedComputer{kind: kind, sandboxed: isolation == instance.IsolationSandboxed, instanceID: instanceID.String, currentInstanceID: currentInstanceID.String}
	if kind == computerKindEphemeral {
		computer.instanceID = currentInstanceID.String
	}
	return computer, association == "attached", nil
}

func isApprovalReviewerThreadTx(ctx context.Context, tx *dbconnect.Tx, key ToolCallKey) (bool, error) {
	var role string
	if err := tx.QueryRow(ctx, `SELECT role FROM session_threads WHERE workspace_id=$1 AND session_id=$2 AND id=$3`,
		string(key.WorkspaceID), key.SessionID, key.SessionThreadID).Scan(&role); err != nil {
		return false, err
	}
	return role == "approval_reviewer", nil
}

type activeBinding struct{ id, state string }

func activeBindingTx(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, computerID, connectionID string) (activeBinding, error) {
	var binding activeBinding
	err := tx.QueryRow(ctx, `SELECT binding_id,state FROM computer_bindings WHERE workspace_id=$1 AND computer_id=$2 AND connection_id=$3
		AND state IN ('preparing','prepared','failed')`, string(ws), computerID, connectionID).Scan(&binding.id, &binding.state)
	if errors.Is(err, sql.ErrNoRows) {
		return activeBinding{}, nil
	}
	return binding, err
}

func insertDispatchTx(ctx context.Context, tx *dbconnect.Tx, d Dispatch) error {
	var lastWriteSeq any
	if d.Type == DispatchExecute {
		lastWriteSeq = d.LastWriteSeq
	}
	_, err := tx.Exec(ctx, `INSERT INTO session_tool_dispatches (workspace_id,session_id,message_id,type,session_thread_id,tool_use_event_id,
		task_id,computer_id,instance_id,connection_id,binding_id,request_id,payload_json,state,last_write_seq,trace_context)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,NULLIF($9,''),NULLIF($10,''),NULLIF($11,''),NULLIF($12,''),$13,$14,$15,NULLIF($16,''))`,
		string(d.WorkspaceID), d.SessionID, d.MessageID, d.Type, d.SessionThreadID, d.ToolUseEventID, d.TaskID, d.ComputerID,
		d.InstanceID, d.ConnectionID, d.BindingID, d.RequestID, d.PayloadJSON, d.State, lastWriteSeq, d.TraceContext)
	return err
}

func setDispatchStateTx(ctx context.Context, tx *dbconnect.Tx, d Dispatch, state string) error {
	_, err := tx.Exec(ctx, `UPDATE session_tool_dispatches SET state=$2,updated_at=clock_timestamp() WHERE message_id=$1`, d.MessageID, state)
	return err
}

func releaseDispatchTx(ctx context.Context, tx *dbconnect.Tx, d Dispatch, bindingID string, connection instance.Connection, sandboxed bool) error {
	if d.Type == DispatchMCPCall {
		return releaseMCPCallTx(ctx, tx, d, bindingID, connection)
	}
	payload, err := protocol.DecodeExecuteInstruction([]byte(d.PayloadJSON))
	if err != nil {
		return err
	}
	if message, err := capabilityGap(connection, payload, sandboxed); err != nil {
		return err
	} else if message != "" {
		if err := setDispatchStateTx(ctx, tx, d, DispatchEnded); err != nil {
			return err
		}
		return settleNotExecutedTx(ctx, tx, d.key(), CodeCapabilityMissing, message)
	}
	payload.BindingID = bindingID
	frozen := string(protocol.Encode(payload))
	if _, err := tx.Exec(ctx, `UPDATE session_tool_dispatches SET state='ready',instance_id=$2,connection_id=$3,binding_id=$4,payload_json=$5,
		updated_at=clock_timestamp() WHERE message_id=$1`, d.MessageID, connection.InstanceID, connection.ID, bindingID, frozen); err != nil {
		return err
	}
	_, err = instance.IssueInstruction(workload.ContextWithTraceparent(ctx, d.TraceContext), tx, d.WorkspaceID, connection, payload, d.MessageID)
	return err
}

func capabilityGap(connection instance.Connection, payload protocol.ExecuteInstruction, sandboxed bool) (string, error) {
	if len(connection.Capabilities) == 0 {
		return MessageToolMissing, nil
	}
	capabilities, err := protocol.DecodeCapabilities(connection.Capabilities)
	if err != nil {
		return "", err
	}
	tools := capabilities.ToolExecution
	if !tools.Set || !slices.Contains(tools.Value.Tools, payload.Tool) {
		return MessageToolMissing, nil
	}
	policy, err := protocol.DecodeSandboxPolicy(payload.SandboxPolicy)
	if err != nil {
		return "", err
	}
	container := tools.Value.ContainerPermissive()
	if container && sandboxed {
		return MessageSandboxNotProvided, nil
	}
	if !slices.Contains(tools.Value.SandboxPolicyVersions, 1) || !slices.Contains(tools.Value.NetworkModes, policy.Network.Mode) || container && !policy.Open() {
		return MessagePolicyUnenforceable, nil
	}
	return "", nil
}

func AwaitPreparationTx(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, sessionID, computerID, requestID string, connection instance.Connection) error {
	if _, _, err := lockComputerTx(ctx, tx, ws, sessionID, computerID); err != nil {
		return err
	}
	_, err := tx.Exec(ctx, `UPDATE session_tool_dispatches SET state='waiting_preparation',instance_id=$3,connection_id=$4,updated_at=clock_timestamp()
		WHERE workspace_id=$1 AND request_id=$2 AND state='waiting_instance'`, string(ws), requestID, connection.InstanceID, connection.ID)
	return err
}

func ReleasePreparedTx(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, sessionID, computerID, bindingID string, connection instance.Connection) error {
	computer, _, err := lockComputerTx(ctx, tx, ws, sessionID, computerID)
	if err != nil {
		return err
	}
	waiting, err := queryDispatches(ctx, tx, `WHERE workspace_id=$1 AND connection_id=$2 AND computer_id=$3 AND state='waiting_preparation'
		ORDER BY created_at,message_id FOR UPDATE`, string(ws), connection.ID, computerID)
	if err != nil {
		return err
	}
	for _, d := range waiting {
		if err := releaseDispatchTx(ctx, tx, d, bindingID, connection, computer.sandboxed); err != nil {
			return err
		}
	}
	return nil
}

func EndPreparationWaitersTx(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, sessionID, computerID, connectionID, code, message string) error {
	if _, _, err := lockComputerTx(ctx, tx, ws, sessionID, computerID); err != nil {
		return err
	}
	return endWaitingTx(ctx, tx, code, message, `WHERE workspace_id=$1 AND connection_id=$2 AND computer_id=$3 AND state='waiting_preparation'
		ORDER BY created_at,message_id FOR UPDATE`, string(ws), connectionID, computerID)
}

func EndRequestWaitersTx(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, sessionID, computerID, requestID, kind string) error {
	if _, _, err := lockComputerTx(ctx, tx, ws, sessionID, computerID); err != nil {
		return err
	}
	code, message := CodeMachineNotProvided, MessageMachineNotProvided
	if kind == "wake" {
		code, message = CodeMachineNotStarted, MessageMachineNotStarted
	}
	return endWaitingTx(ctx, tx, code, message, `WHERE workspace_id=$1 AND request_id=$2 AND state='waiting_instance'
		ORDER BY created_at,message_id FOR UPDATE`, string(ws), requestID)
}

func EndConnectionCallsTx(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, connectionID string, now time.Time) error {
	if _, err := tx.Exec(ctx, `SELECT 1 FROM computers WHERE workspace_id=$1 AND id IN (SELECT computer_id FROM session_tool_dispatches
		WHERE workspace_id=$1 AND connection_id=$2 AND state IN ('ready','waiting_preparation'))
		ORDER BY id FOR NO KEY UPDATE`, string(ws), connectionID); err != nil {
		return err
	}
	issued, err := queryDispatches(ctx, tx, `WHERE workspace_id=$1 AND connection_id=$2 AND state='ready'
		ORDER BY created_at,message_id FOR UPDATE`, string(ws), connectionID)
	if err != nil {
		return err
	}
	for _, d := range issued {
		if d.Type != DispatchCancel {
			if _, err := settleUnknownOutcomeIfPendingTx(ctx, tx, d.key(), MessageComputerOfflineResultUnknown); err != nil {
				return err
			}
		}
		if err := setDispatchStateTx(ctx, tx, d, DispatchEnded); err != nil {
			return err
		}
	}
	if err := endWaitingTx(ctx, tx, CodeComputerOffline, MessageComputerOffline, `WHERE workspace_id=$1 AND connection_id=$2 AND state='waiting_preparation'
		ORDER BY created_at,message_id FOR UPDATE`, string(ws), connectionID); err != nil {
		return err
	}
	return endConnectionTasksTx(ctx, tx, ws, connectionID, now)
}

func endWaitingTx(ctx context.Context, tx *dbconnect.Tx, code, message, query string, args ...any) error {
	waiting, err := queryDispatches(ctx, tx, query, args...)
	if err != nil {
		return err
	}
	for _, d := range waiting {
		if err := setDispatchStateTx(ctx, tx, d, DispatchEnded); err != nil {
			return err
		}
		if err := settleNotExecutedTx(ctx, tx, d.key(), code, message); err != nil {
			return err
		}
	}
	return nil
}

type ToolControlAdmission struct {
	Key             ToolCallKey
	ModelToolCallID string
	TaskID          string
	Chars           string
	WaitMS          protocol.Nullable[int64]
	Limits          protocol.Optional[protocol.VisibleLimits]
}

func (c ToolControlAdmission) identity() string {
	waitMS, limits := "", ""
	if c.WaitMS.Present {
		waitMS = strconv.FormatInt(c.WaitMS.Value, 10)
	}
	if c.Limits.Set {
		limits = string(protocol.Encode(c.Limits.Value))
	}
	return StableRuntimeID(ToolKindMachineControl, c.TaskID, c.Chars, waitMS, limits)
}

func AdmitToolControlTx(ctx context.Context, tx *dbconnect.Tx, c ToolControlAdmission) (AdmissionOutcome, error) {
	ws := c.Key.WorkspaceID
	existing, found, err := readMachineCallTx(ctx, tx, c.Key, true)
	if err != nil {
		return AdmissionOutcome{}, err
	}
	if found {
		if existing.Kind != ToolKindMachineControl || existing.IdentityHash != c.identity() {
			return AdmissionOutcome{}, status.Error(codes.AlreadyExists, "tool use id conflicts with an admitted control")
		}
		return AdmissionOutcome{Outcome: AdmissionDuplicate, TaskID: existing.TaskID}, nil
	}
	executes, err := queryDispatches(ctx, tx, `WHERE workspace_id=$1 AND session_id=$2 AND task_id=$3 AND type='tool.execute'`,
		string(ws), c.Key.SessionID, c.TaskID)
	if err != nil {
		return AdmissionOutcome{}, err
	}
	if len(executes) != 1 {
		return AdmissionOutcome{}, status.Error(codes.InvalidArgument, "task_id names no machine tool call of the Session")
	}
	if !utf8.ValidString(c.Chars) {
		return AdmissionOutcome{}, status.Error(codes.InvalidArgument, "chars must be UTF-8")
	}
	if len(c.Chars) > protocol.StdinUTF8Bytes {
		return AdmissionOutcome{Outcome: AdmissionTooLarge, Limit: LimitChars, LimitBytes: protocol.StdinUTF8Bytes}, nil
	}
	payload := protocol.StdinPayload{SessionID: c.Key.SessionID, ToolUseEventID: c.Key.ToolUseEventID, TaskID: c.TaskID,
		Chars: c.Chars, WaitMS: c.WaitMS, Limits: c.Limits}
	messageID := id.New("msg_")
	measured := payload
	measured.BindingID = longestBindingID
	if c.Chars != "" {
		measured.WriteSeq = protocol.Some(longestWriteSeq)
	}
	if size := len(protocol.Encode(protocol.Downstream{ConnectionID: longestConnectionID, MessageID: messageID, Payload: measured,
		Traceparent: protocol.Some(longestTraceparent)})); size > protocol.StdinSSEJSONBytes {
		return AdmissionOutcome{Outcome: AdmissionTooLarge, Limit: LimitStdin, LimitBytes: protocol.StdinSSEJSONBytes}, nil
	}
	computer, attached, err := lockComputerTx(ctx, tx, ws, c.Key.SessionID, executes[0].ComputerID)
	if err != nil {
		return AdmissionOutcome{}, err
	}
	controlInput, err := MarshalDataJSON(struct {
		TaskID string `json:"task_id"`
		Chars  string `json:"chars"`
	}{c.TaskID, c.Chars})
	if err != nil {
		return AdmissionOutcome{}, err
	}
	if _, err := tx.Exec(ctx,
		`INSERT INTO session_runtime_tool_results (
			workspace_id, session_id, session_thread_id, tool_use_event_id, tool_kind,
			normalized_input_hash, tool_name, input_json, ack_status, model_tool_call_id,
			execution_state, task_id, created_at, updated_at
		) VALUES ($1,$2,$3,$4,'machine_control',$5,'write_stdin',$6,'committed',NULLIF($7,''),'pending',$8,clock_timestamp(),clock_timestamp())`,
		string(ws), c.Key.SessionID, c.Key.SessionThreadID, c.Key.ToolUseEventID,
		c.identity(), controlInput, c.ModelToolCallID, c.TaskID); err != nil {
		return AdmissionOutcome{}, err
	}
	admitted := AdmissionOutcome{Outcome: AdmissionAdmitted, TaskID: c.TaskID}
	execute, err := lockDispatchTx(ctx, tx, executes[0].MessageID)
	if err != nil {
		return AdmissionOutcome{}, err
	}
	ended, found, err := endedCommandReplyTx(ctx, tx, ws, c.Key.SessionID, c.TaskID, c.Chars)
	if err != nil {
		return AdmissionOutcome{}, err
	}
	if found {
		_, err := SettleToolCallTx(ctx, tx, c.Key, ended)
		return admitted, err
	}
	if c.Chars != "" {
		if err := tx.QueryRow(ctx, `UPDATE session_tool_dispatches SET last_write_seq=last_write_seq+1,updated_at=clock_timestamp()
			WHERE message_id=$1 RETURNING last_write_seq`, execute.MessageID).Scan(&execute.LastWriteSeq); err != nil {
			return AdmissionOutcome{}, err
		}
		payload.WriteSeq = protocol.Some(execute.LastWriteSeq)
	}
	connection, routed, err := controlRouteTx(ctx, tx, execute, computer, attached)
	if err != nil {
		return AdmissionOutcome{}, err
	}
	if !routed {
		return admitted, settleNotExecutedTx(ctx, tx, c.Key, CodeConnectionEnded, MessageConnectionEnded)
	}
	payload.BindingID = execute.BindingID
	record := Dispatch{WorkspaceID: ws, SessionID: c.Key.SessionID, MessageID: messageID, Type: DispatchStdin,
		SessionThreadID: c.Key.SessionThreadID, ToolUseEventID: c.Key.ToolUseEventID, TaskID: c.TaskID, ComputerID: execute.ComputerID,
		InstanceID: execute.InstanceID, ConnectionID: execute.ConnectionID, BindingID: execute.BindingID,
		PayloadJSON: string(protocol.Encode(payload)), State: DispatchReady, TraceContext: execute.TraceContext}
	issued, err := issueControlTx(ctx, tx, record, connection, payload)
	if err != nil {
		return AdmissionOutcome{}, err
	}
	if !issued {
		return admitted, settleNotExecutedTx(ctx, tx, c.Key, CodeConnectionEnded, MessageConnectionEnded)
	}
	return admitted, nil
}

func lockDispatchTx(ctx context.Context, tx *dbconnect.Tx, messageID string) (Dispatch, error) {
	return scanDispatch(tx.QueryRow(ctx, `SELECT `+dispatchColumns+` FROM session_tool_dispatches WHERE message_id=$1 FOR UPDATE`, messageID))
}

func controlRouteTx(ctx context.Context, tx *dbconnect.Tx, execute Dispatch, computer lockedComputer, attached bool) (instance.Connection, bool, error) {
	if !attached || execute.BindingID == "" || computer.instanceID != execute.InstanceID {
		return instance.Connection{}, false, nil
	}
	now, err := instance.Now(ctx, tx)
	if err != nil {
		return instance.Connection{}, false, err
	}
	return instance.ReadLiveConnection(ctx, tx, execute.WorkspaceID, execute.InstanceID, execute.ConnectionID, now)
}

func issueControlTx(ctx context.Context, tx *dbconnect.Tx, record Dispatch, connection instance.Connection, payload protocol.DownstreamPayload) (bool, error) {
	if err := insertDispatchTx(ctx, tx, record); err != nil {
		return false, err
	}
	_, err := instance.IssueInstruction(workload.ContextWithTraceparent(ctx, record.TraceContext), tx, record.WorkspaceID, connection, payload, record.MessageID)
	var stale *instance.StaleConnectionError
	if errors.As(err, &stale) {
		return false, setDispatchStateTx(ctx, tx, record, DispatchEnded)
	}
	return err == nil, err
}

func CancelToolCallTx(ctx context.Context, tx *dbconnect.Tx, key ToolCallKey, cause string) (bool, error) {
	unknown := MessageOutcomeUnknownTurnEnd
	switch cause {
	case CancelInterrupt:
		unknown = MessageOutcomeUnknownInterrupt
	case CancelScriptEnd:
		unknown = MessageOutcomeUnknownScriptEnd
	}
	call, found, err := readMachineCallTx(ctx, tx, key, false)
	if err != nil || !found {
		return false, err
	}
	reportedRunning := call.ExecutionState == "terminal_unconsumed" && call.Kind == ToolKindMachineTool && MachineSettlementRunning(call.ResultJSON)
	if call.ExecutionState != "pending" && !reportedRunning {
		return false, nil
	}
	if call.Kind == ToolKindMachineControl {
		return settleUnknownOutcomeIfPendingTx(ctx, tx, key, unknown)
	}
	if call.Kind != ToolKindMachineTool && call.Kind != ToolKindMachineMCP {
		return false, status.Error(codes.FailedPrecondition, "tool use is not a machine-bound call")
	}
	executes, err := queryDispatches(ctx, tx, `WHERE workspace_id=$1 AND session_id=$2 AND session_thread_id=$3 AND tool_use_event_id=$4
		AND type IN ('tool.execute','mcp.call')`, string(key.WorkspaceID), key.SessionID, key.SessionThreadID, key.ToolUseEventID)
	if err != nil {
		return false, err
	}
	if len(executes) != 1 {
		return false, errors.New("an unfinished machine tool call has no dispatch record")
	}
	computer, attached, err := lockComputerTx(ctx, tx, key.WorkspaceID, key.SessionID, executes[0].ComputerID)
	if err != nil {
		return false, err
	}
	if call, _, err = readMachineCallTx(ctx, tx, key, true); err != nil {
		return false, err
	}
	execute, err := lockDispatchTx(ctx, tx, executes[0].MessageID)
	if err != nil {
		return false, err
	}
	if call.ExecutionState == "terminal_unconsumed" {
		if !MachineSettlementRunning(call.ResultJSON) {
			return false, nil
		}
		return cancelReportedCommandTx(ctx, tx, key, execute, computer, attached, unknown)
	}
	if call.ExecutionState != "pending" {
		return false, nil
	}
	switch execute.State {
	case DispatchWaitingInstance, DispatchWaitingPreparation:
		if err := setDispatchStateTx(ctx, tx, execute, DispatchEnded); err != nil {
			return false, err
		}
		return true, settleNotExecutedTx(ctx, tx, key, CodeCancelledBeforeStart, MessageCancelledBeforeStart)
	case DispatchReady:
		if err := cancelTaskTx(ctx, tx, execute, computer, attached); err != nil {
			return false, err
		}
	}
	return settleUnknownOutcomeIfPendingTx(ctx, tx, key, unknown)
}

func cancelReportedCommandTx(ctx context.Context, tx *dbconnect.Tx, key ToolCallKey, execute Dispatch, computer lockedComputer, attached bool, unknown string) (bool, error) {
	cancelled, err := tx.Exec(ctx, `UPDATE session_background_tasks SET status='cancelled',terminal_at=clock_timestamp(),updated_at=clock_timestamp()
		WHERE workspace_id=$1 AND session_id=$2 AND task_id=$3 AND source_tool_use_event_id=$4 AND status='running'`,
		string(key.WorkspaceID), key.SessionID, execute.TaskID, key.ToolUseEventID)
	if err != nil || !RowsAffected(cancelled) {
		return false, err
	}
	if err := cancelTaskTx(ctx, tx, execute, computer, attached); err != nil {
		return false, err
	}
	record, err := UnknownOutcomeSettlement(unknown)
	if err != nil {
		return false, err
	}
	_, err = tx.Exec(ctx, `UPDATE session_runtime_tool_results SET result_json=$5,updated_at=clock_timestamp()
		WHERE workspace_id=$1 AND session_id=$2 AND session_thread_id=$3 AND tool_use_event_id=$4 AND execution_state='terminal_unconsumed'`,
		string(key.WorkspaceID), key.SessionID, key.SessionThreadID, key.ToolUseEventID, record)
	return err == nil, err
}

func settleUnknownOutcomeIfPendingTx(ctx context.Context, tx *dbconnect.Tx, key ToolCallKey, message string) (bool, error) {
	record, err := UnknownOutcomeSettlement(message)
	if err != nil {
		return false, err
	}
	return SettleToolCallTx(ctx, tx, key, record)
}

func cancelTaskTx(ctx context.Context, tx *dbconnect.Tx, execute Dispatch, computer lockedComputer, attached bool) error {
	var exists bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM session_tool_dispatches WHERE workspace_id=$1 AND session_id=$2 AND task_id=$3 AND type='tool.cancel')`,
		string(execute.WorkspaceID), execute.SessionID, execute.TaskID).Scan(&exists); err != nil || exists {
		return err
	}
	payload := protocol.CancelPayload{SessionID: execute.SessionID, BindingID: execute.BindingID, ToolUseEventID: id.New("tcan_"), TaskID: execute.TaskID}
	record := Dispatch{WorkspaceID: execute.WorkspaceID, SessionID: execute.SessionID, MessageID: id.New("msg_"), Type: DispatchCancel,
		SessionThreadID: execute.SessionThreadID, ToolUseEventID: payload.ToolUseEventID, TaskID: execute.TaskID, ComputerID: execute.ComputerID,
		InstanceID: execute.InstanceID, ConnectionID: execute.ConnectionID, BindingID: execute.BindingID,
		PayloadJSON: string(protocol.Encode(payload)), State: DispatchReady, TraceContext: execute.TraceContext}
	connection, routed, err := controlRouteTx(ctx, tx, execute, computer, attached)
	if err != nil {
		return err
	}
	if !routed {
		record.State = DispatchEnded
		return insertDispatchTx(ctx, tx, record)
	}
	_, err = issueControlTx(ctx, tx, record, connection, payload)
	return err
}
