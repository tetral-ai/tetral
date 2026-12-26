package runtimecontrol

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"time"

	"github.com/tetral-ai/tetral/internal/childcontrol"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/dbnotify"
	"github.com/tetral-ai/tetral/internal/instance"
	"github.com/tetral-ai/tetral/internal/protocol"
	"github.com/tetral-ai/tetral/internal/runtimeinput"
	"github.com/tetral-ai/tetral/internal/workload"
	"github.com/tetral-ai/tetral/internal/workspace"
)

const (
	ReportExecution = "execution"
	ReportControl   = "control"
)

var loggedRejections = map[string]bool{
	string(protocol.RejectionInvalidInput):      true,
	string(protocol.RejectionTaskConflict):      true,
	string(protocol.RejectionUnsupportedPolicy): true,
	string(protocol.RejectionResourceExhausted): true,
}

type ToolReport struct {
	Status protocol.ToolStatus
	Body   string
	Result string
}

type reportFields struct {
	protocol.ReportAddress
	kind, phase string
	reportSeq   int64
	helper      protocol.Optional[protocol.HelperEnvelope]
	err         protocol.Optional[protocol.ProtocolError]
}

func fieldsOf(status protocol.ToolStatus) reportFields {
	switch s := status.(type) {
	case protocol.ExecutionReport:
		return reportFields{s.Address(), ReportExecution, s.Phase, s.ReportSeq.Value, s.Result, s.Error}
	case protocol.ControlReport:
		return reportFields{s.Address(), ReportControl, "", 0, s.Result, s.Error}
	}
	return reportFields{}
}

type StoredReport struct {
	Dispatch           Dispatch
	Settled            bool
	SandboxUnavailable protocol.Optional[string]
	Unmounted          []protocol.DriveMountFailure
	LogRejection       bool
}

func ReportedDispatchTx(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, status protocol.ToolStatus) (Dispatch, bool, error) {
	f := fieldsOf(status)
	types := []string{DispatchExecute, DispatchMCPCall}
	if f.kind == ReportControl {
		types = []string{DispatchStdin, DispatchCancel}
	}
	dispatches, err := queryDispatches(ctx, tx, `WHERE message_id=$1 AND workspace_id=$2 AND connection_id=$3 AND session_id=$4 AND binding_id=$5
		AND tool_use_event_id=$6 AND task_id=$7 AND state IN ('ready','reported') AND type=ANY($8) AND (type<>'mcp.call' OR state='ready')`,
		f.RequestMessageID, string(ws), f.ConnectionID, f.SessionID, f.BindingID, f.ToolUseEventID, f.TaskID, types)
	if err != nil || len(dispatches) == 0 {
		return Dispatch{}, false, err
	}
	return dispatches[0], true, nil
}

func (d Dispatch) InstructionTool() (string, error) {
	switch d.Type {
	case DispatchStdin:
		return protocol.ToolStdin, nil
	case DispatchCancel:
		return protocol.ToolCancel, nil
	case DispatchMCPCall:
		return protocol.ToolMCP, nil
	}
	var payload struct {
		Tool string `json:"tool"`
	}
	if err := json.Unmarshal([]byte(d.PayloadJSON), &payload); err != nil || payload.Tool == "" {
		return "", errors.New("a tool.execute record holds no tool")
	}
	return payload.Tool, nil
}

func StoreToolReportTx(ctx context.Context, tx *dbconnect.Tx, report ToolReport, d Dispatch, now time.Time) (StoredReport, error) {
	f := fieldsOf(report.Status)
	if _, _, err := lockComputerTx(ctx, tx, d.WorkspaceID, d.SessionID, d.ComputerID); err != nil {
		return StoredReport{}, err
	}
	key := d.key()
	call, hasCall, err := readMachineCallTx(ctx, tx, key, true)
	if err != nil {
		return StoredReport{}, err
	}
	if d, err = lockDispatchTx(ctx, tx, d.MessageID); err != nil {
		return StoredReport{}, err
	}
	stored := StoredReport{Dispatch: d}
	if f.phase == "rejected" {
		stored.LogRejection = loggedRejections[f.err.Value.Code]
		if f.err.Value.Code == string(protocol.RejectionSandboxUnavailable) {
			first, err := firstSandboxRejectionTx(ctx, tx, d.WorkspaceID, d.SessionID, f.ConnectionID)
			if err != nil {
				return StoredReport{}, err
			}
			if first {
				stored.SandboxUnavailable = protocol.Some(f.err.Value.Message)
			}
		}
	}
	if f.helper.Set && f.helper.Value.DriveSync.Set {
		stored.Unmounted = f.helper.Value.DriveSync.Value.Unmounted.Value
	}
	if err := insertToolReportTx(ctx, tx, d.WorkspaceID, f, report.Body, now); err != nil {
		return StoredReport{}, err
	}
	final := f.phase != "running"
	if final && d.State == DispatchReported {
		return stored, nil
	}
	record, err := settlementOf(f, d, report.Result, now)
	if err != nil {
		return StoredReport{}, err
	}
	if d.Type == DispatchStdin && f.err.Set && f.err.Value.Code == string(protocol.ControlResultUnavailable) {
		var asked struct {
			Chars string `json:"chars"`
		}
		if err := json.Unmarshal([]byte(d.PayloadJSON), &asked); err != nil {
			return StoredReport{}, err
		}
		ended, found, err := endedCommandReplyTx(ctx, tx, d.WorkspaceID, d.SessionID, d.TaskID, asked.Chars)
		if err != nil {
			return StoredReport{}, err
		}
		if found {
			record = ended
		}
	}
	if hasCall && call.ExecutionState == "pending" && record != "" {
		if stored.Settled, err = SettleToolCallTx(ctx, tx, key, record); err != nil {
			return StoredReport{}, err
		}
	}
	if !final {
		if stored.Settled {
			return stored, startMachineTaskTx(ctx, tx, d, now)
		}
		return stored, nil
	}
	if err := setDispatchStateTx(ctx, tx, d, DispatchReported); err != nil {
		return StoredReport{}, err
	}
	if err := instance.MarkReported(ctx, tx, d.WorkspaceID, f.ConnectionID, d.MessageID); err != nil {
		return StoredReport{}, err
	}
	if f.phase == "terminal" {
		return stored, endMachineTaskTx(ctx, tx, d, f.helper.Value.Status, report.Result, now)
	}
	return stored, nil
}

func settlementOf(f reportFields, d Dispatch, result string, now time.Time) (string, error) {
	reportedAt := now.UTC().Format(time.RFC3339Nano)
	switch {
	case f.phase == "rejected":
		return MarshalDataJSON(struct {
			Settlement string `json:"settlement"`
			Code       string `json:"code"`
			Message    string `json:"message"`
		}{"rejected", f.err.Value.Code, f.err.Value.Message})
	case f.kind == ReportExecution:
		return MarshalDataJSON(struct {
			Settlement string          `json:"settlement"`
			Phase      string          `json:"phase"`
			Result     json.RawMessage `json:"result"`
			ReportedAt string          `json:"reported_at"`
		}{"report", f.phase, json.RawMessage(result), reportedAt})
	case d.Type == DispatchStdin:
		reply := stdinReply{Settlement: "reply", Result: json.RawMessage("null"), ReportedAt: reportedAt}
		if result != "" {
			reply.Result = json.RawMessage(result)
		}
		if f.err.Set {
			reply.Error = &stdinReplyError{f.err.Value.Code, f.err.Value.Message}
		}
		return MarshalDataJSON(reply)
	}
	return "", nil
}

type stdinReply struct {
	Settlement string           `json:"settlement"`
	Result     json.RawMessage  `json:"result"`
	Error      *stdinReplyError `json:"error"`
	ReportedAt string           `json:"reported_at"`
}

type stdinReplyError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

func endedCommandReplyTx(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, sessionID, taskID, chars string) (string, bool, error) {
	var result string
	var now time.Time
	err := tx.QueryRow(ctx, `SELECT terminal_result_json,clock_timestamp() FROM session_background_tasks
		WHERE workspace_id=$1 AND session_id=$2 AND task_id=$3 AND status IN ('completed','failed')`,
		string(ws), sessionID, taskID).Scan(&result, &now)
	if dbconnect.IsNoRows(err) {
		return "", false, nil
	}
	if err == nil && chars != "" {
		result, err = resultWithInputNotDelivered(result)
	}
	if err != nil {
		return "", false, err
	}
	reply, err := MarshalDataJSON(stdinReply{Settlement: "reply", Result: json.RawMessage(result), ReportedAt: now.UTC().Format(time.RFC3339Nano)})
	return reply, err == nil, err
}

func resultWithInputNotDelivered(result string) (string, error) {
	var envelope map[string]json.RawMessage
	if err := json.Unmarshal([]byte(result), &envelope); err != nil {
		return "", err
	}
	var ended struct {
		Error map[string]any `json:"error"`
	}
	if err := json.Unmarshal([]byte(result), &ended); err != nil {
		return "", err
	}
	message := MessageInputNotDelivered
	if ended.Error != nil {
		message += " " + toolErrorLine(ended.Error)
	}
	closed, err := MarshalDataJSON(struct {
		Kind    string `json:"kind"`
		Message string `json:"message"`
	}{string(protocol.ControlStdinClosed), message})
	if err != nil {
		return "", err
	}
	envelope["status"], envelope["error"] = json.RawMessage(`"error"`), json.RawMessage(closed)
	return MarshalDataJSON(envelope)
}

func insertToolReportTx(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, f reportFields, body string, now time.Time) error {
	var phase, seq any
	if f.phase != "" {
		phase = f.phase
	}
	if f.reportSeq > 0 {
		seq = f.reportSeq
	}
	_, err := tx.Exec(ctx, `INSERT INTO session_tool_reports (workspace_id,connection_id,message_id,request_message_id,session_id,binding_id,
		tool_use_event_id,task_id,kind,phase,report_seq,body_json,created_at) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)`,
		string(ws), f.ConnectionID, f.MessageID, f.RequestMessageID, f.SessionID, f.BindingID, f.ToolUseEventID, f.TaskID, f.kind, phase, seq, body, now)
	return err
}

func firstSandboxRejectionTx(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, sessionID, connectionID string) (bool, error) {
	rows, err := tx.Query(ctx, `SELECT body_json FROM session_tool_reports
		WHERE workspace_id=$1 AND session_id=$2 AND connection_id=$3 AND phase='rejected'`,
		string(ws), sessionID, connectionID)
	if err != nil {
		return false, err
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var body string
		if err := rows.Scan(&body); err != nil {
			return false, err
		}
		var rejected struct {
			Error struct {
				Code string `json:"code"`
			} `json:"error"`
		}
		if err := json.Unmarshal([]byte(body), &rejected); err != nil {
			return false, err
		}
		if rejected.Error.Code == string(protocol.RejectionSandboxUnavailable) {
			return false, nil
		}
	}
	return true, rows.Err()
}

func startMachineTaskTx(ctx context.Context, tx *dbconnect.Tx, d Dispatch, now time.Time) error {
	_, err := tx.Exec(ctx, `INSERT INTO session_background_tasks (workspace_id,session_id,session_thread_id,task_id,source_tool_use_event_id,
		computer_id,connection_id,dispatch_message_id,status,created_at,updated_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,'running',$9,$9)`,
		string(d.WorkspaceID), d.SessionID, d.SessionThreadID, d.TaskID, d.ToolUseEventID, d.ComputerID, d.ConnectionID, d.MessageID, now)
	return err
}

func endMachineTaskTx(ctx context.Context, tx *dbconnect.Tx, d Dispatch, status, result string, now time.Time) error {
	terminal := "failed"
	if status == "success" {
		terminal = "completed"
	}
	digest := sha256.Sum256([]byte(result))
	ended, err := tx.Exec(ctx, `UPDATE session_background_tasks SET status=$5,terminal_result_json=$6,terminal_result_digest=$7,
		terminal_at=COALESCE(terminal_at,$8),updated_at=$8
		WHERE workspace_id=$1 AND session_id=$2 AND task_id=$3 AND dispatch_message_id=$4 AND status='running'`,
		string(d.WorkspaceID), d.SessionID, d.TaskID, d.MessageID, terminal, result, hex.EncodeToString(digest[:]), now)
	if err != nil || !RowsAffected(ended) {
		return err
	}
	return TaskNotificationInboxTx(ctx, tx, d.WorkspaceID, d.SessionID, d.SessionThreadID, d.TaskID, now)
}

func ConnectionCallSessionsTx(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, connectionID string) ([]string, error) {
	rows, err := tx.Query(ctx, `SELECT session_id FROM session_tool_dispatches
		WHERE workspace_id=$1 AND connection_id=$2 AND state IN ('ready','waiting_preparation')
		UNION SELECT session_id FROM session_background_tasks WHERE workspace_id=$1 AND connection_id=$2 AND status='running'
		ORDER BY session_id`, string(ws), connectionID)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var sessions []string
	for rows.Next() {
		var sessionID string
		if err := rows.Scan(&sessionID); err != nil {
			return nil, err
		}
		sessions = append(sessions, sessionID)
	}
	return sessions, rows.Err()
}

func endConnectionTasksTx(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, connectionID string, now time.Time) error {
	result, err := UnknownOutcomeSettlement(MessageComputerOfflineResultUnknown)
	if err != nil {
		return err
	}
	digest := sha256.Sum256([]byte(result))
	rows, err := tx.Query(ctx, `UPDATE session_background_tasks SET status='unknown_outcome',terminal_result_json=$3,terminal_result_digest=$4,
		terminal_at=COALESCE(terminal_at,$5),updated_at=$5
		WHERE workspace_id=$1 AND connection_id=$2 AND status='running'
		RETURNING session_id,session_thread_id,task_id`, string(ws), connectionID, result, hex.EncodeToString(digest[:]), now)
	if err != nil {
		return err
	}
	type endedTask struct{ sessionID, threadID, taskID string }
	var ended []endedTask
	for rows.Next() {
		var task endedTask
		if err := rows.Scan(&task.sessionID, &task.threadID, &task.taskID); err != nil {
			_ = rows.Close()
			return err
		}
		ended = append(ended, task)
	}
	_ = rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	for _, task := range ended {
		if err := TaskNotificationInboxTx(ctx, tx, ws, task.sessionID, task.threadID, task.taskID, now); err != nil {
			return err
		}
	}
	return nil
}

func TaskNotificationInboxTx(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, sessionID, threadID, taskID string, now time.Time) error {
	var lifecycle, threadStatus string
	if err := tx.QueryRow(ctx,
		`SELECT session.lifecycle_state, thread.status
		   FROM sessions session
		   JOIN session_threads thread ON thread.workspace_id = session.workspace_id AND thread.session_id = session.id
		  WHERE session.workspace_id=$1 AND session.id=$2 AND thread.id=$3`,
		string(ws), sessionID, threadID).Scan(&lifecycle, &threadStatus); err != nil {
		return err
	}
	unread := lifecycle == "archived" || lifecycle == "deleted" || threadStatus == "terminated" || threadStatus == "failed"
	closing := false
	if !unread {
		var err error
		if closing, err = childcontrol.ThreadOrAncestorClosedOrCloseInProgressTx(ctx, tx, string(ws), sessionID, threadID); err != nil {
			return err
		}
	}
	status, bindingID, generation, runtimeID := "queued", "", int64(0), ""
	if unread {
		status = "cancelled"
	}
	if closing {
		status = "parked"
		if err := tx.QueryRow(ctx, `SELECT binding_id, binding_generation, runtime_id
			FROM session_runtime_bindings WHERE workspace_id=$1 AND session_id=$2 FOR SHARE`,
			string(ws), sessionID).Scan(&bindingID, &generation, &runtimeID); err != nil && !dbconnect.IsNoRows(err) {
			return err
		}
	}
	if _, err := tx.Exec(ctx, `INSERT INTO session_runtime_inbox (
		workspace_id, session_id, session_thread_id, runtime_input_id, input_kind,
		event_ids_json, status, binding_id, binding_generation, target_runtime_id, created_at, updated_at, trace_context
	) VALUES ($1,$2,$3,$4,'task_notification','[]',$5,NULLIF($6,''),NULLIF($7,0),NULLIF($8,''),$9,$9,NULLIF($10,''))
	ON CONFLICT (workspace_id, runtime_input_id) DO NOTHING`,
		string(ws), sessionID, threadID, runtimeinput.TaskNotificationID(taskID), status,
		bindingID, generation, runtimeID, now, workload.ContextTraceparent(ctx)); err != nil {
		return err
	}
	if status != "queued" {
		return nil
	}
	return dbnotify.NotifyDeliveryTx(ctx, tx)
}

func RecordToolSpans(ctx context.Context, d Dispatch, helper protocol.Optional[protocol.HelperEnvelope], phase string, settled bool, received, settleStart, settleEnd time.Time) {
	if phase == "terminal" && helper.Set && helper.Value.Metrics.Set {
		m := helper.Value.Metrics.Value
		start := received.Add(-time.Duration(m.WallTimeMS) * time.Millisecond)
		toolCtx, span := workload.StartRemoteChildSpanAt(ctx, "execute_tool "+helper.Value.Tool, d.TraceContext, start)
		if span != nil {
			span.SetString("task.id", d.TaskID)
			at := start
			for _, part := range []struct {
				name string
				ms   int64
			}{{"queued", m.QueuedMS}, {"drive_wait", m.DriveWaitMS}, {"run", m.RunMS}, {"sync", m.SyncMS}} {
				end := at.Add(time.Duration(part.ms) * time.Millisecond)
				_, child := workload.StartSpanAt(toolCtx, part.name, at)
				child.EndAt(end)
				at = end
			}
			span.EndAt(received)
		}
	}
	if settled {
		_, span := workload.StartRemoteChildSpanAt(ctx, "tool.settle", d.TraceContext, settleStart)
		span.SetString("task.id", d.TaskID)
		span.EndAt(settleEnd)
	}
}
