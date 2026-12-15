package instance

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/id"
	"github.com/tetral-ai/tetral/internal/protocol"
	"github.com/tetral-ai/tetral/internal/workload"
	"github.com/tetral-ai/tetral/internal/workspace"
)

const SessionInstructionCap = 64

var sessionInstructionTypes = map[string]bool{
	"session.prepare": true, "session.close": true, "session.drives": true,
	"tool.execute": true, "tool.stdin": true, "tool.cancel": true, "mcp.call": true,
}

type Instruction struct {
	MessageID      string
	IssueSeq       int64
	Type           string
	Envelope       []byte
	TraceContext   string
	FirstWrittenAt *time.Time
}

func IssueInstruction(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, connection Connection, payload protocol.DownstreamPayload, messageID string) (string, error) {
	kind := payload.MessageType()
	if !sessionInstructionTypes[kind] {
		return "", errors.New("instance: " + kind + " is not a Session instruction")
	}
	var issueSeq int64
	err := tx.QueryRow(ctx, `UPDATE instance_connections SET last_issue_seq=last_issue_seq+1
		WHERE workspace_id=$1 AND id=$2 AND ended_at IS NULL RETURNING last_issue_seq`, string(ws), connection.ID).Scan(&issueSeq)
	if errors.Is(err, sql.ErrNoRows) {
		return "", &StaleConnectionError{}
	}
	if err != nil {
		return "", err
	}
	if messageID == "" {
		messageID = id.New("msg_")
	}
	envelope := protocol.Downstream{ConnectionID: connection.ID, MessageID: messageID, Payload: payload}
	traceContext := workload.ContextTraceparent(ctx)
	if traceContext != "" {
		envelope.Traceparent = protocol.Some(traceContext)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO connection_instructions (workspace_id,connection_id,message_id,issue_seq,type,envelope,trace_context)
		VALUES ($1,$2,$3,$4,$5,$6,NULLIF($7,''))`, string(ws), connection.ID, messageID, issueSeq, kind, protocol.Encode(envelope), traceContext); err != nil {
		return "", err
	}
	return messageID, NotifyConnection(ctx, tx, ws, connection.ID)
}

func MarkReported(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, connectionID, messageID string) error {
	result, err := tx.Exec(ctx, `UPDATE connection_instructions SET reported_at=COALESCE(reported_at,clock_timestamp())
		WHERE workspace_id=$1 AND connection_id=$2 AND message_id=$3`, string(ws), connectionID, messageID)
	if err != nil {
		return err
	}
	if rows, err := result.RowsAffected(); err != nil || rows == 0 {
		return errors.Join(err, ErrNotFound)
	}
	return nil
}

func MarkFirstSessionReport(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, connectionID string) error {
	result, err := tx.Exec(ctx, `UPDATE instance_connections SET first_session_report_at=clock_timestamp()
		WHERE workspace_id=$1 AND id=$2 AND first_session_report_at IS NULL`, string(ws), connectionID)
	if err != nil {
		return err
	}
	if rows, err := result.RowsAffected(); err != nil || rows == 0 {
		return err
	}
	return NotifyConnection(ctx, tx, ws, connectionID)
}

func UnreportedInstructions(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, connectionID string, upTo int64) ([]Instruction, error) {
	rows, err := tx.Query(ctx, `SELECT message_id,issue_seq,type,envelope,COALESCE(trace_context,''),first_written_at FROM connection_instructions
		WHERE workspace_id=$1 AND connection_id=$2 AND reported_at IS NULL AND issue_seq<=$3 ORDER BY issue_seq`, string(ws), connectionID, upTo)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var instructions []Instruction
	for rows.Next() {
		var (
			value   Instruction
			written sql.NullTime
		)
		if err := rows.Scan(&value.MessageID, &value.IssueSeq, &value.Type, &value.Envelope, &value.TraceContext, &written); err != nil {
			return nil, err
		}
		value.FirstWrittenAt = timeOrNil(written)
		instructions = append(instructions, value)
	}
	return instructions, rows.Err()
}

func MarkWritten(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, connectionID, messageID string) (first bool, queued time.Duration, err error) {
	var stored, written time.Time
	err = tx.QueryRow(ctx, `UPDATE connection_instructions SET first_written_at=clock_timestamp()
		WHERE workspace_id=$1 AND connection_id=$2 AND message_id=$3 AND first_written_at IS NULL RETURNING created_at,first_written_at`,
		string(ws), connectionID, messageID).Scan(&stored, &written)
	if errors.Is(err, sql.ErrNoRows) {
		return false, 0, nil
	}
	if err != nil {
		return false, 0, err
	}
	return true, written.Sub(stored), nil
}

type InstructionPressure struct {
	InProgress          int64
	Queued              int64
	OldestQueuedSeconds float64
}

func ReadInstructionPressure(ctx context.Context, tx *dbconnect.Tx) (InstructionPressure, error) {
	var value InstructionPressure
	err := tx.QueryRow(ctx, `SELECT in_progress,queued,oldest_queued_seconds FROM public.tetral_computer_hub_instruction_pressure()`).
		Scan(&value.InProgress, &value.Queued, &value.OldestQueuedSeconds)
	return value, err
}
