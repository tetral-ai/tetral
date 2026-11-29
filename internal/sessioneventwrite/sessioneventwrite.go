package sessioneventwrite

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"time"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/eventwire"
)

const reserveStreamPositionSQL = `SELECT nextval(pg_get_serial_sequence('public.session_event_stream_changes', 'stream_position'))`

type InitialEvent struct {
	WorkspaceID     string
	SessionID       string
	SessionThreadID string
	EventID         string
	Sequence        int64
	Type            string
	PayloadJSON     string
	Visibility      string
	SessionVisible  bool
	RuntimeWriteID  string
	ModelRequestID  string
	ModelToolCallID string
	ToolUseEventID  string
	CreatedAt       time.Time
	ProcessedAt     *time.Time
}

func InsertInitialTx(ctx context.Context, tx *dbconnect.Tx, event InitialEvent) (int64, error) {
	if slices.Contains(eventwire.PublicEventTypes(), event.Type) {
		key, err := eventwire.UnservedStoredKey(event.Type, json.RawMessage(event.PayloadJSON))
		if err != nil {
			return 0, err
		}
		if key != "" {
			return 0, fmt.Errorf("session event %s payload holds %s, which its public event does not serve", event.Type, key)
		}
	}
	var position int64
	if err := tx.QueryRow(ctx, reserveStreamPositionSQL).Scan(&position); err != nil {
		return 0, err
	}
	var processedAt any
	if event.ProcessedAt != nil {
		processedAt = *event.ProcessedAt
	}
	if _, err := tx.Exec(ctx,
		`INSERT INTO session_events (
			workspace_id, session_id, session_thread_id, event_id, sequence, revision, type, payload_json,
			visibility, session_visible, latest_stream_position, insert_stream_position,
			runtime_write_id, model_request_id, model_tool_call_id, tool_use_event_id,
			created_at, updated_at, processed_at
		) VALUES (
			$1, $2, NULLIF($3, ''), $4, $5, 1, $6, $7,
			$8, $9, $10, $10,
			NULLIF($11, ''), NULLIF($12, ''), NULLIF($13, ''), NULLIF($14, ''),
			$15, $15, $16
		)`,
		event.WorkspaceID, event.SessionID, event.SessionThreadID, event.EventID, event.Sequence, event.Type, event.PayloadJSON,
		event.Visibility, event.SessionVisible, position,
		event.RuntimeWriteID, event.ModelRequestID, event.ModelToolCallID, event.ToolUseEventID,
		event.CreatedAt, processedAt,
	); err != nil {
		return 0, err
	}
	if err := insertChangeTx(ctx, tx, change{
		workspaceID: event.WorkspaceID, sessionID: event.SessionID, sessionThreadID: event.SessionThreadID,
		eventID: event.EventID, position: position, revision: 1,
		visibility: event.Visibility, sessionVisible: event.SessionVisible, changedAt: event.CreatedAt,
	}); err != nil {
		return 0, err
	}
	return position, nil
}

type ProcessedRevision struct {
	WorkspaceID     string
	SessionID       string
	SessionThreadID string
	EventID         string
	ProcessedAt     time.Time
}

type Revision struct {
	SessionThreadID string
	Revision        int64
	StreamPosition  int64
}

func RecordProcessedRevisionTx(ctx context.Context, tx *dbconnect.Tx, request ProcessedRevision) (Revision, bool, error) {
	var position int64
	if err := tx.QueryRow(ctx, reserveStreamPositionSQL).Scan(&position); err != nil {
		return Revision{}, false, err
	}
	var revision Revision
	var visibility string
	var sessionVisible bool
	err := tx.QueryRow(ctx,
		`UPDATE session_events
		    SET processed_at = $5,
		        updated_at = $5,
		        revision = revision + 1,
		        latest_stream_position = $6
		  WHERE workspace_id = $1
		    AND session_id = $2
		    AND event_id = $3
		    AND ($4 = '' OR session_thread_id = $4)
		    AND processed_at IS NULL
		  RETURNING revision, visibility, session_visible, COALESCE(session_thread_id, '')`,
		request.WorkspaceID, request.SessionID, request.EventID, request.SessionThreadID, request.ProcessedAt, position,
	).Scan(&revision.Revision, &visibility, &sessionVisible, &revision.SessionThreadID)
	if dbconnect.IsNoRows(err) {
		return Revision{}, false, nil
	}
	if err != nil {
		return Revision{}, false, err
	}
	if err := insertChangeTx(ctx, tx, change{
		workspaceID: request.WorkspaceID, sessionID: request.SessionID, sessionThreadID: revision.SessionThreadID,
		eventID: request.EventID, position: position, revision: revision.Revision,
		visibility: visibility, sessionVisible: sessionVisible, changedAt: request.ProcessedAt,
	}); err != nil {
		return Revision{}, false, err
	}
	revision.StreamPosition = position
	return revision, true, nil
}

const DeliveryStatusUndelivered = "undelivered"

func RecordUndeliveredRevisionTx(ctx context.Context, tx *dbconnect.Tx, request ProcessedRevision) (Revision, bool, error) {
	var position int64
	if err := tx.QueryRow(ctx, reserveStreamPositionSQL).Scan(&position); err != nil {
		return Revision{}, false, err
	}
	var revision Revision
	var visibility string
	var sessionVisible bool
	err := tx.QueryRow(ctx,
		`UPDATE session_events
		    SET processed_at = COALESCE(processed_at, $5),
		        delivery_status = $7,
		        updated_at = $5,
		        revision = revision + 1,
		        latest_stream_position = $6
		  WHERE workspace_id = $1
		    AND session_id = $2
		    AND event_id = $3
		    AND ($4 = '' OR session_thread_id = $4)
		    AND type = 'user.message'
		    AND delivery_status IS NULL
		  RETURNING revision, visibility, session_visible, COALESCE(session_thread_id, '')`,
		request.WorkspaceID, request.SessionID, request.EventID, request.SessionThreadID, request.ProcessedAt, position, DeliveryStatusUndelivered,
	).Scan(&revision.Revision, &visibility, &sessionVisible, &revision.SessionThreadID)
	if dbconnect.IsNoRows(err) {
		return Revision{}, false, nil
	}
	if err != nil {
		return Revision{}, false, err
	}
	if err := insertChangeTx(ctx, tx, change{
		workspaceID: request.WorkspaceID, sessionID: request.SessionID, sessionThreadID: revision.SessionThreadID,
		eventID: request.EventID, position: position, revision: revision.Revision,
		visibility: visibility, sessionVisible: sessionVisible, changedAt: request.ProcessedAt,
	}); err != nil {
		return Revision{}, false, err
	}
	revision.StreamPosition = position
	return revision, true, nil
}

type change struct {
	workspaceID     string
	sessionID       string
	sessionThreadID string
	eventID         string
	position        int64
	revision        int64
	visibility      string
	sessionVisible  bool
	changedAt       time.Time
}

func insertChangeTx(ctx context.Context, tx *dbconnect.Tx, value change) error {
	_, err := tx.Exec(ctx,
		`INSERT INTO session_event_stream_changes (
			workspace_id, session_id, stream_position, event_id, session_thread_id,
			revision, visibility, session_visible, changed_at
		) OVERRIDING SYSTEM VALUE VALUES ($1, $2, $3, $4, NULLIF($5, ''), $6, $7, $8, $9)`,
		value.workspaceID, value.sessionID, value.position, value.eventID, value.sessionThreadID,
		value.revision, value.visibility, value.sessionVisible, value.changedAt,
	)
	return err
}
