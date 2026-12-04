package eventstream

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/tetral-ai/tetral/internal/blob"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/eventwire"
	"github.com/tetral-ai/tetral/internal/httpapi"
	"github.com/tetral-ai/tetral/internal/imagestore"
	"github.com/tetral-ai/tetral/internal/workspace"
)

const MaxStreamBatchSize = 100

var errNoAttachmentStore = errors.New("eventstream: an attachment reference needs the object store")

type PostgreSQLReader struct {
	client             *dbconnect.Client
	pageTokenSecret    []byte
	blobs              blob.BlobStore
	attachmentLifetime time.Duration
	renderedBytes      int
}

type ReaderOption func(*PostgreSQLReader)

func WithAttachments(blobs blob.BlobStore, lifetime time.Duration) ReaderOption {
	return func(r *PostgreSQLReader) {
		r.blobs = blobs
		r.attachmentLifetime = lifetime
	}
}

func (r *PostgreSQLReader) RenderPayload(ctx context.Context, ws workspace.ID, sessionID, eventType string, payload json.RawMessage) (json.RawMessage, error) {
	if !eventwire.CarriesAttachmentReference(eventType, payload) {
		return payload, nil
	}
	var rendered json.RawMessage
	err := r.client.WithWorkspaceReadOnlyTx(ctx, string(ws), "eventstream.render_attachments", func(tx *dbconnect.Tx) error {
		var err error
		rendered, err = r.renderPayloadTx(ctx, tx, ws, sessionID, eventType, payload)
		return err
	})
	return rendered, err
}

func (r *PostgreSQLReader) renderPayloadTx(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, sessionID, eventType string, payload json.RawMessage) (json.RawMessage, error) {
	return eventwire.RenderAttachments(eventType, payload, func(attachmentID string) (eventwire.ResolvedAttachment, bool, error) {
		if r.blobs == nil {
			return eventwire.ResolvedAttachment{}, false, errNoAttachmentStore
		}
		attachment, live, err := imagestore.Resolve(ctx, tx, r.blobs, ws, sessionID, attachmentID, r.attachmentLifetime)
		return eventwire.ResolvedAttachment{MediaType: attachment.MediaType, Data: attachment.Data}, live, err
	})
}

func (r *PostgreSQLReader) renderWithinBoundTx(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, sessionID string, events []*Event) (int, error) {
	total := 0
	for index, event := range events {
		rendered, err := r.renderPayloadTx(ctx, tx, ws, sessionID, event.Type, event.Payload)
		if err != nil {
			if index > 0 {
				return index, nil
			}
			return 0, err
		}
		if index > 0 && total+len(rendered) > r.renderedBytes {
			return index, nil
		}
		total += len(rendered)
		event.Payload = rendered
	}
	return len(events), nil
}

func WithRenderedBytes(limit int) ReaderOption {
	return func(r *PostgreSQLReader) {
		r.renderedBytes = limit
	}
}

func WithPageTokenSecret(secret []byte) ReaderOption {
	return func(r *PostgreSQLReader) {
		r.pageTokenSecret = append([]byte(nil), secret...)
	}
}

func NewPostgreSQLReader(client *dbconnect.Client, opts ...ReaderOption) *PostgreSQLReader {
	reader := &PostgreSQLReader{client: client, renderedBytes: httpapi.SessionEventBodyByteCap}
	for _, opt := range opts {
		opt(reader)
	}
	return reader
}

func (r *PostgreSQLReader) ListSessionEvents(ctx context.Context, ws workspace.ID, sessionID string, options ListOptions) (ListResult, error) {
	if err := validateReaderScope(ws, sessionID); err != nil {
		return ListResult{}, err
	}
	if r == nil || r.client == nil {
		return ListResult{}, &httpapi.ValidationError{Message: "event stream reader is required"}
	}
	options, err := normalizeReaderListOptions(options)
	if err != nil {
		return ListResult{}, err
	}
	var result ListResult
	err = r.client.WithWorkspaceReadOnlyTx(ctx, string(ws), "eventstream.list_session_events", func(tx *dbconnect.Tx) error {
		if err := ensureReadableSessionTx(ctx, tx, ws, sessionID); err != nil {
			return err
		}

		var token sessionEventsPageToken
		var hasPage bool
		if options.Page != "" {
			decoded, err := decodeSessionEventsPageToken(r.pageTokenSecret, options.Page, ws, sessionID, "", options)
			if err != nil {
				return err
			}
			token = decoded
			hasPage = true
		}

		orderSQL := "ASC"
		pagePredicate := ""
		args := []any{string(ws), sessionID}
		if options.Order == "desc" {
			orderSQL = "DESC"
			if hasPage {
				pagePredicate = "AND (e.insert_stream_position, e.event_id) < ($3, $4)"
				args = append(args, token.Position, token.EventID)
			}
		} else if hasPage {
			pagePredicate = "AND (e.insert_stream_position, e.event_id) > ($3, $4)"
			args = append(args, token.Position, token.EventID)
		}
		filterPredicate, filterArgs := sessionListFilterPredicate(options, len(args)+1)
		args = append(args, filterArgs...)
		limitArg := len(args) + 1
		args = append(args, options.Limit+1)

		query := fmt.Sprintf(
			`SELECT e.event_id, COALESCE(e.session_thread_id, ''), e.sequence, e.insert_stream_position, e.type, e.payload_json, e.processed_at, COALESCE(e.delivery_status, ''),
			        CASE WHEN t.role IS DISTINCT FROM 'main' THEN COALESCE(e.session_thread_id, '') ELSE '' END
			   FROM session_events e
			   LEFT JOIN session_threads t
			     ON t.workspace_id = e.workspace_id
			    AND t.session_id = e.session_id
			    AND t.id = e.session_thread_id
			  WHERE e.workspace_id = $1
			    AND e.session_id = $2
			    AND e.visibility = 'public'
			    AND e.session_visible = TRUE
			    AND (e.session_thread_id IS NULL OR (t.visibility = 'public' AND t.role <> 'approval_reviewer'))
			    %s
			    %s
			  ORDER BY e.insert_stream_position %s, e.event_id %s
			  LIMIT $%d`,
			pagePredicate,
			filterPredicate,
			orderSQL,
			orderSQL,
			limitArg,
		)
		rows, err := tx.Query(ctx, query, args...)
		if err != nil {
			return err
		}
		defer func() { _ = rows.Close() }()

		events, cursors, err := scanEventRows(rows, sessionID)
		if err != nil {
			return err
		}
		_ = rows.Close()
		more := len(events) > options.Limit
		if more {
			events = events[:options.Limit]
			cursors = cursors[:options.Limit]
		}
		rendered, err := r.renderWithinBoundTx(ctx, tx, ws, sessionID, eventPointers(events))
		if err != nil {
			return err
		}
		if rendered < len(events) {
			more = true
			events = events[:rendered]
			cursors = cursors[:rendered]
		}
		if more {
			last := cursors[len(cursors)-1]
			encoded, err := encodeSessionEventsPageToken(r.pageTokenSecret, sessionEventsPageToken{
				Version:      sessionEventsPageTokenVersion,
				Resource:     sessionEventsPageTokenResource,
				WorkspaceID:  string(ws),
				SessionID:    sessionID,
				ThreadID:     "",
				Order:        options.Order,
				Position:     last.position,
				EventID:      last.eventID,
				Types:        options.Types,
				CreatedAtGT:  options.CreatedAtGT,
				CreatedAtGTE: options.CreatedAtGTE,
				CreatedAtLT:  options.CreatedAtLT,
				CreatedAtLTE: options.CreatedAtLTE,
			})
			if err != nil {
				return err
			}
			result.NextPage = &encoded
		}
		result.Data = events
		return nil
	})
	if err != nil {
		return ListResult{}, err
	}
	return result, nil
}

func (r *PostgreSQLReader) ListThreadEvents(ctx context.Context, ws workspace.ID, sessionID string, threadID string, options ListOptions) (ListResult, error) {
	if err := validateThreadReaderScope(ws, sessionID, threadID); err != nil {
		return ListResult{}, err
	}
	if r == nil || r.client == nil {
		return ListResult{}, &httpapi.ValidationError{Message: "event stream reader is required"}
	}
	options, err := normalizeReaderListOptions(options)
	if err != nil {
		return ListResult{}, err
	}
	var result ListResult
	err = r.client.WithWorkspaceReadOnlyTx(ctx, string(ws), "eventstream.list_thread_events", func(tx *dbconnect.Tx) error {
		if err := ensureReadableThreadTx(ctx, tx, ws, sessionID, threadID); err != nil {
			return err
		}

		var token sessionEventsPageToken
		var hasPage bool
		if options.Page != "" {
			decoded, err := decodeSessionEventsPageToken(r.pageTokenSecret, options.Page, ws, sessionID, threadID, options)
			if err != nil {
				return err
			}
			token = decoded
			hasPage = true
		}

		orderSQL := "ASC"
		pagePredicate := ""
		args := []any{string(ws), sessionID, threadID}
		if options.Order == "desc" {
			orderSQL = "DESC"
			if hasPage {
				pagePredicate = "AND e.sequence < $4"
				args = append(args, token.Sequence)
			}
		} else if hasPage {
			pagePredicate = "AND e.sequence > $4"
			args = append(args, token.Sequence)
		}
		filterPredicate, filterArgs := sessionListFilterPredicate(options, len(args)+1)
		args = append(args, filterArgs...)
		limitArg := len(args) + 1
		args = append(args, options.Limit+1)

		query := fmt.Sprintf(
			`SELECT e.event_id, COALESCE(e.session_thread_id, ''), e.sequence, e.sequence, e.type, e.payload_json, e.processed_at, COALESCE(e.delivery_status, ''), ''
			   FROM session_events e
			  WHERE e.workspace_id = $1
			    AND e.session_id = $2
			    AND e.session_thread_id = $3
			    AND e.visibility = 'public'
			    %s
			    %s
			  ORDER BY e.sequence %s
			  LIMIT $%d`,
			pagePredicate,
			filterPredicate,
			orderSQL,
			limitArg,
		)
		rows, err := tx.Query(ctx, query, args...)
		if err != nil {
			return err
		}
		defer func() { _ = rows.Close() }()

		events, cursors, err := scanEventRows(rows, sessionID)
		if err != nil {
			return err
		}
		_ = rows.Close()
		more := len(events) > options.Limit
		if more {
			events = events[:options.Limit]
			cursors = cursors[:options.Limit]
		}
		rendered, err := r.renderWithinBoundTx(ctx, tx, ws, sessionID, eventPointers(events))
		if err != nil {
			return err
		}
		if rendered < len(events) {
			more = true
			events = events[:rendered]
			cursors = cursors[:rendered]
		}
		if more {
			encoded, err := encodeSessionEventsPageToken(r.pageTokenSecret, sessionEventsPageToken{
				Version:      sessionEventsPageTokenVersion,
				Resource:     sessionEventsPageTokenResource,
				WorkspaceID:  string(ws),
				SessionID:    sessionID,
				ThreadID:     threadID,
				Order:        options.Order,
				Sequence:     cursors[len(cursors)-1].sequence,
				Types:        options.Types,
				CreatedAtGT:  options.CreatedAtGT,
				CreatedAtGTE: options.CreatedAtGTE,
				CreatedAtLT:  options.CreatedAtLT,
				CreatedAtLTE: options.CreatedAtLTE,
			})
			if err != nil {
				return err
			}
			result.NextPage = &encoded
		}
		result.Data = events
		return nil
	})
	if err != nil {
		return ListResult{}, err
	}
	return result, nil
}

func (r *PostgreSQLReader) CurrentStreamPosition(ctx context.Context, ws workspace.ID, sessionID string) (int64, error) {
	if err := validateReaderScope(ws, sessionID); err != nil {
		return 0, err
	}
	if r == nil || r.client == nil {
		return 0, &httpapi.ValidationError{Message: "event stream reader is required"}
	}
	var position int64
	err := r.client.WithWorkspaceReadOnlyTx(ctx, string(ws), "eventstream.current_stream_position", func(tx *dbconnect.Tx) error {
		if err := ensureReadableSessionTx(ctx, tx, ws, sessionID); err != nil {
			return err
		}
		return tx.QueryRow(ctx, sessionFeedHeadQuery, string(ws), sessionID).Scan(&position)
	})
	if err != nil {
		return 0, err
	}
	return position, nil
}

func (r *PostgreSQLReader) CurrentThreadStreamPosition(ctx context.Context, ws workspace.ID, sessionID string, threadID string) (int64, error) {
	if err := validateThreadReaderScope(ws, sessionID, threadID); err != nil {
		return 0, err
	}
	if r == nil || r.client == nil {
		return 0, &httpapi.ValidationError{Message: "event stream reader is required"}
	}
	var position int64
	err := r.client.WithWorkspaceReadOnlyTx(ctx, string(ws), "eventstream.current_thread_stream_position", func(tx *dbconnect.Tx) error {
		if err := ensureReadableThreadTx(ctx, tx, ws, sessionID, threadID); err != nil {
			return err
		}
		return tx.QueryRow(ctx, threadFeedHeadQuery, string(ws), sessionID, threadID).Scan(&position)
	})
	if err != nil {
		return 0, err
	}
	return position, nil
}

const sessionFeedHeadQuery = `SELECT GREATEST(
  COALESCE((SELECT c.stream_position
     FROM session_event_stream_changes c
     JOIN session_events e
       ON e.workspace_id = c.workspace_id
      AND e.session_id = c.session_id
      AND e.session_thread_id IS NOT DISTINCT FROM c.session_thread_id
      AND e.event_id = c.event_id
      AND e.visibility = 'public'
     LEFT JOIN session_threads t
       ON t.workspace_id = c.workspace_id
      AND t.session_id = c.session_id
      AND t.id = c.session_thread_id
    WHERE c.workspace_id = $1
      AND c.session_id = $2
      AND c.visibility = 'public'
      AND c.session_visible = TRUE
      AND (c.session_thread_id IS NULL OR (t.visibility = 'public' AND t.role <> 'approval_reviewer'))
    ORDER BY c.stream_position DESC
    LIMIT 1), 0),
  COALESCE((SELECT r.pruned_through FROM session_event_feed_retention r
    WHERE r.workspace_id = $1 AND r.session_id = $2 AND r.feed_key = 'session'), 0))`

const threadFeedHeadQuery = `SELECT GREATEST(
  COALESCE((SELECT c.stream_position
     FROM session_event_stream_changes c
     JOIN session_events e
       ON e.workspace_id = c.workspace_id
      AND e.session_id = c.session_id
      AND e.session_thread_id = c.session_thread_id
      AND e.event_id = c.event_id
      AND e.visibility = 'public'
    WHERE c.workspace_id = $1
      AND c.session_id = $2
      AND c.session_thread_id = $3
      AND c.visibility = 'public'
    ORDER BY c.stream_position DESC
    LIMIT 1), 0),
  COALESCE((SELECT r.pruned_through FROM session_event_feed_retention r
    WHERE r.workspace_id = $1 AND r.session_id = $2 AND r.feed_key = 'thread:' || $3), 0))`

var ErrRetainedHistoryGap = errors.New("eventstream: retained history gap")

func (r *PostgreSQLReader) ListSessionEventChanges(ctx context.Context, ws workspace.ID, sessionID string, after int64, limit int) ([]StreamChange, error) {
	return r.listEventChanges(ctx, ReadScope{WorkspaceID: ws, SessionID: sessionID}, after, limit)
}

func (r *PostgreSQLReader) ListThreadEventChanges(ctx context.Context, ws workspace.ID, sessionID, threadID string, after int64, limit int) ([]StreamChange, error) {
	if err := validateThreadReaderScope(ws, sessionID, threadID); err != nil {
		return nil, err
	}
	return r.listEventChanges(ctx, ReadScope{WorkspaceID: ws, SessionID: sessionID, ThreadID: threadID}, after, limit)
}

func (r *PostgreSQLReader) listEventChanges(ctx context.Context, scope ReadScope, after int64, limit int) ([]StreamChange, error) {
	if err := validateReaderScope(scope.WorkspaceID, scope.SessionID); err != nil {
		return nil, err
	}
	if r == nil || r.client == nil {
		return nil, &httpapi.ValidationError{Message: "event stream reader is required"}
	}
	if limit <= 0 || limit > MaxStreamBatchSize {
		limit = MaxStreamBatchSize
	}
	var changes []StreamChange
	err := r.client.WithWorkspaceReadOnlyRepeatableReadTx(ctx, string(scope.WorkspaceID), "eventstream.list_event_changes", func(tx *dbconnect.Tx) error {
		feedKey := "session"
		if scope.ThreadID != "" {
			feedKey = "thread:" + scope.ThreadID
			if err := ensureReadableThreadTx(ctx, tx, scope.WorkspaceID, scope.SessionID, scope.ThreadID); err != nil {
				return err
			}
		} else {
			if err := ensureReadableSessionFeedTx(ctx, tx, scope.WorkspaceID, scope.SessionID, after); err != nil {
				return err
			}
		}
		var prunedThrough int64
		if err := tx.QueryRow(ctx, `SELECT pruned_through FROM session_event_feed_retention
   WHERE workspace_id = $1 AND session_id = $2 AND feed_key = $3`, string(scope.WorkspaceID), scope.SessionID, feedKey).Scan(&prunedThrough); err != nil && !dbconnect.IsNoRows(err) {
			return err
		}
		if prunedThrough > after {
			return ErrRetainedHistoryGap
		}
		rows, err := tx.Query(ctx, `SELECT c.stream_position, e.event_id, COALESCE(e.session_thread_id,''), e.sequence,e.type,
    CASE WHEN e.type = 'agent.message' AND e.model_request_id IS NOT NULL THEN NULL ELSE e.payload_json END,
    e.processed_at, COALESCE(e.delivery_status,''), COALESCE(e.model_request_id,''),
    COALESCE(started.event_id,''),COALESCE(started.insert_stream_position,0),COALESCE(request.request_kind,''),COALESCE(t.role,''),
    e.type = 'agent.message' AND e.model_request_id IS NOT NULL
   FROM session_event_stream_changes c
   JOIN session_events e ON e.workspace_id = c.workspace_id AND e.session_id = c.session_id
    AND e.session_thread_id IS NOT DISTINCT FROM c.session_thread_id AND e.event_id = c.event_id AND e.visibility = 'public'
   LEFT JOIN session_threads t ON t.workspace_id = c.workspace_id AND t.session_id = c.session_id AND t.id = c.session_thread_id
   LEFT JOIN session_events started ON started.workspace_id = e.workspace_id AND started.session_id = e.session_id
    AND started.session_thread_id = e.session_thread_id AND started.model_request_id = e.model_request_id AND started.type = 'span.model_request_start'
   LEFT JOIN session_model_requests request ON request.workspace_id = e.workspace_id AND request.session_id = e.session_id
    AND request.model_request_id = e.model_request_id
   WHERE c.workspace_id = $1 AND c.session_id = $2 AND c.visibility = 'public'
    AND (c.session_thread_id IS NULL OR (t.visibility = 'public' AND t.role <> 'approval_reviewer'))
    AND (($3 = '' AND c.session_visible = TRUE) OR c.session_thread_id = NULLIF($3,''))
    AND c.stream_position > $4 ORDER BY c.stream_position ASC LIMIT $5`, string(scope.WorkspaceID), scope.SessionID, scope.ThreadID, after, limit)
		if err != nil {
			return err
		}
		defer func() { _ = rows.Close() }()
		changes = []StreamChange{}
		for rows.Next() {
			var change StreamChange
			var payload sql.NullString
			var processedAt sql.NullTime
			if err := rows.Scan(&change.StreamPosition, &change.Event.ID, &change.Event.ThreadID, &change.Sequence, &change.Event.Type, &payload, &processedAt, &change.Event.DeliveryStatus, &change.ModelRequestID, &change.RequestStartEventID, &change.RequestStartStreamPosition, &change.RequestKind, &change.ThreadRole, &change.DeferredMessage); err != nil {
				return err
			}
			change.Event.SessionID = scope.SessionID
			if scope.ThreadID == "" && change.ThreadRole != "main" {
				change.Event.SubAgentThreadOnSessionFeed = change.Event.ThreadID
			}
			if payload.Valid {
				change.Event.Payload = []byte(payload.String)
			}
			if processedAt.Valid {
				formatted := processedAt.Time.UTC().Format(time.RFC3339Nano)
				change.Event.ProcessedAt = &formatted
			}
			changes = append(changes, change)
		}
		if err := rows.Err(); err != nil {
			return err
		}
		_ = rows.Close()
		events := make([]*Event, 0, len(changes))
		for index := range changes {
			events = append(events, &changes[index].Event)
		}
		rendered, err := r.renderWithinBoundTx(ctx, tx, scope.WorkspaceID, scope.SessionID, events)
		if err != nil {
			return err
		}
		clear(changes[rendered:])
		changes = changes[:rendered]
		return nil
	})
	if err != nil {
		return nil, err
	}
	return changes, nil
}

func ensureReadableSessionFeedTx(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, sessionID string, after int64) error {
	var readable bool
	err := tx.QueryRow(ctx, `SELECT lifecycle_state <> 'deleted' OR EXISTS (
  SELECT 1 FROM session_events e
   WHERE e.workspace_id=s.workspace_id AND e.session_id=s.id AND e.type='session.deleted'
     AND e.visibility='public' AND e.session_visible=TRUE AND e.insert_stream_position > $3
  ) FROM sessions s WHERE workspace_id=$1 AND id=$2`, string(ws), sessionID, after).Scan(&readable)
	if dbconnect.IsNoRows(err) || (err == nil && !readable) {
		return &httpapi.NotFoundError{Message: "session not found"}
	}
	return err
}

func ensureReadableSessionTx(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, sessionID string) error {
	var lifecycleState string
	err := tx.QueryRow(ctx,
		`SELECT lifecycle_state
		   FROM sessions
		  WHERE workspace_id = $1
		    AND id = $2`,
		string(ws),
		sessionID,
	).Scan(&lifecycleState)
	if dbconnect.IsNoRows(err) {
		return &httpapi.NotFoundError{Message: "session not found"}
	}
	if err != nil {
		return err
	}
	if lifecycleState == "deleted" {
		return &httpapi.NotFoundError{Message: "session not found"}
	}
	return nil
}

func ensureReadableThreadTx(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, sessionID string, threadID string) error {
	var lifecycleState string
	err := tx.QueryRow(ctx,
		`SELECT s.lifecycle_state
		   FROM sessions s
		   JOIN session_threads t
		     ON t.workspace_id = s.workspace_id
		    AND t.session_id = s.id
		  WHERE s.workspace_id = $1
		    AND s.id = $2
		    AND t.id = $3
		    AND t.visibility = 'public'
		    AND t.role <> 'approval_reviewer'`,
		string(ws),
		sessionID,
		threadID,
	).Scan(&lifecycleState)
	if dbconnect.IsNoRows(err) {
		return &httpapi.NotFoundError{Message: "session thread not found"}
	}
	if err != nil {
		return err
	}
	if lifecycleState == "deleted" {
		return &httpapi.NotFoundError{Message: "session thread not found"}
	}
	return nil
}

func eventPointers(events []Event) []*Event {
	pointers := make([]*Event, 0, len(events))
	for index := range events {
		pointers = append(pointers, &events[index])
	}
	return pointers
}

type eventRowCursor struct {
	sequence int64
	position int64
	threadID string
	eventID  string
}

func scanEventRows(rows interface {
	Next() bool
	Scan(dest ...any) error
	Err() error
}, sessionID string) ([]Event, []eventRowCursor, error) {
	events := []Event{}
	cursors := []eventRowCursor{}
	for rows.Next() {
		var event Event
		var sequence int64
		var position int64
		var payload string
		var processedAt sql.NullTime
		if err := rows.Scan(
			&event.ID,
			&event.ThreadID,
			&sequence,
			&position,
			&event.Type,
			&payload,
			&processedAt,
			&event.DeliveryStatus,
			&event.SubAgentThreadOnSessionFeed,
		); err != nil {
			return nil, nil, err
		}
		event.SessionID = sessionID
		event.Payload = []byte(payload)
		if processedAt.Valid {
			formatted := processedAt.Time.UTC().Format(time.RFC3339Nano)
			event.ProcessedAt = &formatted
		}
		events = append(events, event)
		cursors = append(cursors, eventRowCursor{sequence: sequence, position: position, threadID: event.ThreadID, eventID: event.ID})
	}
	if err := rows.Err(); err != nil {
		return nil, nil, err
	}
	return events, cursors, nil
}

func sessionListFilterPredicate(options ListOptions, firstPlaceholder int) (string, []any) {
	predicates := make([]string, 0)
	args := make([]any, 0)
	next := firstPlaceholder
	if len(options.Types) > 0 {
		placeholders := make([]string, 0, len(options.Types))
		for _, eventType := range options.Types {
			placeholders = append(placeholders, fmt.Sprintf("$%d", next))
			args = append(args, eventType)
			next++
		}
		predicates = append(predicates, fmt.Sprintf("AND e.type IN (%s)", joinSQLPlaceholders(placeholders)))
	}
	for _, filter := range []struct {
		value    string
		operator string
	}{
		{value: options.CreatedAtGT, operator: ">"},
		{value: options.CreatedAtGTE, operator: ">="},
		{value: options.CreatedAtLT, operator: "<"},
		{value: options.CreatedAtLTE, operator: "<="},
	} {
		if filter.value == "" {
			continue
		}
		predicates = append(predicates, fmt.Sprintf("AND e.created_at %s $%d", filter.operator, next))
		args = append(args, filter.value)
		next++
	}
	return joinSQLPredicates(predicates), args
}

func joinSQLPlaceholders(values []string) string {
	if len(values) == 0 {
		return ""
	}
	joined := values[0]
	for _, value := range values[1:] {
		joined += ", " + value
	}
	return joined
}

func joinSQLPredicates(values []string) string {
	if len(values) == 0 {
		return ""
	}
	joined := values[0]
	for _, value := range values[1:] {
		joined += "\n\t\t\t    " + value
	}
	return joined
}

func normalizeReaderListOptions(options ListOptions) (ListOptions, error) {
	if options.Limit <= 0 || options.Limit > maxListLimit {
		options.Limit = defaultListLimit
	}
	if options.Order == "" {
		options.Order = "asc"
	}
	if options.Order != "asc" && options.Order != "desc" {
		return ListOptions{}, &httpapi.ValidationError{Message: "order must be asc or desc"}
	}
	for _, eventType := range options.Types {
		if eventType == "" {
			return ListOptions{}, &httpapi.ValidationError{Message: "invalid query parameter"}
		}
	}
	for _, filter := range []struct {
		input  string
		output *string
	}{
		{input: options.CreatedAtGT, output: &options.CreatedAtGT},
		{input: options.CreatedAtGTE, output: &options.CreatedAtGTE},
		{input: options.CreatedAtLT, output: &options.CreatedAtLT},
		{input: options.CreatedAtLTE, output: &options.CreatedAtLTE},
	} {
		if filter.input == "" {
			continue
		}
		normalized, err := normalizeCreatedAtFilter(filter.input)
		if err != nil {
			return ListOptions{}, err
		}
		*filter.output = normalized
	}
	return options, nil
}

func validateReaderScope(ws workspace.ID, sessionID string) error {
	if ws == "" {
		return &httpapi.ValidationError{Message: "workspace_id is required"}
	}
	if sessionID == "" {
		return &httpapi.ValidationError{Message: "session_id is required"}
	}
	return nil
}

func validateThreadReaderScope(ws workspace.ID, sessionID string, threadID string) error {
	if err := validateReaderScope(ws, sessionID); err != nil {
		return err
	}
	if threadID == "" {
		return &httpapi.ValidationError{Message: "thread_id is required"}
	}
	return nil
}
