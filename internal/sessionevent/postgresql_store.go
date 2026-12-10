package sessionevent

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"github.com/tetral-ai/tetral/internal/blob"
	"github.com/tetral-ai/tetral/internal/childcontrol"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/dbnotify"
	"github.com/tetral-ai/tetral/internal/eventwire"
	"github.com/tetral-ai/tetral/internal/imagestore"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/runtimeinput"
	"github.com/tetral-ai/tetral/internal/sessioneventwrite"
	"github.com/tetral-ai/tetral/internal/storage"
	"github.com/tetral-ai/tetral/internal/workspace"
)

type PostgreSQLSessionEventStore struct {
	client                  *dbconnect.Client
	blobs                   blob.BlobStore
	beforeIdempotencyInsert func() error
}

type StoreOption func(*PostgreSQLSessionEventStore)

func WithAttachmentBlobs(blobs blob.BlobStore) StoreOption {
	return func(store *PostgreSQLSessionEventStore) { store.blobs = blobs }
}

func NewPostgreSQLStore(client *dbconnect.Client, options ...StoreOption) *PostgreSQLSessionEventStore {
	store := &PostgreSQLSessionEventStore{client: client}
	for _, option := range options {
		option(store)
	}
	return store
}

func (s *PostgreSQLSessionEventStore) uploadAttachments(ctx context.Context, workspaceID workspace.ID, events []preparedEvent) error {
	for eventIndex := range events {
		for attachmentIndex := range events[eventIndex].attachments {
			if s.blobs == nil {
				return errors.New("sessionevent: an attachment needs the blob store")
			}
			attachment := &events[eventIndex].attachments[attachmentIndex]
			upload, err := imagestore.Upload(ctx, s.client, s.blobs, workspaceID, attachment.mediaType, attachment.data, attachment.pdfPageCount)
			if err != nil {
				return err
			}
			attachment.upload = upload
		}
	}
	return nil
}

func preparedEventsHaveAttachments(events []preparedEvent) bool {
	for _, event := range events {
		if len(event.attachments) != 0 {
			return true
		}
	}
	return false
}

func (s *PostgreSQLSessionEventStore) replayLiveReceipt(ctx context.Context, workspaceID workspace.ID, sessionID string, events []preparedEvent, idempotency appendIdempotency) (*appendOutcome, error) {
	canonicalRequestHash, err := canonicalRequestHashForPreparedEvents(events)
	if err != nil {
		return nil, err
	}
	var outcome *appendOutcome
	err = s.client.WithWorkspaceTx(ctx, string(workspaceID), "sessionevent.replay_client_events", func(tx *dbconnect.Tx) error {
		if err := storage.AcquireSessionRuntimeMutationLock(ctx, tx, string(workspaceID), sessionID); err != nil {
			return err
		}
		if _, err := lockOpenSession(ctx, tx, workspaceID, sessionID); err != nil {
			return err
		}
		outcome, _, _, err = liveReceiptTx(ctx, tx, workspaceID, sessionID, idempotency.keyDigest, canonicalRequestHash)
		return err
	})
	return outcome, err
}

func liveReceiptTx(ctx context.Context, tx *dbconnect.Tx, workspaceID workspace.ID, sessionID string, keyDigest, canonicalRequestHash []byte) (*appendOutcome, bool, time.Time, error) {
	existing, found, err := readSessionEventIdempotency(ctx, tx, workspaceID, sessionID, keyDigest)
	if err != nil {
		return nil, false, time.Time{}, err
	}
	var admissionTime time.Time
	if err := tx.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&admissionTime); err != nil {
		return nil, false, time.Time{}, err
	}
	if !found || !admissionTime.Before(existing.createdAt.Add(idempotencyReceiptLifetime)) {
		return nil, found, admissionTime, nil
	}
	if !bytes.Equal(existing.canonicalRequestHash, canonicalRequestHash) {
		return nil, true, admissionTime, &ConflictError{Message: "idempotency key was used with a different request"}
	}
	replayedEvents, err := decodeSessionEventIdempotencyResponse(workspaceID, sessionID, existing.responseEventsJSON)
	if err != nil {
		return nil, true, admissionTime, err
	}
	return &appendOutcome{events: replayedEvents, replayed: true}, true, admissionTime, nil
}

func storedPayload(ctx context.Context, tx *dbconnect.Tx, workspaceID workspace.ID, sessionID, threadID string, event preparedEvent, admitted map[string]eventwire.ResolvedAttachment) (json.RawMessage, error) {
	if len(event.attachments) == 0 {
		return event.payload, nil
	}
	references := make([]imagestore.Reference, 0, len(event.attachments))
	for _, attachment := range event.attachments {
		reference, err := imagestore.Store(ctx, tx, workspaceID, attachment.upload, sessionID, threadID)
		if err != nil {
			return nil, err
		}
		admitted[reference.AttachmentID] = eventwire.ResolvedAttachment{MediaType: attachment.mediaType, Data: attachment.data}
		references = append(references, reference)
	}
	content := storedContent(event.content, event.attachments, references)
	if event.eventType == EventTypeUserCustomToolResult {
		return json.Marshal(customToolResultPayload{CustomToolUseID: event.toolUseEventID, Content: content, IsError: event.isError})
	}
	return json.Marshal(messagePayload{Content: content})
}

func (s *PostgreSQLSessionEventStore) AppendClientEvents(ctx context.Context, workspaceID workspace.ID, sessionID string, events []preparedEvent, idempotency appendIdempotency, settings appendSettings) (*appendOutcome, error) {
	if s == nil || s.client == nil {
		return nil, &ValidationError{Message: "session event store is required"}
	}
	if idempotency.supplied && preparedEventsHaveAttachments(events) {
		replayed, err := s.replayLiveReceipt(ctx, workspaceID, sessionID, events, idempotency)
		if err != nil || replayed != nil {
			return replayed, err
		}
	}
	if err := s.uploadAttachments(ctx, workspaceID, events); err != nil {
		return nil, err
	}
	var outcome *appendOutcome
	err := s.client.WithWorkspaceTx(ctx, string(workspaceID), "sessionevent.append_client_events", func(tx *dbconnect.Tx) error {
		if err := storage.AcquireSessionRuntimeMutationLock(ctx, tx, string(workspaceID), sessionID); err != nil {
			return err
		}
		admission, err := lockOpenSession(ctx, tx, workspaceID, sessionID)
		if err != nil {
			return err
		}
		runtimeStatus, err := lockSessionRuntimeStatus(ctx, tx, workspaceID, sessionID)
		if err != nil {
			return err
		}
		var canonicalRequestHash []byte
		var admissionTime time.Time
		if idempotency.supplied {
			canonicalRequestHash, err = canonicalRequestHashForPreparedEvents(events)
			if err != nil {
				return err
			}
			var found bool
			outcome, found, admissionTime, err = liveReceiptTx(ctx, tx, workspaceID, sessionID, idempotency.keyDigest, canonicalRequestHash)
			if err != nil || outcome != nil {
				return err
			}
			if found {
				if _, err := tx.Exec(ctx,
					`DELETE FROM session_event_idempotency_keys
					  WHERE workspace_id = $1 AND session_id = $2 AND idempotency_key_digest = $3`,
					string(workspaceID), sessionID, idempotency.keyDigest,
				); err != nil {
					return err
				}
			}
		}
		if admission.mainThreadArchived && preparedEventsContainType(events, EventTypeUserMessage) {
			return &ConflictError{Message: "session primary thread is archived"}
		}
		targetThreadIDsByEvent, err := resolveEventTargetThreadIDsForIdempotency(ctx, tx, workspaceID, sessionID, admission, events, settings.now)
		if err != nil {
			return err
		}
		for index, event := range events {
			if event.eventType == EventTypeUserInterrupt {
				continue
			}
			for _, targetThreadID := range targetThreadIDsByEvent[index] {
				closing, err := childcontrol.ThreadOrAncestorClosingTx(ctx, tx, string(workspaceID), sessionID, targetThreadID)
				if err != nil {
					return err
				}
				if closing {
					return &ConflictError{Message: "session thread is closing"}
				}
			}
		}
		if err := rejectMessageWhileApprovalPending(ctx, tx, workspaceID, sessionID, runtimeStatus, events); err != nil {
			return err
		}
		appended := make([]*Event, 0, len(events))
		sent := make([]*Event, 0, len(events))
		admitted := map[string]eventwire.ResolvedAttachment{}
		nextSequences := make(map[string]int64)
		for eventIndex, event := range events {
			sessionThreadIDs := targetThreadIDsByEvent[eventIndex]
			if event.eventType == EventTypeUserToolConfirmation {
				sessionThreadID, err := resolvePendingToolConfirmation(ctx, tx, workspaceID, sessionID, event.toolUseEventID, event.toolResult, event.denyMessage, settings.now)
				if err != nil {
					return err
				}
				if len(sessionThreadIDs) != 1 || sessionThreadIDs[0] != sessionThreadID {
					return errors.New("sessionevent: resolved tool confirmation target changed during admission")
				}
				sessionThreadIDs = []string{sessionThreadID}
			}
			if event.eventType == EventTypeUserCustomToolResult {
				sessionThreadID, err := resolvePendingCustomToolResult(ctx, tx, workspaceID, sessionID, event.toolUseEventID, settings.now)
				if err != nil {
					return err
				}
				if len(sessionThreadIDs) != 1 || sessionThreadIDs[0] != sessionThreadID {
					return errors.New("sessionevent: resolved custom tool result target changed during admission")
				}
			}
			for targetIndex, sessionThreadID := range sessionThreadIDs {
				eventID := event.id
				if targetIndex > 0 {
					eventID = NewEventID()
				}
				nextSequence, err := nextEventSequence(ctx, tx, workspaceID, sessionID, sessionThreadID, nextSequences)
				if err != nil {
					return err
				}
				payload, err := storedPayload(ctx, tx, workspaceID, sessionID, sessionThreadID, event, admitted)
				if err != nil {
					return err
				}
				sessionVisible := publicEventSessionVisible(event.eventType, sessionThreadID, admission.mainThreadID)
				if _, err := sessioneventwrite.InsertInitialTx(ctx, tx, sessioneventwrite.InitialEvent{
					WorkspaceID: string(workspaceID), SessionID: sessionID, SessionThreadID: sessionThreadID,
					EventID: eventID, Sequence: nextSequence, Type: event.eventType, PayloadJSON: string(payload),
					Visibility: "public", SessionVisible: sessionVisible, CreatedAt: settings.now,
				}); err != nil {
					return err
				}
				stored := &Event{
					ID:          eventID,
					WorkspaceID: workspaceID,
					SessionID:   sessionID,
					ThreadID:    sessionThreadID,
					Sequence:    nextSequence,
					Type:        event.eventType,
					Payload:     cloneRawMessage(payload),
					CreatedAt:   settings.now,
				}
				appended = append(appended, stored)
				if targetIndex == 0 {
					sent = append(sent, stored)
				}
			}
		}
		if idempotency.supplied {
			responseEventsJSON, err := encodeSessionEventIdempotencyResponse(sent)
			if err != nil {
				return err
			}
			if s.beforeIdempotencyInsert != nil {
				if err := s.beforeIdempotencyInsert(); err != nil {
					return err
				}
			}
			if _, err := tx.Exec(ctx,
				`INSERT INTO session_event_idempotency_keys (
				workspace_id, session_id, idempotency_key_digest, canonical_request_hash, response_events_json, created_at, updated_at
			) VALUES ($1, $2, $3, $4, $5, $6, $6)`,
				string(workspaceID),
				sessionID,
				idempotency.keyDigest,
				canonicalRequestHash,
				responseEventsJSON,
				admissionTime,
			); err != nil {
				return err
			}
		}
		if err := s.insertRuntimeInputs(ctx, tx, workspaceID, sessionID, appended, settings.now); err != nil {
			return err
		}
		if err := restartIdleClock(ctx, tx, workspaceID, sessionID, settings.now); err != nil {
			return err
		}
		outcome = &appendOutcome{events: sent, admitted: admitted}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return outcome, nil
}

func (s *PostgreSQLSessionEventStore) insertRuntimeInputs(ctx context.Context, tx *dbconnect.Tx, workspaceID workspace.ID, sessionID string, events []*Event, now time.Time) error {
	inserted := false
	for _, segment := range runtimeInputSegments(events) {
		if len(segment.events) == 0 {
			continue
		}
		ends, err := runtimeInputRowEnds(workspaceID, sessionID, segment)
		if err != nil {
			return err
		}
		offset := 0
		for _, end := range ends {
			chunk := segment.events[offset:end]
			offset = end
			runtimeInputID := NewRuntimeInputID()
			eventIDs := make([]string, 0, len(chunk))
			for _, event := range chunk {
				eventIDs = append(eventIDs, event.ID)
			}
			eventIDsJSON, err := json.Marshal(eventIDs)
			if err != nil {
				return err
			}
			contents := make([]json.RawMessage, 0, len(chunk))
			for _, event := range chunk {
				content := event.Payload
				if segment.inputKind == RuntimeInputKindCustomToolResult {
					if content, err = scriptContentOfCustomToolResult(event.Payload); err != nil {
						return err
					}
				}
				contents = append(contents, content)
			}
			contentJSON, err := runtimecontrol.InputContentJSON(contents...)
			if err != nil {
				return err
			}
			if err := runtimecontrol.InsertAcceptedClientInputTx(ctx, tx, runtimecontrol.AcceptedClientInput{
				WorkspaceID: string(workspaceID), SessionID: sessionID, SessionThreadID: chunk[0].ThreadID,
				RuntimeInputID: runtimeInputID, InputKind: segment.inputKind, EventIDsJSON: string(eventIDsJSON),
				ContentJSON: contentJSON, SequenceFrom: chunk[0].Sequence, SequenceTo: chunk[len(chunk)-1].Sequence, Now: now,
			}); err != nil {
				return err
			}
			inserted = true
		}
	}
	if !inserted {
		return nil
	}
	return dbnotify.NotifyDeliveryTx(ctx, tx)
}

func resolveEventTargetThreadIDs(ctx context.Context, tx *dbconnect.Tx, workspaceID workspace.ID, sessionID string, admission sessionAdmissionState, event preparedEvent, now time.Time) ([]string, error) {
	switch event.eventType {
	case EventTypeUserInterrupt:
		if event.targetThreadID != "" {
			threadID, err := resolveInterruptTargetThreadID(ctx, tx, workspaceID, sessionID, event.targetThreadID)
			if err != nil {
				return nil, err
			}
			return []string{threadID}, nil
		}
		return sessionInterruptTargetThreadIDs(ctx, tx, workspaceID, sessionID, admission.mainThreadID)
	case EventTypeUserToolConfirmation:
		threadID, err := resolvePendingToolConfirmation(ctx, tx, workspaceID, sessionID, event.toolUseEventID, event.toolResult, event.denyMessage, now)
		if err != nil {
			return nil, err
		}
		return []string{threadID}, nil
	default:
		return []string{admission.mainThreadID}, nil
	}
}

func resolveEventTargetThreadIDsForIdempotency(ctx context.Context, tx *dbconnect.Tx, workspaceID workspace.ID, sessionID string, admission sessionAdmissionState, events []preparedEvent, now time.Time) ([][]string, error) {
	targets := make([][]string, 0, len(events))
	for _, event := range events {
		var threadIDs []string
		var err error
		switch event.eventType {
		case EventTypeUserToolConfirmation:
			var threadID string
			threadID, err = resolvePendingToolConfirmationTarget(ctx, tx, workspaceID, sessionID, event.toolUseEventID)
			threadIDs = []string{threadID}
		case EventTypeUserCustomToolResult:
			var threadID string
			threadID, err = resolvePendingCustomToolResultTarget(ctx, tx, workspaceID, sessionID, event.toolUseEventID)
			threadIDs = []string{threadID}
		default:
			threadIDs, err = resolveEventTargetThreadIDs(ctx, tx, workspaceID, sessionID, admission, event, now)
		}
		if err != nil {
			return nil, err
		}
		targets = append(targets, append([]string(nil), threadIDs...))
	}
	return targets, nil
}

type canonicalPreparedEventForIdempotency struct {
	Type           string          `json:"type"`
	Payload        json.RawMessage `json:"payload"`
	TargetSelector string          `json:"target_selector"`
}

func canonicalRequestHashForPreparedEvents(events []preparedEvent) ([]byte, error) {
	canonical := make([]canonicalPreparedEventForIdempotency, 0, len(events))
	for _, event := range events {
		canonical = append(canonical, canonicalPreparedEventForIdempotency{
			Type:           event.eventType,
			Payload:        cloneRawMessage(event.payload),
			TargetSelector: preparedEventTargetSelector(event),
		})
	}
	encoded, err := json.Marshal(canonical)
	if err != nil {
		return nil, err
	}
	digest := sha256.Sum256(encoded)
	return digest[:], nil
}

func preparedEventTargetSelector(event preparedEvent) string {
	switch event.eventType {
	case EventTypeUserInterrupt:
		if event.targetThreadID == "" {
			return "session"
		}
		return "thread:" + event.targetThreadID
	case EventTypeUserToolConfirmation:
		return "tool_use:" + event.toolUseEventID
	case EventTypeUserCustomToolResult:
		return "custom_tool_use:" + event.toolUseEventID
	default:
		return "primary"
	}
}

func preparedEventsContainType(events []preparedEvent, eventType string) bool {
	for _, event := range events {
		if event.eventType == eventType {
			return true
		}
	}
	return false
}

func resolveInterruptTargetThreadID(ctx context.Context, tx *dbconnect.Tx, workspaceID workspace.ID, sessionID string, targetThreadID string) (string, error) {
	var threadID string
	if err := tx.QueryRow(ctx,
		`SELECT id
		   FROM session_threads
		  WHERE workspace_id = $1
		    AND session_id = $2
		    AND id = $3
		    AND visibility = 'public'
		    AND archived_at IS NULL`,
		string(workspaceID),
		sessionID,
		targetThreadID,
	).Scan(&threadID); dbconnect.IsNoRows(err) {
		return "", &NotFoundError{Message: "session thread not found"}
	} else if err != nil {
		return "", err
	}
	return threadID, nil
}

func sessionInterruptTargetThreadIDs(ctx context.Context, tx *dbconnect.Tx, workspaceID workspace.ID, sessionID string, mainThreadID string) ([]string, error) {
	rows, err := tx.Query(ctx,
		`SELECT id
		   FROM session_threads
		  WHERE workspace_id = $1
		    AND session_id = $2
		    AND role = 'subagent'
		    AND visibility = 'public'
		    AND archived_at IS NULL
		    AND status NOT IN ('closed_for_runtime', 'terminated', 'failed')
		  ORDER BY created_at ASC, id ASC`,
		string(workspaceID),
		sessionID,
	)
	if err != nil {
		return nil, err
	}
	var children []string
	for rows.Next() {
		var threadID string
		if err := rows.Scan(&threadID); err != nil {
			_ = rows.Close()
			return nil, err
		}
		children = append(children, threadID)
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	targets := []string{mainThreadID}
	for _, threadID := range children {
		ending, err := childcontrol.ThreadOrAncestorClosedOrCloseInProgressTx(ctx, tx, string(workspaceID), sessionID, threadID)
		if err != nil {
			return nil, err
		}
		if !ending {
			targets = append(targets, threadID)
		}
	}
	return targets, nil
}

type answerableCall struct {
	sessionThreadID string
	status          string
	custom          bool
}

func lockAnswerableCall(ctx context.Context, tx *dbconnect.Tx, workspaceID workspace.ID, sessionID string, toolUseEventID string) (answerableCall, bool, error) {
	var call answerableCall
	var routeCapability string
	err := tx.QueryRow(ctx,
		`SELECT p.session_thread_id, p.status, p.route_capability
		   FROM session_tool_calls p
		   JOIN session_threads t
		     ON t.workspace_id = p.workspace_id
		    AND t.session_id = p.session_id
		    AND t.id = p.session_thread_id
		  WHERE p.workspace_id = $1
		    AND p.session_id = $2
		    AND p.tool_use_event_id = $3
		    AND t.visibility = 'public'
		    AND t.archived_at IS NULL
		  FOR UPDATE OF p`,
		string(workspaceID),
		sessionID,
		toolUseEventID,
	).Scan(&call.sessionThreadID, &call.status, &routeCapability)
	if dbconnect.IsNoRows(err) {
		return answerableCall{}, false, nil
	}
	if err != nil {
		return answerableCall{}, false, err
	}
	call.custom = routeCapability == runtimecontrol.RouteCustomTool
	return call, true, nil
}

func resolvePendingToolConfirmationTarget(ctx context.Context, tx *dbconnect.Tx, workspaceID workspace.ID, sessionID string, toolUseEventID string) (string, error) {
	call, found, err := lockAnswerableCall(ctx, tx, workspaceID, sessionID, toolUseEventID)
	if err != nil {
		return "", err
	}
	if !found || call.custom {
		return "", &ConflictError{Message: "pending approval not found"}
	}
	return call.sessionThreadID, nil
}

func resolvePendingCustomToolResultTarget(ctx context.Context, tx *dbconnect.Tx, workspaceID workspace.ID, sessionID string, customToolUseID string) (string, error) {
	call, found, err := lockAnswerableCall(ctx, tx, workspaceID, sessionID, customToolUseID)
	if err != nil {
		return "", err
	}
	if !found || !call.custom {
		return "", &ConflictError{Message: "pending custom tool call not found"}
	}
	return call.sessionThreadID, nil
}

func resolvePendingCustomToolResult(ctx context.Context, tx *dbconnect.Tx, workspaceID workspace.ID, sessionID string, customToolUseID string, now time.Time) (string, error) {
	sessionThreadID, err := resolvePendingCustomToolResultTarget(ctx, tx, workspaceID, sessionID, customToolUseID)
	if err != nil {
		return "", err
	}
	accepted, err := runtimecontrol.AcceptCustomToolResultTx(ctx, tx, string(workspaceID), sessionID, customToolUseID, now)
	if err != nil {
		return "", err
	}
	if !accepted {
		return "", &ConflictError{Message: "custom tool call is not pending"}
	}
	return sessionThreadID, nil
}

type runtimeInputSegment struct {
	inputKind string
	events    []*Event
}

func runtimeInputRowEnds(workspaceID workspace.ID, sessionID string, segment runtimeInputSegment) ([]int, error) {
	if segment.inputKind != RuntimeInputKindMessages {
		return runtimecontrol.CountRowEnds(len(segment.events), runtimeinput.MaxEventRefs), nil
	}
	items := make([]json.RawMessage, 0, len(segment.events))
	for _, event := range segment.events {
		items = append(items, event.Payload)
	}
	return runtimecontrol.MessageRowEnds(string(workspaceID), sessionID, segment.events[0].ThreadID, items, runtimeinput.MaxEventRefs)
}

func runtimeInputSegments(events []*Event) []runtimeInputSegment {
	var segments []runtimeInputSegment
	for _, event := range events {
		if event == nil {
			continue
		}
		inputKind := runtimeInputKindForEventType(event.Type)
		if inputKind == "" {
			continue
		}
		last := len(segments) - 1
		if last < 0 ||
			inputKind != RuntimeInputKindMessages ||
			segments[last].inputKind != inputKind ||
			segments[last].events[0].ThreadID != event.ThreadID ||
			segments[last].events[len(segments[last].events)-1].Sequence+1 != event.Sequence {
			segments = append(segments, runtimeInputSegment{inputKind: inputKind})
			last = len(segments) - 1
		}
		segments[last].events = append(segments[last].events, event)
	}
	return segments
}

func runtimeInputKindForEventType(eventType string) string {
	switch eventType {
	case EventTypeUserMessage:
		return RuntimeInputKindMessages
	case EventTypeUserInterrupt:
		return RuntimeInputKindInterruptControl
	case EventTypeUserToolConfirmation:
		return RuntimeInputKindToolConfirmation
	case EventTypeUserCustomToolResult:
		return RuntimeInputKindCustomToolResult
	default:
		return ""
	}
}

func publicEventSessionVisible(eventType string, sessionThreadID string, mainThreadID string) bool {
	if sessionThreadID == "" || sessionThreadID == mainThreadID {
		return true
	}
	switch eventType {
	case "agent.thread_message_sent",
		"agent.thread_message_received",
		"session.thread_created",
		"session.thread_status_running",
		"session.thread_status_idle",
		"session.thread_status_rescheduled",
		"session.thread_status_terminated",
		EventTypeUserToolConfirmation,
		EventTypeUserCustomToolResult:
		return true
	default:
		return false
	}
}

func rejectMessageWhileApprovalPending(ctx context.Context, tx *dbconnect.Tx, workspaceID workspace.ID, sessionID string, runtimeStatus sessionRuntimeStatusAdmissionState, events []preparedEvent) error {
	hasMessage := false
	for _, event := range events {
		if event.eventType == EventTypeUserMessage {
			hasMessage = true
			break
		}
	}
	if !hasMessage || runtimeStatus.status != "idle" {
		return nil
	}
	var exists bool
	if err := tx.QueryRow(ctx,
		`SELECT EXISTS (
			SELECT 1
			  FROM session_tool_calls p
			 WHERE p.workspace_id = $1
			   AND p.session_id = $2
			   AND p.status = 'pending'
		)`,
		string(workspaceID),
		sessionID,
	).Scan(&exists); err != nil {
		return err
	}
	if exists {
		return &ConflictError{Message: "session has a pending approval"}
	}
	return nil
}

func resolvePendingToolConfirmation(ctx context.Context, tx *dbconnect.Tx, workspaceID workspace.ID, sessionID string, toolUseEventID string, decision string, denyMessage string, now time.Time) (string, error) {
	call, found, err := lockAnswerableCall(ctx, tx, workspaceID, sessionID, toolUseEventID)
	if err != nil {
		return "", err
	}
	if !found || call.custom {
		return "", &ConflictError{Message: "pending approval not found"}
	}
	sessionThreadID := call.sessionThreadID
	if call.status != "pending" {
		return "", &ConflictError{Message: "pending approval is not pending"}
	}
	var storedDenyMessage any
	if decision == string(ToolConfirmationResultDeny) && denyMessage != "" {
		storedDenyMessage = denyMessage
	}
	resolved, err := runtimecontrol.ResolvePendingToolConfirmationTx(ctx, tx, string(workspaceID), sessionID, toolUseEventID, decision, storedDenyMessage, now)
	if err != nil {
		return "", err
	}
	if !resolved {
		return "", &ConflictError{Message: "pending approval is not pending"}
	}
	return sessionThreadID, nil
}

const idempotencyReceiptLifetime = 24 * time.Hour

type storedSessionEventIdempotency struct {
	canonicalRequestHash []byte
	responseEventsJSON   string
	createdAt            time.Time
}

func readSessionEventIdempotency(ctx context.Context, tx *dbconnect.Tx, workspaceID workspace.ID, sessionID string, keyDigest []byte) (storedSessionEventIdempotency, bool, error) {
	row := tx.QueryRow(ctx,
		`SELECT canonical_request_hash, response_events_json, created_at
		   FROM session_event_idempotency_keys
		  WHERE workspace_id = $1
		    AND session_id = $2
		    AND idempotency_key_digest = $3
		  FOR UPDATE`,
		string(workspaceID),
		sessionID,
		keyDigest,
	)
	var existing storedSessionEventIdempotency
	if err := row.Scan(&existing.canonicalRequestHash, &existing.responseEventsJSON, &existing.createdAt); dbconnect.IsNoRows(err) {
		return storedSessionEventIdempotency{}, false, nil
	} else if err != nil {
		return storedSessionEventIdempotency{}, false, err
	}
	return existing, true, nil
}

type sessionEventIdempotencyResponseEvent struct {
	ID              string          `json:"id"`
	SessionThreadID string          `json:"session_thread_id,omitempty"`
	Sequence        int64           `json:"sequence"`
	Type            string          `json:"type"`
	Payload         json.RawMessage `json:"payload_json"`
	CreatedAt       string          `json:"created_at"`
}

func encodeSessionEventIdempotencyResponse(events []*Event) (string, error) {
	response := make([]sessionEventIdempotencyResponseEvent, 0, len(events))
	for _, event := range events {
		if event == nil {
			continue
		}
		response = append(response, sessionEventIdempotencyResponseEvent{
			ID:              event.ID,
			SessionThreadID: event.ThreadID,
			Sequence:        event.Sequence,
			Type:            event.Type,
			Payload:         cloneRawMessage(event.Payload),
			CreatedAt:       event.CreatedAt.UTC().Format(time.RFC3339Nano),
		})
	}
	body, err := json.Marshal(response)
	if err != nil {
		return "", err
	}
	return string(body), nil
}

func decodeSessionEventIdempotencyResponse(workspaceID workspace.ID, sessionID string, raw string) ([]*Event, error) {
	var stored []sessionEventIdempotencyResponseEvent
	if err := json.Unmarshal([]byte(raw), &stored); err != nil {
		return nil, err
	}
	events := make([]*Event, 0, len(stored))
	for _, event := range stored {
		createdAt, err := time.Parse(time.RFC3339Nano, event.CreatedAt)
		if err != nil {
			return nil, err
		}
		events = append(events, &Event{
			ID:          event.ID,
			WorkspaceID: workspaceID,
			SessionID:   sessionID,
			ThreadID:    event.SessionThreadID,
			Sequence:    event.Sequence,
			Type:        event.Type,
			Payload:     cloneRawMessage(event.Payload),
			CreatedAt:   createdAt,
		})
	}
	return events, nil
}

type sessionAdmissionState struct {
	mainThreadID       string
	mainThreadArchived bool
}

func lockOpenSession(ctx context.Context, tx *dbconnect.Tx, workspaceID workspace.ID, sessionID string) (sessionAdmissionState, error) {
	row := tx.QueryRow(ctx,
		`SELECT status, lifecycle_state, archived_at, main_thread_id,
		        EXISTS (
		          SELECT 1
		            FROM session_threads t
		           WHERE t.workspace_id = sessions.workspace_id
		             AND t.session_id = sessions.id
		             AND t.id = sessions.main_thread_id
		             AND t.archived_at IS NOT NULL
		        )
		   FROM sessions
		  WHERE workspace_id = $1 AND id = $2
		  FOR UPDATE`,
		string(workspaceID),
		sessionID,
	)
	var status string
	var lifecycleState string
	var archivedAt sql.NullTime
	var mainThreadID sql.NullString
	var mainThreadArchived bool
	if err := row.Scan(&status, &lifecycleState, &archivedAt, &mainThreadID, &mainThreadArchived); dbconnect.IsNoRows(err) {
		return sessionAdmissionState{}, &NotFoundError{Message: "session not found"}
	} else if err != nil {
		return sessionAdmissionState{}, err
	}
	if archivedAt.Valid || lifecycleState == "archived" {
		return sessionAdmissionState{}, &ConflictError{Message: "session is archived"}
	}
	if lifecycleState == "deleted" {
		return sessionAdmissionState{}, &NotFoundError{Message: "session not found"}
	}
	if lifecycleState != "active" {
		return sessionAdmissionState{}, &ConflictError{Message: "session lifecycle transition is in progress"}
	}
	if status == "terminated" {
		return sessionAdmissionState{}, &ConflictError{Message: "session is terminated"}
	}
	if !mainThreadID.Valid || mainThreadID.String == "" {
		return sessionAdmissionState{}, errors.New("sessionevent: session main_thread_id invariant missing")
	}
	return sessionAdmissionState{mainThreadID: mainThreadID.String, mainThreadArchived: mainThreadArchived}, nil
}

type sessionRuntimeStatusAdmissionState struct {
	status string
}

func lockSessionRuntimeStatus(ctx context.Context, tx *dbconnect.Tx, workspaceID workspace.ID, sessionID string) (sessionRuntimeStatusAdmissionState, error) {
	var state sessionRuntimeStatusAdmissionState
	if err := tx.QueryRow(ctx,
		`SELECT status
		   FROM session_runtime_status
		  WHERE workspace_id = $1 AND session_id = $2
		  FOR UPDATE`,
		string(workspaceID),
		sessionID,
	).Scan(&state.status); dbconnect.IsNoRows(err) {
		return sessionRuntimeStatusAdmissionState{}, errors.New("sessionevent: session_runtime_status invariant missing")
	} else if err != nil {
		return sessionRuntimeStatusAdmissionState{}, err
	}
	return state, nil
}

func restartIdleClock(ctx context.Context, tx *dbconnect.Tx, workspaceID workspace.ID, sessionID string, now time.Time) error {
	_, err := tx.Exec(ctx,
		`UPDATE session_runtime_status
		    SET cleanup_after = NULL, updated_at = $3
		  WHERE workspace_id = $1 AND session_id = $2 AND cleanup_after IS NOT NULL`,
		string(workspaceID),
		sessionID,
		now,
	)
	return err
}

func nextEventSequence(ctx context.Context, tx *dbconnect.Tx, workspaceID workspace.ID, sessionID string, sessionThreadID string, nextSequences map[string]int64) (int64, error) {
	if nextSequence, ok := nextSequences[sessionThreadID]; ok {
		nextSequence++
		nextSequences[sessionThreadID] = nextSequence
		return nextSequence, nil
	}
	latestSequence, err := maxEventSequence(ctx, tx, workspaceID, sessionID, sessionThreadID)
	if err != nil {
		return 0, err
	}
	nextSequence := latestSequence + 1
	nextSequences[sessionThreadID] = nextSequence
	return nextSequence, nil
}

func maxEventSequence(ctx context.Context, tx *dbconnect.Tx, workspaceID workspace.ID, sessionID string, sessionThreadID string) (int64, error) {
	var latestSequence int64
	if err := tx.QueryRow(ctx,
		`SELECT COALESCE(MAX(sequence), 0)
		   FROM session_events
		  WHERE workspace_id = $1
		    AND session_id = $2
		    AND session_thread_id IS NOT DISTINCT FROM $3`,
		string(workspaceID),
		sessionID,
		nullableString(sessionThreadID),
	).Scan(&latestSequence); err != nil {
		return 0, err
	}
	return latestSequence, nil
}

func cloneRawMessage(raw json.RawMessage) json.RawMessage {
	return append(json.RawMessage(nil), raw...)
}

func nullableString(value string) any {
	if value == "" {
		return nil
	}
	return value
}
