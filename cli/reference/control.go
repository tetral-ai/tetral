package reference

import (
	"bytes"
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/tetral-ai/tetral/cli/reference/wire"
)

type fault struct {
	Endpoint  string `json:"endpoint"`
	MessageID string `json:"message_id"`

	DriveID       string `json:"drive_id"`
	ContentSha256 string `json:"content_sha256"`

	SessionID string `json:"session_id"`

	Action  string `json:"action"`
	DelayMs int64  `json:"delay_ms"`

	BytesPerSecond int64           `json:"bytes_per_second"`
	Code           string          `json:"code"`
	Status         int             `json:"status"`
	Body           json.RawMessage `json:"body"`

	RetryAfterS   int64    `json:"retry_after_s"`
	MissingSha256 []string `json:"missing_sha256"`

	OutsideContract bool `json:"outside_contract"`

	Count int `json:"count"`
}

func (injected *fault) refusal() *refusal {
	missing := make([]wire.Sha256, len(injected.MissingSha256))
	for index, hash := range injected.MissingSha256 {
		missing[index] = wire.Sha256(hash)
	}
	return &refusal{
		code: injected.Code, message: "injected by the answer control", status: injected.Status,
		missing: missing, retryAfter: injected.RetryAfterS, outsideContract: injected.OutsideContract,
	}
}

func (refusal *refusal) inContract(endpoint string) error {
	status, body := refusal.encoded()
	if status >= 500 {
		return nil
	}
	transfer := wire.DriveTransferEndpoint(endpoint)
	if !slices.Contains(wire.DriveTransferEndpoints, transfer) {
		_, err := wire.DecodeClientError(status, body)
		return err
	}
	if _, err := wire.DecodeDriveTransferError(transfer, status, body); err != nil {
		return err
	}
	if refusal.code == "rate_limited" {
		headers, _ := json.Marshal(map[string]string{"Retry-After": strconv.FormatInt(refusal.retryAfter, 10)})
		_, err := wire.Decode[wire.RateLimitedResponseHeaders](headers)
		return err
	}
	return nil
}

func (server *Server) takeFault(endpoint, messageID, sessionID, driveID, content string, throttle bool) *fault {
	for index, candidate := range server.faults {
		if candidate.Endpoint != endpoint || (candidate.MessageID != "" && candidate.MessageID != messageID) ||
			(candidate.SessionID != "" && candidate.SessionID != sessionID) ||
			(candidate.DriveID != "" && candidate.DriveID != driveID) ||
			(candidate.ContentSha256 != "" && candidate.ContentSha256 != content) ||
			(candidate.Action == "throttle") != throttle || candidate.Action == "hold_request" {
			continue
		}
		candidate.Count--
		if candidate.Count <= 0 {
			server.faults = slices.Delete(server.faults, index, index+1)
		}
		return candidate
	}
	return nil
}

func (server *Server) takeHold(endpoint, driveID, content string) *fault {
	for index, candidate := range server.faults {
		if candidate.Endpoint != endpoint || candidate.Action != "hold_request" ||
			(candidate.DriveID != "" && candidate.DriveID != driveID) ||
			(candidate.ContentSha256 != "" && candidate.ContentSha256 != content) {
			continue
		}
		candidate.Count--
		if candidate.Count <= 0 {
			server.faults = slices.Delete(server.faults, index, index+1)
		}
		return candidate
	}
	return nil
}

type serverLog struct {
	requests []requestLog
	received []receivedMessage
	events   []sentEvent
}

type requestLog struct {
	At           time.Time         `json:"at"`
	Method       string            `json:"method"`
	Endpoint     string            `json:"endpoint"`
	Query        map[string]string `json:"query,omitempty"`
	ConnectionID string            `json:"connection_id,omitempty"`
	MessageID    string            `json:"message_id,omitempty"`

	BindingID     string `json:"binding_id,omitempty"`
	DriveID       string `json:"drive_id,omitempty"`
	ContentSha256 string `json:"content_sha256,omitempty"`
	Range         string `json:"range,omitempty"`

	CredentialID string `json:"credential_id,omitempty"`
	Traceparent  string `json:"traceparent,omitempty"`

	BodySHA256 string `json:"body_sha256,omitempty"`

	BodyBytes int    `json:"body_bytes,omitempty"`
	Status    int    `json:"status"`
	Code      string `json:"code,omitempty"`
}

type receivedMessage struct {
	Endpoint     string `json:"endpoint"`
	ConnectionID string `json:"connection_id"`
	MessageID    string `json:"message_id"`
	Traceparent  string `json:"traceparent,omitempty"`

	DriveID string          `json:"drive_id,omitempty"`
	Body    json.RawMessage `json:"body"`
}

type sentEvent struct {
	ConnectionID string `json:"connection_id"`
	Stream       int    `json:"stream"`
	MessageID    string `json:"message_id"`
	Type         string `json:"type"`

	data []byte
}

func (server *Server) ControlHandler() http.Handler {
	controls := map[string]func(json.RawMessage) (any, error){
		"credential":                server.controlCredential,
		"prepare":                   server.controlInstruction("session.prepare"),
		"close":                     server.controlInstruction("session.close"),
		"drives":                    server.controlInstruction("session.drives"),
		"execute":                   server.controlInstruction("tool.execute"),
		"stdin":                     server.controlInstruction("tool.stdin"),
		"cancel":                    server.controlInstruction("tool.cancel"),
		"mcp_call":                  server.controlInstruction("mcp.call"),
		"send":                      server.controlSend,
		"events":                    server.controlEvents,
		"answer":                    server.controlAnswer,
		"dispatch_before_ready_ack": server.controlEarlyDispatch,
		"sent_event":                server.controlSentEvent,
		"break_stream":              server.controlBreakStream,
		"clock":                     server.controlClock,
		"drive_commit":              server.controlDriveCommit,
		"drive_limits":              server.controlDriveLimits,
		"drive_remove_version":      server.controlDriveRemoveVersion,
		"drive_expire":              server.controlDriveExpire,
		"drive_budget":              server.controlDriveBudget,
		"drive_state":               server.controlDriveState,
		"state":                     func(json.RawMessage) (any, error) { return server.snapshot(), nil },
		"traffic":                   func(json.RawMessage) (any, error) { return server.traffic.snapshot(), nil },
	}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /control/{name}", func(w http.ResponseWriter, request *http.Request) {
		control, known := controls[request.PathValue("name")]
		if !known {
			http.Error(w, "unknown control", http.StatusNotFound)
			return
		}
		body, err := io.ReadAll(request.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if len(strings.TrimSpace(string(body))) == 0 {
			body = []byte("{}")
		}
		result, err := control(body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(result)
	})
	return mux
}

func decodeControl(body json.RawMessage, target any) error {
	decoder := json.NewDecoder(strings.NewReader(string(body)))
	decoder.DisallowUnknownFields()
	return decoder.Decode(target)
}

func (server *Server) controlCredential(body json.RawMessage) (any, error) {
	var input struct {
		Action       string     `json:"action"`
		Credential   Credential `json:"credential"`
		CredentialID string     `json:"credential_id"`
		Renew        bool       `json:"renew"`
	}
	if err := decodeControl(body, &input); err != nil {
		return nil, err
	}
	server.mu.Lock()
	defer server.mu.Unlock()
	switch input.Action {
	case "add":
		if err := server.addCredential(input.Credential); err != nil {
			return nil, err
		}
		if input.Renew {
			if input.Credential.State != "pending" {
				return nil, errors.New("only a pending credential is offered for renewal")
			}
			server.offerRenewal(server.credentials[input.Credential.CredentialID])
		}
	case "revoke", "expire":
		found := server.credentials[input.CredentialID]
		if found == nil {
			return nil, fmt.Errorf("no credential %q", input.CredentialID)
		}
		found.State = map[string]string{"revoke": "revoked", "expire": "expired"}[input.Action]
	default:
		return nil, fmt.Errorf("unknown credential action %q", input.Action)
	}
	return map[string]any{}, nil
}

func (server *Server) controlInstruction(kind string) func(json.RawMessage) (any, error) {
	return func(body json.RawMessage) (any, error) {
		var input struct {
			InstanceID      string                     `json:"instance_id"`
			Payload         json.RawMessage            `json:"payload"`
			MessageID       string                     `json:"message_id"`
			Traceparent     string                     `json:"traceparent"`
			Extra           map[string]json.RawMessage `json:"extra"`
			OutsideContract bool                       `json:"outside_contract"`
		}
		if err := decodeControl(body, &input); err != nil {
			return nil, err
		}
		server.mu.Lock()
		defer server.mu.Unlock()
		conn := server.live(input.InstanceID)
		if conn == nil {
			return nil, fmt.Errorf("instance %q has no live connection", input.InstanceID)
		}
		instruction, err := server.issue(conn, instructionSpec{
			Type: kind, Payload: input.Payload, MessageID: input.MessageID, Traceparent: input.Traceparent,
			Extra: input.Extra, OutsideContract: input.OutsideContract,
		}, false)
		if err != nil {
			return nil, err
		}
		_, sent := conn.issued[instruction.messageID]
		return map[string]any{"connection_id": conn.id, "message_id": instruction.messageID, "queued": !sent}, nil
	}
}

func (server *Server) controlSend(body json.RawMessage) (any, error) {
	var input struct {
		InstanceID      string          `json:"instance_id"`
		Event           json.RawMessage `json:"event"`
		Data            *string         `json:"data"`
		Resend          string          `json:"resend"`
		Count           int             `json:"count"`
		OutsideContract bool            `json:"outside_contract"`
	}
	if err := decodeControl(body, &input); err != nil {
		return nil, err
	}

	var event []byte
	if len(input.Event) > 0 {
		var compact bytes.Buffer
		if err := json.Compact(&compact, input.Event); err != nil {
			return nil, err
		}
		event = compact.Bytes()
	}
	given := event
	if input.Data != nil {
		given = []byte(*input.Data)
	}
	if input.Resend == "" && !input.OutsideContract {
		if _, err := wire.Decode[wire.Downstream](given); err != nil {
			return nil, err
		}
	}
	if input.Count > 1 {
		if input.Data != nil {
			return nil, errors.New("send with count takes an event, not data")
		}
		if input.Resend != "" {
			return nil, errors.New("send with count takes an event, not resend")
		}
		return server.sendRepeated(input.InstanceID, event, input.Count)
	}
	server.mu.Lock()
	defer server.mu.Unlock()
	conn := server.live(input.InstanceID)
	if conn == nil || conn.stream == nil {
		return nil, fmt.Errorf("instance %q has no open stream", input.InstanceID)
	}
	var data []byte
	switch {
	case input.Resend != "":
		instruction := conn.issued[input.Resend]
		if instruction == nil {
			return nil, fmt.Errorf("no issued instruction %q", input.Resend)
		}
		data = instruction.envelope
	case given != nil:
		data = given
	default:
		return nil, errors.New("send needs event, data or resend")
	}
	var fields struct {
		MessageID string `json:"message_id"`
		Type      string `json:"type"`
	}
	_ = json.Unmarshal(data, &fields)
	conn.stream.send(data, fields.MessageID, fields.Type)
	return map[string]any{"connection_id": conn.id}, nil
}

func (server *Server) sendRepeated(instanceID string, data []byte, count int) (any, error) {
	if len(data) == 0 {
		return nil, errors.New("send with count needs event")
	}
	var fields struct {
		MessageID string `json:"message_id"`
		Type      string `json:"type"`
	}
	_ = json.Unmarshal(data, &fields)
	server.mu.Lock()
	defer server.mu.Unlock()
	conn := server.live(instanceID)
	if conn == nil || conn.stream == nil {
		return nil, fmt.Errorf("instance %q has no open stream", instanceID)
	}
	for range count {
		conn.stream.send(data, fields.MessageID, fields.Type)
	}
	return map[string]any{"sent": count}, nil
}

type eventsMode struct {
	name string

	until time.Time

	dataBytes       int
	outsideContract bool
}

func (server *Server) controlEvents(body json.RawMessage) (any, error) {
	var input struct {
		Mode      string `json:"mode"`
		Count     int    `json:"count"`
		DelayMs   int64  `json:"delay_ms"`
		DataBytes int    `json:"data_bytes"`

		OutsideContract bool `json:"outside_contract"`
	}
	if err := decodeControl(body, &input); err != nil {
		return nil, err
	}
	switch {
	case input.Mode == "delay_connected" && input.DelayMs <= 0:
		return nil, errors.New("delay_connected needs delay_ms above 0")
	case input.Mode == "pad_connected" && input.DataBytes <= 0:
		return nil, errors.New("pad_connected needs data_bytes above 0")
	case !slices.Contains([]string{"hold_headers", "headers_only", "comments_only", "delay_connected", "pad_connected"}, input.Mode):
		return nil, fmt.Errorf("unknown events mode %q", input.Mode)
	}

	mode := eventsMode{
		name: input.Mode, until: server.clock.Now().Add(time.Duration(input.DelayMs) * time.Millisecond),
		dataBytes: input.DataBytes, outsideContract: input.OutsideContract,
	}
	server.mu.Lock()
	defer server.mu.Unlock()
	for range max(input.Count, 1) {
		server.eventsModes = append(server.eventsModes, mode)
	}
	return map[string]any{}, nil
}

func (server *Server) controlAnswer(body json.RawMessage) (any, error) {
	var input fault
	if err := decodeControl(body, &input); err != nil {
		return nil, err
	}
	server.mu.Lock()
	defer server.mu.Unlock()
	switch input.Action {
	case "release":
		server.releaseHeld(func(hold *heldAnswer) bool {
			return hold.Until.IsZero() && (input.Endpoint == "" || hold.Endpoint == input.Endpoint) &&
				(input.DriveID == "" || hold.DriveID == input.DriveID) &&
				(input.MessageID == "" || hold.MessageID == input.MessageID)
		})
		return map[string]any{}, nil
	case "clear":
		server.faults = slices.DeleteFunc(server.faults, func(pending *fault) bool {
			return (input.Endpoint == "" || pending.Endpoint == input.Endpoint) &&
				(input.DriveID == "" || pending.DriveID == input.DriveID)
		})
		return map[string]any{}, nil
	case "drop", "withhold", "wrong_identity", "without_accepted", "schema_fail":
	case "hold_request":
		if input.MessageID != "" {
			return nil, errors.New("a hold_request matches an endpoint only, since it applies before the body is decoded")
		}
	case "delay":
		if input.DelayMs <= 0 {
			return nil, errors.New("a delay needs delay_ms above 0")
		}
	case "throttle":
		if input.BytesPerSecond <= 0 || input.MessageID != "" {
			return nil, errors.New("a throttle needs bytes_per_second above 0 and no message_id")
		}
	case "error":
		switch {
		case input.Code == "":
			return nil, errors.New("an error answer needs a code")
		case input.Status == 0 && wire.ErrorCode(input.Code).Status() == 0:
			return nil, fmt.Errorf("an error answer with %q, a code outside the client error table, needs a status", input.Code)
		case input.Status != 0 && (input.Status < 400 || input.Status > 599):
			return nil, fmt.Errorf("an error answer's status %d is not between 400 and 599", input.Status)
		case input.Endpoint == "":
		case !input.OutsideContract:
			if err := input.refusal().inContract(input.Endpoint); err != nil {
				return nil, fmt.Errorf("the error answer is outside the protocol and not marked outside_contract: %w", err)
			}
		}
	default:
		return nil, fmt.Errorf("unknown answer action %q", input.Action)
	}
	if input.Endpoint == "" {
		return nil, errors.New("an answer fault needs an endpoint")
	}
	if slices.Contains(wire.DriveTransferEndpoints, wire.DriveTransferEndpoint(input.Endpoint)) {
		download := input.Endpoint == string(wire.DownloadContent)
		list := input.Endpoint == string(wire.ListFiles) || input.Endpoint == string(wire.ListChanges)
		switch {
		case input.MessageID != "":
			return nil, errors.New("a drive transfer request carries no message_id")
		case input.Action == "wrong_identity" || input.Action == "without_accepted":
			return nil, errors.New("a drive transfer answer is no ACK")
		case download && input.Action == "schema_fail":
			return nil, errors.New("a download's answer is raw content and has no schema")
		case list && input.Action == "throttle":
			return nil, errors.New("a list request has no body to throttle")
		case input.ContentSha256 != "" && !download && input.Endpoint != string(wire.UploadContent):
			return nil, errors.New("only an upload or a download names a content")
		}
	} else if input.DriveID != "" || input.ContentSha256 != "" {
		return nil, errors.New("only a drive transfer request names a drive or a content")
	}
	server.faults = append(server.faults, &input)
	return map[string]any{}, nil
}

func (server *Server) controlEarlyDispatch(body json.RawMessage) (any, error) {
	var input struct {
		InstanceID   string            `json:"instance_id"`
		Instructions []instructionSpec `json:"instructions"`
	}
	if err := decodeControl(body, &input); err != nil {
		return nil, err
	}
	for _, spec := range input.Instructions {

		if _, _, err := instructionEnvelope("conn_pending", cmp.Or(spec.MessageID, "msg_pending"), spec); err != nil {
			return nil, err
		}
	}
	server.mu.Lock()
	defer server.mu.Unlock()
	server.earlyDispatch[input.InstanceID] = append(server.earlyDispatch[input.InstanceID], input.Instructions...)
	return map[string]any{}, nil
}

func (server *Server) controlBreakStream(body json.RawMessage) (any, error) {
	var input struct {
		InstanceID string `json:"instance_id"`
	}
	if err := decodeControl(body, &input); err != nil {
		return nil, err
	}
	server.mu.Lock()
	defer server.mu.Unlock()
	conn := server.live(input.InstanceID)
	if conn == nil || conn.stream == nil {
		return nil, fmt.Errorf("instance %q has no open stream", input.InstanceID)
	}
	conn.stream.close()
	conn.stream = nil
	return map[string]any{"connection_id": conn.id}, nil
}

func (server *Server) controlSentEvent(body json.RawMessage) (any, error) {
	var input struct {
		Index int `json:"index"`
	}
	if err := decodeControl(body, &input); err != nil {
		return nil, err
	}
	server.mu.Lock()
	defer server.mu.Unlock()
	if input.Index < 0 || input.Index >= len(server.log.events) {
		return nil, fmt.Errorf("the server wrote %d events", len(server.log.events))
	}
	return map[string]any{"data": string(server.log.events[input.Index].data)}, nil
}

func (server *Server) controlClock(body json.RawMessage) (any, error) {
	var input struct {
		AdvanceMs int64 `json:"advance_ms"`
	}
	if err := decodeControl(body, &input); err != nil {
		return nil, err
	}
	if input.AdvanceMs < 0 {
		return nil, errors.New("the clock only moves forward")
	}
	server.mu.Lock()
	defer server.mu.Unlock()
	now := server.clock.Advance(time.Duration(input.AdvanceMs) * time.Millisecond)
	server.due()
	return map[string]any{"now": now}, nil
}

type Snapshot struct {
	Now         time.Time         `json:"now"`
	Credentials []CredentialState `json:"credentials"`
	Connections []ConnectionState `json:"connections"`
	Held        []heldAnswer      `json:"held"`
	Throttled   []throttledRead   `json:"throttled"`
	Requests    []requestLog      `json:"requests"`
	Received    []receivedMessage `json:"received"`
	Events      []sentEvent       `json:"events"`
	ToolLists   []ToolListState   `json:"tool_lists"`

	Failures []string `json:"failures"`
}

type CredentialState struct {
	InstanceID   string    `json:"instance_id"`
	CredentialID string    `json:"credential_id"`
	State        string    `json:"state"`
	ExpiresAt    time.Time `json:"expires_at"`
	Fetched      bool      `json:"fetched"`
	RenewalsSent int       `json:"renewals_sent"`
	Reuses       int       `json:"reuses"`
}

type ConnectionState struct {
	ConnectionID      string             `json:"connection_id"`
	InstanceID        string             `json:"instance_id"`
	CredentialID      string             `json:"credential_id"`
	Live              bool               `json:"live"`
	LeaseUntil        time.Time          `json:"lease_until"`
	StreamOpen        bool               `json:"stream_open"`
	Streams           int                `json:"streams"`
	ReadyMessageID    string             `json:"ready_message_id,omitempty"`
	ReadyAccepted     bool               `json:"ready_accepted"`
	MountsDrives      bool               `json:"mounts_drives"`
	HeartbeatSeq      int64              `json:"heartbeat_seq"`
	AcceptedSeq       int64              `json:"accepted_heartbeat_seq"`
	FirstReportStored bool               `json:"first_report_stored"`
	Queued            int                `json:"queued"`
	Issued            []InstructionState `json:"issued"`
	Bindings          []BindingState     `json:"bindings"`
}

type InstructionState struct {
	MessageID      string `json:"message_id"`
	Type           string `json:"type"`
	SessionID      string `json:"session_id"`
	BindingID      string `json:"binding_id"`
	ToolUseEventID string `json:"tool_use_event_id,omitempty"`
	TaskID         string `json:"task_id,omitempty"`
	Reported       bool   `json:"reported"`
	Sends          int    `json:"sends"`
}

type BindingState struct {
	BindingID        string `json:"binding_id"`
	SessionID        string `json:"session_id"`
	PrepareMessageID string `json:"prepare_message_id"`

	Prepared bool `json:"prepared"`
	Closed   bool `json:"closed"`

	DriveSets [][]wire.DriveBinding `json:"drive_sets"`
}

func (server *Server) snapshot() Snapshot {
	server.mu.Lock()
	defer server.mu.Unlock()
	state := Snapshot{
		Now:      server.clock.Now(),
		Requests: slices.Clone(server.log.requests), Received: slices.Clone(server.log.received),
		Events: slices.Clone(server.log.events), ToolLists: server.toolListStates(),
		Failures: slices.Clone(server.failures),
	}
	for _, hold := range server.held {
		state.Held = append(state.Held, *hold)
	}
	for _, read := range server.throttledReads {
		state.Throttled = append(state.Throttled, *read)
	}
	for _, cred := range server.credentials {
		state.Credentials = append(state.Credentials, CredentialState{
			InstanceID: cred.InstanceID, CredentialID: cred.CredentialID, State: cred.State, ExpiresAt: cred.ExpiresAt,
			Fetched: cred.fetched, RenewalsSent: cred.renewalSent, Reuses: cred.reuses,
		})
	}
	slices.SortFunc(state.Credentials, func(a, b CredentialState) int { return strings.Compare(a.CredentialID, b.CredentialID) })
	for _, conn := range server.connections {
		connState := ConnectionState{
			ConnectionID: conn.id, InstanceID: conn.instance.id, CredentialID: conn.credential.CredentialID,
			Live: server.live(conn.instance.id) == conn, LeaseUntil: conn.leaseUntil,
			StreamOpen: conn.stream != nil, Streams: conn.streams, ReadyMessageID: conn.readyMessageID,
			ReadyAccepted: conn.readyAccepted, MountsDrives: conn.mountsDrives,
			HeartbeatSeq: conn.heartbeatSeq, AcceptedSeq: conn.acceptedHeartbeatSeq,
			FirstReportStored: conn.firstReportStored, Queued: len(conn.queue),
		}
		for _, messageID := range conn.order {
			instruction := conn.issued[messageID]
			connState.Issued = append(connState.Issued, InstructionState{
				MessageID: messageID, Type: instruction.kind, SessionID: instruction.sessionID,
				BindingID: instruction.bindingID, ToolUseEventID: instruction.toolUseEventID, TaskID: instruction.taskID,
				Reported: instruction.reported, Sends: instruction.sends,
			})
		}
		for bindingID, prepared := range conn.bindings {
			bindingState := BindingState{
				BindingID: bindingID, SessionID: prepared.sessionID, PrepareMessageID: prepared.prepareMessageID,
				Prepared: prepared.prepared, Closed: prepared.closed,
			}
			for _, set := range prepared.sets {
				bindingState.DriveSets = append(bindingState.DriveSets, set.drives)
			}
			connState.Bindings = append(connState.Bindings, bindingState)
		}
		slices.SortFunc(connState.Bindings, func(a, b BindingState) int { return strings.Compare(a.BindingID, b.BindingID) })
		state.Connections = append(state.Connections, connState)
	}
	slices.SortFunc(state.Connections, func(a, b ConnectionState) int { return strings.Compare(a.ConnectionID, b.ConnectionID) })
	return state
}
