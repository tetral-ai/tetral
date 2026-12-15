package reference

import (
	"bytes"
	"encoding/json"
	"slices"

	"github.com/tetral-ai/tetral/cli/reference/wire"
)

type ledgerEntry struct {
	endpoint string
	content  []byte
	answer   answer
}

func canonical(body []byte) []byte {
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.UseNumber()
	var tree any
	if err := decoder.Decode(&tree); err != nil {
		return body
	}
	sorted, err := json.Marshal(tree)
	if err != nil {
		return body
	}
	return sorted
}

func (conn *connection) replay(endpoint, messageID string, body []byte) (*answer, *refusal) {
	entry, found := conn.ledger[messageID]
	if !found {
		return nil, nil
	}
	if entry.endpoint != endpoint || !bytes.Equal(entry.content, canonical(body)) {
		return nil, refuse("message_conflict", "the message_id was used on this connection with different content")
	}
	recorded := entry.answer
	return &recorded, nil
}

func (conn *connection) record(endpoint, messageID string, body []byte, result answer) {
	conn.ledger[messageID] = &ledgerEntry{endpoint: endpoint, content: canonical(body), answer: result}
}

type issuedInstruction struct {
	messageID string
	kind      string
	sessionID string
	bindingID string

	toolUseEventID string
	taskID         string

	tool     string
	envelope []byte
	reported bool
	sends    int

	prepares *binding

	drives []wire.DriveBinding
}

type binding struct {
	sessionID        string
	prepareMessageID string

	prepared, closed bool

	sets []driveSet
}

type instructionSpec struct {
	Type        string          `json:"type"`
	Payload     json.RawMessage `json:"payload"`
	MessageID   string          `json:"message_id"`
	Traceparent string          `json:"traceparent"`

	Extra map[string]json.RawMessage `json:"extra"`

	OutsideContract bool `json:"outside_contract"`
}

var sessionInstructionTypes = []string{"session.prepare", "session.close", "session.drives"}

func (server *Server) issue(conn *connection, spec instructionSpec, bypass bool) (*issuedInstruction, error) {
	if !slices.Contains(sessionInstructionTypes, spec.Type) && !slices.Contains(toolInstructionTypes, spec.Type) {
		return nil, errUnsupported(spec.Type)
	}
	messageID := spec.MessageID
	if messageID == "" {
		messageID = server.newID("msg")
	}
	encoded, payload, err := instructionEnvelope(conn.id, messageID, spec)
	if err != nil {
		return nil, err
	}
	var fields struct {
		SessionID      any `json:"session_id"`
		BindingID      any `json:"binding_id"`
		ToolUseEventID any `json:"tool_use_event_id"`
		TaskID         any `json:"task_id"`
		Tool           any `json:"tool"`
	}
	_ = json.Unmarshal(payload, &fields)
	var drives struct {
		Drives []wire.DriveBinding `json:"drives"`
	}
	_ = json.Unmarshal(payload, &drives)
	sessionID, _ := fields.SessionID.(string)
	bindingID, _ := fields.BindingID.(string)
	toolUseEventID, _ := fields.ToolUseEventID.(string)
	taskID, _ := fields.TaskID.(string)
	tool, _ := fields.Tool.(string)
	if spec.Type == "mcp.call" {

		tool = "mcp"
	}
	instruction := &issuedInstruction{
		messageID: messageID, kind: spec.Type, sessionID: sessionID, bindingID: bindingID,
		toolUseEventID: toolUseEventID, taskID: taskID, tool: tool, envelope: encoded, drives: drives.Drives,
	}
	if spec.Type == "session.prepare" {
		instruction.prepares = &binding{
			sessionID: sessionID, prepareMessageID: messageID,
			sets: []driveSet{{messageID: messageID, drives: drives.Drives}},
		}
	}
	held := !conn.readyAccepted || (!conn.firstReportStored && conn.sessionIssued >= StagingLimit)
	if held && !bypass {
		conn.queue = append(conn.queue, instruction)
		return instruction, nil
	}
	server.dispatch(conn, instruction)
	return instruction, nil
}

func instructionEnvelope(connectionID, messageID string, spec instructionSpec) (encoded, payload []byte, err error) {
	var compact bytes.Buffer
	if err := json.Compact(&compact, spec.Payload); err != nil {
		return nil, nil, err
	}
	encoded, err = marshalAsGiven(envelope{
		ProtocolVersion: wire.ProtocolVersion, MessageID: messageID, ConnectionID: connectionID,
		Type: spec.Type, Payload: compact.Bytes(), Traceparent: spec.Traceparent,
	})
	if err != nil {
		return nil, nil, err
	}
	if len(spec.Extra) > 0 {
		var members map[string]json.RawMessage
		_ = json.Unmarshal(encoded, &members)
		for name, value := range spec.Extra {
			members[name] = value
		}
		if encoded, err = marshalAsGiven(members); err != nil {
			return nil, nil, err
		}
	}
	if !spec.OutsideContract {
		if _, err := wire.Decode[wire.Downstream](encoded); err != nil {
			return nil, nil, err
		}
	}
	return encoded, compact.Bytes(), nil
}

func marshalAsGiven(value any) ([]byte, error) {
	var encoded bytes.Buffer
	encoder := json.NewEncoder(&encoded)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(value); err != nil {
		return nil, err
	}
	return bytes.TrimSuffix(encoded.Bytes(), []byte("\n")), nil
}

type envelope struct {
	ProtocolVersion int             `json:"protocol_version"`
	MessageID       string          `json:"message_id"`
	ConnectionID    string          `json:"connection_id"`
	Type            string          `json:"type"`
	Payload         json.RawMessage `json:"payload"`
	Traceparent     string          `json:"traceparent,omitempty"`
}

func (server *Server) dispatch(conn *connection, instruction *issuedInstruction) {
	conn.issued[instruction.messageID] = instruction
	conn.order = append(conn.order, instruction.messageID)
	if instruction.prepares != nil {
		conn.bindings[instruction.bindingID] = instruction.prepares
	}
	if bound := conn.bindings[instruction.bindingID]; instruction.kind == "session.drives" && bound != nil {
		bound.sets = append(bound.sets, driveSet{messageID: instruction.messageID, drives: instruction.drives})
	}
	if !conn.firstReportStored {
		conn.sessionIssued++
	}
	if conn.stream != nil {
		conn.stream.send(instruction.envelope, instruction.messageID, instruction.kind)
		instruction.sends++
	}
}

func (server *Server) release(conn *connection) {
	for len(conn.queue) > 0 && conn.readyAccepted && (conn.firstReportStored || conn.sessionIssued < StagingLimit) {
		next := conn.queue[0]
		conn.queue = conn.queue[1:]
		server.dispatch(conn, next)
	}
}

func (server *Server) resend(conn *connection) {
	for _, messageID := range conn.order {
		instruction := conn.issued[messageID]
		if !instruction.reported {
			conn.stream.send(instruction.envelope, instruction.messageID, instruction.kind)
			instruction.sends++
		}
	}
}

type errUnsupported string

func (e errUnsupported) Error() string { return "unsupported instruction type " + string(e) }
