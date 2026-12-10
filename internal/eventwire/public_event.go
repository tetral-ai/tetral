package eventwire

import (
	"bytes"
	"encoding/json"
	"fmt"
	"slices"
	"sort"
)

const (
	eventTypeAgentCustomToolUse             = "agent.custom_tool_use"
	eventTypeAgentMCPToolResult             = "agent.mcp_tool_result"
	eventTypeAgentMCPToolUse                = "agent.mcp_tool_use"
	eventTypeAgentMessage                   = "agent.message"
	eventTypeAgentThinking                  = "agent.thinking"
	eventTypeAgentThreadContextCompacted    = "agent.thread_context_compacted"
	eventTypeAgentThreadMessageReceived     = "agent.thread_message_received"
	eventTypeAgentThreadMessageSent         = "agent.thread_message_sent"
	eventTypeAgentToolResult                = "agent.tool_result"
	eventTypeAgentToolUse                   = "agent.tool_use"
	eventTypeSessionComputerReplaced        = "session.computer_replaced"
	eventTypeSessionDeleted                 = "session.deleted"
	eventTypeSessionError                   = "session.error"
	eventTypeSessionStatusIdle              = "session.status_idle"
	eventTypeSessionStatusRescheduled       = "session.status_rescheduled"
	eventTypeSessionStatusRunning           = "session.status_running"
	eventTypeSessionStatusTerminated        = "session.status_terminated"
	eventTypeSessionThreadCreated           = "session.thread_created"
	eventTypeSessionThreadStatusIdle        = "session.thread_status_idle"
	eventTypeSessionThreadStatusRescheduled = "session.thread_status_rescheduled"
	eventTypeSessionThreadStatusRunning     = "session.thread_status_running"
	eventTypeSessionThreadStatusTerminated  = "session.thread_status_terminated"
	eventTypeSessionUpdated                 = "session.updated"
	eventTypeSpanModelRequestEnd            = "span.model_request_end"
	eventTypeSpanModelRequestStart          = "span.model_request_start"
	eventTypeUserInterrupt                  = "user.interrupt"
	eventTypeUserMessage                    = "user.message"
	eventTypeUserToolConfirmation           = "user.tool_confirmation"
	eventTypeUserCustomToolResult           = "user.custom_tool_result"
)

func MarshalPublicEvent(id string, eventType string, payload json.RawMessage, processedAt *string, deliveryStatus string) ([]byte, error) {
	return MarshalSessionStreamEvent(id, eventType, payload, processedAt, deliveryStatus, "")
}

func MarshalSessionStreamEvent(id string, eventType string, payload json.RawMessage, processedAt *string, deliveryStatus string, subAgentThreadID string) ([]byte, error) {
	fields := map[string]json.RawMessage{}
	if len(bytes.TrimSpace(payload)) > 0 {
		if err := json.Unmarshal(payload, &fields); err != nil {
			return nil, fmt.Errorf("session event payload must be an object: %w", err)
		}
	}
	fields, err := projectPublicPayload(eventType, fields)
	if err != nil {
		return nil, err
	}
	idJSON, err := json.Marshal(id)
	if err != nil {
		return nil, err
	}
	typeJSON, err := json.Marshal(eventType)
	if err != nil {
		return nil, err
	}
	processedAtJSON, err := json.Marshal(processedAt)
	if err != nil {
		return nil, err
	}
	if subAgentThreadID != "" && AsksTheClientOrAnswersIt(eventType) {
		threadJSON, err := json.Marshal(subAgentThreadID)
		if err != nil {
			return nil, err
		}
		fields["session_thread_id"] = threadJSON
	}
	fields["id"] = idJSON
	fields["type"] = typeJSON
	fields["processed_at"] = processedAtJSON
	if deliveryStatus != "" && eventType == eventTypeUserMessage {
		statusJSON, err := json.Marshal(deliveryStatus)
		if err != nil {
			return nil, err
		}
		fields["delivery_status"] = statusJSON
	}
	return json.Marshal(fields)
}

func PublicEventTypes() []string {
	return []string{
		eventTypeAgentCustomToolUse,
		eventTypeAgentMCPToolResult,
		eventTypeAgentMCPToolUse,
		eventTypeAgentMessage,
		eventTypeAgentThinking,
		eventTypeAgentThreadContextCompacted,
		eventTypeAgentThreadMessageReceived,
		eventTypeAgentThreadMessageSent,
		eventTypeAgentToolResult,
		eventTypeAgentToolUse,
		eventTypeSessionComputerReplaced,
		eventTypeSessionDeleted,
		eventTypeSessionError,
		eventTypeSessionStatusIdle,
		eventTypeSessionStatusRescheduled,
		eventTypeSessionStatusRunning,
		eventTypeSessionStatusTerminated,
		eventTypeSessionThreadCreated,
		eventTypeSessionThreadStatusIdle,
		eventTypeSessionThreadStatusRescheduled,
		eventTypeSessionThreadStatusRunning,
		eventTypeSessionThreadStatusTerminated,
		eventTypeSessionUpdated,
		eventTypeSpanModelRequestEnd,
		eventTypeSpanModelRequestStart,
		eventTypeUserCustomToolResult,
		eventTypeUserInterrupt,
		eventTypeUserMessage,
		eventTypeUserToolConfirmation,
	}
}

var storedServedKeys = map[string][]string{
	eventTypeUserMessage:                 {"content"},
	eventTypeAgentMessage:                {"content"},
	eventTypeUserInterrupt:               {"session_thread_id"},
	eventTypeUserToolConfirmation:        {"tool_use_id", "result", "deny_message"},
	eventTypeAgentToolUse:                {"name", "input", "evaluated_permission", "evaluation"},
	eventTypeAgentToolResult:             {"tool_use_id", "content", "is_error"},
	eventTypeAgentMCPToolUse:             {"name", "input", "mcp_server_name", "evaluated_permission", "evaluation"},
	eventTypeAgentMCPToolResult:          {"mcp_tool_use_id", "content", "is_error"},
	eventTypeAgentCustomToolUse:          {"name", "input"},
	eventTypeUserCustomToolResult:        {"custom_tool_use_id", "content", "is_error"},
	eventTypeSessionError:                {"error"},
	eventTypeSessionComputerReplaced:     {"computer_id"},
	eventTypeSessionUpdated:              {"agent", "metadata", "title"},
	eventTypeSpanModelRequestEnd:         {"model_request_start_id", "is_error", "model_usage"},
	eventTypeAgentThinking:               {},
	eventTypeAgentThreadContextCompacted: {},
	eventTypeSessionDeleted:              {},
	eventTypeSessionStatusRescheduled:    {},
	eventTypeSessionStatusRunning:        {},
	eventTypeSessionStatusTerminated:     {},
	eventTypeSpanModelRequestStart:       {},
}

func AsksTheClientOrAnswersIt(eventType string) bool {
	switch eventType {
	case eventTypeAgentToolUse, eventTypeAgentMCPToolUse, eventTypeUserToolConfirmation, eventTypeAgentCustomToolUse, eventTypeUserCustomToolResult:
		return true
	default:
		return false
	}
}

func projectPublicPayload(eventType string, fields map[string]json.RawMessage) (map[string]json.RawMessage, error) {
	if _, ok := storedServedKeys[eventType]; ok {
		served := make(map[string]json.RawMessage, len(fields))
		for key, value := range fields {
			if key != "type" {
				served[key] = value
			}
		}
		return served, nil
	}
	switch eventType {
	case eventTypeAgentThreadMessageSent:
		return projectThreadMessage(fields, "target_thread_id", "target_task_name", "to_session_thread_id", "to_agent_name")
	case eventTypeAgentThreadMessageReceived:
		return projectThreadMessage(fields, "source_thread_id", "source_task_name", "from_session_thread_id", "from_agent_name")
	case eventTypeSessionStatusIdle:
		projected := retainFields(fields, "stop_reason")
		projected["stop_details"] = json.RawMessage("null")
		return projected, nil
	case eventTypeSessionThreadCreated:
		projected := retainFields(fields, "session_thread_id")
		if agentName, ok := fields["agent_name"]; ok && publicOptionalStringPresent(agentName) {
			projected["agent_name"] = agentName
		}
		projected["workflow_run_id"] = json.RawMessage("null")
		return projected, nil
	case eventTypeSessionThreadStatusRunning,
		eventTypeSessionThreadStatusRescheduled,
		eventTypeSessionThreadStatusTerminated:
		return projectThreadStatus(fields, false), nil
	case eventTypeSessionThreadStatusIdle:
		return projectThreadStatus(fields, true), nil
	default:
		return nil, fmt.Errorf("unsupported public session event type %q", eventType)
	}
}

func projectThreadMessage(
	fields map[string]json.RawMessage,
	durableThreadID string,
	durableTaskName string,
	publicThreadID string,
	publicAgentName string,
) (map[string]json.RawMessage, error) {
	projected := make(map[string]json.RawMessage, 3)
	if value, ok := fields[durableThreadID]; ok {
		projected[publicThreadID] = value
	}
	if value, ok := fields[durableTaskName]; ok && publicOptionalStringPresent(value) {
		projected[publicAgentName] = value
	}
	message, ok := fields["message"]
	if !ok {
		return projected, nil
	}
	var messageFields map[string]json.RawMessage
	if err := json.Unmarshal(message, &messageFields); err != nil {
		return nil, fmt.Errorf("thread message payload must be an object: %w", err)
	}
	if content, ok := messageFields["content"]; ok {
		projected["content"] = content
	}
	return projected, nil
}

func projectThreadStatus(fields map[string]json.RawMessage, includeStopReason bool) map[string]json.RawMessage {
	projected := retainFields(fields, "session_thread_id")
	if taskName, ok := fields["task_name"]; ok && publicOptionalStringPresent(taskName) {
		projected["agent_name"] = taskName
	}
	if includeStopReason {
		projected["stop_details"] = json.RawMessage("null")
		if stopReason, ok := fields["stop_reason"]; ok {
			projected["stop_reason"] = stopReason
		}
	}
	return projected
}

func publicOptionalStringPresent(value json.RawMessage) bool {
	if bytes.Equal(bytes.TrimSpace(value), []byte("null")) {
		return false
	}
	var text string
	return json.Unmarshal(value, &text) == nil && text != ""
}

func retainFields(fields map[string]json.RawMessage, names ...string) map[string]json.RawMessage {
	retained := make(map[string]json.RawMessage, len(names))
	for _, name := range names {
		if value, ok := fields[name]; ok {
			retained[name] = value
		}
	}
	return retained
}

func UnservedStoredKey(eventType string, payload json.RawMessage) (string, error) {
	fields := map[string]json.RawMessage{}
	if len(bytes.TrimSpace(payload)) > 0 {
		if err := json.Unmarshal(payload, &fields); err != nil {
			return "", fmt.Errorf("session event payload must be an object: %w", err)
		}
	}
	keys := make([]string, 0, len(fields))
	for key := range fields {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	if served, ok := storedServedKeys[eventType]; ok {
		for _, key := range keys {
			if key != "type" && !slices.Contains(served, key) {
				return key, nil
			}
		}
		return "", nil
	}
	projected, err := projectPublicPayload(eventType, fields)
	if err != nil {
		return "", err
	}
	renamed := servedNames(eventType)
	for _, key := range keys {
		if key == "type" {
			continue
		}
		if _, ok := projected[key]; ok {
			continue
		}
		if name, ok := renamed[key]; ok {
			if _, served := projected[name]; served || !publicOptionalStringPresent(fields[key]) {
				continue
			}
		}
		return key, nil
	}
	return "", nil
}

func servedNames(eventType string) map[string]string {
	switch eventType {
	case eventTypeAgentThreadMessageSent:
		return map[string]string{"target_thread_id": "to_session_thread_id", "target_task_name": "to_agent_name", "message": "content"}
	case eventTypeAgentThreadMessageReceived:
		return map[string]string{"source_thread_id": "from_session_thread_id", "source_task_name": "from_agent_name", "message": "content"}
	case eventTypeSessionThreadCreated:
		return map[string]string{"task_name": "agent_name", "agent_name": "agent_name"}
	case eventTypeSessionThreadStatusIdle, eventTypeSessionThreadStatusRunning,
		eventTypeSessionThreadStatusRescheduled, eventTypeSessionThreadStatusTerminated:
		return map[string]string{"task_name": "agent_name"}
	default:
		return nil
	}
}
