package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
)

const (
	multiagentType          = "multiagent_20261001"
	maxPredefinedAgents     = 20
	predefinedAgentsPath    = "multiagent.subagents.predefined_agents"
	multiagentTypeEnabled   = "enabled"
	multiagentTypeDisabled  = "disabled"
	predefinedTypeAgent     = "agent"
	predefinedTypeSelf      = "self"
	multiagentInvalidReason = "invalid value"
)

type Multiagent struct {
	Subagents *Subagents
}

type Subagents struct {
	InlineAgents     bool
	PredefinedAgents []PredefinedAgent
}

type PredefinedAgent struct {
	Self    bool
	ID      string
	Version int
}

type storedMultiagent struct {
	Type      string           `json:"type"`
	Subagents *storedSubagents `json:"subagents"`
}

type storedSubagents struct {
	Type             string                  `json:"type"`
	InlineAgents     *typedValue             `json:"inline_agents,omitempty"`
	PredefinedAgents []storedPredefinedAgent `json:"predefined_agents,omitempty"`
}

type typedValue struct {
	Type string `json:"type"`
}

type storedPredefinedAgent struct {
	Type    string `json:"type"`
	ID      string `json:"id,omitempty"`
	Version int    `json:"version,omitempty"`
}

func (value Multiagent) MarshalJSON() ([]byte, error) {
	stored := storedMultiagent{Type: multiagentType, Subagents: &storedSubagents{Type: multiagentTypeDisabled}}
	if value.Subagents != nil {
		inline := multiagentTypeDisabled
		if value.Subagents.InlineAgents {
			inline = multiagentTypeEnabled
		}
		entries := make([]storedPredefinedAgent, 0, len(value.Subagents.PredefinedAgents))
		for _, entry := range value.Subagents.PredefinedAgents {
			if entry.Self {
				entries = append(entries, storedPredefinedAgent{Type: predefinedTypeSelf})
				continue
			}
			entries = append(entries, storedPredefinedAgent{Type: predefinedTypeAgent, ID: entry.ID, Version: entry.Version})
		}
		stored.Subagents = &storedSubagents{Type: multiagentTypeEnabled, InlineAgents: &typedValue{Type: inline}, PredefinedAgents: entries}
	}
	return json.Marshal(stored)
}

func (value *Multiagent) UnmarshalJSON(data []byte) error {
	var stored storedMultiagent
	if err := json.Unmarshal(data, &stored); err != nil {
		return err
	}
	value.Subagents = nil
	if stored.Subagents == nil || stored.Subagents.Type != multiagentTypeEnabled {
		return nil
	}
	subagents := &Subagents{InlineAgents: stored.Subagents.InlineAgents == nil || stored.Subagents.InlineAgents.Type == multiagentTypeEnabled}
	for _, entry := range stored.Subagents.PredefinedAgents {
		subagents.PredefinedAgents = append(subagents.PredefinedAgents, PredefinedAgent{Self: entry.Type == predefinedTypeSelf, ID: entry.ID, Version: entry.Version})
	}
	value.Subagents = subagents
	return nil
}

type multiagentRequest struct {
	clear      bool
	subagents  setting[subagentsRequest]
	hasRequest bool
}

type setting[T any] struct {
	present bool
	null    bool
	value   T
}

type subagentsRequest struct {
	enabled    bool
	inline     setting[bool]
	predefined setting[[]predefinedRequest]
}

type predefinedRequest struct {
	self    bool
	id      string
	version *int
}

func multiagentError(path, reason string) error {
	return &ValidationError{Message: path + ": " + reason}
}

func decodeMultiagentRequest(raw json.RawMessage) (multiagentRequest, error) {
	if string(raw) == "null" {
		return multiagentRequest{clear: true, hasRequest: true}, nil
	}
	object, ok := decodeObject(raw)
	if !ok {
		return multiagentRequest{}, multiagentError("multiagent", multiagentInvalidReason)
	}
	for key := range object {
		switch key {
		case "type", "subagents", "workflows", "advisor":
		default:
			return multiagentRequest{}, multiagentError("multiagent."+key, multiagentInvalidReason)
		}
	}
	var blockType string
	if err := json.Unmarshal(object["type"], &blockType); err != nil {
		return multiagentRequest{}, multiagentError("multiagent.type", multiagentInvalidReason)
	}
	switch blockType {
	case multiagentType:
	case "coordinator":
		return multiagentRequest{}, multiagentError("multiagent.type", "coordinator is not supported")
	default:
		return multiagentRequest{}, multiagentError("multiagent.type", multiagentInvalidReason)
	}
	if err := decodeDisabledOnly(object, "workflows", "workflows are not supported"); err != nil {
		return multiagentRequest{}, err
	}
	if err := decodeDisabledOnly(object, "advisor", "an advisor is not supported"); err != nil {
		return multiagentRequest{}, err
	}
	request := multiagentRequest{hasRequest: true}
	if rawSubagents, ok := object["subagents"]; ok {
		request.subagents.present = true
		if string(rawSubagents) == "null" {
			request.subagents.null = true
		} else {
			subagents, err := decodeSubagentsRequest(rawSubagents)
			if err != nil {
				return multiagentRequest{}, err
			}
			request.subagents.value = subagents
		}
	}
	return request, nil
}

func decodeDisabledOnly(object map[string]json.RawMessage, field, unsupported string) error {
	raw, ok := object[field]
	if !ok || string(raw) == "null" {
		return nil
	}
	path := "multiagent." + field
	value, err := decodeTypedValue(raw, path)
	if err != nil {
		return err
	}
	switch value {
	case multiagentTypeDisabled:
		return nil
	case multiagentTypeEnabled:
		return multiagentError(path, unsupported)
	default:
		return multiagentError(path+".type", multiagentInvalidReason)
	}
}

func decodeTypedValue(raw json.RawMessage, path string) (string, error) {
	object, ok := decodeObject(raw)
	if !ok {
		return "", multiagentError(path, multiagentInvalidReason)
	}
	for key := range object {
		if key != "type" {
			return "", multiagentError(path+"."+key, multiagentInvalidReason)
		}
	}
	var value string
	if err := json.Unmarshal(object["type"], &value); err != nil {
		return "", multiagentError(path+".type", multiagentInvalidReason)
	}
	return value, nil
}

func decodeSubagentsRequest(raw json.RawMessage) (subagentsRequest, error) {
	const path = "multiagent.subagents"
	object, ok := decodeObject(raw)
	if !ok {
		return subagentsRequest{}, multiagentError(path, multiagentInvalidReason)
	}
	var subagentsType string
	if err := json.Unmarshal(object["type"], &subagentsType); err != nil {
		return subagentsRequest{}, multiagentError(path+".type", multiagentInvalidReason)
	}
	switch subagentsType {
	case multiagentTypeDisabled:
		for key := range object {
			if key != "type" {
				return subagentsRequest{}, multiagentError(path+"."+key, multiagentInvalidReason)
			}
		}
		return subagentsRequest{}, nil
	case multiagentTypeEnabled:
	default:
		return subagentsRequest{}, multiagentError(path+".type", multiagentInvalidReason)
	}
	request := subagentsRequest{enabled: true}
	for key, value := range object {
		switch key {
		case "type":
		case "inline_agents":
			request.inline.present = true
			if string(value) == "null" {
				request.inline.null = true
				continue
			}
			inline, err := decodeTypedValue(value, path+".inline_agents")
			if err != nil {
				return subagentsRequest{}, err
			}
			switch inline {
			case multiagentTypeEnabled, multiagentTypeDisabled:
				request.inline.value = inline == multiagentTypeEnabled
			default:
				return subagentsRequest{}, multiagentError(path+".inline_agents.type", multiagentInvalidReason)
			}
		case "predefined_agents":
			request.predefined.present = true
			if string(value) == "null" {
				request.predefined.null = true
				continue
			}
			entries, err := decodePredefinedRequests(value)
			if err != nil {
				return subagentsRequest{}, err
			}
			request.predefined.value = entries
		default:
			return subagentsRequest{}, multiagentError(path+"."+key, multiagentInvalidReason)
		}
	}
	return request, nil
}

func decodePredefinedRequests(raw json.RawMessage) ([]predefinedRequest, error) {
	var items []json.RawMessage
	if err := json.Unmarshal(raw, &items); err != nil {
		return nil, multiagentError(predefinedAgentsPath, multiagentInvalidReason)
	}
	if len(items) > maxPredefinedAgents {
		return nil, multiagentError(predefinedAgentsPath, fmt.Sprintf("at most %d agents can be listed (got %d)", maxPredefinedAgents, len(items)))
	}
	entries := make([]predefinedRequest, 0, len(items))
	for index, item := range items {
		path := predefinedAgentsPath + "[" + strconv.Itoa(index) + "]"
		var agentID string
		if err := json.Unmarshal(item, &agentID); err == nil {
			if agentID == "" {
				return nil, multiagentError(path, multiagentInvalidReason)
			}
			entries = append(entries, predefinedRequest{id: agentID})
			continue
		}
		object, ok := decodeObject(item)
		if !ok {
			return nil, multiagentError(path, multiagentInvalidReason)
		}
		var entryType string
		if err := json.Unmarshal(object["type"], &entryType); err != nil {
			return nil, multiagentError(path+".type", multiagentInvalidReason)
		}
		switch entryType {
		case predefinedTypeSelf:
			for key := range object {
				if key != "type" {
					return nil, multiagentError(path+"."+key, multiagentInvalidReason)
				}
			}
			entries = append(entries, predefinedRequest{self: true})
		case predefinedTypeAgent:
			entry := predefinedRequest{}
			for key, value := range object {
				switch key {
				case "type":
				case "id":
					if err := json.Unmarshal(value, &entry.id); err != nil || entry.id == "" {
						return nil, multiagentError(path+".id", multiagentInvalidReason)
					}
				case "version":
					var version int
					if err := json.Unmarshal(value, &version); err != nil || version < 1 {
						return nil, multiagentError(path+".version", multiagentInvalidReason)
					}
					entry.version = &version
				default:
					return nil, multiagentError(path+"."+key, multiagentInvalidReason)
				}
			}
			if entry.id == "" {
				return nil, multiagentError(path+".id", multiagentInvalidReason)
			}
			entries = append(entries, entry)
		default:
			return nil, multiagentError(path+".type", multiagentInvalidReason)
		}
	}
	return entries, nil
}

func decodeObject(raw json.RawMessage) (map[string]json.RawMessage, bool) {
	var object map[string]json.RawMessage
	if err := json.Unmarshal(raw, &object); err != nil || object == nil {
		return nil, false
	}
	return object, true
}

type mergedMultiagent struct {
	subagents  bool
	inline     bool
	predefined []predefinedRequest
}

func mergeMultiagent(stored *Multiagent, request multiagentRequest) *mergedMultiagent {
	if !request.hasRequest {
		return mergedFromStored(stored)
	}
	if request.clear {
		return nil
	}
	merged := mergedFromStored(stored)
	if merged == nil {
		merged = &mergedMultiagent{}
	}
	if !request.subagents.present {
		return merged
	}
	if request.subagents.null || !request.subagents.value.enabled {
		return &mergedMultiagent{}
	}
	sent := request.subagents.value
	if !merged.subagents {
		merged = &mergedMultiagent{subagents: true, inline: true}
	}
	if sent.inline.present {
		merged.inline = sent.inline.null || sent.inline.value
	}
	if sent.predefined.present {
		merged.predefined = sent.predefined.value
	}
	return merged
}

func mergedFromStored(stored *Multiagent) *mergedMultiagent {
	if stored == nil {
		return nil
	}
	merged := &mergedMultiagent{}
	if stored.Subagents == nil {
		return merged
	}
	merged.subagents = true
	merged.inline = stored.Subagents.InlineAgents
	for _, entry := range stored.Subagents.PredefinedAgents {
		if entry.Self {
			merged.predefined = append(merged.predefined, predefinedRequest{self: true})
			continue
		}
		version := entry.Version
		merged.predefined = append(merged.predefined, predefinedRequest{id: entry.ID, version: &version})
	}
	return merged
}

type agentVersionReader interface {
	currentAgent(ctx context.Context, agentID string) (*Agent, error)
	agentVersion(ctx context.Context, agentID string, version int) (*Agent, error)
}

func pinMultiagent(ctx context.Context, reader agentVersionReader, merged *mergedMultiagent, ownName string) (*Multiagent, error) {
	if merged == nil {
		return nil, nil
	}
	if !merged.subagents {
		return &Multiagent{}, nil
	}
	if len(merged.predefined) > maxPredefinedAgents {
		return nil, multiagentError(predefinedAgentsPath, fmt.Sprintf("at most %d agents can be listed (got %d)", maxPredefinedAgents, len(merged.predefined)))
	}
	subagents := &Subagents{InlineAgents: merged.inline, PredefinedAgents: []PredefinedAgent{}}
	names := map[string]struct{}{}
	for index, entry := range merged.predefined {
		path := predefinedAgentsPath + "[" + strconv.Itoa(index) + "]"
		name := ownName
		pinned := PredefinedAgent{Self: true}
		if !entry.self {
			listed, err := pinPredefinedAgent(ctx, reader, entry, path)
			if err != nil {
				return nil, err
			}
			name = listed.Name
			pinned = PredefinedAgent{ID: listed.ID, Version: listed.Version}
		}
		if _, duplicate := names[name]; duplicate {
			return nil, multiagentError(path, fmt.Sprintf("agent name %s is listed more than once", name))
		}
		names[name] = struct{}{}
		subagents.PredefinedAgents = append(subagents.PredefinedAgents, pinned)
	}
	if !subagents.InlineAgents && len(subagents.PredefinedAgents) == 0 {
		return nil, multiagentError(predefinedAgentsPath, "at least one agent is required when inline_agents is disabled")
	}
	return &Multiagent{Subagents: subagents}, nil
}

func pinPredefinedAgent(ctx context.Context, reader agentVersionReader, entry predefinedRequest, path string) (*Agent, error) {
	current, err := reader.currentAgent(ctx, entry.id)
	var notFound *NotFoundError
	if errors.As(err, &notFound) {
		return nil, multiagentError(path, fmt.Sprintf("agent %s was not found", entry.id))
	}
	if err != nil {
		return nil, err
	}
	listed := current
	if entry.version != nil && *entry.version != current.Version {
		if *entry.version > current.Version {
			return nil, multiagentError(path, fmt.Sprintf("agent %s has no version %d", entry.id, *entry.version))
		}
		listed, err = reader.agentVersion(ctx, entry.id, *entry.version)
		if errors.As(err, &notFound) {
			return nil, multiagentError(path, fmt.Sprintf("agent %s has no version %d", entry.id, *entry.version))
		}
		if err != nil {
			return nil, err
		}
	}
	if current.ArchivedAt != nil {
		return nil, multiagentError(path, fmt.Sprintf("agent %s is archived", entry.id))
	}
	if listed.Multiagent != nil {
		return nil, multiagentError(path, fmt.Sprintf("agent %s has a multiagent configuration of its own", entry.id))
	}
	return listed, nil
}

func multiagentResponse(value *Multiagent, ownID string, ownVersion int, entry func(PredefinedAgent) (any, error)) (json.RawMessage, error) {
	if value == nil {
		return json.RawMessage("null"), nil
	}
	subagents := any(typedValue{Type: multiagentTypeDisabled})
	if value.Subagents != nil {
		inline := multiagentTypeDisabled
		if value.Subagents.InlineAgents {
			inline = multiagentTypeEnabled
		}
		entries := make([]any, 0, len(value.Subagents.PredefinedAgents))
		for _, listed := range value.Subagents.PredefinedAgents {
			if listed.Self {
				listed = PredefinedAgent{ID: ownID, Version: ownVersion}
			}
			rendered, err := entry(listed)
			if err != nil {
				return nil, err
			}
			entries = append(entries, rendered)
		}
		subagents = struct {
			Type             string     `json:"type"`
			InlineAgents     typedValue `json:"inline_agents"`
			PredefinedAgents []any      `json:"predefined_agents"`
		}{Type: multiagentTypeEnabled, InlineAgents: typedValue{Type: inline}, PredefinedAgents: entries}
	}
	return json.Marshal(struct {
		Type      string     `json:"type"`
		Subagents any        `json:"subagents"`
		Workflows typedValue `json:"workflows"`
		Advisor   typedValue `json:"advisor"`
	}{Type: multiagentType, Subagents: subagents, Workflows: typedValue{Type: multiagentTypeDisabled}, Advisor: typedValue{Type: multiagentTypeDisabled}})
}

type AgentReference struct {
	Type    string `json:"type"`
	ID      string `json:"id"`
	Version int    `json:"version"`
}

func referenceEntry(listed PredefinedAgent) (any, error) {
	return AgentReference{Type: predefinedTypeAgent, ID: listed.ID, Version: listed.Version}, nil
}

func (value Agent) MultiagentResponse(entry func(PredefinedAgent) (any, error)) (json.RawMessage, error) {
	return multiagentResponse(value.Multiagent, value.ID, value.Version, entry)
}
