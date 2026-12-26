package runtimeconfig

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"

	"github.com/tetral-ai/tetral/internal/agent"
	"github.com/tetral-ai/tetral/internal/dbconnect"
)

type SessionConfig struct {
	Generation int64
	Text       string
}

var ErrSessionNotFound = errors.New("runtime config session is missing")

type configObject struct {
	Generation           int64             `json:"generation"`
	Model                string            `json:"model"`
	Effort               string            `json:"effort,omitempty"`
	ContextWindowTokens  *int64            `json:"contextWindowTokens,omitempty"`
	System               *string           `json:"system"`
	Drives               []driveEntry      `json:"drives"`
	Tools                []json.RawMessage `json:"tools"`
	MCPServers           []serverEntry     `json:"mcpServers"`
	Agents               []any             `json:"agents"`
	InlineAgents         bool              `json:"inlineAgents"`
	ReviewerInstructions *string           `json:"reviewerInstructions,omitempty"`
}

type driveEntry struct {
	DriveID string `json:"drive_id"`
	Access  string `json:"access"`
}

type serverEntry struct {
	Type string `json:"type"`
	Name string `json:"name"`
}

type listedAgentEntry struct {
	Name                string            `json:"name"`
	Description         *string           `json:"description"`
	Model               string            `json:"model"`
	Effort              string            `json:"effort,omitempty"`
	ContextWindowTokens *int64            `json:"contextWindowTokens,omitempty"`
	System              *string           `json:"system"`
	Tools               []json.RawMessage `json:"tools"`
	MCPServers          []serverEntry     `json:"mcpServers"`
}

type selfAgentEntry struct {
	Name        string  `json:"name"`
	Description *string `json:"description"`
	Self        bool    `json:"self"`
}

type versionConfig struct {
	Name                string            `json:"name"`
	Model               string            `json:"model"`
	ContextWindowTokens *int64            `json:"context_window_tokens"`
	System              *string           `json:"system"`
	Description         *string           `json:"description"`
	Tools               []json.RawMessage `json:"tools"`
	MCPServers          []json.RawMessage `json:"mcp_servers"`
	Multiagent          *agent.Multiagent `json:"multiagent"`
}

type toolsCopy struct {
	Tools      []json.RawMessage `json:"tools"`
	MCPServers []json.RawMessage `json:"mcp_servers"`
}

func BuildSessionConfigTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID string) (SessionConfig, error) {
	var generation int64
	var installedJSON, mainJSON string
	var reviewerInstructions, effortsJSON sql.NullString
	err := tx.QueryRow(ctx,
		`SELECT s.config_generation, s.installed_tools_json, av.config_json, s.reviewer_instructions, s.model_efforts_json
		   FROM sessions s
		   JOIN agent_versions av ON av.workspace_id = s.workspace_id AND av.id = s.agent_version_id
		  WHERE s.workspace_id = $1 AND s.id = $2`,
		workspaceID, sessionID,
	).Scan(&generation, &installedJSON, &mainJSON, &reviewerInstructions, &effortsJSON)
	if dbconnect.IsNoRows(err) {
		return SessionConfig{}, ErrSessionNotFound
	}
	if err != nil {
		return SessionConfig{}, err
	}
	main, err := decodeVersionConfig(mainJSON)
	if err != nil {
		return SessionConfig{}, err
	}
	var installed toolsCopy
	if err := json.Unmarshal([]byte(installedJSON), &installed); err != nil {
		return SessionConfig{}, fmt.Errorf("session tools copy is invalid: %w", err)
	}
	tools, err := compactAll(installed.Tools)
	if err != nil {
		return SessionConfig{}, err
	}
	servers, err := serverEntries(installed.MCPServers)
	if err != nil {
		return SessionConfig{}, err
	}
	drives, err := sessionDrivesTx(ctx, tx, workspaceID, sessionID)
	if err != nil {
		return SessionConfig{}, err
	}
	efforts, err := agent.DecodeSessionEfforts(effortsJSON.String)
	if err != nil {
		return SessionConfig{}, err
	}
	object := configObject{
		Generation: generation, Model: main.Model, Effort: efforts.SentToMain(), ContextWindowTokens: main.ContextWindowTokens, System: main.System,
		Drives: drives, Tools: tools, MCPServers: servers, Agents: []any{},
	}
	if reviewerInstructions.Valid {
		object.ReviewerInstructions = &reviewerInstructions.String
	}
	if main.Multiagent != nil && main.Multiagent.Subagents != nil {
		object.InlineAgents = main.Multiagent.Subagents.InlineAgents
		for _, listed := range main.Multiagent.Subagents.PredefinedAgents {
			if listed.Self {
				object.Agents = append(object.Agents, selfAgentEntry{Name: main.Name, Description: main.Description, Self: true})
				continue
			}
			entry, err := listedAgentTx(ctx, tx, workspaceID, listed)
			if err != nil {
				return SessionConfig{}, err
			}
			entry.Effort = efforts.SentToListed(listed.ID, listed.Version)
			object.Agents = append(object.Agents, entry)
		}
	}
	var text bytes.Buffer
	encoder := json.NewEncoder(&text)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(object); err != nil {
		return SessionConfig{}, err
	}
	return SessionConfig{Generation: generation, Text: string(bytes.TrimSuffix(text.Bytes(), []byte("\n")))}, nil
}

type SessionAgent struct {
	ID      string
	Version int
	Name    string
}

type SessionAgents struct {
	Main   SessionAgent
	Listed []SessionAgent
}

func (a SessionAgents) Named(name string) (SessionAgent, bool) {
	for _, listed := range a.Listed {
		if listed.Name == name {
			return listed, true
		}
	}
	return SessionAgent{}, false
}

func ReadSessionAgentsTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID string) (SessionAgents, error) {
	var agents SessionAgents
	var mainJSON string
	err := tx.QueryRow(ctx,
		`SELECT av.agent_id, av.version, av.config_json
		   FROM sessions s
		   JOIN agent_versions av ON av.workspace_id = s.workspace_id AND av.id = s.agent_version_id
		  WHERE s.workspace_id = $1 AND s.id = $2`,
		workspaceID, sessionID,
	).Scan(&agents.Main.ID, &agents.Main.Version, &mainJSON)
	if dbconnect.IsNoRows(err) {
		return SessionAgents{}, ErrSessionNotFound
	}
	if err != nil {
		return SessionAgents{}, err
	}
	main, err := decodeVersionConfig(mainJSON)
	if err != nil {
		return SessionAgents{}, err
	}
	agents.Main.Name = main.Name
	if main.Multiagent == nil || main.Multiagent.Subagents == nil {
		return agents, nil
	}
	for _, listed := range main.Multiagent.Subagents.PredefinedAgents {
		if listed.Self {
			agents.Listed = append(agents.Listed, agents.Main)
			continue
		}
		entry, err := listedAgentTx(ctx, tx, workspaceID, listed)
		if err != nil {
			return SessionAgents{}, err
		}
		agents.Listed = append(agents.Listed, SessionAgent{ID: listed.ID, Version: listed.Version, Name: entry.Name})
	}
	return agents, nil
}

func listedAgentTx(ctx context.Context, tx *dbconnect.Tx, workspaceID string, listed agent.PredefinedAgent) (listedAgentEntry, error) {
	var configJSON string
	err := tx.QueryRow(ctx,
		`SELECT config_json FROM agent_versions WHERE workspace_id = $1 AND agent_id = $2 AND version = $3`,
		workspaceID, listed.ID, listed.Version,
	).Scan(&configJSON)
	if dbconnect.IsNoRows(err) {
		return listedAgentEntry{}, fmt.Errorf("listed agent %s version %d is missing", listed.ID, listed.Version)
	}
	if err != nil {
		return listedAgentEntry{}, err
	}
	version, err := decodeVersionConfig(configJSON)
	if err != nil {
		return listedAgentEntry{}, err
	}
	tools, err := compactAll(version.Tools)
	if err != nil {
		return listedAgentEntry{}, err
	}
	servers, err := serverEntries(version.MCPServers)
	if err != nil {
		return listedAgentEntry{}, err
	}
	return listedAgentEntry{
		Name: version.Name, Description: version.Description, Model: version.Model,
		ContextWindowTokens: version.ContextWindowTokens, System: version.System,
		Tools: tools, MCPServers: servers,
	}, nil
}

func sessionDrivesTx(ctx context.Context, tx *dbconnect.Tx, workspaceID, sessionID string) ([]driveEntry, error) {
	rows, err := tx.Query(ctx,
		`SELECT drive_id, access FROM session_drive_bindings WHERE workspace_id = $1 AND session_id = $2 ORDER BY drive_id`,
		workspaceID, sessionID,
	)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	drives := []driveEntry{}
	for rows.Next() {
		var drive driveEntry
		if err := rows.Scan(&drive.DriveID, &drive.Access); err != nil {
			return nil, err
		}
		drives = append(drives, drive)
	}
	return drives, rows.Err()
}

func decodeVersionConfig(raw string) (versionConfig, error) {
	var config versionConfig
	if err := json.Unmarshal([]byte(raw), &config); err != nil {
		return versionConfig{}, fmt.Errorf("agent version config is invalid: %w", err)
	}
	config.Model, _ = agent.SplitStoredModel(config.Model)
	return config, nil
}

func compactAll(entries []json.RawMessage) ([]json.RawMessage, error) {
	compacted := make([]json.RawMessage, 0, len(entries))
	for _, entry := range entries {
		written, err := compactWithoutHTMLEscapes(entry)
		if err != nil {
			return nil, err
		}
		compacted = append(compacted, written)
	}
	return compacted, nil
}

func compactWithoutHTMLEscapes(raw json.RawMessage) (json.RawMessage, error) {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var out bytes.Buffer
	strings := json.NewEncoder(&out)
	strings.SetEscapeHTML(false)
	type level struct {
		object  bool
		entries int
	}
	var stack []level
	for {
		token, err := decoder.Token()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("tool entry is invalid: %w", err)
		}
		if delim, ok := token.(json.Delim); ok && (delim == '}' || delim == ']') {
			stack = stack[:len(stack)-1]
			out.WriteByte(byte(delim))
			continue
		}
		if len(stack) > 0 {
			top := &stack[len(stack)-1]
			switch {
			case top.object && top.entries%2 == 1:
				out.WriteByte(':')
			case top.entries > 0:
				out.WriteByte(',')
			}
			top.entries++
		}
		switch value := token.(type) {
		case json.Delim:
			out.WriteByte(byte(value))
			stack = append(stack, level{object: value == '{'})
		case string:
			if err := strings.Encode(value); err != nil {
				return nil, err
			}
			out.Truncate(out.Len() - 1)
		case json.Number:
			out.WriteString(value.String())
		case bool:
			out.WriteString(strconv.FormatBool(value))
		case nil:
			out.WriteString("null")
		}
	}
	return out.Bytes(), nil
}

func serverEntries(servers []json.RawMessage) ([]serverEntry, error) {
	entries := make([]serverEntry, 0, len(servers))
	for _, raw := range servers {
		var server serverEntry
		if err := json.Unmarshal(raw, &server); err != nil {
			return nil, fmt.Errorf("mcp server entry is invalid: %w", err)
		}
		entries = append(entries, server)
	}
	return entries, nil
}
