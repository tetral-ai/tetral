package agent

import (
	"database/sql"
	"encoding/json"
	"time"
)

func agentFromStoredConfig(agentID string, versionID string, version int, configJSON string, archivedAt sql.NullTime, createdAt time.Time, updatedAt time.Time) (*Agent, error) {
	return finalizeAgent(&Agent{ID: agentID, VersionID: versionID, Version: version}, configJSON, archivedAt, createdAt, updatedAt)
}

func finalizeAgent(agent *Agent, configJSON string, archivedAt sql.NullTime, createdAt time.Time, updatedAt time.Time) (*Agent, error) {
	agent.Type = "agent"

	if err := json.Unmarshal([]byte(configJSON), &agent.AgentConfig); err != nil {
		return nil, err
	}
	agent.AgentConfig = agent.Normalize()

	agent.CreatedAt = createdAt.UTC()
	agent.UpdatedAt = updatedAt.UTC()
	if archivedAt.Valid {
		t := archivedAt.Time.UTC()
		agent.ArchivedAt = &t
	}

	return agent, nil
}
