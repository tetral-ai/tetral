package integration

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"sync"
	"testing"
)

type contentE2E struct {
	controlMu                   sync.Mutex
	environmentID, approvalMode string
	nextSession                 int

	db              *sql.DB
	developer       *publicDeveloper
	gateway         *contentGatewayChild
	session         string
	baseURL, apiKey string
}

func (c *contentE2E) newSession(t *testing.T) string {
	t.Helper()
	c.controlMu.Lock()
	c.nextSession++
	ordinal := c.nextSession
	c.controlMu.Unlock()
	raw := c.developer.provision(t, c.environmentID, map[string]any{"name": fmt.Sprintf("content-cycle-%d", ordinal), "model": "anthropic/claude-opus-4-8", "approval_mode": c.approvalMode, "tools": []any{map[string]any{"type": "tetral_agent_toolset", "family": "claude"}}, "skills": []any{}, "metadata": map[string]any{}})
	var value struct {
		Session struct {
			ID string `json:"id"`
		} `json:"session"`
	}
	if json.Unmarshal(raw, &value) != nil || value.Session.ID == "" {
		t.Fatal("resource Session creation failed")
	}
	return value.Session.ID
}
