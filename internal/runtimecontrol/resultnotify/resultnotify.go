package resultnotify

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/tetral-ai/tetral/internal/dbconnect"
)

const ExecutionResultNotificationChannel = "tetral_tool_execution_result"

type ExecutionResultHint struct {
	WorkspaceID     string `json:"workspace_id"`
	SessionID       string `json:"session_id"`
	SessionThreadID string `json:"session_thread_id"`
	ToolUseEventID  string `json:"tool_use_event_id"`
}

func (hint ExecutionResultHint) Valid() bool {
	return hint.WorkspaceID != "" && hint.SessionID != "" &&
		hint.SessionThreadID != "" && hint.ToolUseEventID != ""
}

func ParseExecutionResultHint(payload string) (ExecutionResultHint, bool) {
	var hint ExecutionResultHint
	if err := json.Unmarshal([]byte(payload), &hint); err != nil || !hint.Valid() {
		return ExecutionResultHint{}, false
	}
	return hint, true
}

func NotifyExecutionResultTx(ctx context.Context, tx *dbconnect.Tx, hint ExecutionResultHint) error {
	if !hint.Valid() {
		return errors.New("tool execution result notice identity is incomplete")
	}
	payload, err := json.Marshal(hint)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `SELECT pg_notify($1, $2)`, ExecutionResultNotificationChannel, string(payload))
	return err
}
