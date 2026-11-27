package agentruntimebridge

import (
	"database/sql"
	"strings"
	"testing"

	"github.com/tetral-ai/tetral/internal/storage/storagetest/sessionfixture"
)

func TestUnknownToolDeniedCallIsAStoredRow(t *testing.T) {
	f := newStateFixture(t)
	f.openRun("run an unknown tool")
	f.start("mreq_unknown_tool", 1)
	toolUse := f.call("mreq_unknown_tool", "call_unknown_tool", "no_such_tool", `{"x":1}`, "deny")

	var decision, status string
	var result sql.NullString
	readRow := func() {
		t.Helper()
		if err := f.admin.QueryRowContext(f.ctx, `SELECT COALESCE(decision, ''), status, result_event_id FROM session_tool_calls
			WHERE workspace_id='default' AND session_id=$1 AND tool_use_event_id=$2`, f.scope.SessionId, toolUse).Scan(&decision, &status, &result); err != nil {
			t.Fatalf("read the call row: %v", err)
		}
	}
	readRow()
	if decision != "deny" || status != "resolving" || result.Valid {
		t.Fatalf("declared call row = %s/%s/%v; want deny/resolving with no result", decision, status, result)
	}
	if waiting := waitingCalls(f.load()); waiting != "call_unknown_tool=resolving@mreq_unknown_tool" {
		t.Fatalf("waiting calls after the declaration = %q", waiting)
	}

	settled, err := f.client.SettleToolResult(f.ctx, sessionfixture.BridgeToolSettlementRequestForTest(f.scope,
		sessionfixture.BridgeErrorToolSettlementForTest(toolUse, "no_such_tool is not a tool")))
	if err != nil || settled.GetCommitted() == nil {
		t.Fatalf("the denial's result = %v, %v", settled, err)
	}
	readRow()
	if decision != "deny" || status != "resolved" || !result.Valid {
		t.Fatalf("settled call row = %s/%s/%v; want deny/resolved with its result", decision, status, result)
	}
	loaded := f.load()
	if waiting := waitingCalls(loaded); waiting != "" {
		t.Fatalf("waiting calls after the result = %q; want none", waiting)
	}
	var reply string
	for _, entry := range loaded.GetEntries() {
		if entry.GetModelRequestId() == "mreq_unknown_tool" {
			reply = partKinds(t, entry) + " " + strings.Join(entry.GetPartsJson(), "|")
		}
	}
	if !strings.HasPrefix(reply, "tool_call,tool_result ") || !strings.Contains(reply, `"modelToolCallId":"call_unknown_tool"`) ||
		!strings.Contains(reply, "no_such_tool is not a tool") {
		t.Fatalf("reply entry = %q; want the call and its result", reply)
	}
}
