package httpapi_test

import (
	"context"
	"net/http"
	"reflect"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/sessioneventwrite"
	"github.com/tetral-ai/tetral/internal/workspace"
)

func TestTheEventsOfASubAgentsCallThatWaitsForTheClientAreListedWithinTheAPIsDescriptionWithTheirThreadOnTheSessionsListAndWithoutItOnTheThreadsOwn(t *testing.T) {
	t.Parallel()
	env := newSessionRealDependenciesIntegrationEnv(t)
	created := env.request(http.MethodPost, "/v1/sessions", env.createBody(env.agentID, env.vaultID))
	assertHTTPStatus(t, created, http.StatusOK)
	var session sessionIntegrationSessionResponse
	decodeSessionIntegrationJSON(t, created, &session)
	var mainThread string
	if err := env.admin.QueryRowContext(t.Context(), `SELECT main_thread_id FROM sessions WHERE id = $1`, session.ID).Scan(&mainThread); err != nil {
		t.Fatal(err)
	}
	const worker = "thr_worker"
	if _, err := env.admin.ExecContext(t.Context(),
		`INSERT INTO session_threads (workspace_id, id, session_id, parent_thread_id, role, visibility, status, agent_json, task_name, created_at, last_active_at, updated_at)
		 VALUES ($1, $2, $3, $4, 'subagent', 'public', 'idle', '{"type":"inline","name":"worker","description":null,"system":null}', $2, now(), now(), now())`,
		string(workspace.DefaultID), worker, session.ID, mainThread); err != nil {
		t.Fatalf("the sub-agent's thread: %v", err)
	}
	client := dbconnect.NewClientForTesting(env.runtimeDB)
	now := time.Now().UTC()
	names := map[string]string{}
	sequence := int64(1000)
	for _, of := range []struct{ thread, name string }{{worker, "the sub-agent"}, {mainThread, "the main thread"}} {
		for _, event := range []struct{ kind, payload string }{
			{"agent.tool_use", `{"type":"agent.tool_use","name":"exec_command","input":{"cmd":"make"},"evaluated_permission":"ask","evaluation":{"type":"always_ask"}}`},
			{"agent.mcp_tool_use", `{"type":"agent.mcp_tool_use","name":"search","mcp_server_name":"docs","input":{"query":"make"},"evaluated_permission":"ask","evaluation":{"type":"always_ask"}}`},
			{"user.tool_confirmation", `{"type":"user.tool_confirmation","tool_use_id":"sevt_asked","result":"allow"}`},
		} {
			sequence++
			id := "sevt_" + event.kind + "_of_" + of.thread
			names[id] = event.kind + " of " + of.name
			if err := client.WithWorkspaceTx(context.Background(), string(workspace.DefaultID), "httpapi.test_waiting_call_event", func(tx *dbconnect.Tx) error {
				written := sessioneventwrite.InitialEvent{
					WorkspaceID: string(workspace.DefaultID), SessionID: session.ID, SessionThreadID: of.thread, EventID: id, Sequence: sequence,
					Type: event.kind, PayloadJSON: event.payload, Visibility: "public", SessionVisible: true, CreatedAt: now, ProcessedAt: &now}
				if event.kind != "user.tool_confirmation" {
					written.ModelRequestID, written.ModelToolCallID = "mreq_of_"+of.thread, "toolu_"+id
				}
				_, err := sessioneventwrite.InsertInitialTx(context.Background(), tx, written)
				return err
			}); err != nil {
				t.Fatalf("the %s: %v", names[id], err)
			}
		}
	}
	listed := func(path string) []string {
		t.Helper()
		recorder := env.request(http.MethodGet, path+"?limit=100&order=asc", "")
		assertHTTPStatus(t, recorder, http.StatusOK)
		var page struct {
			Data []struct {
				ID     string  `json:"id"`
				Thread *string `json:"session_thread_id"`
			} `json:"data"`
		}
		decodeSessionIntegrationJSON(t, recorder, &page)
		lines := []string{}
		for _, event := range page.Data {
			name, mine := names[event.ID]
			switch {
			case !mine:
			case event.Thread == nil:
				lines = append(lines, name+", names no thread")
			default:
				lines = append(lines, name+", names "+*event.Thread)
			}
		}
		return lines
	}
	onTheSession := []string{
		"agent.tool_use of the sub-agent, names " + worker,
		"agent.mcp_tool_use of the sub-agent, names " + worker,
		"user.tool_confirmation of the sub-agent, names " + worker,
		"agent.tool_use of the main thread, names no thread",
		"agent.mcp_tool_use of the main thread, names no thread",
		"user.tool_confirmation of the main thread, names no thread",
	}
	if got := listed("/v1/sessions/" + session.ID + "/events"); !reflect.DeepEqual(got, onTheSession) {
		t.Errorf("the Session's list holds\n%q\nwant\n%q", got, onTheSession)
	}
	onItsOwn := []string{
		"agent.tool_use of the sub-agent, names no thread",
		"agent.mcp_tool_use of the sub-agent, names no thread",
		"user.tool_confirmation of the sub-agent, names no thread",
	}
	if got := listed("/v1/sessions/" + session.ID + "/threads/" + worker + "/events"); !reflect.DeepEqual(got, onItsOwn) {
		t.Errorf("the sub-agent's list holds\n%q\nwant\n%q", got, onItsOwn)
	}
}
