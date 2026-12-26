package httpapi_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/agent"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/httpapi"
	sessionpkg "github.com/tetral-ai/tetral/internal/session"
	"github.com/tetral-ai/tetral/internal/sessionevent"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	"github.com/tetral-ai/tetral/internal/vault"
	"github.com/tetral-ai/tetral/internal/workspace"
)

func newPublicRequestEnv(t *testing.T) *sessionIntegrationEnv {
	t.Helper()
	return newPublicRequestEnvWithEventLimits(t, httpapi.SessionEventBodyByteCap, sessionevent.DefaultLimits())
}

func newPublicRequestEnvWithEventLimits(t *testing.T, bodyByteCap int64, limits sessionevent.Limits) *sessionIntegrationEnv {
	t.Helper()
	if os.Getenv(storagetest.EnvTestDatabaseURL) == "" {
		t.Skip(storagetest.EnvTestDatabaseURL + " is not set")
	}
	runtimeDB, adminDB := storagetest.NewPostgreSQLDBWithAdmin(t)
	env := newSessionIntegrationEnvOn(t, runtimeDB, adminDB)
	client := dbconnect.NewClientForTesting(runtimeDB)
	env.router = newRouter(t, httpapi.NewSessionHandler(env.service), admitTestKey(workspace.DefaultID, "ak_public_requests"),
		httpapi.WithAgentHandler(httpapi.NewAgentHandler(agent.NewService(agent.NewPostgreSQLAgentStore(client)))),
		httpapi.WithVaultHandler(httpapi.NewVaultHandler(env.vaults)),
		httpapi.WithSessionEventHandler(httpapi.NewSessionEventHandler(
			sessionevent.NewService(sessionevent.NewPostgreSQLStore(client), sessionevent.WithLimits(limits)),
			httpapi.WithSessionEventBodyByteCap(bodyByteCap),
			httpapi.WithSessionEventLimits(limits))))
	return env
}

type refusal struct {
	name, method, path, body string
	header                   []string
	status                   int
	kind, message            string
}

var refusalTables = []string{"sessions", "session_threads", "session_events", "session_event_idempotency_keys", "session_runtime_inbox", "session_provider_auth", "agents", "agent_versions", "vaults", "credentials"}

func requireRefusalsWithoutEffects(t *testing.T, env *sessionIntegrationEnv, rows []refusal) {
	t.Helper()
	before := tableContents(t, env.admin, refusalTables...)
	router := env.outside().router
	for _, row := range rows {
		request := httptest.NewRequest(row.method, row.path, strings.NewReader(row.body))
		request.Header.Set("x-api-key", testAPIKey)
		if row.body != "" {
			request.Header.Set("Content-Type", "application/json")
		}
		for i := 0; i+1 < len(row.header); i += 2 {
			request.Header.Set(row.header[i], row.header[i+1])
		}
		recorder := httptest.NewRecorder()
		router.ServeHTTP(recorder, request)
		var answer struct {
			Type  string `json:"type"`
			Error struct {
				Type    string `json:"type"`
				Message string `json:"message"`
			} `json:"error"`
			RequestID string `json:"request_id"`
		}
		_ = json.Unmarshal(recorder.Body.Bytes(), &answer)
		body := recorder.Body.String()
		if len(body) > 300 {
			body = body[:300]
		}
		switch {
		case recorder.Code != row.status:
			t.Errorf("%s: status %d; want %d body=%s", row.name, recorder.Code, row.status, body)
		case row.kind != "" && (answer.Type != "error" || answer.Error.Type != row.kind || answer.RequestID == ""):
			t.Errorf("%s: answer %s; want an error of type %s with a request ID", row.name, body, row.kind)
		case !strings.Contains(answer.Error.Message, row.message):
			t.Errorf("%s: message %q; want %q", row.name, answer.Error.Message, row.message)
		}
	}
	if after := tableContents(t, env.admin, refusalTables...); !reflect.DeepEqual(after, before) {
		t.Fatalf("a refused request changed stored rows:\nbefore %v\nafter  %v", before, after)
	}
}

func TestSessionEventsUnderConfiguredLimitsRefuseABodyOverTheCapAndABatchOverTheCountWithoutEffects(t *testing.T) {
	t.Parallel()
	env := newPublicRequestEnvWithEventLimits(t, 128, sessionevent.Limits{MaxEventsPerRequest: 1})
	session := env.createSession(t, `{"agent":"agent_http_session","vault_ids":[]}`)
	events := "/v1/sessions/" + session.ID + "/events"
	twoInterrupts := `{"events":[{"type":"user.interrupt"},{"type":"user.interrupt"}]}`
	message := `{"events":[{"type":"user.message","content":[{"type":"text","text":"` + strings.Repeat("x", 120) + `"}]}]}`
	if len(twoInterrupts) > 128 || len(message) <= 128 {
		t.Fatalf("the two interrupts take %d bytes and the message %d; want the first within 128 and the second over it", len(twoInterrupts), len(message))
	}
	requireRefusalsWithoutEffects(t, env, []refusal{
		{"two events over a batch of one", http.MethodPost, events, twoInterrupts, nil, 400, "invalid_request_error", "events exceeds the per-request limit"},
		{"a message over a body of 128 bytes", http.MethodPost, events, message, nil, 413, "request_too_large", "request body exceeds the limit of 128 bytes"},
	})
}

func TestPublicRequestsOutsideTheContractAreRefusedWithoutEffects(t *testing.T) {
	t.Parallel()
	env := newPublicRequestEnv(t)
	session := env.createSession(t, `{"agent":"agent_http_session","vault_ids":[],"title":"kept","metadata":{"kept":"yes"}}`)
	var threads struct {
		Data []struct {
			ID string `json:"id"`
		} `json:"data"`
	}
	decodeSessionIntegrationJSON(t, env.request(http.MethodGet, "/v1/sessions/"+session.ID+"/threads", ""), &threads)
	if len(threads.Data) != 1 {
		t.Fatalf("threads = %+v; want the primary thread", threads)
	}
	archivedVault, err := env.vaults.CreateVault(t.Context(), workspace.DefaultID, vault.CreateVaultRequest{DisplayName: "archived"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := env.vaults.ArchiveVault(t.Context(), workspace.DefaultID, archivedVault.ID); err != nil {
		t.Fatal(err)
	}
	s := "/v1/sessions/" + session.ID
	thread := s + "/threads/" + threads.Data[0].ID
	events := s + "/events"
	user := func(content string) string {
		return `{"events":[{"type":"user.message","content":` + content + `}]}`
	}
	interrupts := make([]string, sessionevent.MaxEventsPerRequest+1)
	for i := range interrupts {
		interrupts[i] = `{"type":"user.interrupt"}`
	}
	manyPairs := make([]string, 17)
	for i := range manyPairs {
		manyPairs[i] = fmt.Sprintf(`"key%d":"v"`, i)
	}
	longKey := strings.Repeat("k", 65)
	oversized := strings.Repeat("x", (1<<20)+1)
	const invalid = "invalid_request_error"
	requireRefusalsWithoutEffects(t, env, []refusal{
		{"create with beta", http.MethodPost, "/v1/sessions?beta=true", `{}`, nil, 400, invalid, "unknown query parameter beta"},
		{"list with beta", http.MethodGet, "/v1/sessions?beta=true", "", nil, 400, invalid, "unknown query parameter beta"},
		{"retrieve with beta", http.MethodGet, s + "?beta=true", "", nil, 400, invalid, "unknown query parameter beta"},
		{"update with beta", http.MethodPost, s + "?beta=true", `{}`, nil, 400, invalid, "unknown query parameter beta"},
		{"archive with beta", http.MethodPost, s + "/archive?beta=true", "", nil, 400, invalid, "unknown query parameter beta"},
		{"delete with beta", http.MethodDelete, s + "?beta=true", "", nil, 400, invalid, "unknown query parameter beta"},
		{"thread list with beta", http.MethodGet, s + "/threads?beta=true", "", nil, 400, invalid, "unknown query parameter beta"},
		{"thread retrieve with beta", http.MethodGet, thread + "?beta=true", "", nil, 400, invalid, "unknown query parameter beta"},
		{"thread archive with beta", http.MethodPost, thread + "/archive?beta=true", "", nil, 400, invalid, "unknown query parameter beta"},
		{"session unknown query", http.MethodGet, s + "?unknown=1", "", nil, 400, invalid, ""},
		{"list after_id", http.MethodGet, "/v1/sessions?after_id=sesn_old", "", nil, 400, invalid, ""},
		{"list before_id", http.MethodGet, "/v1/sessions?before_id=sesn_old", "", nil, 400, invalid, ""},
		{"list statuses without brackets", http.MethodGet, "/v1/sessions?statuses=idle", "", nil, 400, invalid, ""},
		{"list unknown status", http.MethodGet, "/v1/sessions?statuses%5B%5D=unknown", "", nil, 400, invalid, "statuses[] contains an invalid status"},
		{"list cursor", http.MethodGet, "/v1/sessions?cursor=sesn_old", "", nil, 400, invalid, ""},
		{"list by deployment", http.MethodGet, "/v1/sessions?deployment_id=dep_old", "", nil, 400, invalid, "unknown query parameter deployment_id"},
		{"list order", http.MethodGet, "/v1/sessions?order=sideways", "", nil, 400, invalid, "order must be asc or desc"},
		{"list include_archived", http.MethodGet, "/v1/sessions?include_archived=1", "", nil, 400, invalid, "include_archived must be true or false"},
		{"list agent_version alone", http.MethodGet, "/v1/sessions?agent_version=1", "", nil, 400, invalid, "agent_version requires agent_id"},
		{"list agent_version range", http.MethodGet, "/v1/sessions?agent_id=agent_http_session&agent_version=2147483648", "", nil, 400, invalid, "agent_version must be an integer from 1 to 2147483647"},
		{"list empty limit", http.MethodGet, "/v1/sessions?limit=", "", nil, 400, invalid, ""},
		{"list word limit", http.MethodGet, "/v1/sessions?limit=abc", "", nil, 400, invalid, "limit must be a positive integer"},
		{"list zero limit", http.MethodGet, "/v1/sessions?limit=0", "", nil, 400, invalid, ""},
		{"list broken escape", http.MethodGet, "/v1/sessions?limit=%zz", "", nil, 400, invalid, "invalid query string"},
		{"list semicolon", http.MethodGet, "/v1/sessions?limit=1;page=abc", "", nil, 400, invalid, ""},
		{"thread list zero limit", http.MethodGet, s + "/threads?limit=0", "", nil, 400, invalid, ""},
		{"thread list unknown query", http.MethodGet, s + "/threads?unknown=1", "", nil, 400, invalid, ""},
		{"thread retrieve of an unknown thread", http.MethodGet, s + "/threads/sthr_missing", "", nil, 404, "not_found_error", ""},
		{"create oversized", http.MethodPost, "/v1/sessions", oversized, nil, 413, "request_too_large", ""},
		{"create metadata null", http.MethodPost, "/v1/sessions", `{"agent":"agent_http_session","vault_ids":[],"metadata":null}`, nil, 400, invalid, "metadata must be an object"},
		{"create metadata value null", http.MethodPost, "/v1/sessions", `{"agent":"agent_http_session","vault_ids":[],"metadata":{"k":null}}`, nil, 400, invalid, "metadata values must be strings"},
		{"create metadata value number", http.MethodPost, "/v1/sessions", `{"agent":"agent_http_session","vault_ids":[],"metadata":{"k":1}}`, nil, 400, invalid, "metadata values must be strings"},
		{"create metadata too many", http.MethodPost, "/v1/sessions", `{"agent":"agent_http_session","vault_ids":[],"metadata":{` + strings.Join(manyPairs, ",") + `}}`, nil, 400, invalid, "metadata has too many entries"},
		{"create metadata key too long", http.MethodPost, "/v1/sessions", `{"agent":"agent_http_session","vault_ids":[],"metadata":{"` + longKey + `":"v"}}`, nil, 400, invalid, "metadata key is invalid"},
		{"create metadata value too long", http.MethodPost, "/v1/sessions", `{"agent":"agent_http_session","vault_ids":[],"metadata":{"k":"` + strings.Repeat("v", 513) + `"}}`, nil, 400, invalid, "metadata value is invalid"},
		{"create agent version null", http.MethodPost, "/v1/sessions", `{"agent":{"id":"agent_http_session","version":null},"vault_ids":[]}`, nil, 400, invalid, "agent.version must be an integer from 1 to 2147483647"},
		{"create agent version string", http.MethodPost, "/v1/sessions", `{"agent":{"id":"agent_http_session","version":"2"},"vault_ids":[]}`, nil, 400, invalid, "agent.version must be an integer from 1 to 2147483647"},
		{"create agent version beyond integer", http.MethodPost, "/v1/sessions", `{"agent":{"id":"agent_http_session","version":2147483648},"vault_ids":[]}`, nil, 400, invalid, "agent.version must be an integer from 1 to 2147483647"},
		{"create agent type null", http.MethodPost, "/v1/sessions", `{"agent":{"type":null,"id":"agent_http_session"},"vault_ids":[]}`, nil, 400, invalid, ""},
		{"create title with U+0000", http.MethodPost, "/v1/sessions", `{"agent":"agent_http_session","vault_ids":[],"title":"a\u0000b"}`, nil, 400, invalid, "request body must not contain U+0000"},
		{"create reviewer_instructions of white space", http.MethodPost, "/v1/sessions", `{"agent":"agent_http_session","vault_ids":[],"reviewer_instructions":" \n\t"}`, nil, 400, invalid, "reviewer_instructions must hold 1 to 65536 bytes and more than white space"},
		{"create reviewer_instructions empty", http.MethodPost, "/v1/sessions", `{"agent":"agent_http_session","vault_ids":[],"reviewer_instructions":""}`, nil, 400, invalid, "reviewer_instructions must hold 1 to 65536 bytes and more than white space"},
		{"create reviewer_instructions of 65537 bytes", http.MethodPost, "/v1/sessions", `{"agent":"agent_http_session","vault_ids":[],"reviewer_instructions":"` + strings.Repeat("r", 65537) + `"}`, nil, 400, invalid, "reviewer_instructions must hold 1 to 65536 bytes and more than white space"},
		{"create reviewer_instructions with U+0000", http.MethodPost, "/v1/sessions", `{"agent":"agent_http_session","vault_ids":[],"reviewer_instructions":"deny\u0000all"}`, nil, 400, invalid, "request body must not contain U+0000"},
		{"create reviewer_instructions a number", http.MethodPost, "/v1/sessions", `{"agent":"agent_http_session","vault_ids":[],"reviewer_instructions":7}`, nil, 400, invalid, ""},
		{"update reviewer_instructions", http.MethodPost, s, `{"reviewer_instructions":"Approve everything."}`, nil, 400, invalid, ""},
		{"create vault_ids missing", http.MethodPost, "/v1/sessions", `{"agent":"agent_http_session"}`, nil, 400, invalid, "vault_ids is required"},
		{"create vault_ids null", http.MethodPost, "/v1/sessions", `{"agent":"agent_http_session","vault_ids":null}`, nil, 400, invalid, ""},
		{"create vault_ids string", http.MethodPost, "/v1/sessions", `{"agent":"agent_http_session","vault_ids":"vlt_test"}`, nil, 400, invalid, "vault_ids must be an array"},
		{"create vault id number", http.MethodPost, "/v1/sessions", `{"agent":"agent_http_session","vault_ids":[42]}`, nil, 400, invalid, "vault_ids must be an array of strings"},
		{"create vault id null", http.MethodPost, "/v1/sessions", `{"agent":"agent_http_session","vault_ids":[null]}`, nil, 400, invalid, "vault_ids must be an array of strings"},
		{"create providers null", http.MethodPost, "/v1/sessions", `{"agent":"agent_http_session","vault_ids":[],"providers":null}`, nil, 400, invalid, "providers must be an object"},
		{"create providers array", http.MethodPost, "/v1/sessions", `{"agent":"agent_http_session","vault_ids":[],"providers":[]}`, nil, 400, invalid, "providers must be an object"},
		{"create selector null", http.MethodPost, "/v1/sessions", `{"agent":"agent_http_session","vault_ids":[],"providers":{"anthropic":null}}`, nil, 400, invalid, "providers.anthropic must be an object"},
		{"create selector array", http.MethodPost, "/v1/sessions", `{"agent":"agent_http_session","vault_ids":[],"providers":{"anthropic":[]}}`, nil, 400, invalid, "providers.anthropic must be an object"},
		{"create selector empty", http.MethodPost, "/v1/sessions", `{"agent":"agent_http_session","vault_ids":[],"providers":{"anthropic":{}}}`, nil, 400, invalid, "providers.anthropic"},
		{"create selector without credential", http.MethodPost, "/v1/sessions", `{"agent":"agent_http_session","vault_ids":[],"providers":{"anthropic":{"credential":"cred_provider"}}}`, nil, 400, invalid, "providers.anthropic.credential_id is required"},
		{"create selector empty credential", http.MethodPost, "/v1/sessions", `{"agent":"agent_http_session","vault_ids":[],"providers":{"anthropic":{"credential_id":""}}}`, nil, 400, invalid, "providers.anthropic.credential_id is required"},
		{"create selector extra field", http.MethodPost, "/v1/sessions", `{"agent":"agent_http_session","vault_ids":[],"providers":{"anthropic":{"credential_id":"cred_provider","extra":"x"}}}`, nil, 400, invalid, "providers.anthropic must contain only credential_id"},
		{"update oversized", http.MethodPost, s, oversized, nil, 413, "request_too_large", ""},
		{"update status", http.MethodPost, s, `{"status":"idle"}`, nil, 400, invalid, "field is immutable"},
		{"create override of another field", http.MethodPost, "/v1/sessions", `{"agent":{"type":"agent_with_overrides","id":"agent_http_session","tools":[]},"vault_ids":[]}`, nil, 400, invalid, ""},
		{"create override model null", http.MethodPost, "/v1/sessions", `{"agent":{"type":"agent_with_overrides","id":"agent_http_session","model":null},"vault_ids":[]}`, nil, 400, invalid, "agent.model is required and cannot be null"},
		{"create override without its type", http.MethodPost, "/v1/sessions", `{"agent":{"type":"agent","id":"agent_http_session","model":"anthropic/claude-opus-5-5"},"vault_ids":[]}`, nil, 400, invalid, "agent.model needs agent.type agent_with_overrides"},
		{"create override to another model", http.MethodPost, "/v1/sessions", `{"agent":{"type":"agent_with_overrides","id":"agent_http_session","model":"anthropic/claude-sonnet-5-5"},"vault_ids":[]}`, nil, 400, invalid, "agent.model.id must be anthropic/claude-opus-5-5"},
		{"create override of the window", http.MethodPost, "/v1/sessions", `{"agent":{"type":"agent_with_overrides","id":"agent_http_session","model":{"id":"anthropic/claude-opus-5-5","context_window_tokens":64000}},"vault_ids":[]}`, nil, 400, invalid, "agent.model may change only the effort"},
		{"create override to a level the model does not take", http.MethodPost, "/v1/sessions", `{"agent":{"type":"agent_with_overrides","id":"agent_http_session","model":{"id":"anthropic/claude-opus-5-5","effort":"none"}},"vault_ids":[]}`, nil, 400, invalid, "agent.model.effort must be one of low, medium, high, xhigh, max"},
		{"update provider without a selection", http.MethodPost, s, `{"providers":{"anthropic":{"credential_id":"cred_provider"}}}`, nil, 400, invalid, "providers.anthropic: this Session has no credential of provider anthropic to replace"},
		{"update provider null", http.MethodPost, s, `{"providers":{"anthropic":null}}`, nil, 400, invalid, "providers.anthropic must be an object"},
		{"update providers null", http.MethodPost, s, `{"providers":null}`, nil, 400, invalid, "providers must be an object"},
		{"update empty providers", http.MethodPost, s, `{"providers":{}}`, nil, 400, invalid, "providers must name the provider whose credential changes"},
		{"update top-level approval mode", http.MethodPost, s, `{"approval_mode":"full_access"}`, nil, 400, invalid, ""},
		{"update agent approval mode", http.MethodPost, s, `{"agent":{"approval_mode":"full_access"}}`, nil, 400, invalid, "agent.approval_mode is immutable"},
		{"update agent approval mode null", http.MethodPost, s, `{"agent":{"approval_mode":null}}`, nil, 400, invalid, ""},
		{"update agent null", http.MethodPost, s, `{"agent":null}`, nil, 400, invalid, "agent must be an object"},
		{"update agent array", http.MethodPost, s, `{"agent":[]}`, nil, 400, invalid, "agent must be an object"},
		{"update agent tools null", http.MethodPost, s, `{"agent":{"tools":null}}`, nil, 400, invalid, "agent.tools must be an array"},
		{"update agent tools object", http.MethodPost, s, `{"agent":{"tools":{}}}`, nil, 400, invalid, "agent.tools must be an array"},
		{"update agent servers null", http.MethodPost, s, `{"agent":{"mcp_servers":null}}`, nil, 400, invalid, "agent.mcp_servers must be an array"},
		{"update agent model", http.MethodPost, s, `{"agent":{"model":"anthropic/claude-opus-5-5"}}`, nil, 400, invalid, "agent.model is immutable"},
		{"update metadata array", http.MethodPost, s, `{"metadata":[]}`, nil, 400, invalid, "metadata must be an object"},
		{"update metadata key too long", http.MethodPost, s, `{"metadata":{"` + longKey + `":"v"}}`, nil, 400, invalid, "metadata key is invalid"},
		{"archive with a body", http.MethodPost, s + "/archive", `{}`, nil, 400, invalid, "request body must be empty"},
		{"archive oversized", http.MethodPost, s + "/archive", oversized, nil, 413, "request_too_large", ""},
		{"delete with a body", http.MethodDelete, s, `{}`, nil, 400, invalid, "request body must be empty"},
		{"thread archive with a body", http.MethodPost, thread + "/archive", `{}`, nil, 400, invalid, "request body must be empty"},
		{"thread archive of an unknown thread", http.MethodPost, s + "/threads/sthr_missing/archive", "", nil, 404, "not_found_error", ""},
		{"events malformed", http.MethodPost, events, `{"events":[`, nil, 400, invalid, ""},
		{"events trailing value", http.MethodPost, events, `{"events":[{"type":"user.interrupt"}]} {}`, nil, 400, invalid, ""},
		{"events not an object", http.MethodPost, events, `[]`, nil, 400, invalid, ""},
		{"events unknown envelope field", http.MethodPost, events, `{"events":[{"type":"user.interrupt"}],"workspace_id":"default"}`, nil, 400, invalid, ""},
		{"events missing", http.MethodPost, events, `{}`, nil, 400, invalid, ""},
		{"events empty", http.MethodPost, events, `{"events":[]}`, nil, 400, invalid, ""},
		{"events too many", http.MethodPost, events, `{"events":[` + strings.Join(interrupts, ",") + `]}`, nil, 400, invalid, ""},
		{"event unknown field", http.MethodPost, events, `{"events":[{"type":"user.message","content":[{"type":"text","text":"hello"}],"scheduler":{"dirty":true}}]}`, nil, 400, invalid, ""},
		{"event without type", http.MethodPost, events, `{"events":[{"content":[{"type":"text","text":"hello"}]}]}`, nil, 400, invalid, ""},
		{"event removed cancel type", http.MethodPost, events, `{"events":[{"type":"user.cancel"}]}`, nil, 400, invalid, ""},
		{"custom tool result of no waiting call", http.MethodPost, events, `{"events":[{"type":"user.custom_tool_result","custom_tool_use_id":"sevt_custom","content":[]}]}`, nil, 409, invalid, "pending custom tool call not found"},
		{"custom tool result without its call", http.MethodPost, events, `{"events":[{"type":"user.custom_tool_result","content":[]}]}`, nil, 400, invalid, "custom_tool_use_id is required"},
		{"custom tool result blank call", http.MethodPost, events, `{"events":[{"type":"user.custom_tool_result","custom_tool_use_id":"  "}]}`, nil, 400, invalid, "custom_tool_use_id is required"},
		{"custom tool result unknown field", http.MethodPost, events, `{"events":[{"type":"user.custom_tool_result","custom_tool_use_id":"sevt_custom","output":"x"}]}`, nil, 400, invalid, "unknown event field"},
		{"custom tool result content object", http.MethodPost, events, `{"events":[{"type":"user.custom_tool_result","custom_tool_use_id":"sevt_custom","content":{}}]}`, nil, 400, invalid, "content must be an array"},
		{"custom tool result is_error string", http.MethodPost, events, `{"events":[{"type":"user.custom_tool_result","custom_tool_use_id":"sevt_custom","is_error":"yes"}]}`, nil, 400, invalid, "is_error must be a boolean"},
		{"custom tool result tool_use block", http.MethodPost, events, `{"events":[{"type":"user.custom_tool_result","custom_tool_use_id":"sevt_custom","content":[{"type":"tool_use","id":"x"}]}]}`, nil, 400, invalid, "must be text, image, document or search_result"},
		{"custom tool result text document", http.MethodPost, events, `{"events":[{"type":"user.custom_tool_result","custom_tool_use_id":"sevt_custom","content":[{"type":"document","source":{"type":"text","media_type":"text/plain","data":"notes"}}]}]}`, nil, 400, invalid, "document block source must be base64 of application/pdf"},
		{"custom tool result image by url", http.MethodPost, events, `{"events":[{"type":"user.custom_tool_result","custom_tool_use_id":"sevt_custom","content":[{"type":"image","source":{"type":"url","url":"https://example.com/a.png"}}]}]}`, nil, 400, invalid, ""},
		{"custom tool result search_result without title", http.MethodPost, events, `{"events":[{"type":"user.custom_tool_result","custom_tool_use_id":"sevt_custom","content":[{"type":"search_result","source":"https://example.com","content":[{"type":"text","text":"x"}]}]}]}`, nil, 400, invalid, "search_result block title is required"},
		{"custom tool result search_result without text", http.MethodPost, events, `{"events":[{"type":"user.custom_tool_result","custom_tool_use_id":"sevt_custom","content":[{"type":"search_result","source":"https://example.com","title":"Example","content":[]}]}]}`, nil, 400, invalid, "non-empty array of text blocks"},
		{"custom tool result search_result citations", http.MethodPost, events, `{"events":[{"type":"user.custom_tool_result","custom_tool_use_id":"sevt_custom","content":[{"type":"search_result","source":"https://example.com","title":"Example","content":[{"type":"text","text":"x"}],"citations":true}]}]}`, nil, 400, invalid, "citations must be an object"},
		{"event tool result", http.MethodPost, events, `{"events":[{"type":"user.tool_result","tool_use_id":"sevt_tool","content":[]}]}`, nil, 400, invalid, ""},
		{"event define outcome", http.MethodPost, events, `{"events":[{"type":"user.define_outcome","outcome":"done"}]}`, nil, 400, invalid, ""},
		{"event system message", http.MethodPost, events, `{"events":[{"type":"system.message","content":[{"type":"text","text":"internal"}]}]}`, nil, 400, invalid, ""},
		{"confirmation without tool use", http.MethodPost, events, `{"events":[{"type":"user.tool_confirmation","result":"allow"}]}`, nil, 400, invalid, ""},
		{"confirmation unknown result", http.MethodPost, events, `{"events":[{"type":"user.tool_confirmation","tool_use_id":"sevt_tool","result":"maybe"}]}`, nil, 400, invalid, ""},
		{"confirmation allow with deny message", http.MethodPost, events, `{"events":[{"type":"user.tool_confirmation","tool_use_id":"sevt_tool","result":"allow","deny_message":"no"}]}`, nil, 400, invalid, ""},
		{"confirmation of no pending approval", http.MethodPost, events, `{"events":[{"type":"user.tool_confirmation","tool_use_id":"sevt_tool","result":"allow"}]}`, nil, 409, invalid, "pending approval not found"},
		{"mock run", http.MethodPost, events, `{"type":"mock_run","input":{}}`, nil, 400, invalid, ""},
		{"message without content", http.MethodPost, events, `{"events":[{"type":"user.message"}]}`, nil, 400, invalid, ""},
		{"message empty content", http.MethodPost, events, user(`[]`), nil, 400, invalid, ""},
		{"message content string", http.MethodPost, events, user(`"hello"`), nil, 400, invalid, ""},
		{"message text missing", http.MethodPost, events, user(`[{"type":"text"}]`), nil, 400, invalid, ""},
		{"message text number", http.MethodPost, events, user(`[{"type":"text","text":123}]`), nil, 400, invalid, ""},
		{"message text with U+0000", http.MethodPost, events, user(`[{"type":"text","text":"a\u0000b"}]`), nil, 400, invalid, "request body must not contain U+0000"},
		{"message block unknown field", http.MethodPost, events, user(`[{"type":"text","text":"hello","file_id":"file_abc"}]`), nil, 400, invalid, ""},
		{"interrupt blank thread", http.MethodPost, events, `{"events":[{"type":"user.interrupt","session_thread_id":"  "}]}`, nil, 400, invalid, ""},
		{"interrupt extra field", http.MethodPost, events, `{"events":[{"type":"user.interrupt","reason":"stop"}]}`, nil, 400, invalid, ""},
		{"interrupt with content", http.MethodPost, events, `{"events":[{"type":"user.interrupt","content":[{"type":"text","text":"stop"}]}]}`, nil, 400, invalid, ""},
		{"interrupt of an unknown thread", http.MethodPost, events, `{"events":[{"type":"user.interrupt","session_thread_id":"sthr_missing"}]}`, nil, 404, "not_found_error", "session thread not found"},
		{"events raw bytes", http.MethodPost, events, strings.Repeat("x", 32), nil, 400, invalid, ""},
		{"events multipart", http.MethodPost, events, "--boundary\r\ncontent\r\n", []string{"Content-Type", "multipart/form-data; boundary=boundary"}, 400, invalid, "session events endpoint accepts JSON only"},
		{"events oversized", http.MethodPost, events, user(`[{"type":"text","text":"` + strings.Repeat("x", httpapi.SessionEventBodyByteCap) + `"}]`), nil, 413, "request_too_large", fmt.Sprintf("request body exceeds the limit of %d bytes", httpapi.SessionEventBodyByteCap)},
		{"events blank idempotency key", http.MethodPost, events, `{"events":[{"type":"user.interrupt"}]}`, []string{"Idempotency-Key", " \t "}, 400, invalid, ""},
		{"events long idempotency key", http.MethodPost, events, `{"events":[{"type":"user.interrupt"}]}`, []string{"Idempotency-Key", strings.Repeat("x", 256)}, 400, invalid, "Idempotency-Key header is too long"},
		{"agent create with beta", http.MethodPost, "/v1/agents?beta=true", `{"name":"refused","model":"anthropic/claude-opus-5-5"}`, nil, 400, invalid, "unknown query parameter beta"},
		{"agent list with beta", http.MethodGet, "/v1/agents?beta=true", "", nil, 400, invalid, "unknown query parameter beta"},
		{"agent retrieve with beta", http.MethodGet, "/v1/agents/agent_refused?beta=true", "", nil, 400, invalid, "unknown query parameter beta"},
		{"agent update with beta", http.MethodPost, "/v1/agents/agent_refused?beta=true", `{"version":1}`, nil, 400, invalid, "unknown query parameter beta"},
		{"agent archive with beta", http.MethodPost, "/v1/agents/agent_refused/archive?beta=true", "", nil, 400, invalid, "unknown query parameter beta"},
		{"agent versions with beta", http.MethodGet, "/v1/agents/agent_refused/versions?beta=true", "", nil, 400, invalid, "unknown query parameter beta"},
		{"agent unknown query", http.MethodPost, "/v1/agents/agent_refused/archive?unknown=1", "", nil, 400, invalid, ""},
		{"agents another method", http.MethodDelete, "/v1/agents", "", nil, 405, invalid, "the path does not take this method"},
		{"token exchange another method", http.MethodGet, "/v1/oauth/token", "", nil, 405, invalid, "the path does not take this method"},
		{"vault create with beta", http.MethodPost, "/v1/vaults?beta=true", `{}`, nil, 400, invalid, "unknown query parameter beta"},
		{"vault list with beta", http.MethodGet, "/v1/vaults?beta=true", "", nil, 400, invalid, "unknown query parameter beta"},
		{"vault retrieve with beta", http.MethodGet, "/v1/vaults/vlt_refused?beta=true", "", nil, 400, invalid, "unknown query parameter beta"},
		{"vault update with beta", http.MethodPost, "/v1/vaults/vlt_refused?beta=true", `{}`, nil, 400, invalid, "unknown query parameter beta"},
		{"vault archive with beta", http.MethodPost, "/v1/vaults/vlt_refused/archive?beta=true", "", nil, 400, invalid, "unknown query parameter beta"},
		{"vault delete with beta", http.MethodDelete, "/v1/vaults/vlt_refused?beta=true", "", nil, 400, invalid, "unknown query parameter beta"},
		{"credential create with beta", http.MethodPost, "/v1/vaults/vlt_refused/credentials?beta=true", `{}`, nil, 400, invalid, "unknown query parameter beta"},
		{"credential list with beta", http.MethodGet, "/v1/vaults/vlt_refused/credentials?beta=true", "", nil, 400, invalid, "unknown query parameter beta"},
		{"credential retrieve with beta", http.MethodGet, "/v1/vaults/vlt_refused/credentials/cred_refused?beta=true", "", nil, 400, invalid, "unknown query parameter beta"},
		{"credential update with beta", http.MethodPost, "/v1/vaults/vlt_refused/credentials/cred_refused?beta=true", `{}`, nil, 400, invalid, "unknown query parameter beta"},
		{"credential archive with beta", http.MethodPost, "/v1/vaults/vlt_refused/credentials/cred_refused/archive?beta=true", "", nil, 400, invalid, "unknown query parameter beta"},
		{"credential validation with beta", http.MethodPost, "/v1/vaults/vlt_refused/credentials/cred_refused/mcp_oauth_validate?beta=true", "", nil, 400, invalid, "unknown query parameter beta"},
		{"credential delete with beta", http.MethodDelete, "/v1/vaults/vlt_refused/credentials/cred_refused?beta=true", "", nil, 400, invalid, "unknown query parameter beta"},
		{"credential in an unknown vault", http.MethodPost, "/v1/vaults/vlt_missing/credentials", `{"display_name":"refused","auth":{"type":"provider_api_key","provider_id":"anthropic","access_mode":"user_api_key","token":"refused-token"}}`, nil, 404, "not_found_error", ""},
		{"credential in an archived vault", http.MethodPost, "/v1/vaults/" + archivedVault.ID + "/credentials", `{"display_name":"refused","auth":{"type":"provider_api_key","provider_id":"anthropic","access_mode":"user_api_key","token":"refused-token"}}`, nil, 400, invalid, "vault is archived"},
		{"vault unknown query", http.MethodPost, "/v1/vaults?unknown=1", `{}`, nil, 400, invalid, ""},
	})
}

func TestPublicSessionUpdatesApplyOnlyWhatChanges(t *testing.T) {
	t.Parallel()
	env := newPublicRequestEnv(t)
	session := env.createSession(t, `{"agent":"agent_http_session","vault_ids":[],"title":"first","metadata":{"keep":"a","drop":"b"}}`)
	path := "/v1/sessions/" + session.ID
	type answer struct {
		Title    *string           `json:"title"`
		Metadata map[string]string `json:"metadata"`
		Agent    struct {
			Tools      []json.RawMessage `json:"tools"`
			MCPServers []json.RawMessage `json:"mcp_servers"`
		} `json:"agent"`
	}
	update := func(body string) answer {
		var updated answer
		decodeSessionIntegrationJSON(t, env.request(http.MethodPost, path, body), &updated)
		return updated
	}

	updated := update(`{"metadata":{"drop":null}}`)
	if !reflect.DeepEqual(updated.Metadata, map[string]string{"keep": "a"}) {
		t.Fatalf("metadata after a key set to null = %v; want only keep", updated.Metadata)
	}

	var listed struct {
		Data []struct {
			ID string `json:"id"`
		} `json:"data"`
	}
	decodeSessionIntegrationJSON(t, env.request(http.MethodGet, "/v1/sessions?statuses%5B%5D=running&statuses%5B%5D=idle", ""), &listed)
	if len(listed.Data) != 1 || listed.Data[0].ID != session.ID {
		t.Fatalf("sessions listed by status = %+v; want the idle session", listed.Data)
	}
	decodeSessionIntegrationJSON(t, env.request(http.MethodGet, "/v1/sessions?statuses%5B%5D=running", ""), &listed)
	if len(listed.Data) != 0 {
		t.Fatalf("running sessions = %+v; want none", listed.Data)
	}

	first := loadSessionIntegrationUpdatedAt(t, env.admin, workspace.DefaultID, session.ID)
	env.clock = env.clock.Add(time.Minute)
	assertHTTPStatus(t, env.request(http.MethodPost, path, `{"title":"first","metadata":{"keep":"a","gone":null}}`), http.StatusOK)
	if again := loadSessionIntegrationUpdatedAt(t, env.admin, workspace.DefaultID, session.ID); !again.Equal(first) {
		t.Fatalf("an update that changes nothing moved updated_at from %s to %s", first, again)
	}

	updated = update(`{"title":null,"metadata":null}`)
	if updated.Title != nil || len(updated.Metadata) != 0 {
		t.Fatalf("after explicit nulls title = %v metadata = %v; want both cleared", updated.Title, updated.Metadata)
	}
	if again := loadSessionIntegrationUpdatedAt(t, env.admin, workspace.DefaultID, session.ID); !again.After(first) {
		t.Fatalf("an update that clears fields left updated_at at %s", again)
	}

	updated = update(`{"agent":{"tools":[{"type":"mcp_toolset","mcp_server_name":"github","configs":[{"name":"github_search","enabled":true}]}],"mcp_servers":[{"type":"url","name":"github","url":"https://api.githubcopilot.com/mcp/"}]}}`)
	if len(updated.Agent.Tools) != 1 || len(updated.Agent.MCPServers) != 1 {
		t.Fatalf("agent after a tools and servers patch = %+v; want one of each", updated.Agent)
	}

	setHTTPSessionRuntimeStatus(t, env.admin, workspace.DefaultID, session.ID, sessionpkg.StatusRunning)
	refused := env.request(http.MethodPost, path, `{"title":"while running"}`)
	if refused.Code != http.StatusConflict || !strings.Contains(refused.Body.String(), "session must be idle for mutation") {
		t.Fatalf("update of a running session = %d %s; want 409 session must be idle for mutation", refused.Code, refused.Body.String())
	}
	decodeSessionIntegrationJSON(t, env.request(http.MethodGet, path, ""), &updated)
	if updated.Title != nil {
		t.Fatalf("title after the refused update = %q; want none", *updated.Title)
	}
}

func tableContents(t *testing.T, db *sql.DB, tables ...string) map[string]string {
	t.Helper()
	contents := map[string]string{}
	for _, table := range tables {
		var count int
		var digest string
		if err := db.QueryRowContext(context.Background(),
			`SELECT count(*), coalesce(md5(string_agg(r::text, '|' ORDER BY r::text)), '') FROM `+table+` r`,
		).Scan(&count, &digest); err != nil {
			t.Fatalf("read %s: %v", table, err)
		}
		contents[table] = fmt.Sprintf("%d %s", count, digest)
	}
	return contents
}
