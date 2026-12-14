package integration

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestEngineChainAnInternalFailureOfARequestIsRecordedAndCountedOnceForTheOperator(t *testing.T) {
	besideOtherTests(t)
	c := newEngineChain(t)
	c.expectsErrors("entry", "http.request.failed")
	c.init()
	key := c.createWorkspace("first")
	c.start()
	session := c.createSession(key, c.createAgent(key, "agent"))
	if _, err := c.admin.Exec(`DELETE FROM session_runtime_status WHERE session_id=$1`, session); err != nil {
		t.Fatal(err)
	}

	failed := c.call(http.MethodPost, "/v1/sessions/"+session+"/archive", apiKey(key), nil)

	var body struct {
		Error struct{ Type, Message string }
	}
	if err := json.Unmarshal(failed.body, &body); err != nil || failed.status != http.StatusInternalServerError || body.Error.Type != "api_error" || body.Error.Message != "internal error" {
		t.Fatalf("the developer's answer = %d %s; want 500 api_error internal error", failed.status, failed.body)
	}
	var records []map[string]any
	c.eventually("the operator's record of the failed archive", 10*time.Second, func() (bool, string) {
		records = nil
		for _, record := range c.logRecords("entry") {
			if record["msg"] == "session.internal_error" {
				records = append(records, record)
			}
		}
		return len(records) != 0, "none yet"
	})
	if len(records) != 1 || records[0]["error.code"] != "request_failed" || records[0]["session.id"] != session || records[0]["workspace.id"] != c.workspaceOf(session) {
		t.Fatalf("the operator's records of the failure: %v; want one, with the cause request_failed, the Session and its workspace", records)
	}
	answer, err := http.Get(fmt.Sprintf("http://127.0.0.1:%d/metrics", c.portBase+1))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = answer.Body.Close() }()
	metrics, err := io.ReadAll(answer.Body)
	if err != nil {
		t.Fatal(err)
	}
	if want := `tetral_session_internal_errors_total{cause="request_failed"} 1`; !strings.Contains(string(metrics), want) {
		t.Fatalf("the entry's metrics do not hold %s", want)
	}
}

func TestEngineChainAQuietRoutesInternalFailureIsRecordedAndCountedAndItsSuccessLeavesNoRecord(t *testing.T) {
	besideOtherTests(t)
	c := newEngineChain(t)
	c.expectsErrors("entry", "http.request.failed")
	c.init()
	key := c.createWorkspace("first")
	c.start()
	header := apiKey(key)
	header.Set("Idempotency-Key", "a-machine")
	created := c.call(http.MethodPost, "/v1/instances", header, map[string]any{"name": "a-machine", "credential": map[string]any{}})
	if created.status != http.StatusCreated {
		t.Fatalf("create the instance: %d %s", created.status, created.body)
	}
	credential, _ := created.json(t)["credential"].(map[string]any)
	connection, _ := credential["connection_key"].(string)
	machine := http.Header{}
	machine.Set("Authorization", "Bearer "+connection)
	const route = "/v1/client/heartbeat"
	records := func() (completed, failed []map[string]any) {
		for _, record := range c.logRecords("entry") {
			if record["http.route"] != route {
				continue
			}
			switch record["msg"] {
			case "http.request.completed":
				completed = append(completed, record)
			case "session.internal_error":
				failed = append(failed, record)
			}
		}
		return completed, failed
	}
	if beat := c.call(http.MethodPost, route, machine, map[string]any{}); beat.status >= http.StatusInternalServerError {
		t.Fatalf("a heartbeat = %d %s", beat.status, beat.body)
	}
	if _, err := c.admin.Exec(`ALTER FUNCTION public.tetral_auth_lookup_connection_key(bytea) RENAME TO lookup_taken_away`); err != nil {
		t.Fatal(err)
	}

	failed := c.call(http.MethodPost, route, machine, map[string]any{})

	if failed.status != http.StatusInternalServerError {
		t.Fatalf("the heartbeat with its lookup taken away = %d %s; want 500", failed.status, failed.body)
	}
	c.eventually("the operator's record of the failed heartbeat", 10*time.Second, func() (bool, string) {
		_, failures := records()
		return len(failures) == 1 && failures[0]["error.code"] == "request_failed", fmt.Sprint(failures)
	})
	if completed, _ := records(); len(completed) != 0 {
		t.Fatalf("the quiet route left request records: %v", completed)
	}
	answer, err := http.Get(fmt.Sprintf("http://127.0.0.1:%d/metrics", c.portBase+1))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = answer.Body.Close() }()
	metrics, err := io.ReadAll(answer.Body)
	if err != nil {
		t.Fatal(err)
	}
	if want := `tetral_session_internal_errors_total{cause="request_failed"} 1`; !strings.Contains(string(metrics), want) {
		t.Fatalf("the entry's metrics do not hold %s", want)
	}
}
