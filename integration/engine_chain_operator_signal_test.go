package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/deliverystore"
	"github.com/tetral-ai/tetral/internal/runtimeinput"
	"github.com/tetral-ai/tetral/internal/workload"
)

func TestEngineChainAnInternalFailureOfARequestIsRecordedAndCountedOnceForTheOperator(t *testing.T) {
	c := newEngineChain(t)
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
	for _, record := range c.logRecords("entry") {
		if record["msg"] == "session.internal_error" {
			records = append(records, record)
		}
	}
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

func internalErrorsCounted(t *testing.T, cause string) float64 {
	t.Helper()
	metrics, err := workload.InternalErrorMetrics()(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	for _, metric := range metrics {
		if len(metric.Labels) == 1 && metric.Labels[0].Value == cause {
			return metric.Value
		}
	}
	return 0
}

func TestEngineChainAnErrorWhoseTransactionRolledBackIsNotCountedAndACommittedOneIsCountedOnce(t *testing.T) {
	c := newEngineChain(t)
	c.init()
	key := c.createWorkspace("first")
	c.removeRuntime("runtime-1")
	c.start()
	session := c.createSession(key, c.createAgent(key, "agent"))
	c.sendMessage(key, session, "a message whose tries are used up")
	controller := c.playController()
	if _, err := c.admin.Exec(`UPDATE session_runtime_inbox SET delivery_tries=$2 WHERE session_id=$1`, session, runtimeinput.MaxDeliveryTries); err != nil {
		t.Fatal(err)
	}
	if _, err := c.admin.Exec(`CREATE FUNCTION refuse_session_error() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.type = 'session.error' THEN RAISE EXCEPTION 'the test refuses this event'; END IF; RETURN NEW; END $$`); err != nil {
		t.Fatal(err)
	}
	if _, err := c.admin.Exec(`CREATE TRIGGER refuse_session_error BEFORE INSERT ON session_events FOR EACH ROW EXECUTE FUNCTION refuse_session_error()`); err != nil {
		t.Fatal(err)
	}
	var written bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&written, nil)))
	defer slog.SetDefault(previous)
	read := controller.owed(session)
	if len(read) != 1 || !read[0].TriesUsedUp() {
		t.Fatalf("owed: %+v; want the one message with its tries used up", read)
	}
	message := read[0]
	message.CallID = "call_of_the_test"
	counted := internalErrorsCounted(t, "delivery_exhausted")

	_, err := controller.store.FinalizeRuntimeDelivery(controller.ctx, message, deliverystore.RuntimeDeliveryExhaustedResult())

	if err == nil {
		t.Fatal("the ending whose event the database refused returned no error")
	}
	if state := c.inputs(session); state != "inbox=queued owed=1 errors=0 messages=1" {
		t.Fatalf("after the rolled-back ending: %s", state)
	}
	if now := internalErrorsCounted(t, "delivery_exhausted"); now != counted || strings.Contains(written.String(), "session.internal_error") {
		t.Fatalf("a rolled-back ending was counted (%v, before %v) or recorded: %s", now, counted, written.String())
	}

	if _, err := c.admin.Exec(`DROP TRIGGER refuse_session_error ON session_events`); err != nil {
		t.Fatal(err)
	}
	if _, err := controller.store.FinalizeRuntimeDelivery(controller.ctx, message, deliverystore.RuntimeDeliveryExhaustedResult()); err != nil {
		t.Fatal(err)
	}

	if state := c.inputs(session); state != "inbox=dead_lettered owed=0 errors=1 messages=1" {
		t.Fatalf("after the committed ending: %s", state)
	}
	if now := internalErrorsCounted(t, "delivery_exhausted"); now != counted+1 {
		t.Fatalf("the committed ending was counted %v times; want once", now-counted)
	}
	var record map[string]any
	if strings.Count(written.String(), "session.internal_error") != 1 || json.Unmarshal(bytes.TrimSpace(written.Bytes()), &record) != nil {
		t.Fatalf("the operator's records of the committed ending: %s; want one", written.String())
	}
	if record["session.id"] != session || record["runtime.input.id"] != message.RuntimeInputID || record["delivery.tries"] != float64(runtimeinput.MaxDeliveryTries) || record["delivery.max_tries"] != float64(runtimeinput.MaxDeliveryTries) {
		t.Fatalf("the record does not name the Session, the input and its tries as fields: %v", record)
	}
}

func TestEngineChainAQuietRoutesInternalFailureIsRecordedAndCountedAndItsSuccessLeavesNoRecord(t *testing.T) {
	c := newEngineChain(t)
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
