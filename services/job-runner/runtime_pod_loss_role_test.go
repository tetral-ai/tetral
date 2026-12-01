package jobrunner

import (
	"context"
	"testing"

	"github.com/tetral-ai/tetral/internal/storage/storagetest"
)

func TestPostgreSQLRuntimeRetirementRecordsTerminalUsageAtomically(t *testing.T) {
	_, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	serving := storagetest.OpenRuntimeRoleDBWithTracer(t, admin, nil)
	fixture := seedRuntimePodLostDeliveryFixture(t, admin, 181, "Write", "idle", false, false, false, false, true)
	store := runtimeRetirementStore(t, storagetest.OpenRuntimeRoleDBWithTracer(t, serving, nil), nil)
	if retired, err := retireBoundRuntimes(context.Background(), store); err != nil || retired != 1 {
		t.Fatalf("the Runtime's retirement = %d, %v; want one Session handed back", retired, err)
	}
	ended := func() (int, int64, int64, int) {
		t.Helper()
		var ends, bindings int
		var input, output int64
		if err := admin.QueryRowContext(context.Background(), `SELECT
		  (SELECT count(*) FROM session_model_requests WHERE workspace_id='default' AND session_id=$1 AND model_request_id=$2 AND state='failed' AND error_kind='runtime_lost'),
		  (SELECT COALESCE(sum(input_total_tokens),0) FROM session_model_requests WHERE workspace_id='default' AND session_id=$1 AND model_request_id=$2),
		  (SELECT COALESCE(sum(output_total_tokens),0) FROM session_model_requests WHERE workspace_id='default' AND session_id=$1 AND model_request_id=$2),
		  (SELECT count(*) FROM session_runtime_bindings WHERE workspace_id='default' AND session_id=$1)`, fixture.sessionID, fixture.modelRequestID).Scan(&ends, &input, &output, &bindings); err != nil {
			t.Fatal(err)
		}
		return ends, input, output, bindings
	}
	if ends, input, output, bindings := ended(); ends != 1 || input != 0 || output != 0 || bindings != 0 {
		t.Fatalf("the retirement left end=%d usage=%d/%d bindings=%d", ends, input, output, bindings)
	}
	if retired, err := retireBoundRuntimes(context.Background(), store); err != nil || retired != 0 {
		t.Fatalf("a second retirement pass = %d, %v; want nothing", retired, err)
	}
	if ends, _, _, _ := ended(); ends != 1 {
		t.Fatalf("replay changed the request end: %d", ends)
	}
	second := seedRuntimePodLostDeliveryFixture(t, admin, 182, "Write", "idle", false, false, false, false, true)
	snapshot := func() string {
		t.Helper()
		var value string
		if err := admin.QueryRowContext(context.Background(), `SELECT jsonb_build_object(
		 'events',(SELECT jsonb_agg(to_jsonb(e) ORDER BY sequence) FROM session_events e WHERE workspace_id='default' AND session_id=$1),
		 'stream_changes',(SELECT jsonb_agg(to_jsonb(c) ORDER BY stream_position) FROM session_event_stream_changes c WHERE workspace_id='default' AND session_id=$1),
		 'messages',(SELECT jsonb_agg(to_jsonb(m) ORDER BY sequence) FROM session_messages m WHERE workspace_id='default' AND session_id=$1),
		 'calls',(SELECT jsonb_agg(to_jsonb(c) ORDER BY tool_use_event_id) FROM session_tool_calls c WHERE workspace_id='default' AND session_id=$1),
		 'bindings',(SELECT jsonb_agg(to_jsonb(b)) FROM session_runtime_bindings b WHERE workspace_id='default' AND session_id=$1),
		 'runtime_status',(SELECT jsonb_agg(to_jsonb(s) ORDER BY session_id) FROM session_runtime_status s WHERE workspace_id='default' AND session_id=$1),
		 'requests',(SELECT jsonb_agg(to_jsonb(r) ORDER BY model_request_id) FROM session_model_requests r WHERE workspace_id='default' AND session_id=$1)
		)::text`, second.sessionID).Scan(&value); err != nil {
			t.Fatal(err)
		}
		return value
	}
	before := snapshot()
	storagetest.RequirePrivilege(t, admin, "session_model_requests", "UPDATE", func() error {
		_, err := retireBoundRuntimes(context.Background(), store)
		return err
	})
	if snapshot() != before {
		t.Fatal("a failed retirement left partial rows")
	}
	if retired, err := retireBoundRuntimes(context.Background(), store); err != nil || retired != 1 {
		t.Fatalf("the retirement with its privilege restored = %d, %v; want one Session handed back", retired, err)
	}
}
