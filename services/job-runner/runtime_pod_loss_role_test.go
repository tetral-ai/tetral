package jobrunner

import (
	"context"
	"testing"

	enginekubernetes "github.com/tetral-ai/tetral/internal/kubernetes"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
)

func TestPostgreSQLInstalledJobRunnerPodLossRecordsTerminalUsage(t *testing.T) {
	_, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	serving := storagetest.OpenWorkloadDB(t, admin, "job_runner")
	fixture := seedRuntimePodLostDeliveryFixture(t, admin, 181, "Write", "idle", false, false, false, false, true)
	fixtureLease := leasedLossRepairJob(t, admin, fixture.sessionID)
	store := runtimePodLossSweepStore(t, serving.DB, nil, func() enginekubernetes.BindingVisibilitySnapshot {
		return enginekubernetes.NewBindingVisibilitySnapshotForTest(true, nil)
	})
	if err := store.repairLostRuntimeBinding(context.Background(), fixtureLease, fixture.binding, fixture.now); err != nil {
		t.Fatalf("installed job_runner fenced open-request repair: %v", err)
	}
	ended := func() (int, int64, int64, int) {
		t.Helper()
		var ends, bindings int
		var input, output int64
		if err := admin.QueryRowContext(context.Background(), `SELECT
		  (SELECT count(*) FROM session_model_requests WHERE workspace_id='default' AND session_id=$1 AND model_request_id=$2 AND state='failed' AND error_kind='runtime_pod_lost'),
		  (SELECT COALESCE(sum(input_total_tokens),0) FROM session_model_requests WHERE workspace_id='default' AND session_id=$1 AND model_request_id=$2),
		  (SELECT COALESCE(sum(output_total_tokens),0) FROM session_model_requests WHERE workspace_id='default' AND session_id=$1 AND model_request_id=$2),
		  (SELECT count(*) FROM session_runtime_bindings WHERE workspace_id='default' AND session_id=$1)`, fixture.sessionID, fixture.modelRequestID).Scan(&ends, &input, &output, &bindings); err != nil {
			t.Fatal(err)
		}
		return ends, input, output, bindings
	}
	if ends, input, output, bindings := ended(); ends != 1 || input != 0 || output != 0 || bindings != 0 {
		t.Fatalf("terminal repair effects end=%d usage=%d/%d bindings=%d", ends, input, output, bindings)
	}
	assertRuntimePodLostRetryableError(t, store.repairLostRuntimeBinding(context.Background(), fixtureLease, fixture.binding, fixture.now), "runtime_pod_lost_claim_stale")
	if ends, _, _, _ := ended(); ends != 1 {
		t.Fatalf("replay changed the request end: %d", ends)
	}
	second := seedRuntimePodLostDeliveryFixture(t, admin, 182, "Write", "idle", false, false, false, false, true)
	secondLease := leasedLossRepairJob(t, admin, second.sessionID)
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
	serving.RequirePrivilege(t, "session_model_requests", "UPDATE", func() error {
		return store.repairLostRuntimeBinding(context.Background(), secondLease, second.binding, second.now)
	})
	if snapshot() != before {
		t.Fatal("a missing request privilege leaked partial repair rows")
	}
	if err := store.repairLostRuntimeBinding(context.Background(), secondLease, second.binding, second.now); err != nil {
		t.Fatalf("restored installed-role repair: %v", err)
	}
}
