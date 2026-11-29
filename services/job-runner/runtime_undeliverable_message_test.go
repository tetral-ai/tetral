package jobrunner

import (
	"context"
	"database/sql"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/queue"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/sessionfixture"
	agentruntimev1 "github.com/tetral-ai/tetral/services/agent-runtime/gen/tetral/agent_runtime/v1"
)

type messageRowFixture struct {
	t       *testing.T
	ctx     context.Context
	runtime *sql.DB
	admin   *sql.DB
	store   *PostgreSQLRuntimeDeliveryStore
	session string
	thread  string
	eventID string
	inputID string
}

func newMessageRowFixture(t *testing.T, name string, text string) *messageRowFixture {
	t.Helper()
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	f := &messageRowFixture{t: t, ctx: context.Background(), runtime: runtime, admin: admin,
		session: "sesn_" + name, thread: "thr_" + name, eventID: "evt_" + name, inputID: "rin_" + name}
	sessionfixture.SeedBridgeAPISession(t, admin, "default", f.session, f.thread)
	seedBridgeAPIRuntimeBinding(t, admin, "default", f.session, "bind_"+name, 1, "pod_uid_"+name)
	payload, err := json.Marshal(map[string]any{"type": "user.message", "content": []map[string]any{{"type": "text", "text": text}}})
	if err != nil {
		t.Fatal(err)
	}
	seedBridgeAPIEvent(t, admin, "default", f.session, f.thread, f.eventID, 1, "user.message", string(payload))
	f.store = fixtureRuntimeDeliveryStore(dbconnect.NewClientForTesting(runtime), admin, 9090)
	f.store.Clock = func() time.Time { return time.Date(2026, 1, 1, 0, 2, 0, 0, time.UTC) }
	seedRuntimeInboxBirthForJob(t, admin, RuntimeJob{
		WorkspaceID: "default", SessionID: f.session, SessionThreadID: f.thread, RuntimeInputID: f.inputID,
		EventIDs: []string{f.eventID}, SequenceFrom: 1, SequenceTo: 1, InputKind: "messages",
	})
	return f
}

func (f *messageRowFixture) leasedJob() RuntimeJob {
	f.t.Helper()
	queueStore := queue.NewPostgreSQLStore(dbconnect.NewClientForTesting(f.runtime))
	request, err := runtimecontrol.RuntimeInputEnqueueRequest("default", f.session, runtimecontrol.AcceptedRuntimeInput{
		SessionThreadID: f.thread, RuntimeInputID: f.inputID, InputKind: "messages",
		EventIDsJSON: `["` + f.eventID + `"]`, SequenceFrom: sql.NullInt64{Int64: 1, Valid: true}, SequenceTo: sql.NullInt64{Int64: 1, Valid: true},
	}, time.Now().UTC())
	if err != nil {
		f.t.Fatal(err)
	}
	if _, err := queueStore.Enqueue(f.ctx, request); err != nil {
		f.t.Fatalf("enqueue message job: %v", err)
	}
	leased, err := leaseJobRunnerJobsUntilLeased(f.ctx, queueStore, queue.LeaseJobRunnerJobsRequest{LeaseOwner: "message-row", MaxJobs: 1, LeaseDuration: time.Minute})
	if err != nil || len(leased.Jobs) != 1 {
		f.t.Fatalf("lease message job = %#v/%v", leased.Jobs, err)
	}
	job, err := DecodeRuntimeJob(queueJobProto(leased.Jobs[0]))
	if err != nil {
		f.t.Fatal(err)
	}
	return job
}

type messageRowFacts struct {
	inboxStatus, reason, jobStatus, deliveryStatus string
	processed                                      bool
	revision                                       int64
	errors, entries                                int
}

func (f *messageRowFixture) facts() messageRowFacts {
	f.t.Helper()
	var facts messageRowFacts
	var reason, deliveryStatus sql.NullString
	var processed sql.NullTime
	if err := f.admin.QueryRowContext(f.ctx, `SELECT
		(SELECT status FROM session_runtime_inbox WHERE workspace_id='default' AND runtime_input_id=$2),
		(SELECT rejection_reason_code FROM session_runtime_inbox WHERE workspace_id='default' AND runtime_input_id=$2),
		(SELECT status FROM queue_jobs WHERE workspace_id='default' AND kind='runtime_input' ORDER BY created_at DESC LIMIT 1),
		(SELECT delivery_status FROM session_events WHERE workspace_id='default' AND event_id=$3),
		(SELECT processed_at FROM session_events WHERE workspace_id='default' AND event_id=$3),
		(SELECT revision FROM session_events WHERE workspace_id='default' AND event_id=$3),
		(SELECT count(*) FROM session_events WHERE workspace_id='default' AND session_id=$1 AND type='session.error'),
		(SELECT count(*) FROM session_messages WHERE workspace_id='default' AND session_id=$1)`,
		f.session, f.inputID, f.eventID).Scan(&facts.inboxStatus, &reason, &facts.jobStatus, &deliveryStatus, &processed, &facts.revision, &facts.errors, &facts.entries); err != nil {
		f.t.Fatalf("read message row facts: %v", err)
	}
	facts.reason, facts.deliveryStatus, facts.processed = reason.String, deliveryStatus.String, processed.Valid
	return facts
}

func commandBytesFor(t *testing.T, name string, text string) int {
	t.Helper()
	f := newMessageRowFixture(t, name, text)
	plan, err := f.store.PrepareRuntimeCommand(f.ctx, f.leasedJob())
	if err != nil || plan.AcceptInput == nil {
		t.Fatalf("probe preparation = %#v/%v", plan, err)
	}
	return proto.Size(plan.AcceptInput)
}

func TestJobRunnerEndsAMessageWhoseOwnCommandCannotFitOneDeliveryAndSendsOneThatFitsExactly(t *testing.T) {
	probeText := strings.Repeat("m", runtimecontrol.RuntimeCommandDeliveryBytes-4096)
	probe := commandBytesFor(t, "probe_size", probeText)
	exactText := probeText + strings.Repeat("m", runtimecontrol.RuntimeCommandDeliveryBytes-probe)

	t.Run("a command of exactly one delivery is sent", func(t *testing.T) {
		f := newMessageRowFixture(t, "exact_size", exactText)
		plan, err := f.store.PrepareRuntimeCommand(f.ctx, f.leasedJob())
		if err != nil || plan.AcceptInput == nil || proto.Size(plan.AcceptInput) != runtimecontrol.RuntimeCommandDeliveryBytes {
			t.Fatalf("preparation = %v/%v; want a command of %d bytes", plan.AcceptInput != nil, err, runtimecontrol.RuntimeCommandDeliveryBytes)
		}
		if got := f.facts(); got != (messageRowFacts{inboxStatus: "delivering", jobStatus: queue.StatusLeased, revision: 1}) {
			t.Fatalf("facts = %+v; want a delivering row with no mark", got)
		}
	})

	t.Run("a command one byte over is ended without an error or an entry", func(t *testing.T) {
		f := newMessageRowFixture(t, "overs_size", exactText+"m")
		job := f.leasedJob()
		plan, err := f.store.PrepareRuntimeCommand(f.ctx, job)
		if err != nil || plan.hasCommand() || !plan.StaleAccepted || !plan.QueueLeaseSettled {
			t.Fatalf("preparation = %#v/%v; want the row ended and its job settled", plan, err)
		}
		want := messageRowFacts{inboxStatus: "dead_lettered", reason: "runtime_command_payload_too_large", jobStatus: queue.StatusAcknowledged,
			deliveryStatus: "undelivered", processed: true, revision: 2}
		if got := f.facts(); got != want {
			t.Fatalf("facts = %+v; want %+v", got, want)
		}
		again, _ := (RuntimePodDirectDeliverer{Store: f.store}).DeliverRuntimeJob(f.ctx, job)
		if again.Status != RuntimeDeliveryAuthorityLost {
			t.Fatalf("the same job again = %#v; want its settled lease to refuse it", again)
		}
		if got := f.facts(); got != want {
			t.Fatalf("facts after the same job again = %+v; want %+v", got, want)
		}
	})

	t.Run("a worker whose lease ran out ends nothing", func(t *testing.T) {
		f := newMessageRowFixture(t, "stale_size", exactText+"m")
		job := f.leasedJob()
		if _, err := f.admin.ExecContext(f.ctx, `UPDATE queue_jobs SET lease_token='lease_of_another_worker' WHERE workspace_id='default' AND id=$1`, job.JobID); err != nil {
			t.Fatal(err)
		}
		result, _ := (RuntimePodDirectDeliverer{Store: f.store}).DeliverRuntimeJob(f.ctx, job)
		if result.Status != RuntimeDeliveryAuthorityLost {
			t.Fatalf("delivery = %#v; want the lease lost", result)
		}
		if got := f.facts(); got != (messageRowFacts{inboxStatus: "queued", jobStatus: queue.StatusLeased, revision: 1}) {
			t.Fatalf("facts = %+v; want the row and its event untouched", got)
		}
	})

	t.Run("a row that a run has taken gets no verdict on its size", func(t *testing.T) {
		f := newMessageRowFixture(t, "claim_size", exactText+"m")
		if _, err := f.admin.ExecContext(f.ctx, `UPDATE session_runtime_inbox SET run_id='evt_run_of_the_row' WHERE workspace_id='default' AND runtime_input_id=$1`, f.inputID); err != nil {
			t.Fatal(err)
		}
		plan, err := f.store.PrepareRuntimeCommand(f.ctx, f.leasedJob())
		if err != nil || plan.AcceptInput == nil || proto.Size(plan.AcceptInput) <= runtimecontrol.RuntimeCommandDeliveryBytes {
			t.Fatalf("preparation = %v/%v; want the built command, which the transport then refuses", plan.AcceptInput != nil, err)
		}
		if got := f.facts(); got.inboxStatus != "delivering" || got.deliveryStatus != "" || got.processed {
			t.Fatalf("facts = %+v; want the row in delivery with no mark", got)
		}
	})
}

func TestJobRunnerDeliversARowStoredEarlierAsASizeRejectionAsThatRejection(t *testing.T) {
	f := newMessageRowFixture(t, "stored_size_rejection", "hello")
	if _, err := f.admin.ExecContext(f.ctx, `UPDATE session_runtime_inbox SET input_kind='rejection', rejection_reason_code='runtime_command_payload_too_large'
		WHERE workspace_id='default' AND runtime_input_id=$1`, f.inputID); err != nil {
		t.Fatal(err)
	}
	plan, err := f.store.PrepareRuntimeCommand(f.ctx, f.leasedJob())
	if err != nil || plan.AcceptInput.GetRejection().GetReason() != agentruntimev1.AcceptInputRejectionReason_ACCEPT_INPUT_REJECTION_REASON_PAYLOAD_TOO_LARGE {
		t.Fatalf("preparation = %+v/%v; want the stored rejection with its reason", plan.AcceptInput, err)
	}
}
