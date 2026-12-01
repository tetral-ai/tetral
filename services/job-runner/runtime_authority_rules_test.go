package jobrunner

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/queue"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/sessionfixture"
	"github.com/tetral-ai/tetral/internal/workspace"
)

const oldDeliveryAttemptLimit = 10

type ownedInput struct {
	t     *testing.T
	admin *sql.DB
	job   RuntimeJob
}

func seedOwedInput(t *testing.T, admin *sql.DB, suffix string) ownedInput {
	t.Helper()
	sessionID, threadID, eventID := "sesn_"+suffix, "thr_"+suffix, "evt_"+suffix
	sessionfixture.SeedBridgeAPISession(t, admin, "default", sessionID, threadID)
	seedBridgeAPIEvent(t, admin, "default", sessionID, threadID, eventID, 1, "user.message", `{"content":[{"type":"text","text":"owed"}]}`)
	job := exhaustionRuntimeJob(sessionID, threadID, "rin_"+suffix, "messages", []string{eventID})
	seedRuntimeInboxBirthForJob(t, admin, job)
	return ownedInput{t: t, admin: admin, job: job}
}

func (o ownedInput) enqueue(store *queue.PostgreSQLQueueStore) {
	o.t.Helper()
	payload := fmt.Sprintf(`{"workspace_id":"default","session_id":%q,"session_thread_id":%q,"runtime_input_id":%q,"event_ids":[%q],"sequence_from":1,"sequence_to":1,"input_kind":"messages"}`, o.job.SessionID, o.job.SessionThreadID, o.job.RuntimeInputID, o.job.EventIDs[0])
	if _, err := store.Enqueue(context.Background(), queue.EnqueueRequest{
		WorkspaceID:    workspace.DefaultID,
		Kind:           queue.KindRuntimeInput,
		PartitionKey:   queue.FormatSessionPartitionKey(workspace.DefaultID, o.job.SessionID),
		DedupeKey:      queue.FormatRuntimeInputDedupeKey(workspace.DefaultID, o.job.SessionID, o.job.RuntimeInputID),
		PayloadVersion: 1,
		PayloadJSON:    []byte(payload),
		MaxAttempts:    oldDeliveryAttemptLimit,
		Now:            time.Now().UTC().Add(-time.Minute),
	}); err != nil {
		o.t.Fatal(err)
	}
}

func (o ownedInput) makeDue() {
	o.t.Helper()
	if _, err := o.admin.Exec(`UPDATE queue_jobs SET available_at = now() - interval '1 second' WHERE kind='runtime_input' AND status='pending' AND dedupe_key LIKE '%:' || $1 || ':%'`, o.job.SessionID); err != nil {
		o.t.Fatal(err)
	}
}

func (o ownedInput) state() string {
	o.t.Helper()
	var inbox, jobs string
	var errors, binding int
	if err := o.admin.QueryRow(`SELECT
		(SELECT status FROM session_runtime_inbox WHERE session_id=$1),
		(SELECT coalesce(string_agg(status || '/' || attempt_count, ',' ORDER BY created_at), '') FROM queue_jobs WHERE kind='runtime_input' AND dedupe_key LIKE '%:' || $1 || ':%'),
		(SELECT count(*) FROM session_events WHERE session_id=$1 AND type='session.error'),
		(SELECT count(*) FROM session_runtime_bindings WHERE session_id=$1)`, o.job.SessionID).Scan(&inbox, &jobs, &errors, &binding); err != nil {
		o.t.Fatal(err)
	}
	return fmt.Sprintf("inbox=%s jobs=%s errors=%d bindings=%d", inbox, jobs, errors, binding)
}

func registerIncarnation(t *testing.T, client *dbconnect.Client, runtimeID string) runtimecontrol.ProcessIdentity {
	t.Helper()
	identity := runtimecontrol.ProcessIdentity{RuntimeID: runtimeID, ID: "process_" + runtimeID}
	registered, err := runtimecontrol.RegisterProcess(context.Background(), client, identity, runtimecontrol.Registration{Address: "127.0.0.1:1", Capacity: 4})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := runtimecontrol.ReportProcess(context.Background(), client, identity, registered.RegistrationReceipt, runtimecontrol.ProcessAccepting, runtimecontrol.DefaultAuthority()); err != nil {
		t.Fatal(err)
	}
	return identity
}

func passTheLimit(t *testing.T, admin *sql.DB, identity runtimecontrol.ProcessIdentity) {
	t.Helper()
	if _, err := admin.Exec(`UPDATE runtime_process_liveness SET reported_at = reported_at - interval '1 hour' WHERE runtime_id=$1 AND runtime_process_id=$2`, identity.RuntimeID, identity.ID); err != nil {
		t.Fatal(err)
	}
}

func retiredState(t *testing.T, admin *sql.DB, identity runtimecontrol.ProcessIdentity) (current, retired bool) {
	t.Helper()
	if err := admin.QueryRow(`SELECT is_current, retired_at IS NOT NULL FROM runtime_processes WHERE runtime_id=$1 AND runtime_process_id=$2`, identity.RuntimeID, identity.ID).Scan(&current, &retired); err != nil {
		t.Fatal(err)
	}
	return current, retired
}

func TestPostgreSQLTheObserverRetiresASilentIncarnationWithNoTrafficAndNoSuccessor(t *testing.T) {
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	client := dbconnect.NewClientForTesting(runtime)
	identity := registerIncarnation(t, client, "runtime_silent")
	passTheLimit(t, admin, identity)
	retired := (&RuntimeObserver{Client: client}).Observe(context.Background())
	if current, isRetired := retiredState(t, admin, identity); retired != 1 || current || !isRetired {
		t.Fatalf("the observer's pass over a silent incarnation: %d retired, current %t, retired %t; want it retired", retired, current, isRetired)
	}
}

func TestPostgreSQLTheObserverLeavesAnIncarnationWhoseReportIsInTime(t *testing.T) {
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	client := dbconnect.NewClientForTesting(runtime)
	identity := registerIncarnation(t, client, "runtime_in_time")
	retired := (&RuntimeObserver{Client: client}).Observe(context.Background())
	if current, isRetired := retiredState(t, admin, identity); retired != 0 || !current || isRetired {
		t.Fatalf("the observer's pass over an incarnation in time: %d retired, current %t, retired %t; want it current", retired, current, isRetired)
	}
}

func TestPostgreSQLPlacementBindsNoSessionToAnIncarnationPastTheLimit(t *testing.T) {
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	client := dbconnect.NewClientForTesting(runtime)
	identity := registerIncarnation(t, client, "runtime_overdue")
	passTheLimit(t, admin, identity)
	input := seedOwedInput(t, admin, "overdue_place")
	queueStore := queue.NewPostgreSQLStore(client)
	input.enqueue(queueStore)
	sender := &recordingRuntimeCommandSender{result: RuntimeDeliveryResult{Status: RuntimeDeliveryAccepted}}
	runner := &JobRunner{Queue: queueOverGRPC(t, queueStore), Deliverer: RuntimeDirectDeliverer{Store: fixtureRuntimeDeliveryStore(client), Sender: sender},
		Config: JobRunnerConfig{LeaseOwner: "overdue-placement", MaxJobs: 1, LeaseDuration: time.Minute, HeartbeatInterval: time.Hour}}
	if err := acquireAndJoinUntilDispatched(context.Background(), runner); err != nil {
		t.Fatal(err)
	}
	current, retired := retiredState(t, admin, identity)
	if got := input.state(); len(sender.targets) != 0 || current || !retired || got != "inbox=queued jobs=pending/0 errors=0 bindings=0" {
		t.Fatalf("placement with only an overdue incarnation: %d sent, current %t, retired %t, %s; want nothing sent, it retired, the input owed and unbound", len(sender.targets), current, retired, got)
	}
}

func TestPostgreSQLAnInputWithNoRuntimeOutlivesTheOldAttemptLimitAndReachesTheFirstRuntimeInTime(t *testing.T) {
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	client := dbconnect.NewClientForTesting(runtime)
	input := seedOwedInput(t, admin, "no_runtime")
	queueStore := queue.NewPostgreSQLStore(client)
	input.enqueue(queueStore)
	sender := &recordingRuntimeCommandSender{result: RuntimeDeliveryResult{Status: RuntimeDeliveryAccepted}}
	runner := &JobRunner{Queue: queueOverGRPC(t, queueStore), Deliverer: RuntimeDirectDeliverer{Store: fixtureRuntimeDeliveryStore(client), Sender: sender},
		Config: JobRunnerConfig{LeaseOwner: "no-runtime", MaxJobs: 1, LeaseDuration: time.Minute, HeartbeatInterval: time.Hour}}
	for attempt := 1; attempt <= oldDeliveryAttemptLimit+2; attempt++ {
		input.makeDue()
		if err := acquireAndJoinUntilDispatched(context.Background(), runner); err != nil {
			t.Fatalf("scheduling opportunity %d: %v", attempt, err)
		}
		if got := input.state(); got != "inbox=queued jobs=pending/0 errors=0 bindings=0" {
			t.Fatalf("after scheduling opportunity %d with no Runtime: %s; want the input owed, its job pending with no attempt used, no error", attempt, got)
		}
	}
	t.Logf("after %d opportunities with no Runtime: %s", oldDeliveryAttemptLimit+2, input.state())
	identity := registerIncarnation(t, client, "runtime_first")
	input.makeDue()
	if err := acquireAndJoinUntilDispatched(context.Background(), runner); err != nil {
		t.Fatal(err)
	}
	if got := input.state(); len(sender.targets) != 1 || sender.targets[0].RuntimeProcessID != identity.ID || got != "inbox=accepted jobs=acknowledged/1 errors=0 bindings=1" {
		t.Fatalf("once a Runtime is in time: %d sent %+v, %s; want the same input accepted by it", len(sender.targets), sender.targets, got)
	}
}
