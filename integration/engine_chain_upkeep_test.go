package integration

import (
	"context"
	"fmt"
	"net/http"
	"reflect"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/integration/enginetest"
	"github.com/tetral-ai/tetral/internal/protocol"
	agentruntimev1 "github.com/tetral-ai/tetral/services/agent-runtime/gen/tetral/agent_runtime/v1"
)

func (c *engineChain) dueForRelease(sessions ...string) {
	c.t.Helper()
	for _, session := range sessions {
		if _, err := c.admin.Exec(`UPDATE session_runtime_status SET cleanup_after = clock_timestamp() - interval '1 second' WHERE session_id=$1`, session); err != nil {
			c.t.Fatalf("make the Session %s due for release: %v", session, err)
		}
	}
}

func (c *engineChain) sendMessageOnce(key, session, idempotency, text string) string {
	c.t.Helper()
	answer := c.call(http.MethodPost, "/v1/sessions/"+session+"/events", withIdempotencyKey(key, idempotency), map[string]any{"events": []any{map[string]any{
		"type": "user.message", "content": []any{map[string]any{"type": "text", "text": text}},
	}}})
	data, _ := answer.json(c.t)["data"].([]any)
	if answer.status != http.StatusOK || len(data) != 1 {
		c.t.Fatalf("send the message %q under the key %s = %d %s; want 200 and one event", text, idempotency, answer.status, answer.body)
	}
	id, _ := data[0].(map[string]any)["id"].(string)
	return id
}

func TestASessionIdlePastItsTimeIsReleasedAndTakenUpAgainWithItsHistoryWhileOneThatOwesAnInputIsPostponed(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t, upkeepRunsEverySecond)
	c := v.c
	toRuntime := v.reachTheRuntimeThroughARelay()
	idle, owing := c.createSession(v.key, v.agent), c.createSession(v.key, v.agent)
	for _, session := range []string{idle, owing} {
		v.provider.answers(session+" first", "the first message of "+session, "the first reply of "+session)
		c.sendMessage(v.key, session, "the first message of "+session)
		c.awaitAnswered(v.key, session, "the first message of "+session, "the first reply of "+session)
	}
	held, _ := c.binding(idle)
	loads := len(v.loadsOf(idle))

	accepting := toRuntime.hold("AcceptInput", beforeTheCall, func(request []byte) bool {
		return decoded(t, request, &agentruntimev1.AcceptInputRequest{}).GetSessionId() == owing
	})
	v.provider.answers(owing+" second", "the second message of "+owing, "the second reply of "+owing)
	c.sendMessage(v.key, owing, "the second message of "+owing)
	accepting.await(30 * time.Second)
	owed, _ := c.binding(owing)
	c.dueForRelease(idle, owing)
	c.eventually("the idle Session released and the one that owes an input postponed by the idle time", 30*time.Second, func() (bool, string) {
		_, bound := c.binding(idle)
		postponed := c.count(`SELECT count(*) FROM session_runtime_status WHERE session_id=$1 AND cleanup_after > clock_timestamp() + interval '29 minutes'`, owing)
		return !bound && postponed == 1, fmt.Sprintf("idle bound %v, owing postponed %d", bound, postponed)
	})
	if b, bound := c.binding(owing); !bound || b != owed {
		t.Fatalf("the Session that owes an input is bound as %+v (%v); want its binding %+v kept", b, bound, owed)
	}
	c.eventually("the Runtime told once that the idle Session expired", 30*time.Second, func() (bool, string) {
		return len(toRuntime.callsOf("CleanupSession")) == 1, fmt.Sprint(len(toRuntime.callsOf("CleanupSession")), " calls")
	})
	told := decoded(t, toRuntime.callsOf("CleanupSession")[0].request, &agentruntimev1.CleanupSessionRequest{})
	if got, want := []any{told.GetSessionId(), told.GetBindingId(), told.GetBindingGeneration(), told.GetReason()}, []any{idle, held.bindingID, held.generation, agentruntimev1.CleanupSessionReason_CLEANUP_SESSION_REASON_EXPIRED}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the Runtime was told %v; want %v", got, want)
	}

	accepting.release()
	c.awaitAnswered(v.key, owing, "the first message of "+owing, "the first reply of "+owing, "the second message of "+owing, "the second reply of "+owing)

	v.provider.expect(providerExpectation{ID: idle + " second", Contains: "the second message of " + idle, Answer: textReply("the second reply of " + idle)})
	c.sendMessage(v.key, idle, "the second message of "+idle)
	asked := v.provider.reached(idle+" second", "finished", 30*time.Second).asked(t)
	if got, want := asked.history, []string{"user: the first message of " + idle, "assistant: the first reply of " + idle, "user: the second message of " + idle}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the released Session was taken up again with the history %q; want %q", got, want)
	}
	c.awaitAnswered(v.key, idle, "the first message of "+idle, "the first reply of "+idle, "the second message of "+idle, "the second reply of "+idle)
	if again, bound := c.binding(idle); !bound || again.processID != held.processID || again.generation <= held.generation || len(v.loadsOf(idle)) != loads+1 {
		t.Fatalf("the released Session is bound as %+v (%v) after %d loads of its thread; want the same Runtime process under a later generation than %+v, and its thread loaded once more than the %d loads before", again, bound, len(v.loadsOf(idle)), held, loads)
	}
}

func TestReceiptsAndStreamChangesOlderThanADayAreDroppedByUpkeepAndTheSessionFeedRemembersWhereItWasPruned(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t, upkeepRunsEverySecond)
	c := v.c
	session := c.createSession(v.key, v.agent)
	v.provider.answers("old", "an old message", "an old reply")
	c.sendMessageOnce(v.key, session, "old", "an old message")
	c.awaitAnswered(v.key, session, "an old message", "an old reply")
	if _, err := c.admin.Exec(`UPDATE session_event_idempotency_keys SET created_at = created_at - interval '25 hours' WHERE session_id=$1`, session); err != nil {
		t.Fatal(err)
	}
	if _, err := c.admin.Exec(`UPDATE session_event_stream_changes SET changed_at = changed_at - interval '25 hours' WHERE session_id=$1`, session); err != nil {
		t.Fatal(err)
	}
	var aged, prunedUpTo int64
	if err := c.admin.QueryRow(`SELECT count(*), coalesce(max(stream_position) FILTER (WHERE visibility='public' AND session_visible), 0) FROM session_event_stream_changes WHERE session_id=$1`, session).Scan(&aged, &prunedUpTo); err != nil || aged == 0 || prunedUpTo == 0 {
		t.Fatalf("the old turn left %d change rows, the last public one at %d (%v); want some", aged, prunedUpTo, err)
	}

	v.provider.answers("new", "a new message", "a new reply")
	sent := c.sendMessageOnce(v.key, session, "new", "a new message")
	c.awaitAnswered(v.key, session, "an old message", "an old reply", "a new message", "a new reply")
	c.eventually("the old receipt and the old change rows dropped, the new kept", 30*time.Second, func() (bool, string) {
		receipts := c.count(`SELECT count(*) FROM session_event_idempotency_keys WHERE session_id=$1`, session)
		old := c.count(`SELECT count(*) FROM session_event_stream_changes WHERE session_id=$1 AND changed_at < clock_timestamp() - interval '1 day'`, session)
		kept := c.count(`SELECT count(*) FROM session_event_stream_changes WHERE session_id=$1`, session)
		return receipts == 1 && old == 0 && kept > 0, fmt.Sprintf("%d receipts, %d old change rows, %d change rows", receipts, old, kept)
	})
	var watermark int64
	if err := c.admin.QueryRow(`SELECT pruned_through FROM session_event_feed_retention WHERE session_id=$1 AND feed_key='session'`, session).Scan(&watermark); err != nil || watermark != prunedUpTo {
		t.Fatalf("the Session feed was pruned through %d (%v); want %d, the last public change of the old turn", watermark, err, prunedUpTo)
	}
	if first := c.count(`SELECT coalesce(min(stream_position), 0) FROM session_event_stream_changes WHERE session_id=$1`, session); int64(first) <= prunedUpTo {
		t.Fatalf("the first kept change row is at %d; want it after %d", first, prunedUpTo)
	}
	if again := c.sendMessageOnce(v.key, session, "new", "a new message"); again != sent {
		t.Fatalf("the new message sent again under its key gave the event %s; want its event %s", again, sent)
	}
	if got := c.count(`SELECT count(*) FROM session_events WHERE session_id=$1 AND type='user.message'`, session); got != 2 {
		t.Fatalf("the Session holds %d messages; want the two sent", got)
	}
}

func (c *engineChain) refusedMachine(machine claimedMachine) string {
	c.t.Helper()
	cli := enginetest.NewCLI(c.t)
	cli.BaseURL, cli.InstanceID, cli.CredentialID, cli.Key = c.entry, machine.instance, machine.credential, machine.connectionKey
	stream, response, err := cli.OpenEvents(context.Background(), cli.EventsQuery("", nil))
	if err != nil {
		c.t.Fatal(err)
	}
	if stream != nil {
		if err := stream.Close(); err != nil {
			c.t.Fatal(err)
		}
		return "connected"
	}
	failure, err := response.Error()
	if err != nil {
		return fmt.Sprintf("%d %s", response.Status, response.Body)
	}
	return fmt.Sprintf("%d %s", response.Status, failure.Code)
}

func TestAMachineRequestClaimedButNeverConnectedReturnsToPendingWithItsCredentialRevokedAndIsClaimedAgain(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t, upkeepRunsEverySecond)
	c := v.c
	agent := c.createAgentWithTools(v.key, "with tools", "always_allow")
	session, computers := c.createSessionOn(v.key, agent, map[string]any{"type": "cloud"})
	v.provider.expect(providerExpectation{ID: "builds", Contains: "build it", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{callOf("exec_command", map[string]any{"cmd": "make", "computer_id": computers[0]})}}})
	v.provider.expect(providerExpectation{ID: "built", Contains: "built", Answer: textReply("Built.")})
	c.sendMessage(v.key, session, "build it")
	asked := c.awaitInstanceRequest(v.key)
	silent := c.claim(v.key, asked.id, "worker-1")
	if _, err := c.admin.Exec(`UPDATE computer_requests SET claimed_at = claimed_at - interval '6 minutes' WHERE id=$1`, asked.id); err != nil {
		t.Fatal(err)
	}
	c.eventually("the claim that timed out returned to pending", 30*time.Second, func() (bool, string) {
		requests := c.instanceRequests(v.key)
		return len(requests) == 1 && requests[0].id == asked.id && requests[0].state == "pending", fmt.Sprint(requests)
	})
	if got, want := c.refusedMachine(silent), "401 "+string(protocol.ErrorCredentialRevoked); got != want {
		t.Fatalf("the machine of the claim that timed out connecting is answered %s; want %s", got, want)
	}
	instance := objectOf(t, "read the instance of the claim that timed out", c.call(http.MethodGet, "/v1/instances/"+silent.instance, apiKey(v.key), nil), http.StatusOK)
	if got := []any{instance["registration_state"], instance["unused"]}; !reflect.DeepEqual(got, []any{"active", true}) {
		t.Fatalf("the instance of the claim that timed out reads as %v; want an active instance shown unused", got)
	}
	machine := c.claim(v.key, asked.id, "worker-2")
	if machine.instance == silent.instance || machine.credential == silent.credential || machine.connectionKey == "" {
		t.Fatalf("the claim after the timeout gave the instance %s under the credential %s; want a new instance and credential with its key", machine.instance, machine.credential)
	}
	cloud := c.connectMachineAs("cloud", machine.instance, machine.credential, machine.connectionKey)
	cloud.ends(cloud.nextTool(30*time.Second), 0, "built\n", "")
	v.provider.reached("built", "finished", 30*time.Second)
	c.awaitIdle(v.key, session, 1)
	if got, want := c.results(v.key, session), []string{"ok " + built}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the results are %q; want %q", got, want)
	}
	cloud.wasSentNoOtherTool()
}

func TestDriveChangesPastTheirThirtyDaysAreDroppedByUpkeepAndAListFromBelowThemIsToldItsCursorExpired(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t)
	c := v.c
	header := apiKey(v.key)
	drive, _ := objectOf(t, "create the drive", c.call(http.MethodPost, "/v1/drives", header, map[string]any{}), http.StatusCreated)["id"].(string)
	drivePath := "/v1/drives/" + drive
	for _, path := range []string{"old.txt", "older.txt", "new.txt"} {
		objectOf(t, "upload "+path, c.callForm(drivePath+"/files", v.key, map[string]string{"path": path}, map[string][]byte{"file": []byte("the words of " + path)}), http.StatusCreated)
	}
	seqs := func(after string) []any {
		t.Helper()
		records, _ := objectOf(t, "list the drive's changes after seq "+after, c.call(http.MethodGet, drivePath+"/changes?after="+after, header, nil), http.StatusOK)["data"].([]any)
		var seqs []any
		for _, record := range records {
			seqs = append(seqs, record.(map[string]any)["seq"])
		}
		return seqs
	}
	if got := seqs("0"); !reflect.DeepEqual(got, []any{float64(1), float64(2), float64(3)}) {
		t.Fatalf("the drive's changes are of the seqs %v; want 1, 2 and 3", got)
	}
	if _, err := c.admin.Exec(`UPDATE drive_changes SET created_at = created_at - interval '31 days' WHERE drive_id=$1 AND seq <= 2`, drive); err != nil {
		t.Fatal(err)
	}
	c.kill("agent-controller")
	c.startController(10, 11)
	c.eventually("the two changes past their thirty days dropped by the drive pass of the Agent Controller that started", 30*time.Second, func() (bool, string) {
		left := c.count(`SELECT count(*) FROM drive_changes WHERE drive_id=$1`, drive)
		return left == 1, fmt.Sprint(left, " change records")
	})
	for _, after := range []string{"0", "1"} {
		if got := refusal(t, c.call(http.MethodGet, drivePath+"/changes?after="+after, header, nil)); got != "410 drive_cursor_expired_error" {
			t.Fatalf("a list of the changes after seq %s is answered %s; want 410 drive_cursor_expired_error", after, got)
		}
	}
	if got := seqs("2"); !reflect.DeepEqual(got, []any{float64(3)}) {
		t.Fatalf("the drive's changes after seq 2 are of the seqs %v; want 3, the one kept", got)
	}
}
