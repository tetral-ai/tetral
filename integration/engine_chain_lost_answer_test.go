package integration

import (
	"fmt"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/protocol"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
	agentruntimev1 "github.com/tetral-ai/tetral/services/agent-runtime/gen/tetral/agent_runtime/v1"
)

func TestAStoredReplyWhoseAnswerIsLostIsWrittenAgainUnderItsOwnIdentityAndStoredOnce(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	session := c.createSession(v.key, v.agent)
	stored := v.controller.hold("WriteEvent", beforeItsAnswer, writes(session, "agent.message"))
	v.provider.answers("first", "the message", "the reply")
	c.sendMessage(v.key, session, "the message")
	stored.await(30 * time.Second)
	stored.lose()
	c.awaitTranscript(v.key, session, 30*time.Second, append([]string{"session.thread_created"}, answered("the message", "the reply")...)...)

	var sent []string
	for _, call := range v.controller.callsOf("WriteEvent") {
		if !writes(session, "agent.message")(call.request) {
			continue
		}
		answer := "no answer"
		if len(call.answers) == 1 {
			response := decoded(t, call.answers[0], &agentcontrollerv1.WriteEventResponse{})
			switch {
			case response.GetCommitted() != nil:
				answer = "committed"
			case response.GetDuplicate() != nil:
				answer = "duplicate"
			}
		}
		sent = append(sent, fmt.Sprintf("%s %s", decoded(t, call.request, &agentcontrollerv1.WriteEventRequest{}).GetRuntimeWriteId(), answer))
	}
	if len(sent) != 2 {
		t.Fatalf("the reply was written by the calls %q; want the write whose answer was lost and the same write again", sent)
	}
	var identity, again string
	if _, err := fmt.Sscanf(sent[0], "%s committed", &identity); err != nil {
		t.Fatalf("the reply was written by the calls %q; want the first one committed", sent)
	}
	if _, err := fmt.Sscanf(sent[1], "%s duplicate", &again); err != nil || again != identity {
		t.Fatalf("the reply was written by the calls %q; want the second one a duplicate under the identity of the first", sent)
	}

	v.provider.answers("next", "the next message", "the next reply")
	c.sendMessage(v.key, session, "the next message")
	next := v.provider.reached("next", "finished", 30*time.Second).asked(t)
	if history := []string{"user: the message", "assistant: the reply", "user: the next message"}; !reflect.DeepEqual(next.history, history) {
		t.Fatalf("the next turn asked the model %q; want %q, the reply once", next.history, history)
	}
	if loads := v.loadsOf(session); len(loads) != 1 {
		t.Fatalf("the thread was read %d times; want the write sent again by the Runtime that holds the thread", len(loads))
	}
}

func (v *conversation) sessionOnAConnectedComputer() (laptop *connectedMachine, session, computer string) {
	v.c.t.Helper()
	laptop = v.c.connectMachine(v.key, "laptop")
	created := v.c.call(http.MethodPost, "/v1/sessions", apiKey(v.key), map[string]any{
		"agent": v.agent, "vault_ids": []any{},
		"computers": []any{map[string]any{"type": "user", "instance_id": laptop.instance, "working_directory": "/Users/me/project"}},
	})
	if created.status != http.StatusOK {
		v.c.t.Fatalf("create the Session: %d %s", created.status, created.body)
	}
	session, _ = created.json(v.c.t)["id"].(string)
	computers, _ := created.json(v.c.t)["computers"].([]any)
	if len(computers) != 1 {
		v.c.t.Fatalf("the created Session holds computers %v; want one", computers)
	}
	computer, _ = computers[0].(map[string]any)["id"].(string)
	return laptop, session, computer
}

func (c *engineChain) awaitReportHeldByTheRuntime(session string, reports int) {
	c.t.Helper()
	c.eventually(fmt.Sprintf("%d drive sync reports of %s held by the Runtime", reports, session), 30*time.Second, func() (bool, string) {
		held := 0
		for _, row := range c.inbox(session) {
			if row.kind == "drive_sync" && row.status == "accepted" {
				held++
			}
		}
		return held == reports, c.rowsOf(session)
	})
}

func TestADriveSyncReportWhoseStoredAnswerIsLostIsReadFromWhatIsStoredAndToldToTheModelOnce(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	laptop, session, onTheLaptop := v.sessionOnAConnectedComputer()
	turn := func(id, message, reply string) askedModel {
		t.Helper()
		v.provider.answers(id, message, reply)
		c.sendMessage(v.key, session, message)
		return v.provider.reached(id, "finished", 30*time.Second).asked(t)
	}
	turn("first", "the first message", "the first reply")
	events := append([]string{"session.thread_created"}, answered("the first message", "the first reply")...)
	c.awaitTranscript(v.key, session, 30*time.Second, events...)

	laptop.reportDriveSync(session, "sync_1", protocol.DriveSyncOutcome{Committed: 2, Deleted: 1, Rejected: []protocol.DriveRejection{}, NotSynced: []protocol.DriveNotSynced{}})
	c.awaitReportHeldByTheRuntime(session, 1)
	stored := v.controller.hold("AppendRuntimeNotification", beforeItsAnswer, of(session))
	v.provider.answers("second", "the second message", "the second reply")
	c.sendMessage(v.key, session, "the second message")
	stored.await(30 * time.Second)
	stored.lose()
	second := v.provider.reached("second", "finished", 30*time.Second).asked(t)
	report := "user: Drive sync of earlier writes on computer " + onTheLaptop + ": saved 2 written and 1 deleted files to the drives"
	history := []string{"user: the first message", "assistant: the first reply", report, "user: the second message"}
	if !reflect.DeepEqual(second.history, history) {
		t.Fatalf("the turn after the lost answer asked the model %q; want %q, the report once in the words that were stored", second.history, history)
	}
	events = append(events, answered("the second message", "the second reply")...)
	c.awaitTranscript(v.key, session, 30*time.Second, events...)

	var told []string
	for _, call := range v.controller.callsOf("AppendRuntimeNotification") {
		request := decoded(t, call.request, &agentcontrollerv1.AppendRuntimeNotificationRequest{})
		answer := "no answer"
		if len(call.answers) == 1 {
			response := decoded(t, call.answers[0], &agentcontrollerv1.AppendRuntimeNotificationResponse{})
			switch {
			case response.GetCommitted() != nil:
				answer = "committed with its text"
				if response.GetCommitted().Text == nil {
					answer = "committed without a text"
				}
			case response.GetDuplicate() != nil:
				answer = "duplicate"
			}
		}
		told = append(told, fmt.Sprintf("%s under prompt version %d %s", request.GetNoticeKey(), request.GetExpectedPromptVersion(), answer))
	}
	key := "input:" + c.inbox(session)[1].id
	if want := []string{key + " under prompt version 1 committed with its text", key + " under prompt version 1 duplicate"}; !reflect.DeepEqual(told, want) {
		t.Fatalf("the report was stored by the calls %q; want %q", told, want)
	}
	loads := v.loadsOf(session)
	if len(loads) != 2 || loads[1].GetRecoveryRef() != nil {
		t.Fatalf("the thread was read %d times; want a second read, of no recovery, that brings the stored report", len(loads))
	}

	third := turn("third", "the third message", "the third reply")
	if history = append(history, "assistant: the second reply", "user: the third message"); !reflect.DeepEqual(third.history, history) {
		t.Fatalf("the next turn asked the model %q; want %q", third.history, history)
	}
	c.awaitTranscript(v.key, session, 30*time.Second, append(events, answered("the third message", "the third reply")...)...)
	if arrivals, reads := len(v.provider.arrivals()), len(v.loadsOf(session)); arrivals != 3 || reads != 2 {
		t.Fatalf("the model was asked %d times and the thread read %d times; want 3 and 2", arrivals, reads)
	}
	for _, row := range c.inbox(session) {
		if row.status != "committed" {
			t.Fatalf("after every turn the stored inputs are %+v; want each committed", c.inbox(session))
		}
	}
}

func (v *conversation) readsOf(session string) []string {
	v.c.t.Helper()
	var reads []string
	for _, call := range v.controller.callsOf("LoadContext") {
		if load := decoded(v.c.t, call.request, &agentcontrollerv1.LoadContextRequest{}); load.GetScope().GetSessionId() == session {
			read := call.code.String()
			if load.GetRecoveryRef() != nil {
				read += " of a recovery"
			}
			reads = append(reads, read)
		}
	}
	return reads
}

func TestAMessageTheRuntimeAcceptedWhoseAnswerIsStoredOnlyAfterItsThreadWasReadAgainRunsNextWithNoFurtherDelivery(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	toTheRuntime := v.reachTheRuntimeThroughARelay()
	laptop, session, onTheLaptop := v.sessionOnAConnectedComputer()
	v.provider.answers("first", "the first message", "the first reply")
	c.sendMessage(v.key, session, "the first message")
	v.provider.reached("first", "finished", 30*time.Second)
	events := append([]string{"session.thread_created"}, answered("the first message", "the first reply")...)
	c.awaitTranscript(v.key, session, 30*time.Second, events...)

	laptop.reportDriveSync(session, "sync_1", protocol.DriveSyncOutcome{Committed: 2, Deleted: 1, Rejected: []protocol.DriveRejection{}, NotSynced: []protocol.DriveNotSynced{}})
	c.awaitReportHeldByTheRuntime(session, 1)
	stored := v.controller.hold("AppendRuntimeNotification", beforeItsAnswer, of(session))
	read := v.controller.hold("LoadContext", beforeItsAnswer, of(session))
	v.provider.answers("running", "the running message", "the running reply")
	c.sendMessage(v.key, session, "the running message")
	stored.await(30 * time.Second)

	delivery := func(request []byte) bool {
		asked := decoded(t, request, &agentruntimev1.AcceptInputRequest{})
		return asked.GetSessionId() == session && strings.Contains(asked.GetMessagesJson(), "the waiting message")
	}
	accepted := toTheRuntime.hold("AcceptInput", beforeItsAnswer, delivery)
	v.provider.answers("waiting", "the waiting message", "the waiting reply")
	c.sendMessage(v.key, session, "the waiting message")
	accepted.await(30 * time.Second)
	deliveries := func() []string {
		t.Helper()
		var answers []string
		for _, call := range toTheRuntime.callsOf("AcceptInput") {
			if !delivery(call.request) {
				continue
			}
			answer := "no answer"
			if len(call.answers) == 1 && decoded(t, call.answers[0], &agentruntimev1.AcceptInputResponse{}).GetAccepted() != nil {
				answer = "accepted"
			}
			answers = append(answers, answer)
		}
		return answers
	}
	waiting := c.inbox(session)[3]
	if got := deliveries(); !reflect.DeepEqual(got, []string{"accepted"}) || waiting.status != "delivering" {
		t.Fatalf("with the Runtime's answer held the waiting message was delivered with the answers %q and is stored as %q; want it accepted by the Runtime once and still delivering in the Store", got, waiting.status)
	}

	stored.lose()
	read.await(30 * time.Second)
	reads := v.controller.callsOf("LoadContext")
	var readAs string
	for _, input := range decoded(t, reads[len(reads)-1].answers[0], &agentcontrollerv1.LoadContextResponse{}).GetInputs() {
		if input.GetRuntimeInputId() == waiting.id {
			readAs = input.GetStatus()
		}
	}
	if readAs != "delivering" {
		t.Fatalf("the thread's second read answered the waiting message as %q; want delivering, read before the Runtime's answer was stored", readAs)
	}
	accepted.release()
	c.eventually("the Runtime's answer stored", 30*time.Second, func() (bool, string) {
		got := statuses(c.inbox(session))
		return got[3] == "messages accepted", strings.Join(got, ", ")
	})
	read.release()

	report := "user: Drive sync of earlier writes on computer " + onTheLaptop + ": saved 2 written and 1 deleted files to the drives"
	history := []string{"user: the first message", "assistant: the first reply", report, "user: the running message"}
	if running := v.provider.reached("running", "finished", 30*time.Second).asked(t); !reflect.DeepEqual(running.history, history) {
		t.Fatalf("the turn whose thread was read again asked the model %q; want %q", running.history, history)
	}
	history = append(history, "assistant: the running reply", "user: the waiting message")
	if next := v.provider.reached("waiting", "finished", 30*time.Second).asked(t); !reflect.DeepEqual(next.history, history) {
		t.Fatalf("the turn of the waiting message asked the model %q; want %q", next.history, history)
	}
	c.eventually("every input committed", 30*time.Second, func() (bool, string) {
		got := statuses(c.inbox(session))
		return reflect.DeepEqual(got, []string{"messages committed", "drive_sync committed", "messages committed", "messages committed"}), strings.Join(got, ", ")
	})
	if got, reads := deliveries(), v.readsOf(session); !reflect.DeepEqual(got, []string{"accepted"}) || !reflect.DeepEqual(reads, []string{"OK", "OK"}) {
		t.Fatalf("the waiting message was delivered with the answers %q and the thread read as %q; want the one delivery the first thread accepted and two reads: the thread read again runs what the first one accepted", got, reads)
	}

	v.provider.answers("last", "the last message", "the last reply")
	c.sendMessage(v.key, session, "the last message")
	history = append(history, "assistant: the waiting reply", "user: the last message")
	if last := v.provider.reached("last", "finished", 30*time.Second).asked(t); !reflect.DeepEqual(last.history, history) {
		t.Fatalf("the last turn asked the model %q; want %q", last.history, history)
	}
	if arrivals := len(v.provider.arrivals()); arrivals != 4 {
		t.Fatalf("the model was asked %d times; want once for each message", arrivals)
	}
}

func TestAThreadWhoseReadAfterALostAnswerFailsOnceIsReadAgainAndEndsItsTurnWithNoFurtherMessage(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	laptop, session, onTheLaptop := v.sessionOnAConnectedComputer()
	v.provider.answers("first", "the first message", "the first reply")
	c.sendMessage(v.key, session, "the first message")
	v.provider.reached("first", "finished", 30*time.Second)
	events := append([]string{"session.thread_created"}, answered("the first message", "the first reply")...)
	c.awaitTranscript(v.key, session, 30*time.Second, events...)

	laptop.reportDriveSync(session, "sync_1", protocol.DriveSyncOutcome{Committed: 2, Deleted: 1, Rejected: []protocol.DriveRejection{}, NotSynced: []protocol.DriveNotSynced{}})
	c.awaitReportHeldByTheRuntime(session, 1)
	stored := v.controller.hold("AppendRuntimeNotification", beforeItsAnswer, of(session))
	read := v.controller.hold("LoadContext", beforeTheCall, of(session))
	v.provider.answers("second", "the second message", "the second reply")
	c.sendMessage(v.key, session, "the second message")
	stored.await(30 * time.Second)
	stored.lose()
	read.await(30 * time.Second)
	read.lose()

	report := "user: Drive sync of earlier writes on computer " + onTheLaptop + ": saved 2 written and 1 deleted files to the drives"
	history := []string{"user: the first message", "assistant: the first reply", report, "user: the second message"}
	if second := v.provider.reached("second", "finished", 30*time.Second).asked(t); !reflect.DeepEqual(second.history, history) {
		t.Fatalf("the turn whose thread's read failed once asked the model %q; want %q", second.history, history)
	}
	c.awaitTranscript(v.key, session, 30*time.Second, append(events, answered("the second message", "the second reply")...)...)
	if reads, want := v.readsOf(session), []string{"OK", "Unavailable", "OK"}; !reflect.DeepEqual(reads, want) {
		t.Fatalf("the thread was read as %q; want %q: the read that failed asked once more by the Runtime itself", reads, want)
	}
	if got, want := statuses(c.inbox(session)), []string{"messages committed", "drive_sync committed", "messages committed"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("at the end the stored inputs are %q; want %q, no input having come after the failed read", got, want)
	}
	if arrivals := len(v.provider.arrivals()); arrivals != 2 {
		t.Fatalf("the model was asked %d times; want once for each message", arrivals)
	}
}

func TestADriveSyncReportAcceptedWhileItsThreadIsReadAgainIsToldToTheModelOnceInTheTurnThatReadIt(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	laptop, session, onTheLaptop := v.sessionOnAConnectedComputer()
	v.provider.answers("first", "the first message", "the first reply")
	c.sendMessage(v.key, session, "the first message")
	v.provider.reached("first", "finished", 30*time.Second)
	events := append([]string{"session.thread_created"}, answered("the first message", "the first reply")...)
	c.awaitTranscript(v.key, session, 30*time.Second, events...)

	none := protocol.DriveSyncOutcome{Rejected: []protocol.DriveRejection{}, NotSynced: []protocol.DriveNotSynced{}}
	earlier, later := none, none
	earlier.Committed, earlier.Deleted = 2, 1
	later.Committed, later.Deleted = 5, 3
	laptop.reportDriveSync(session, "sync_1", earlier)
	c.awaitReportHeldByTheRuntime(session, 1)
	stored := v.controller.hold("AppendRuntimeNotification", beforeItsAnswer, of(session))
	read := v.controller.hold("LoadContext", beforeItsAnswer, of(session))
	v.provider.answers("second", "the second message", "the second reply")
	c.sendMessage(v.key, session, "the second message")
	stored.await(30 * time.Second)
	stored.lose()
	read.await(30 * time.Second)
	laptop.reportDriveSync(session, "sync_2", later)
	c.awaitReportHeldByTheRuntime(session, 1)
	if got, want := statuses(c.inbox(session)), []string{"messages committed", "drive_sync committed", "messages accepted", "drive_sync accepted"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("with the thread's read held the stored inputs are %q; want %q: the later report accepted by the Runtime after the read left the database", got, want)
	}
	read.release()

	report := func(written, deleted int) string {
		return fmt.Sprintf("user: Drive sync of earlier writes on computer %s: saved %d written and %d deleted files to the drives", onTheLaptop, written, deleted)
	}
	history := []string{"user: the first message", "assistant: the first reply", report(2, 1), report(5, 3), "user: the second message"}
	if second := v.provider.reached("second", "finished", 30*time.Second).asked(t); !reflect.DeepEqual(second.history, history) {
		t.Fatalf("the turn whose thread was read again asked the model %q; want %q, with the report that reached the Runtime during the read", second.history, history)
	}
	events = append(events, answered("the second message", "the second reply")...)
	c.awaitTranscript(v.key, session, 30*time.Second, events...)
	v.provider.answers("third", "the third message", "the third reply")
	c.sendMessage(v.key, session, "the third message")
	history = append(history, "assistant: the second reply", "user: the third message")
	if third := v.provider.reached("third", "finished", 30*time.Second).asked(t); !reflect.DeepEqual(third.history, history) {
		t.Fatalf("the next turn asked the model %q; want %q, each report once", third.history, history)
	}
	c.awaitTranscript(v.key, session, 30*time.Second, append(events, answered("the third message", "the third reply")...)...)
	if arrivals, reads := len(v.provider.arrivals()), len(v.loadsOf(session)); arrivals != 3 || reads != 2 {
		t.Fatalf("the model was asked %d times and the thread read %d times; want 3 and 2", arrivals, reads)
	}
	for _, row := range c.inbox(session) {
		if row.status != "committed" {
			t.Fatalf("after every turn the stored inputs are %+v; want each committed", c.inbox(session))
		}
	}
}
