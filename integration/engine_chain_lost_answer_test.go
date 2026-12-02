package integration

import (
	"fmt"
	"net/http"
	"reflect"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/protocol"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

func TestAStoredReplyWhoseAnswerIsLostIsWrittenAgainUnderItsOwnIdentityAndStoredOnce(t *testing.T) {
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

func TestADriveSyncReportWhoseStoredAnswerIsLostIsReadFromWhatIsStoredAndToldToTheModelOnce(t *testing.T) {
	v := newRelayedConversation(t)
	c := v.c
	laptop := c.connectMachine(v.key, "laptop")
	created := c.call(http.MethodPost, "/v1/sessions", apiKey(v.key), map[string]any{
		"agent": v.agent, "vault_ids": []any{},
		"computers": []any{map[string]any{"type": "user", "instance_id": laptop.instance, "working_directory": "/Users/me/project"}},
	})
	if created.status != http.StatusOK {
		t.Fatalf("create the Session: %d %s", created.status, created.body)
	}
	session, _ := created.json(t)["id"].(string)
	computers, _ := created.json(t)["computers"].([]any)
	if len(computers) != 1 {
		t.Fatalf("the created Session holds computers %v; want one", computers)
	}
	onTheLaptop, _ := computers[0].(map[string]any)["id"].(string)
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
	c.eventually("the drive sync report held by the Runtime", 30*time.Second, func() (bool, string) {
		inbox := c.inbox(session)
		return len(inbox) == 2 && inbox[1].kind == "drive_sync" && inbox[1].status == "accepted", c.rowsOf(session)
	})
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
