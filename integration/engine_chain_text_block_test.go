package integration

import (
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestAMessageWithAnEmptyOrNullTextBlockIsRefusedAndStoresNothingAndTheNextMessageIsAnswered(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t)
	c := v.c
	session := c.createSession(v.key, v.agent)
	text := func(value any) map[string]any { return map[string]any{"type": "text", "text": value} }
	for _, refused := range []struct {
		name    string
		content []any
		want    string
	}{
		{"an empty text beside a text", []any{text("a text beside an empty one"), text("")}, "content block text must not be empty"},
		{"an empty text alone", []any{text("")}, "content block text must not be empty"},
		{"a null text beside a text", []any{text("a text beside a null one"), text(nil)}, "content block text must be a string"},
	} {
		answer := c.callMeantToBeRefused(http.MethodPost, "/v1/sessions/"+session+"/events", apiKey(v.key), map[string]any{"events": []any{
			map[string]any{"type": "user.message", "content": refused.content},
		}})
		if answer.status != http.StatusBadRequest || !strings.Contains(string(answer.body), refused.want) {
			t.Fatalf("a message with %s is answered %d %s; want 400 saying %q", refused.name, answer.status, answer.body, refused.want)
		}
	}
	var events, rows int
	if err := c.admin.QueryRow(`SELECT (SELECT count(*) FROM session_events WHERE session_id=$1 AND type='user.message'),
		(SELECT count(*) FROM session_runtime_inbox WHERE session_id=$1)`, session).Scan(&events, &rows); err != nil {
		t.Fatal(err)
	}
	if events != 0 || rows != 0 {
		t.Fatalf("the refused messages left %d events and %d rows to deliver; want none", events, rows)
	}

	v.provider.answers("first", "the message after the refused ones", "the reply after the refused ones")
	sent := c.call(http.MethodPost, "/v1/sessions/"+session+"/events", apiKey(v.key), map[string]any{"events": []any{
		map[string]any{"type": "user.message", "content": []any{text(" "), text("the message after the refused ones")}},
	}})
	if sent.status != http.StatusOK {
		t.Fatalf("the message after the refused ones is answered %d %s; want 200", sent.status, sent.body)
	}
	c.awaitTranscript(v.key, session, 30*time.Second, append([]string{"session.thread_created"},
		answered(" |the message after the refused ones", "the reply after the refused ones")...)...)
}
