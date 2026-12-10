package integration

import (
	"fmt"
	"net/http"
	"net/url"
	"reflect"
	"slices"
	"testing"
	"time"
)

func (c *engineChain) eventsAt(key, path string) []map[string]any {
	c.t.Helper()
	var events []map[string]any
	query := url.Values{"limit": {"100"}}
	for {
		listed := objectOf(c.t, "list "+path, c.call(http.MethodGet, path+"?"+query.Encode(), apiKey(key), nil), http.StatusOK)
		for _, item := range listed["data"].([]any) {
			events = append(events, item.(map[string]any))
		}
		next, _ := listed["next_page"].(string)
		if next == "" {
			return events
		}
		query.Set("page", next)
	}
}

func eventIDs(events []map[string]any) []string {
	ids := []string{}
	for _, event := range events {
		if id, _ := event["id"].(string); !slices.Contains(ids, id) {
			ids = append(ids, id)
		}
	}
	return ids
}

func (f *followedEvents) givesAsListed(what string, listed func() []map[string]any, before []string) {
	f.c.t.Helper()
	f.gives(what, listed, before, slices.Equal[[]string])
}

func (f *followedEvents) givesEachListed(what string, listed func() []map[string]any, before []string) {
	f.c.t.Helper()
	f.gives(what, listed, before, func(streamed, listed []string) bool {
		return slices.Equal(slices.Sorted(slices.Values(streamed)), slices.Sorted(slices.Values(listed)))
	})
}

func (f *followedEvents) gives(what string, listed func() []map[string]any, before []string, same func(streamed, listed []string) bool) {
	f.c.t.Helper()
	var streamed, after []map[string]any
	f.c.eventually(what+" gives each event its list holds after it opened", 30*time.Second, func() (bool, string) {
		streamed, after = f.inOrder(), nil
		for _, event := range listed() {
			if !slices.Contains(before, event["id"].(string)) {
				after = append(after, event)
			}
		}
		return same(eventIDs(streamed), eventIDs(after)), fmt.Sprintf("streamed %v, listed %v", eventIDs(streamed), eventIDs(after))
	})
	for _, event := range after {
		var last map[string]any
		for _, frame := range streamed {
			if frame["id"] == event["id"] {
				last = frame
			}
		}
		if !reflect.DeepEqual(last, event) {
			f.c.t.Fatalf("%s last gave %v; its list holds %v", what, last, event)
		}
	}
}

func TestTheSessionAndThreadStreamsGiveFromWhereTheyOpenEachEventTheirListsHoldUntilTheSessionIsDeleted(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t)
	c := v.c
	lead := c.createAgentAs(v.key, map[string]any{"name": "lead", "model": leadModel, "multiagent": subAgents("enabled")})
	session := c.createSession(v.key, lead)
	other := c.createSession(v.key, v.agent)
	sessionPath := "/v1/sessions/" + session
	page := func(query string) ([]any, any) {
		t.Helper()
		listed := objectOf(t, "list the Sessions "+query, c.call(http.MethodGet, "/v1/sessions?"+query, apiKey(v.key), nil), http.StatusOK)
		ids := []any{}
		for _, item := range listed["data"].([]any) {
			ids = append(ids, item.(map[string]any)["id"])
		}
		return ids, listed["next_page"]
	}
	first, next := page("limit=1")
	nextPage, _ := next.(string)
	second, last := page("limit=1&page=" + url.QueryEscape(nextPage))
	if listed := append(first, second...); len(first) != 1 || !slices.Contains(listed, any(session)) || !slices.Contains(listed, any(other)) || last != nil {
		t.Fatalf("pages of one Session list %v and %v and end with %v; want one Session each and no further page", first, second, last)
	}

	v.provider.expect(providerExpectation{ID: "ready", Thread: "main", Contains: "get ready", Answer: textReply("Ready.")})
	c.sendMessage(v.key, session, "get ready")
	c.awaitRest(v.key, session)
	threads := c.threads(v.key, session)
	main, _ := threads[0]["id"].(string)
	mainPath := sessionPath + "/threads/" + main
	before := eventIDs(c.sessionEvents(v.key, session))
	beforeOnMain := eventIDs(c.eventsAt(v.key, mainPath+"/events"))
	feed := c.follow(v.key, session)
	onMain := c.followStream(v.key, mainPath+"/stream?beta=true")

	updated := objectOf(t, "update the Session", c.call(http.MethodPost, sessionPath, apiKey(v.key), map[string]any{"title": "the split", "metadata": map[string]any{"stage": "one"}}), http.StatusOK)
	if updated["title"] != "the split" {
		t.Fatalf("the updated Session is titled %v; want the split", updated["title"])
	}
	v.provider.expect(providerExpectation{ID: "splits", Thread: "main", Contains: "split the work", Answer: calls(
		callOf("spawn_agent", map[string]any{"task_name": "worker", "prompt": named("worker", "do the part of worker"), "fork_turns": "none"}))})
	v.provider.expect(providerExpectation{ID: "works", Thread: "worker", Answer: textReply("Done by worker.")})
	v.provider.expect(providerExpectation{ID: "refused", Thread: "main", Contains: "do the part of worker", Held: true, Answer: providerAnswer{Kind: "error", Status: 400, Message: "the request is not valid"}})
	c.sendMessage(v.key, session, "split the work")
	v.provider.reached("works", "finished", 60*time.Second)
	v.provider.reached("refused", "arrived", 60*time.Second)
	worker := c.childrenByName(v.key, session, "worker")["worker"]
	c.eventually("the worker rests", 30*time.Second, func() (bool, string) {
		status := c.statusOf(v.key, session, worker)
		return status == "idle", status
	})
	v.provider.release("refused")
	v.provider.reached("refused", "finished", 60*time.Second)

	shown := func() []string { return transcript(feed.inOrder()) }
	c.eventually("the Session stream shows the Session terminated", 30*time.Second, func() (bool, string) {
		lines := shown()
		return slices.Contains(lines, "session.status_terminated"), fmt.Sprint(lines)
	})
	for _, want := range []string{"session.updated", "session.error model_request_failed_error: Provider rejected the request shape.", "session.thread_status_terminated"} {
		if !slices.Contains(shown(), want) {
			t.Fatalf("the Session stream shows %q; want it to hold %q", shown(), want)
		}
	}
	feed.givesAsListed("the Session stream", func() []map[string]any { return c.sessionEvents(v.key, session) }, before)
	onMain.givesAsListed("the main thread's stream", func() []map[string]any { return c.eventsAt(v.key, mainPath+"/events") }, beforeOnMain)
	for _, frame := range feed.seen("session.thread_status_terminated") {
		if frame["session_thread_id"] != worker {
			t.Fatalf("the Session stream shows a thread terminated as %v; want the worker %s", frame, worker)
		}
	}
	if got := transcript(onMain.inOrder()); slices.Contains(got, "session.thread_status_terminated") || slices.Contains(got, "session.updated") {
		t.Fatalf("the main thread's stream shows %q; want neither the worker's end nor the Session's update", got)
	}

	deleted := objectOf(t, "delete the Session", c.call(http.MethodDelete, sessionPath, apiKey(v.key), nil), http.StatusOK)
	if deleted["id"] != session {
		t.Fatalf("the deletion answered %v; want the Session %s", deleted, session)
	}
	select {
	case <-feed.closed:
	case <-time.After(30 * time.Second):
		t.Fatal("the Session stream stayed open after the Session's deletion")
	}
	if last := feed.inOrder(); last[len(last)-1]["type"] != "session.deleted" {
		t.Fatalf("the Session stream ended with %v; want session.deleted", last[len(last)-1])
	}
	if got := refusal(t, c.call(http.MethodGet, mainPath+"/stream", apiKey(v.key), nil)); got != "404 not_found_error" {
		t.Fatalf("a thread stream of the deleted Session opens as %s; want 404 not_found_error", got)
	}
	if got := idsOf(t, "list the Sessions", c.call(http.MethodGet, "/v1/sessions", apiKey(v.key), nil)); !reflect.DeepEqual(got, []any{other}) {
		t.Fatalf("after the deletion the Sessions listed are %v; want only %s", got, other)
	}
}
