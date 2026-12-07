package integration

import (
	"bytes"
	"encoding/base64"
	"image"
	"image/color"
	"image/png"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/integration/enginetest"
)

func newOneSlotChain(t *testing.T, settings ...string) (c *engineChain, provider *fakeProvider, key, agent string) {
	t.Helper()
	c = newEngineChain(t)
	c.developer = enginetest.NewDeveloper(t)
	c.init()
	provider = c.withModel()
	c.setCapacity("runtime-1", 1)
	c.env = append(append(c.env, "TETRAL_LOG_LEVEL=debug", "TETRAL_RUNTIME_THREAD_SWEEP_INTERVAL_MS=3600000"), settings...)
	key = c.createWorkspace("first")
	c.start()
	return c, provider, key, c.createAgent(key, "agent")
}

func (c *engineChain) releasedAndTakenByTheNextSession(provider *fakeProvider, key, agent, released string, held sessionBinding) {
	c.t.Helper()
	served := []string{"AcceptInput OK", "CleanupSession OK", "AcceptInput OK"}
	c.eventually("the Session released and its Runtime told", 20*time.Second, func() (bool, string) {
		b, bound := c.binding(released)
		calls := c.runtimeCalls("runtime-1")
		return !bound && len(calls) >= 2, strings.Join(append(calls, b.bindingID), ",")
	})
	if calls := c.runtimeCalls("runtime-1"); !reflect.DeepEqual(calls, served[:2]) {
		c.t.Fatalf("before the next Session the Runtime served %v; want %v", calls, served[:2])
	}
	next := c.createSession(key, agent)
	provider.answers("next", "a message for the freed place", "a reply from the freed place")
	c.sendMessage(key, next, "a message for the freed place")
	taken := c.awaitDelivered(next, 1, "runtime-1")
	if taken.processID != held.processID || taken.generation <= held.generation {
		c.t.Fatalf("the next Session is bound as %+v; want the process of %+v under a later generation", taken, held)
	}
	c.awaitServed("runtime-1", served)
	c.awaitAnswered(key, next, "a message for the freed place", "a reply from the freed place")
	if state := c.inputs(next); state != "inbox=committed owed=0 errors=0 messages=1" {
		c.t.Fatalf("the next Session: %s", state)
	}
}

func TestEngineChainArchivedSessionIdleReleaseFreesCapacityForNextSession(t *testing.T) {
	besideOtherTests(t)
	c, provider, key, agent := newOneSlotChain(t, "TETRAL_AGENT_CONTROLLER_UPKEEP_INTERVAL=1s")
	archived := c.createSession(key, agent)
	provider.answers("first", "a message that takes the one place", "a reply from the one place")
	c.sendMessage(key, archived, "a message that takes the one place")
	held := c.awaitDelivered(archived, 1, "runtime-1")
	c.awaitAnswered(key, archived, "a message that takes the one place", "a reply from the one place")
	var capacity int
	if err := c.admin.QueryRow(`SELECT capacity FROM runtime_processes WHERE runtime_process_id=$1`, held.processID).Scan(&capacity); err != nil || capacity != 1 {
		t.Fatalf("the Runtime process registered capacity %d, %v; want 1", capacity, err)
	}

	c.archive(key, archived)

	c.releasedAndTakenByTheNextSession(provider, key, agent, archived, held)
	if state := c.inputs(archived); state != "inbox=committed owed=0 errors=0 messages=1" {
		t.Fatalf("the archived Session: %s", state)
	}
	if shown, isArchived := c.sessionShows(key, archived); shown != "idle" || !isArchived {
		t.Fatalf("the archived Session shows status %q, archived %v", shown, isArchived)
	}
}

func TestEngineChainDeletedSessionCleansBindingAttachmentsAndFreesCapacity(t *testing.T) {
	besideOtherTests(t)
	c, provider, key, agent := newOneSlotChain(t)
	deleted := c.createSession(key, agent)
	provider.expect(providerExpectation{ID: "image", Answer: textReply("a reply to the image")})
	picture := image.NewRGBA(image.Rect(0, 0, 16, 9))
	for x := range 16 {
		picture.Set(x, x%9, color.RGBA{R: uint8(x * 16), G: 40, B: 200, A: 255})
	}
	var encoded bytes.Buffer
	if err := png.Encode(&encoded, picture); err != nil {
		t.Fatal(err)
	}
	sent := c.call(http.MethodPost, "/v1/sessions/"+deleted+"/events", apiKey(key), map[string]any{"events": []any{map[string]any{
		"type": "user.message", "content": []any{map[string]any{"type": "image", "source": map[string]any{
			"type": "base64", "media_type": "image/png", "data": base64.StdEncoding.EncodeToString(encoded.Bytes()),
		}}},
	}}})
	if sent.status != http.StatusOK {
		t.Fatalf("send the image: %d %s", sent.status, sent.body)
	}
	held := c.awaitDelivered(deleted, 1, "runtime-1")
	c.awaitAnswered(key, deleted, "<image>", "a reply to the image")
	stored := func() (rows int, files []string) {
		t.Helper()
		if err := c.admin.QueryRow(`SELECT count(*) FROM session_attachments WHERE session_id=$1`, deleted).Scan(&rows); err != nil {
			t.Fatal(err)
		}
		return rows, c.homeFilesHolding(encoded.String())
	}
	if rows, files := stored(); rows != 1 || len(files) != 1 {
		t.Fatalf("before the deletion: %d attachment rows, the image's bytes in %v; want one row and one stored object", rows, files)
	}

	answers := []publicAnswer{c.call(http.MethodDelete, "/v1/sessions/"+deleted, apiKey(key), nil)}
	if answers[0].status != http.StatusOK {
		t.Fatalf("delete the Session = %d %s; want 200", answers[0].status, answers[0].body)
	}

	c.eventually("the deleted Session's cleanup finished", time.Minute, func() (bool, string) {
		var finished bool
		if err := c.admin.QueryRow(`SELECT delete_cleanup_finished_at IS NOT NULL FROM sessions WHERE id=$1`, deleted).Scan(&finished); err != nil {
			return false, err.Error()
		}
		return finished, c.rowsOf(deleted)
	})
	if rows, files := stored(); rows != 0 || len(files) != 0 {
		t.Fatalf("after the cleanup: %d attachment rows, the image's bytes in %v; want none of either", rows, files)
	}
	c.releasedAndTakenByTheNextSession(provider, key, agent, deleted, held)

	answers = append(answers,
		c.call(http.MethodGet, "/v1/sessions/"+deleted, apiKey(key), nil),
		c.call(http.MethodGet, "/v1/sessions/"+deleted+"/events", apiKey(key), nil),
		c.call(http.MethodDelete, "/v1/sessions/"+deleted, apiKey(key), nil),
	)
	var statuses []int
	for _, answer := range answers {
		statuses = append(statuses, answer.status)
	}
	if want := []int{http.StatusOK, http.StatusNotFound, http.StatusNotFound, http.StatusOK}; !reflect.DeepEqual(statuses, want) {
		t.Fatalf("the deletion, then a read, an event list and a second deletion answered %v; want %v", statuses, want)
	}
	for _, answer := range answers {
		body := strings.ToLower(string(answer.body))
		for _, word := range []string{"runtime", "delivery", "cleanup", "admission", "binding", "pod"} {
			if strings.Contains(body, word) {
				t.Fatalf("a public answer holds the internal word %q: %d %s", word, answer.status, answer.body)
			}
		}
	}
	for _, record := range c.logRecords("entry") {
		if record["msg"] == "session.internal_error" {
			t.Fatalf("the entry recorded an internal error: %v", record)
		}
	}
}
