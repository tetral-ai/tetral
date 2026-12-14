package integration

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"
)

type openedStream struct {
	status int
	header http.Header
	body   string
	close  func()
}

func (c *engineChain) openStream(key, target string) openedStream {
	c.t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, c.entry+target, nil)
	if err != nil {
		c.t.Fatal(err)
	}
	request.Header = apiKey(key)
	response, err := (&http.Client{Transport: c.developer.Transport(http.DefaultTransport)}).Do(request)
	if err != nil {
		cancel()
		c.t.Fatalf("open the stream %s: %v", target, err)
	}
	opened := openedStream{status: response.StatusCode, header: response.Header, close: func() {
		cancel()
		_ = response.Body.Close()
	}}
	if response.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(response.Body)
		opened.body = string(body)
		opened.close()
		return opened
	}
	c.t.Cleanup(opened.close)
	return opened
}

func TestAWorkspaceAtItsLimitOfOpenStreamsOrOfStoredThingsIsRefusedWhileAnotherIsServedAndIsServedAgainWhenOneGoes(t *testing.T) {
	besideOtherTests(t)
	const limit = 3
	c := newEngineChain(t)
	c.init()
	provider := c.withModel()
	c.env = append(c.env, "TETRAL_ENTRY_MAX_WORKSPACE_STREAMS=2")
	for _, setting := range []string{"SESSIONS", "AGENTS", "VAULTS", "API_KEYS", "INSTANCES"} {
		c.env = append(c.env, fmt.Sprintf("TETRAL_WORKSPACE_MAX_%s=%d", setting, limit))
	}
	first, second := c.createWorkspace("first"), c.createWorkspace("second")
	c.start()
	agents := map[string]string{first: c.createAgent(first, "agent"), second: c.createAgent(second, "agent")}

	session := c.createSession(first, agents[first])
	provider.answers("served", "a message under the limits", "a reply under the limits")
	c.sendMessage(first, session, "a message under the limits")
	c.awaitTranscript(first, session, 30*time.Second, append([]string{"session.thread_created"}, answered("a message under the limits", "a reply under the limits")...)...)
	streams := []string{
		"/v1/sessions/" + session + "/events/stream",
		"/v1/sessions/" + session + "/threads/" + c.mainThread(session) + "/stream",
		"/v1/drives/" + c.createDrive(first) + "/changes/stream",
		"/v1/instances/stream",
		"/v1/instance_requests/stream",
	}
	refusedAtTheLimit := func(target string) {
		t.Helper()
		over := c.openStream(first, target)
		if over.status != http.StatusTooManyRequests || !strings.Contains(over.body, `"rate_limit_error"`) || !strings.Contains(over.body, "limit of open streams") || over.header.Get("Retry-After") != "5" {
			t.Fatalf("with two streams of the workspace open %s answers %d %s with Retry-After %q; want 429 rate_limit_error that names the limit, with Retry-After 5", target, over.status, over.body, over.header.Get("Retry-After"))
		}
	}
	held := []openedStream{c.openStream(first, streams[0]), c.openStream(first, streams[3])}
	for _, stream := range held {
		if stream.status != http.StatusOK {
			t.Fatalf("one of the workspace's first two streams answers %d %s; want it open", stream.status, stream.body)
		}
	}
	for _, target := range streams {
		refusedAtTheLimit(target)
	}
	if other := c.openStream(second, "/v1/instances/stream"); other.status != http.StatusOK {
		t.Fatalf("with the first workspace at its limit of streams the second's stream answers %d %s; want it open", other.status, other.body)
	}
	if read := c.call(http.MethodGet, "/v1/sessions/"+session, apiKey(first), nil); read.status != http.StatusOK {
		t.Fatalf("with the workspace at its limit of streams a read of its Session answers %d %s; want 200", read.status, read.body)
	}
	held[0].close()
	for _, target := range streams {
		var reopened openedStream
		c.eventually("the place of a closed stream is given to "+target, 15*time.Second, func() (bool, string) {
			reopened = c.openStream(first, target)
			return reopened.status == http.StatusOK, fmt.Sprintf("%d %s", reopened.status, reopened.body)
		})
		refusedAtTheLimit(target)
		reopened.close()
	}

	type stored struct {
		name, table, live string
		create            func(key string, n int) publicAnswer
		id                func(map[string]any) string
		free              func(key, id string) publicAnswer
	}
	own := func(created map[string]any) string {
		id, _ := created["id"].(string)
		return id
	}
	for _, kind := range []stored{
		{"sessions", "sessions", "lifecycle_state NOT IN ('archived', 'deleted')",
			func(key string, _ int) publicAnswer {
				return c.call(http.MethodPost, "/v1/sessions", apiKey(key), map[string]any{"agent": agents[key], "vault_ids": []string{}})
			}, own,
			func(key, id string) publicAnswer {
				return c.call(http.MethodPost, "/v1/sessions/"+id+"/archive", apiKey(key), nil)
			}},
		{"agents", "agents", "archived_at IS NULL",
			func(key string, n int) publicAnswer {
				return c.call(http.MethodPost, "/v1/agents", apiKey(key), map[string]any{"name": fmt.Sprintf("agent-%d", n), "model": anthropicModel})
			}, own,
			func(key, id string) publicAnswer {
				return c.call(http.MethodPost, "/v1/agents/"+id+"/archive", apiKey(key), nil)
			}},
		{"vaults", "vaults", "archived_at IS NULL",
			func(key string, n int) publicAnswer {
				return c.call(http.MethodPost, "/v1/vaults", apiKey(key), map[string]any{"display_name": fmt.Sprintf("vault %d", n)})
			}, own,
			func(key, id string) publicAnswer {
				return c.call(http.MethodPost, "/v1/vaults/"+id+"/archive", apiKey(key), nil)
			}},
		{"API keys", "api_keys", "revoked_at IS NULL",
			func(key string, n int) publicAnswer {
				return c.call(http.MethodPost, "/v1/api_keys", apiKey(key), map[string]any{"name": fmt.Sprintf("key %d", n)})
			}, own,
			func(key, id string) publicAnswer {
				return c.call(http.MethodDelete, "/v1/api_keys/"+id, apiKey(key), nil)
			}},
		{"instances", "instances", "kind = 'persistent' AND registration_state = 'active'",
			func(key string, n int) publicAnswer {
				header := apiKey(key)
				header.Set("Idempotency-Key", fmt.Sprintf("bounded-instance-%d", n))
				return c.call(http.MethodPost, "/v1/instances", header, map[string]any{"name": fmt.Sprintf("machine-%d", n), "credential": map[string]any{}})
			},
			func(created map[string]any) string {
				credential, _ := created["credential"].(map[string]any)
				id, _ := credential["instance_id"].(string)
				return id
			},
			func(key, id string) publicAnswer {
				return c.call(http.MethodDelete, "/v1/instances/"+id, apiKey(key), nil)
			}},
	} {
		live := func() int {
			return c.count(`SELECT count(*) FROM `+kind.table+` WHERE workspace_id=$1 AND `+kind.live, c.workspaceID("first"))
		}
		n := 0
		create := func(key string) publicAnswer {
			n++
			return kind.create(key, n)
		}
		refused := func(when string) {
			t.Helper()
			over := create(first)
			if got, names := refusal(t, over), fmt.Sprintf("the workspace holds its limit of %d %s", limit, kind.name); got != "400 invalid_request_error" || !strings.Contains(string(over.body), names) || live() != limit {
				t.Fatalf("%s a workspace with %d %s is answered %s %s and then holds %d; want 400 invalid_request_error that says %q and %d held", when, limit, kind.name, got, over.body, live(), names, limit)
			}
		}
		var last string
		for held := live(); held < limit; held++ {
			made := create(first)
			if made.status >= 300 {
				t.Fatalf("with %d of %d %s held the next is answered %d %s; want it made", held, limit, kind.name, made.status, made.body)
			}
			if last = kind.id(made.json(t)); last == "" {
				t.Fatalf("the made one of the %s has no id: %s", kind.name, made.body)
			}
		}
		if last == "" {
			t.Fatalf("the workspace held its limit of %s before the test made one", kind.name)
		}
		refused("at its limit")
		if other := create(second); other.status >= 300 {
			t.Fatalf("with the first workspace at its limit of %s the second's is answered %d %s; want it made", kind.name, other.status, other.body)
		}
		if freed := kind.free(first, last); freed.status >= 300 {
			t.Fatalf("give up one of the %s: %d %s", kind.name, freed.status, freed.body)
		}
		if again := create(first); again.status >= 300 {
			t.Fatalf("after one of the %s went the next is answered %d %s; want it made", kind.name, again.status, again.body)
		}
		refused("back at its limit")
	}
}

func TestAnEntryWhoseDiskIsBelowItsFloorRefusesWhatGrowsWithoutStoringItAndStillInterruptsReadsArchivesAndDeletes(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t)
	c := v.c
	growth := c.expectsErrors(everyProcess, "disk.growth_stopped")
	session, spare := c.createSession(v.key, v.agent), c.createSession(v.key, v.agent)
	vault, _ := objectOf(t, "create a vault", c.call(http.MethodPost, "/v1/vaults", apiKey(v.key), map[string]any{"display_name": "kept"}), http.StatusOK)["id"].(string)
	v.provider.expect(providerExpectation{ID: "running", Contains: "a message that is running", Answer: providerAnswer{Kind: "reply",
		Events: []providerReplyEvent{{Type: "reasoning", Text: "a thought"}, {Type: "text", Text: "the first part"}, {Type: "text", Text: "the second part"}},
		Cut:    &providerCut{Kind: "stall", AfterChunks: 4}}})
	c.sendMessage(v.key, session, "a message that is running")
	shown := []string{"session.thread_created", "user.message a message that is running", "session.status_running", "span.model_request_start", "agent.thinking", "agent.message the first part"}
	c.awaitTranscript(v.key, session, 30*time.Second, shown...)

	const allOfIt = "4611686018427387904"
	full := *c
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	separateMetrics := listener.Addr().String()
	_ = listener.Close()
	separate := c.startSeparateEntry("TETRAL_DISK_WARN_FREE_BYTES="+allOfIt, "TETRAL_DISK_STOP_FREE_BYTES="+allOfIt, "TETRAL_ENTRY_METRICS_ADDR="+separateMetrics)
	growth.in(separate.name)
	full.entry = "http://" + separate.address
	growthStopped := func(metrics string) (string, bool) {
		answer, err := http.Get("http://" + metrics + "/metrics") //nolint:noctx
		if err != nil {
			return err.Error(), false
		}
		defer func() { _ = answer.Body.Close() }()
		text, err := io.ReadAll(answer.Body)
		if err != nil {
			return err.Error(), false
		}
		for _, line := range strings.Split(string(text), "\n") {
			if value, found := strings.CutPrefix(line, "tetral_disk_growth_stopped "); found {
				return value, true
			}
		}
		return fmt.Sprintf("%d with no tetral_disk_growth_stopped", answer.StatusCode), false
	}
	var atTheFloor string
	c.eventually("tetral_disk_growth_stopped of the entry whose disk is full", 10*time.Second, func() (bool, string) {
		var read bool
		atTheFloor, read = growthStopped(separateMetrics)
		return read, atTheFloor
	})
	if withRoom, _ := growthStopped(c.address(1)); atTheFloor != "1" || withRoom != "0" {
		t.Fatalf("tetral_disk_growth_stopped reads %s on the entry whose disk is full and %s on the entry with room; want 1 and 0", atTheFloor, withRoom)
	}
	stored := func() int {
		return c.count(`SELECT (SELECT count(*) FROM agents) + (SELECT count(*) FROM sessions) + (SELECT count(*) FROM vaults) + (SELECT count(*) FROM api_keys) + (SELECT count(*) FROM session_events) + (SELECT count(*) FROM session_runtime_inbox)`)
	}
	before := stored()
	message := map[string]any{"type": "user.message", "content": []any{map[string]any{"type": "text", "text": "a message the full disk refuses"}}}
	for what, sent := range map[string]publicAnswer{
		"a new agent":                        full.call(http.MethodPost, "/v1/agents", apiKey(v.key), map[string]any{"name": "refused", "model": anthropicModel}),
		"a new Session":                      full.call(http.MethodPost, "/v1/sessions", apiKey(v.key), map[string]any{"agent": v.agent, "vault_ids": []string{}}),
		"a new vault":                        full.call(http.MethodPost, "/v1/vaults", apiKey(v.key), map[string]any{"display_name": "refused"}),
		"a new key":                          full.call(http.MethodPost, "/v1/api_keys", apiKey(v.key), map[string]any{"name": "refused"}),
		"a message":                          full.call(http.MethodPost, "/v1/sessions/"+session+"/events", apiKey(v.key), map[string]any{"events": []any{message}}),
		"an interrupt sent beside a message": full.call(http.MethodPost, "/v1/sessions/"+session+"/events", apiKey(v.key), map[string]any{"events": []any{map[string]any{"type": "user.interrupt"}, message}}),
	} {
		if got := refusal(t, sent); got != "503 api_error" || sent.header.Get("Retry-After") != "60" {
			t.Errorf("%s sent to the entry whose disk is full is answered %s %s with Retry-After %q; want 503 api_error with Retry-After 60", what, got, sent.body, sent.header.Get("Retry-After"))
		}
	}
	if after := stored(); after != before {
		t.Fatalf("the refused requests changed what is stored from %d rows to %d", before, after)
	}
	if stopped := c.recordsOf(`"event":"disk.growth_stopped"`); strings.Count(stopped, "\n") != 1 || !strings.Contains(stopped, `"level":"ERROR"`) || !strings.Contains(stopped, `"error.code":"disk_growth_stopped"`) || !strings.Contains(stopped, `"disk.free_bytes":`) {
		t.Fatalf("the entry whose disk is full recorded its stop as%s\nwant one ERROR record disk.growth_stopped with the code disk_growth_stopped and the bytes that are free", stopped)
	}
	if read := full.call(http.MethodGet, "/v1/sessions/"+session, apiKey(v.key), nil); read.status != http.StatusOK || read.json(t)["status"] != "running" {
		t.Fatalf("a read through the entry whose disk is full answers %d %s; want the running Session", read.status, read.body)
	}
	if listed := full.call(http.MethodGet, "/v1/sessions/"+session+"/events?limit=100", apiKey(v.key), nil); listed.status != http.StatusOK {
		t.Fatalf("a list of events through the entry whose disk is full answers %d %s", listed.status, listed.body)
	}
	full.interrupt(v.key, session)
	v.provider.reached("running", "disconnected", 30*time.Second)
	c.awaitTranscript(v.key, session, 30*time.Second, append(shown, "user.interrupt", "span.model_request_end is_error=true", "session.status_idle end_turn")...)
	if archived := full.call(http.MethodPost, "/v1/sessions/"+spare+"/archive", apiKey(v.key), nil); archived.status != http.StatusOK {
		t.Fatalf("an archive through the entry whose disk is full answers %d %s; want 200", archived.status, archived.body)
	}
	if deleted := full.call(http.MethodDelete, "/v1/vaults/"+vault, apiKey(v.key), nil); deleted.status >= 300 {
		t.Fatalf("a delete through the entry whose disk is full answers %d %s; want it done", deleted.status, deleted.body)
	}

	v.provider.answers("after", "a message through the entry with room", "a reply through the entry with room")
	c.sendMessage(v.key, session, "a message through the entry with room")
	c.eventually("the entry with room serves the Session the other entry interrupted", 30*time.Second, func() (bool, string) {
		lines := transcript(c.sessionEvents(v.key, session))
		return strings.Contains(strings.Join(lines, "\n"), "agent.message a reply through the entry with room"), strings.Join(lines, "\n")
	})
}
