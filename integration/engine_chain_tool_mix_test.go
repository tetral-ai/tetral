package integration

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"image"
	"image/color"
	"image/png"
	"net/http"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/integration/enginetest"
	"github.com/tetral-ai/tetral/internal/storage"
)

func picture(t *testing.T, shade uint8) []byte {
	t.Helper()
	drawn := image.NewRGBA(image.Rect(0, 0, 8, 8))
	for x := range 8 {
		drawn.Set(x, x, color.RGBA{R: shade, G: uint8(x * 30), B: 40, A: 255})
	}
	var encoded bytes.Buffer
	if err := png.Encode(&encoded, drawn); err != nil {
		t.Fatal(err)
	}
	return encoded.Bytes()
}

type sentReport struct {
	body   []byte
	answer enginetest.Response
}

func (m *connectedMachine) sendsAgain(sent sentReport) {
	m.c.t.Helper()
	again, err := m.machine.CLI.Post(m.ctx, enginetest.RouteToolStatus, sent.body)
	if err != nil {
		m.c.t.Fatalf("the machine's report sent again: %v", err)
	}
	if again.Status != sent.answer.Status || !bytes.Equal(again.Body, sent.answer.Body) {
		m.c.t.Fatalf("the machine's report sent again was answered %d %s; want its first answer %d %s", again.Status, again.Body, sent.answer.Status, sent.answer.Body)
	}
}

func (c *engineChain) imagesOfTheSession(session string) string {
	c.t.Helper()
	var staged, stored int
	if err := c.admin.QueryRow(`SELECT (SELECT count(*) FROM session_attachment_uploads WHERE workspace_id = (SELECT workspace_id FROM sessions WHERE id = $1)),
		(SELECT count(*) FROM session_attachments WHERE session_id = $1)`, session).Scan(&staged, &stored); err != nil {
		c.t.Fatal(err)
	}
	return fmt.Sprintf("%d staged, %d stored", staged, stored)
}

func (c *engineChain) holdTheSessionsMutations(session string) (release func()) {
	c.t.Helper()
	var ws string
	if err := c.admin.QueryRow(`SELECT workspace_id FROM sessions WHERE id = $1`, session).Scan(&ws); err != nil {
		c.t.Fatal(err)
	}
	holder, err := c.admin.Begin()
	if err != nil {
		c.t.Fatal(err)
	}
	var once sync.Once
	release = func() { once.Do(func() { _ = holder.Rollback() }) }
	c.t.Cleanup(release)
	if err := storage.AcquireSessionRuntimeMutationLock(context.Background(), holder, ws, session); err != nil {
		c.t.Fatal(err)
	}
	return release
}

func (m *connectedMachine) views(instruction toolInstruction, image []byte, driveSync map[string]any) sentReport {
	m.c.t.Helper()
	result := map[string]any{"schema_version": 1, "tool": "view_image", "status": "success", "truncated": false, "error": nil,
		"result":  map[string]any{"mime": "image/png", "size_bytes": len(image), "data_base64": base64.StdEncoding.EncodeToString(image)},
		"metrics": map[string]any{"wall_time_ms": 20, "queued_ms": 1, "drive_wait_ms": 0, "run_ms": 12, "sync_ms": 0}}
	if driveSync != nil {
		result["drive_sync"] = driveSync
	}
	report := instruction.report(m.machine.ConnectionID, "terminal", 1, result)
	answers, err := m.machine.React(enginetest.CaseViewed, instruction.event, report)
	if err != nil {
		m.c.t.Fatalf("the machine's report of an image it viewed: %v", err)
	}
	if _, err := answers[0].Acknowledgement(); err != nil {
		m.c.t.Fatalf("the machine's report of an image it viewed = %d %s: %v", answers[0].Status, answers[0].Body, err)
	}
	return sentReport{body: report, answer: answers[0]}
}

type followedEvents struct {
	c      *engineChain
	closed chan struct{}
	mu     sync.Mutex
	of     map[string][]map[string]any
	order  []map[string]any
	after  int64
}

func (c *engineChain) follow(key, session string) *followedEvents {
	c.t.Helper()
	return c.followStream(key, "/v1/sessions/"+session+"/events/stream")
}

func (c *engineChain) followStream(key, target string) *followedEvents {
	c.t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, c.entry+target, nil)
	if err != nil {
		c.t.Fatal(err)
	}
	request.Header = apiKey(key)
	response, err := (&http.Client{Transport: c.developer.Transport(http.DefaultTransport)}).Do(request)
	if err != nil {
		c.t.Fatal(err)
	}
	if response.StatusCode != http.StatusOK {
		c.t.Fatalf("open the stream %s: %d", target, response.StatusCode)
	}
	followed := &followedEvents{c: c, closed: make(chan struct{}), of: map[string][]map[string]any{}}
	go func() {
		defer close(followed.closed)
		lines := bufio.NewScanner(response.Body)
		lines.Buffer(make([]byte, 1<<20), 16<<20)
		var kind string
		for lines.Scan() {
			if name, ok := strings.CutPrefix(lines.Text(), "event:"); ok {
				kind = strings.TrimSpace(name)
				continue
			}
			line, ok := strings.CutPrefix(lines.Text(), "data:")
			if !ok {
				continue
			}
			var event map[string]any
			if json.Unmarshal([]byte(strings.TrimSpace(line)), &event) != nil {
				continue
			}
			if kind == "" {
				kind, _ = event["type"].(string)
			}
			followed.mu.Lock()
			followed.of[kind] = append(followed.of[kind], event)
			followed.order = append(followed.order, event)
			followed.mu.Unlock()
			kind = ""
		}
	}()
	c.t.Cleanup(func() {
		cancel()
		_ = response.Body.Close()
		<-followed.closed
	})
	return followed
}

func (f *followedEvents) inOrder() []map[string]any {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]map[string]any(nil), f.order...)
}

func (f *followedEvents) seen(kind string) []map[string]any {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]map[string]any(nil), f.of[kind]...)
}

func (f *followedEvents) await(kind string, count int) []map[string]any {
	f.c.t.Helper()
	var events []map[string]any
	f.c.eventually(fmt.Sprintf("the stream gave %d events %s", count, kind), 30*time.Second, func() (bool, string) {
		f.mu.Lock()
		defer f.mu.Unlock()
		events = append([]map[string]any(nil), f.of[kind]...)
		return len(events) >= count, fmt.Sprint(len(events))
	})
	return events
}

func instructed(instruction toolInstruction) []any {
	return []any{instruction.payload["tool"], instruction.payload["input"], instruction.payload["sandbox_policy"]}
}

var (
	sandboxOfTheProject = map[string]any{"schema_version": float64(1),
		"filesystem": map[string]any{"rules": []any{map[string]any{"path": "/", "access": "read"}, map[string]any{"path": "/home/dev/project", "access": "read_write"}}},
		"network":    map[string]any{"mode": "disabled"}}
	sandboxThatIsOpen = map[string]any{"schema_version": float64(1),
		"filesystem": map[string]any{"rules": []any{map[string]any{"path": "/", "access": "read_write"}}},
		"network":    map[string]any{"mode": "direct"}}
)

func TestOneTurnOfACommandAnEditAndTwoImagesOnAPersistentAndAnEphemeralComputerGivesTheModelEachResultInItsPlace(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t)
	c := v.c
	laptop := c.connectMachine(v.key, "laptop")
	agent := c.createAgentWithTools(v.key, "with tools", "always_allow")
	stored := c.call(http.MethodPost, "/v1/drives", apiKey(v.key), map[string]any{})
	if stored.status != http.StatusCreated {
		t.Fatalf("create the drive: %d %s", stored.status, stored.body)
	}
	made := c.call(http.MethodPost, "/v1/sessions", apiKey(v.key), map[string]any{"agent": agent, "vault_ids": []any{},
		"drives": []any{map[string]any{"drive_id": stored.json(t)["id"], "access": "read_write"}},
		"computers": []any{
			map[string]any{"instance_id": laptop.instance, "working_directory": "/home/dev/project"},
			map[string]any{},
		}})
	if made.status != http.StatusOK {
		t.Fatalf("create the Session: %d %s", made.status, made.body)
	}
	session, _ := made.json(t)["id"].(string)
	held, _ := made.json(t)["computers"].([]any)
	onLaptop, _ := held[0].(map[string]any)["id"].(string)
	onSandbox, _ := held[1].(map[string]any)["id"].(string)
	stream := c.follow(v.key, session)

	calls := []providerReplyEvent{
		callOf("exec_command", map[string]any{"cmd": "gen", "computer_id": onLaptop}),
		callOf("edit", map[string]any{"path": "/home/dev/project/a.txt", "old_string": "a", "new_string": "b", "computer_id": onLaptop}),
		callOf("view_image", map[string]any{"path": "/home/dev/project/a.png", "computer_id": onLaptop}),
		callOf("view_image", map[string]any{"path": "/workspace/b.png", "computer_id": onSandbox}),
	}
	build := callOf("exec_command", map[string]any{"cmd": "make", "computer_id": onSandbox})
	v.provider.expect(providerExpectation{ID: "mixes", Contains: "mix it", Answer: providerAnswer{Kind: "reply", Events: calls}})
	v.provider.expect(providerExpectation{ID: "builds", Contains: "Original token count", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{build}}})
	v.provider.expect(providerExpectation{ID: "ends", Contains: "built", Answer: textReply("Done.")})
	c.sendMessage(v.key, session, "mix it")

	long := strings.Repeat("0123456789abcdef", 4000)
	theirs, mine := picture(t, 10), picture(t, 200)
	conflict := map[string]any{"committed": 1, "deleted": 0, "not_synced": []any{},
		"rejected": []any{map[string]any{"path": "/home/dev/project/plan.md", "change": "write", "reason": "conflict", "current_version_id": "version-of-the-other",
			"current_writer": map[string]any{"type": "session_actor", "session_id": "session-of-the-other", "computer_id": "computer-of-the-other"}}}}

	gen := laptop.nextTool(30 * time.Second)
	laptop.wasSentNoOtherTool()
	laptop.ends(gen, 0, long, "")
	edit := laptop.nextTool(30 * time.Second)
	laptop.wasSentNoOtherTool()
	laptop.edits(edit)
	view := laptop.nextTool(30 * time.Second)
	laptop.views(view, theirs, conflict)
	asked := c.awaitInstanceRequest(v.key)
	machine := c.claim(v.key, asked.id, "worker-1")
	sandbox := c.connectMachineAs("sandbox", machine.instance, machine.credential, machine.connectionKey)
	viewOnSandbox := sandbox.nextTool(30 * time.Second)
	sandbox.views(viewOnSandbox, mine, nil)
	second := v.provider.reached("builds", "finished", 30*time.Second).asked(t)
	made2 := sandbox.nextTool(30 * time.Second)
	sandbox.ends(made2, 0, "built\n", "")
	v.provider.reached("ends", "finished", 30*time.Second)
	c.awaitIdle(v.key, session, 1)

	sent := [][]any{instructed(gen), instructed(edit), instructed(view), instructed(viewOnSandbox), instructed(made2)}
	wantSent := [][]any{
		{"exec_command", map[string]any{"cmd": "gen", "cwd": "/home/dev/project", "on_wait_expiry": "detach"}, sandboxOfTheProject},
		{"edit", map[string]any{"path": "/home/dev/project/a.txt", "old_string": "a", "new_string": "b"}, sandboxOfTheProject},
		{"view_image", map[string]any{"path": "/home/dev/project/a.png"}, sandboxOfTheProject},
		{"view_image", map[string]any{"path": "/workspace/b.png"}, sandboxThatIsOpen},
		{"exec_command", map[string]any{"cmd": "make", "cwd": "/workspace", "on_wait_expiry": "detach"}, sandboxThatIsOpen},
	}
	if !reflect.DeepEqual(sent, wantSent) {
		t.Errorf("the machines were sent\n%v\nwant\n%v", sent, wantSent)
	}

	cut := "Wall time: N seconds\nProcess exited with code 0\nOriginal token count: 16000\nStdout:\n" + long[:20000] + "…6000 tokens truncated…" + long[len(long)-20000:]
	block := "Drive sync on computer " + onLaptop + ": saved 1 written and 0 deleted files to the drives\n" +
		"Not saved; each path again holds the drive's version, or no file where the drive has none:\n" +
		"/home/dev/project/plan.md: the drive changed first and holds version version-of-the-other by session session-of-the-other on computer computer-of-the-other; your change is lost. Read the file again and redo it if it still applies."
	want := []string{"user: mix it"}
	for _, call := range calls {
		want = append(want, "assistant: calls "+call.Name+" "+quoted(call.Arguments))
	}
	want = append(want,
		"user: result of exec_command "+quoted(cut),
		"user: result of edit "+quoted("Edited /home/dev/project/a.txt\nReplacements: 1\nBytes written: 5"),
		fmt.Sprintf("user: result of view_image image image/png sha256:%x + %s", sha256.Sum256(theirs), quoted(block)),
		fmt.Sprintf("user: result of view_image image image/png sha256:%x", sha256.Sum256(mine)),
	)
	if got := timeless(second.history); !reflect.DeepEqual(got, want) {
		t.Errorf("the second request asked the model with\n%.3000q\nwant\n%.3000q", got, want)
	}

	var listed []map[string]any
	for _, event := range c.sessionEvents(v.key, session) {
		if event["type"] == "agent.tool_result" {
			listed = append(listed, event)
		}
	}
	image := func(data []byte) map[string]any {
		return map[string]any{"type": "image", "source": map[string]any{"type": "base64", "media_type": "image/png", "data": base64.StdEncoding.EncodeToString(data)}}
	}
	var contents []any
	for _, event := range listed {
		contents = append(contents, event["content"])
	}
	if len(contents) != 5 || !reflect.DeepEqual(contents[2:4], []any{
		[]any{image(theirs), map[string]any{"type": "text", "text": block}},
		[]any{image(mine)},
	}) {
		t.Errorf("the listed results of the two images are %.1500v; want each image as a part, the first followed by its drive sync text", contents)
	}
	if streamed := stream.await("agent.tool_result", 5); !reflect.DeepEqual(streamed, listed) {
		t.Errorf("the stream gave the results %.1500v; want the listed ones, %.1500v", streamed, listed)
	}
	if got := c.sessionErrors(v.key, session); len(got) != 0 {
		t.Errorf("the Session shows the errors %q; want none", got)
	}
	laptop.wasSentNoOtherTool()
	sandbox.wasSentNoOtherTool()
}
