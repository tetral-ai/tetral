package integration

import (
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"
)

const runtimeServicePath = "/tetral.agent_runtime.v1.AgentRuntimeService/"

func (c *engineChain) runtimeCalls(name string) []string {
	c.t.Helper()
	var calls []string
	for _, record := range c.logRecords(name) {
		method, served := strings.CutPrefix(fmt.Sprint(record["grpc.method"]), runtimeServicePath)
		if record["event.kind"] == "grpc_request" && served {
			calls = append(calls, method+" "+fmt.Sprint(record["grpc.code"]))
		}
	}
	return calls
}

func (c *engineChain) awaitServed(name string, want []string) {
	c.t.Helper()
	c.eventually("the calls "+name+" served are in its log", 30*time.Second, func() (bool, string) {
		calls := c.runtimeCalls(name)
		return len(calls) >= len(want), strings.Join(calls, ",")
	})
	if calls := c.runtimeCalls(name); !reflect.DeepEqual(calls, want) {
		c.t.Fatalf("%s served %v; want %v", name, calls, want)
	}
}

func (c *engineChain) configSteps(name, session string) []string {
	c.t.Helper()
	var steps []string
	if _, err := os.Stat(filepath.Join(c.home, "logs", name+".log")); err != nil {
		return steps
	}
	for _, record := range c.logRecords(name) {
		if record["event.kind"] == "delivery_step" && record["session.id"] == session && record["delivery.kind"] == "runtime_config_update" {
			steps = append(steps, fmt.Sprint(record["runtime.input.id"], " ", record["finalization.disposition"]))
		}
	}
	return steps
}

type configStanding struct {
	sessionGeneration, bindingGeneration, afterAcceptOrder int64
	sent                                                   bool
}

func (c *engineChain) configStanding(session string) configStanding {
	c.t.Helper()
	var standing configStanding
	if err := c.admin.QueryRow(`SELECT session.config_generation, binding.config_generation, session.config_after_accept_order, binding.config_call_id IS NOT NULL
		FROM sessions session JOIN session_runtime_bindings binding ON binding.workspace_id=session.workspace_id AND binding.session_id=session.id
		WHERE session.id=$1`, session).Scan(&standing.sessionGeneration, &standing.bindingGeneration, &standing.afterAcceptOrder, &standing.sent); err != nil {
		c.t.Fatal(err)
	}
	return standing
}

type inboxRow struct {
	id, kind, status string
	acceptOrder      int64
	updatedAt        time.Time
}

func (c *engineChain) inbox(session string) []inboxRow {
	c.t.Helper()
	rows, err := c.admin.Query(`SELECT runtime_input_id, input_kind, status, accept_order, updated_at FROM session_runtime_inbox WHERE session_id=$1 ORDER BY accept_order`, session)
	if err != nil {
		c.t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	var inbox []inboxRow
	for rows.Next() {
		var row inboxRow
		if err := rows.Scan(&row.id, &row.kind, &row.status, &row.acceptOrder, &row.updatedAt); err != nil {
			c.t.Fatal(err)
		}
		inbox = append(inbox, row)
	}
	if err := rows.Err(); err != nil {
		c.t.Fatal(err)
	}
	return inbox
}

func TestEngineChainConfigurationUpdateQueuesInArrivalOrder(t *testing.T) {
	besideOtherTests(t)
	c := newEngineChain(t)
	c.init()
	provider := c.withModel()
	c.env = append(c.env, "TETRAL_LOG_LEVEL=debug")
	key := c.createWorkspace("first")
	c.start()
	session := c.createSession(key, c.createAgent(key, "agent"))
	sessionPath := "/v1/sessions/" + session
	done := func(what string, answer publicAnswer, want int) map[string]any {
		t.Helper()
		if answer.status != want {
			t.Fatalf("%s = %d %s; want %d", what, answer.status, answer.body, want)
		}
		if len(answer.body) == 0 {
			return nil
		}
		return answer.json(t)
	}
	created := done("create the drive", c.call(http.MethodPost, "/v1/drives", apiKey(key), map[string]any{}), http.StatusCreated)
	drive, _ := created["id"].(string)
	addDrive := func() {
		t.Helper()
		done("add the drive", c.call(http.MethodPost, sessionPath+"/drives", apiKey(key), map[string]any{"drive_id": drive, "access": "read_only"}), http.StatusCreated)
	}
	writeDrive := func() {
		t.Helper()
		done("let the Session write the drive", c.call(http.MethodPost, sessionPath+"/drives/"+drive, apiKey(key), map[string]any{"access": "read_write"}), http.StatusOK)
	}
	setTools := func(disabled string) {
		t.Helper()
		done("change the tools", c.call(http.MethodPost, sessionPath, apiKey(key), map[string]any{"agent": map[string]any{"tools": []any{
			map[string]any{"type": "tetral_agent_toolset", "configs": []any{map[string]any{"name": disabled, "enabled": false}}},
		}}}), http.StatusOK)
	}
	notices := 0
	var computer string
	var computers []string
	notify := func() {
		t.Helper()
		notices++
		if computer != "" {
			done("remove the computer", c.call(http.MethodDelete, sessionPath+"/computers/"+computer, apiKey(key), nil), http.StatusNoContent)
			computer = ""
			return
		}
		header := apiKey(key)
		header.Set("Idempotency-Key", fmt.Sprint("computer-", notices))
		added := done("add a computer", c.call(http.MethodPost, sessionPath+"/computers", header, map[string]any{"working_directory": "/srv"}), http.StatusCreated)
		computer, _ = added["id"].(string)
		computers = append(computers, computer)
	}

	addDrive()
	setTools("edit")
	var generation, afterAcceptOrder int64
	var bound, accepted int
	if err := c.admin.QueryRow(`SELECT config_generation, config_after_accept_order,
		(SELECT count(*) FROM session_runtime_bindings WHERE session_id=$1), (SELECT count(*) FROM session_runtime_inbox WHERE session_id=$1)
		FROM sessions WHERE id=$1`, session).Scan(&generation, &afterAcceptOrder, &bound, &accepted); err != nil {
		t.Fatal(err)
	}
	if generation != 3 || afterAcceptOrder != 0 || bound != 0 || accepted != 0 {
		t.Fatalf("after two changes of the unbound Session: generation %d, config_after_accept_order %d, %d bindings, %d inputs; want 3, 0, 0, 0", generation, afterAcceptOrder, bound, accepted)
	}
	provider.answers("first", "the first message", "a reply to the first message")
	c.sendMessage(key, session, "the first message")
	c.awaitDelivered(session, 1, "runtime-1")
	history := append([]string{"session.thread_created", "session.updated"}, answered("the first message", "a reply to the first message")...)
	c.awaitTranscript(key, session, 30*time.Second, history...)
	if got, want := c.configStanding(session), (configStanding{sessionGeneration: 3, bindingGeneration: 3}); got != want {
		t.Fatalf("after the first load: %+v; want %+v", got, want)
	}
	served := []string{"AcceptInput OK"}
	var stepped []string
	c.awaitServed("runtime-1", served)

	queue := func(name string, controller int, operations []func(), wantQueued []string) []inboxRow {
		t.Helper()
		c.loses(name)
		if err := syscall.Kill(controller, syscall.SIGKILL); err != nil {
			t.Fatal(err)
		}
		c.eventually("Agent Controller ended", 10*time.Second, func() (bool, string) { return !anyThreadRuns(controller), "" })
		before := c.inbox(session)
		for _, operation := range operations {
			operation()
		}
		inbox := c.inbox(session)[len(before):]
		var queued []string
		for _, row := range inbox {
			queued = append(queued, row.kind+" "+row.status)
		}
		if !reflect.DeepEqual(queued, wantQueued) {
			t.Fatalf("with no Agent Controller the stored inputs are %v; want %v", queued, wantQueued)
		}
		if calls := c.runtimeCalls("runtime-1"); !reflect.DeepEqual(calls, served) {
			t.Fatalf("with no Agent Controller the Runtime served %v; want no more than %v", calls, served)
		}
		return inbox
	}
	released := func(queued []inboxRow, wantStatuses, wantCalls []string, want configStanding) {
		t.Helper()
		served = append(served, wantCalls...)
		stepped = append(stepped, fmt.Sprintf("runtime_config_update:%s:%d accepted", session, want.sessionGeneration))
		delivered := func() []inboxRow {
			inbox := c.inbox(session)
			return inbox[len(inbox)-len(queued):]
		}
		c.eventually("the queued work delivered and its records written", time.Minute, func() (bool, string) {
			standing := 0
			for index, row := range delivered() {
				if slices.Contains(strings.Split(wantStatuses[index], " or "), row.status) {
					standing++
				}
			}
			calls, steps, config := c.runtimeCalls("runtime-1"), c.configSteps("agent-controller-10", session), c.configStanding(session)
			return standing == len(queued) && config == want && len(calls) >= len(served) && len(steps) >= len(stepped),
				fmt.Sprint(calls, steps, config, delivered())
		})
		if calls := c.runtimeCalls("runtime-1"); !reflect.DeepEqual(calls, served) {
			t.Fatalf("the Runtime served %v; want %v", calls, served)
		}
		if steps := c.configSteps("agent-controller-10", session); !reflect.DeepEqual(steps, stepped) {
			t.Fatalf("Agent Controller's configuration steps were %v; want %v", steps, stepped)
		}
		var earlier time.Time
		for index, row := range delivered() {
			if row.id != queued[index].id || !slices.Contains(strings.Split(wantStatuses[index], " or "), row.status) || (row.status == "accepted" && !row.updatedAt.After(earlier)) {
				t.Fatalf("the queued inputs ended as %+v; want %v, each accepted after the one stored before it", delivered(), wantStatuses)
			}
			if row.status == "accepted" {
				earlier = row.updatedAt
			}
		}
		if got := c.configStanding(session); got != want {
			t.Fatalf("after the delivery: %+v; want %+v", got, want)
		}
	}

	inbox := queue("agent-controller", c.pid("agent-controller"), []func(){
		notify, writeDrive, notify, func() { setTools("exec_command") },
	}, []string{"machine_message queued", "machine_message queued"})
	if got, want := c.configStanding(session), (configStanding{sessionGeneration: 5, bindingGeneration: 3, afterAcceptOrder: inbox[0].acceptOrder}); got != want {
		t.Fatalf("with two changes stored and none sent: %+v; want %+v", got, want)
	}
	controller := c.startController(10, 11)
	released(inbox, []string{"accepted", "accepted"},
		[]string{"AcceptNonStartingInput OK", "ApplyRuntimeConfig OK", "AcceptNonStartingInput OK"},
		configStanding{sessionGeneration: 5, bindingGeneration: 5})
	provider.holds("before", "a message before the change", "a reply to the message before the change")

	inbox = queue("agent-controller-10", controller, []func(){
		func() { c.sendMessage(key, session, "a message before the change") }, notify,
		func() { setTools("view_image") },
		func() { c.sendMessage(key, session, "a message after the change") },
	}, []string{"messages queued", "machine_message queued", "messages queued"})
	if got, want := c.configStanding(session), (configStanding{sessionGeneration: 6, bindingGeneration: 5, afterAcceptOrder: inbox[1].acceptOrder}); got != want {
		t.Fatalf("with one change stored between two messages: %+v; want %+v", got, want)
	}
	c.startController(10, 11)
	released(inbox, []string{"committed", "accepted or committed", "accepted or committed"},
		[]string{"AcceptInput OK", "AcceptNonStartingInput OK", "ApplyRuntimeConfig OK", "AcceptInput OK"},
		configStanding{sessionGeneration: 6, bindingGeneration: 6})
	history = append(history, "session.updated", "user.message a message before the change", "session.updated", "user.message a message after the change")
	history = append(history, answered("", "a reply to the message before the change")[1:]...)
	if held := provider.reached("before", "arrived", 30*time.Second).asked(t).history; !slices.Contains(held, "user: a message after the change") {
		provider.answers("after", "a message after the change", "a reply to the message after the change")
		history = append(history[:len(history)-1], answered("", "a reply to the message after the change")[2:]...)
	}
	provider.release("before")
	c.awaitTranscript(key, session, 30*time.Second, history...)
	provider.answers("last", "a last message", "a reply to the last message")
	c.sendMessage(key, session, "a last message")
	c.awaitTranscript(key, session, 30*time.Second, append(history, answered("a last message", "a reply to the last message")...)...)
	for _, row := range c.inbox(session) {
		if row.status != "committed" {
			t.Fatalf("after every turn the stored inputs are %+v; want each committed", c.inbox(session))
		}
	}
	arrivals := provider.arrivals()
	first, last := arrivals[0].asked(t), arrivals[len(arrivals)-1].asked(t)
	if !reflect.DeepEqual(last.system, first.system) {
		t.Fatalf("after the Session's drive, computers and tools changed the model was told %q; want the first turn's %q", last.system, first.system)
	}
	told := slices.DeleteFunc(slices.Clone(last.history), func(line string) bool { return strings.HasPrefix(line, "assistant: ") })
	addedLast := "user: Computer added: " + computers[1] + ": ephemeral sandbox, working directory /srv, networking unrestricted; commands run unsandboxed"
	place := slices.Index(told, addedLast)
	if place < 0 {
		t.Fatalf("the last turn asked the model with %q; want the computer added between the two messages told", last.history)
	}
	told = slices.Delete(told, place, place+1)
	if early := slices.Index(told, toldThatExecCommandIsRemoved); early >= 0 {
		if early > slices.Index(told, "user: a message before the change") {
			t.Fatalf("the last turn asked the model with %q; want the tools removed before the first of the two messages told before it", last.history)
		}
		told = slices.Delete(told, early, early+1)
	}
	removed, after := slices.Index(told, toldThatViewImageIsRemoved), slices.Index(told, "user: a message after the change")
	if removed < 0 || removed > after {
		t.Fatalf("the last turn asked the model with %q; want the tools removed between the two messages told before the message sent after them", last.history)
	}
	if told, want := slices.Delete(told, removed, removed+1), []string{
		"user: the first message",
		"user: Computer added: " + computers[0] + ": ephemeral sandbox, working directory /srv, networking unrestricted; commands run unsandboxed",
		"user: Computer removed: " + computers[0] + ". It is no longer available; do not use it.",
		"user: Your drives changed. Access changed: $TETRAL_DRIVES/" + drive + " is now read-write.",
		"user: a message before the change",
		"user: a message after the change",
		"user: a last message",
	}; !reflect.DeepEqual(told, want) {
		t.Fatalf("the last turn asked the model with %q; want, beside the computer added and the tools removed between the two messages, %q in this order, each once", last.history, want)
	}
}
