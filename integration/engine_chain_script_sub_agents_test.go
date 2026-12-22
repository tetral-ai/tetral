package integration

import (
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
	agentruntimev1 "github.com/tetral-ai/tetral/services/agent-runtime/gen/tetral/agent_runtime/v1"
)

func TestAScriptCallsEachToolAboutASubAgentAndReadsEachResultAsItsData(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	answers := v.holdTheAnswersOfSubAgents()
	session := c.createSession(v.key, c.createAgentAs(v.key, map[string]any{"name": "lead", "model": leadModel, "multiagent": subAgents("enabled")}))
	prompt, message := named("worker", "do the part of worker"), named("worker", "one more thing")
	opens := scriptAttempts + `await attempt("opened", () => tools.spawn_agent({task_name: "worker", prompt: "` + prompt + `", fork_turns: "none"}));
text(said.join("\n"));`
	writes := scriptAttempts + `await attempt("waited", () => tools.wait_agent({task_name: "worker"}));
await attempt("wrote", () => tools.send_message({task_name: "worker", message: "` + message + `"}));
text(said.join("\n"));`
	closes := scriptAttempts + `await attempt("listed", () => tools.list_agents({}));
await attempt("opened twice", () => tools.spawn_agent({task_name: "worker", prompt: "` + prompt + `"}));
await attempt("wrote to nobody", () => tools.send_message({task_name: "nobody", message: "hello"}));
await attempt("waited again", () => tools.wait_agent({task_name: "worker"}));
await attempt("closed", () => tools.close_agent({task_name: "worker"}));
await attempt("resumed", () => tools.resume_agent({task_name: "worker"}));
await attempt("interrupted", () => tools.interrupt_agent({task_name: "worker"}));
text(said.join("\n"));`
	v.provider.expect(providerExpectation{ID: "opens", Thread: "main", Contains: "start it", Answer: calls(scriptOf(opens))})
	v.provider.expect(providerExpectation{ID: "works", Thread: "worker", Answer: textReply("Worked.")})
	v.provider.expect(providerExpectation{ID: "writes", Thread: "main", Contains: "opened returned", Held: true, Answer: calls(scriptOf(writes))})
	v.provider.expect(providerExpectation{ID: "works again", Thread: "worker", Contains: "one more thing", Held: true, Answer: textReply("Worked again.")})
	v.provider.expect(providerExpectation{ID: "closes", Thread: "main", Contains: "wrote returned", Held: true, Answer: calls(scriptOf(closes))})
	v.provider.expect(providerExpectation{ID: "ends", Thread: "main", Contains: "closed returned", Held: true, Answer: textReply("Done.")})
	v.provider.expect(providerExpectation{ID: "notes", Thread: "main", Contains: "Done.", Answer: textReply("Noted.")})
	c.sendMessage(v.key, session, "start it")
	v.provider.reached("writes", "arrived", 60*time.Second)
	c.awaitStoredChildren(session, "worker idle")
	v.provider.release("writes")
	v.provider.reached("closes", "arrived", 60*time.Second)
	v.provider.reached("works again", "arrived", 60*time.Second)
	v.provider.release("closes")
	c.eventually("the third script waits for the child that is at work", 30*time.Second, func() (bool, string) {
		waits := 0
		for _, line := range transcript(c.sessionEvents(v.key, session)) {
			if line == "agent.tool_use wait_agent allow" {
				waits++
			}
		}
		return waits == 2, fmt.Sprintf("%d waits are declared", waits)
	})
	v.provider.release("works again")
	v.provider.reached("ends", "arrived", 60*time.Second)
	answers.release()
	c.awaitMailsTakenByTheMainThread(session, 2)
	v.provider.release("ends")
	noted := v.provider.reached("notes", "finished", 60*time.Second).asked(t)
	c.awaitRest(v.key, session)

	worker := c.childrenByName(v.key, session, "worker")["worker"]
	about := func(status string) string {
		return `"session_thread_id":"` + worker + `","status":"` + status + `","task_name":"worker"`
	}
	mail := func(payload string) string {
		return "Message Type: FINAL_ANSWER\nTask name: main\nSender: worker\nPayload:\n" + payload
	}
	waited := func(payload string) string {
		return `{"final_message":` + quoted(mail(payload)) + `,` + about("idle") + `,"timed_out":false}`
	}
	heading := "Script completed\nWall time N seconds\nOutput:\n"
	saidOpening := "opened returned {" + about("delivered") + "}"
	saidWriting := "waited returned " + waited("Worked.") + "\nwrote returned {" + about("delivered") + "}"
	saidClosing := strings.Join([]string{
		`listed returned {"agents":[{"agent":"worker",` + about("running") + `}]}`,
		"opened twice threw Sub-agent task_name worker already exists under this parent thread.",
		"wrote to nobody threw No sub-agent named nobody.",
		"waited again returned " + waited("Worked again."),
		"closed returned {" + about("closed_for_runtime") + "}",
		"resumed returned {" + about("idle") + "}",
		`interrupted returned {"interrupted":true,"session_thread_id":"` + worker + `","task_name":"worker"}`,
	}, "\n")
	if got, want := withoutScriptTimes(noted.history), []string{
		"user: start it",
		callLine("execute", map[string]any{"code": opens}),
		resultLine("execute", heading, saidOpening),
		callLine("execute", map[string]any{"code": writes}),
		resultLine("execute", heading, saidWriting),
		callLine("execute", map[string]any{"code": closes}),
		resultLine("execute", heading, saidClosing),
		"assistant: Done.",
		"user: " + mail("Worked."),
		"user: " + mail("Worked again."),
	}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the model reads\n%s\nwant what each script wrote and nothing a call returned\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	told := func(status string, more ...string) string {
		return "agent.tool_result ok " + strings.Join(append([]string{"task_name: worker", "session_thread_id: " + worker, "status: " + status}, more...), "\n")
	}
	var made []string
	for _, line := range withoutScriptTimes(timeless(transcript(c.sessionEvents(v.key, session)))) {
		if strings.HasPrefix(line, "agent.tool_") {
			made = append(made, line)
		}
	}
	if want := []string{
		"agent.tool_use execute allow",
		"agent.tool_use spawn_agent allow",
		told("delivered"),
		"agent.tool_result ok " + heading + "|" + saidOpening,
		"agent.tool_use execute allow",
		"agent.tool_use wait_agent allow",
		told("idle", "timed_out: false", "final_message:", mail("Worked.")),
		"agent.tool_use send_message allow",
		told("delivered"),
		"agent.tool_result ok " + heading + "|" + saidWriting,
		"agent.tool_use execute allow",
		"agent.tool_use list_agents allow",
		"agent.tool_result ok {\n  \"agents\": [\n    {\n      \"task_name\": \"worker\",\n      \"session_thread_id\": \"" + worker + "\",\n      \"status\": \"running\",\n      \"agent\": \"worker\"\n    }\n  ]\n}",
		"agent.tool_use spawn_agent allow",
		"agent.tool_result error Sub-agent task_name worker already exists under this parent thread.",
		"agent.tool_use send_message allow",
		"agent.tool_result error No sub-agent named nobody.",
		"agent.tool_use wait_agent allow",
		told("idle", "timed_out: false", "final_message:", mail("Worked again.")),
		"agent.tool_use close_agent allow",
		told("closed_for_runtime"),
		"agent.tool_use resume_agent allow",
		told("idle"),
		"agent.tool_use interrupt_agent allow",
		"agent.tool_result ok task_name: worker\nsession_thread_id: " + worker + "\ninterrupted: true",
		"agent.tool_result ok " + heading + "|" + saidClosing,
	}; !reflect.DeepEqual(made, want) {
		t.Fatalf("the Session shows the calls\n%s\nwant each call of the scripts with the result a direct call shows\n%s", strings.Join(made, "\n"), strings.Join(want, "\n"))
	}
}

func TestAChildAScriptOpensStartsWithTheTurnsBeforeTheScriptsCallAndAScriptOfAChildCanOpenNone(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t)
	c := v.c
	session := c.createSession(v.key, c.createAgentAs(v.key, map[string]any{"name": "lead", "model": leadModel, "multiagent": subAgents("enabled")}))
	prompt := named("copy", "do the part of copy")
	opens := scriptAttempts + `await attempt("opened", () => tools.spawn_agent({task_name: "copy", prompt: "` + prompt + `", fork_turns: "all"}));
text(said.join("\n"));`
	deeper := scriptAttempts + `await attempt("opened", () => tools.spawn_agent({task_name: "deeper", prompt: "go on"}));
await attempt("listed", () => tools.list_agents({}));
text(said.join("\n"));`
	v.provider.expect(providerExpectation{ID: "runs", Thread: "main", Contains: "copy yourself", Answer: calls(scriptOf(opens))})
	v.provider.expect(providerExpectation{ID: "ends", Thread: "main", Contains: "opened returned", Answer: textReply("Opened.")})
	v.provider.expect(providerExpectation{ID: "tries", Thread: "copy", Held: true, Answer: calls(scriptOf(deeper))})
	v.provider.expect(providerExpectation{ID: "copies", Thread: "copy", Contains: "opened threw", Answer: textReply("Copied.")})
	v.provider.expect(providerExpectation{ID: "notes", Thread: "main", Contains: "Copied.", Answer: textReply("Noted.")})
	c.sendMessage(v.key, session, "copy yourself")
	v.provider.reached("ends", "finished", 60*time.Second)
	first := v.provider.reached("tries", "arrived", 60*time.Second).asked(t)
	v.provider.release("tries")
	copied := v.provider.reached("copies", "finished", 60*time.Second).asked(t)
	v.provider.reached("notes", "finished", 60*time.Second)
	c.awaitRest(v.key, session)

	begins := []string{"user: copy yourself", "user: " + prompt}
	if !reflect.DeepEqual(first.history, begins) {
		t.Fatalf("the child that the script opened is first asked with\n%s\nwant the turns before the reply that ran the script, then its prompt\n%s", strings.Join(first.history, "\n"), strings.Join(begins, "\n"))
	}
	if !reflect.DeepEqual(first.tools, machineTools) {
		t.Fatalf("the child is offered the tools %q; want %q, none about children", first.tools, machineTools)
	}
	depth := "Agent depth limit reached. Solve the task yourself."
	if got, want := withoutScriptTimes(copied.history), append(begins,
		callLine("execute", map[string]any{"code": deeper}),
		resultLine("execute", "Script completed\nWall time N seconds\nOutput:\n", "opened threw "+depth+"\nlisted threw "+depth),
	); !reflect.DeepEqual(got, want) {
		t.Fatalf("the child reads\n%s\nwant each call about children that its script made thrown at the depth limit\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	if children := c.childrenByName(v.key, session, "copy"); children["copy"] == "" {
		t.Fatalf("the Session has the children %v; want the copy alone", children)
	}
}

func TestAScriptThatWaitsForTheChildItJustOpenedReadsTheChildsFirstAnswerAndNotAnIdleChild(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversationWithPlacesFor(t, 6)
	c := v.c
	c.expectsErrors(v.runtime.name, "tool.dispatch_fault")
	toTheRuntime := v.reachTheRuntimeThroughARelay()
	toTheRuntime.rewrite("AcceptAgentMail", func(request []byte) []byte {
		var mail agentruntimev1.AcceptAgentMailRequest
		if proto.Unmarshal(request, &mail) != nil || !strings.Contains(mail.GetContent(), named("refused", "")) {
			return request
		}
		mail.Content = ""
		rewritten, err := proto.Marshal(&mail)
		if err != nil {
			t.Error(err)
			return request
		}
		return rewritten
	})
	session := c.createSession(v.key, c.createAgentAs(v.key, map[string]any{"name": "lead", "model": leadModel, "multiagent": subAgents("enabled")}))
	main := c.mainThread(session)
	starting := v.controller.holdEvery("WriteEvent", func(request []byte) bool {
		var write agentcontrollerv1.WriteEventRequest
		return proto.Unmarshal(request, &write) == nil && write.GetScope().GetSessionThreadId() != main && len(write.GetRunInputIds()) > 0
	})
	answers := toTheRuntime.holdEvery("AcceptAgentMail", answersOf())
	prompt := named("worker", "do the part of worker")
	opens := scriptAttempts + `await attempt("opened", () => tools.spawn_agent({task_name: "worker", prompt: "` + prompt + `", fork_turns: "none"}));
await attempt("waited", () => tools.wait_agent({task_name: "worker", timeout_ms: 60000}));
text(said.join("\n"));`
	v.provider.expect(providerExpectation{ID: "opens", Thread: "main", Contains: "start it", Answer: calls(scriptOf(opens))})
	v.provider.expect(providerExpectation{ID: "works", Thread: "worker", Answer: textReply("Worked.")})
	v.provider.expect(providerExpectation{ID: "ends", Thread: "main", Contains: "waited returned", Answer: textReply("Done.")})
	v.provider.expect(providerExpectation{ID: "notes", Thread: "main", Contains: "Done.", Answer: textReply("Noted.")})
	c.sendMessage(v.key, session, "start it")
	starting.await(30 * time.Second)
	c.eventually("the wait of the script is answered that the child it opened is idle and owes its first turn", 30*time.Second, func() (bool, string) {
		var seen []string
		for _, call := range v.controller.callsOf("ListChildThreads") {
			for _, answer := range call.answers {
				var listed agentcontrollerv1.ListChildThreadsResponse
				if proto.Unmarshal(answer, &listed) != nil {
					continue
				}
				for _, child := range listed.GetCompleted().GetChildren() {
					if child.GetTaskName() == "worker" && child.GetStatus() == "idle" && child.GetOwesATurn() {
						return true, ""
					}
					seen = append(seen, fmt.Sprintf("%s %s owes=%t", child.GetTaskName(), child.GetStatus(), child.GetOwesATurn()))
				}
			}
		}
		return false, strings.Join(seen, "; ")
	})
	starting.release()
	ended := v.provider.reached("ends", "arrived", 60*time.Second).asked(t)
	answers.release()
	v.provider.reached("notes", "finished", 60*time.Second)
	c.awaitRest(v.key, session)

	worker := c.childrenByName(v.key, session, "worker")["worker"]
	about := func(status string) string {
		return `"session_thread_id":"` + worker + `","status":"` + status + `","task_name":"worker"`
	}
	mail := "Message Type: FINAL_ANSWER\nTask name: main\nSender: worker\nPayload:\nWorked."
	said := "opened returned {" + about("delivered") + "}\nwaited returned " + `{"final_message":` + quoted(mail) + `,` + about("idle") + `,"timed_out":false}`
	if got, want := withoutScriptTimes(ended.history), []string{
		"user: start it",
		callLine("execute", map[string]any{"code": opens}),
		resultLine("execute", "Script completed\nWall time N seconds\nOutput:\n", said),
	}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the model reads\n%s\nwant the wait to end with the child's first answer\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}

	opening := named("big", "do the part of big ")
	big := opening + strings.Repeat("x", 2097152-len(opening))
	more := scriptAttempts + `const opening = "` + opening + `";
await attempt("opened big", () => tools.spawn_agent({task_name: "big", prompt: opening + "x".repeat(2097152 - opening.length), fork_turns: "none"}));
await attempt("waited big", () => tools.wait_agent({task_name: "big", timeout_ms: 60000}));
await attempt("opened heavy", () => tools.spawn_agent({task_name: "heavy", prompt: "\x01".repeat(699000), fork_turns: "none"}));
await attempt("opened refused", () => tools.spawn_agent({task_name: "refused", prompt: "` + named("refused", "do the part of refused") + `", fork_turns: "none"}));
await attempt("waited refused", () => tools.wait_agent({task_name: "refused", timeout_ms: 60000}));
text(said.join("\n"));`
	v.provider.expect(providerExpectation{ID: "opens more", Thread: "main", Contains: "open more", Answer: calls(scriptOf(more))})
	v.provider.expect(providerExpectation{ID: "works big", Thread: "big", Answer: textReply("Worked big.")})
	v.provider.expect(providerExpectation{ID: "ends more", Thread: "main", Contains: "waited refused", Held: true, Answer: textReply("Done more.")})
	v.provider.expect(providerExpectation{ID: "notes more", Thread: "main", Contains: "Done more.", Answer: textReply("Noted more.")})
	answers = toTheRuntime.holdEvery("AcceptAgentMail", answersOf("big"))
	refusalIsStored, anyTime := make(chan struct{}), make(chan struct{})
	close(anyTime)
	v.controller.passesWhenOpened("ListChildThreads", func([]byte) <-chan struct{} {
		for _, opened := range v.controller.callsOf("CreateSubagentThread") {
			var child agentcontrollerv1.CreateSubagentThreadRequest
			if proto.Unmarshal(opened.request, &child) == nil && child.GetTaskName() == "refused" {
				return refusalIsStored
			}
		}
		return anyTime
	})
	c.sendMessage(v.key, session, "open more")
	bigAsked := v.provider.reached("works big", "finished", 60*time.Second).asked(t)
	c.eventually("the mail that the Runtime refused is stored as undeliverable", 60*time.Second, func() (bool, string) {
		inbox := fmt.Sprint(statuses(c.inbox(session)))
		return strings.Contains(inbox, "agent_mail dead_lettered"), inbox
	})
	close(refusalIsStored)
	endedMore := v.provider.reached("ends more", "arrived", 150*time.Second).asked(t)
	answers.release()
	c.awaitMailsTakenByTheMainThread(session, 3)
	v.provider.release("ends more")
	v.provider.reached("notes more", "finished", 60*time.Second)
	c.awaitRest(v.key, session)

	if got, want := withLongRunsCounted(bigAsked.history), withLongRunsCounted([]string{"user: " + big}); !reflect.DeepEqual(got, want) {
		t.Fatalf("the child opened with a prompt of 2097152 bytes is asked with\n%q\nwant\n%q", got, want)
	}
	opened := c.childrenByName(v.key, session, "worker", "big", "refused")
	aboutChild := func(name, status string) string {
		return `"session_thread_id":"` + opened[name] + `","status":"` + status + `","task_name":"` + name + `"`
	}
	bigMail := "Message Type: FINAL_ANSWER\nTask name: main\nSender: big\nPayload:\nWorked big."
	refusedMail := "Message Type: FINAL_ANSWER\nTask name: main\nSender: refused\nPayload:\nAgent errored: internal error\n\nThis agent's turn failed. If you still need this agent, use the available collaboration tools to give it another task."
	saidMore := strings.Join([]string{
		"opened big returned {" + aboutChild("big", "delivered") + "}",
		"waited big returned " + `{"final_message":` + quoted(bigMail) + `,` + aboutChild("big", "idle") + `,"timed_out":false}`,
		"opened heavy threw The tool call was not executed.",
		"opened refused returned {" + aboutChild("refused", "delivered") + "}",
		"waited refused returned " + `{"final_message":` + quoted(refusedMail) + `,` + aboutChild("refused", "failed") + `,"timed_out":false}`,
	}, "\n")
	if got := withoutScriptTimes(endedMore.history); len(got) == 0 || got[len(got)-1] != resultLine("execute", "Script completed\nWall time N seconds\nOutput:\n", saidMore) {
		t.Fatalf("the model reads\n%s\nwant the end of the script that opened the big, the heavy and the refused child\n%s", strings.Join(got, "\n"), saidMore)
	}
	var heavy string
	for _, rpc := range v.controller.callsOf("CreateSubagentThread") {
		var q agentcontrollerv1.CreateSubagentThreadRequest
		if proto.Unmarshal(rpc.request, &q) == nil && q.GetTaskName() == "heavy" {
			heavy = q.GetSourceToolUseEventId()
		}
	}
	var faults []any
	for _, record := range c.logRecords(v.runtime.name) {
		if record["event"] == "tool.dispatch_fault" {
			faults = append(faults, record["tool.use.event.id"])
		}
	}
	if heavy == "" || !reflect.DeepEqual(faults, []any{heavy}) {
		t.Fatalf("dispatch faults name calls %v; want only the rejected spawn %q", faults, heavy)
	}
	if state := c.inputsOfTheThread(session, opened["refused"]); state != "agent_mail dead_lettered" {
		t.Fatalf("the mail the Runtime refused before its child's turn is stored as %q; want it dead-lettered", state)
	}

	const leftOut = "\n\n[The rest of this message was left out: it was too long to deliver.]"
	header := func(sender string) string {
		return "Message Type: FINAL_ANSWER\nTask name: main\nSender: " + sender + "\nPayload:\n"
	}
	whole := func(name string, letter int) string {
		return strings.Repeat("x", letter-len(header(name))-3) + "END"
	}
	for _, long := range []struct {
		name, answer, mail string
		summedUpFirst      bool
		askedByTheModel    bool
	}{
		{name: "newlines", answer: "a" + strings.Repeat("\n", 2097000) + "b", mail: header("newlines") + "a" + strings.Repeat("\n", 2096622) + leftOut, summedUpFirst: true},
		{name: "wide", answer: strings.Repeat("x", 2097152), mail: header("wide") + strings.Repeat("x", 2097152-len(header("wide"))-len(leftOut)) + leftOut},
		{name: "whole", answer: whole("whole", 523265), mail: header("whole") + whole("whole", 523265)},
		{name: "asked", answer: whole("asked", 523265), mail: header("asked") + whole("asked", 523265), askedByTheModel: true},
		{name: "over", answer: whole("over", 700000), mail: header("over") + whole("over", 700000), askedByTheModel: true},
	} {
		lead := c.createSession(v.key, c.createAgentAs(v.key, map[string]any{"name": "lead of " + long.name, "model": modelOf(vectorModel, 1_050_000), "multiagent": subAgents("enabled")}))
		waits := `await tools.spawn_agent({task_name: "` + long.name + `", prompt: "[[thread ` + long.name + `]] do the long part", fork_turns: "none"});
const ended = await tools.wait_agent({task_name: "` + long.name + `", timeout_ms: 120000});
text(["` + long.name + ` ended", ended.status, ended.final_message.length, JSON.stringify(ended.final_message.slice(-12))].join(" "));`
		if long.askedByTheModel {
			v.provider.expect(providerExpectation{ID: "opens " + long.name, Thread: "main", Contains: "open the long one of " + long.name,
				Answer: calls(callOf("spawn_agent", map[string]any{"task_name": long.name, "prompt": "[[thread " + long.name + "]] do the long part", "fork_turns": "none"}))})
			v.provider.expect(providerExpectation{ID: "waits for " + long.name, Thread: "main", Contains: "do the long part",
				Answer: calls(callOf("wait_agent", map[string]any{"task_name": long.name, "timeout_ms": 120000}))})
		} else {
			v.provider.expect(providerExpectation{ID: "opens " + long.name, Thread: "main", Contains: "open the long one of " + long.name, Answer: calls(scriptOf(waits))})
		}
		v.provider.expect(providerExpectation{ID: "answers " + long.name, Thread: long.name, Answer: textReply(long.answer)})
		ending := "do the long part"
		if long.askedByTheModel {
			ending = "timed_out"
		}
		v.provider.expect(providerExpectation{ID: "ends " + long.name, Thread: "main", Contains: ending, Answer: textReply("Done " + long.name + ".")})
		if long.summedUpFirst {
			v.provider.expect(providerExpectation{ID: "sums up " + long.name, Thread: "main", Contains: firstSummaryPrompt, Answer: textReply("## Objective\nOpen the long one of " + long.name + ".")})
		}
		v.provider.expect(providerExpectation{ID: "notes " + long.name, Contains: "Sender: " + long.name, Answer: textReply("Noted " + long.name + ".")})
		answers = toTheRuntime.holdEvery("AcceptAgentMail", answersOf())
		c.sendMessage(v.key, lead, "open the long one of "+long.name)
		ended := v.provider.reached("ends "+long.name, "arrived", 120*time.Second)
		answers.release()
		noted := v.provider.reached("notes "+long.name, "finished", 120*time.Second)
		c.awaitRest(v.key, lead)

		child := c.childrenByName(v.key, lead, long.name)[long.name]
		if long.askedByTheModel {
			returned := "task_name: " + long.name + "\nsession_thread_id: " + child + "\nstatus: idle\ntimed_out: false\nfinal_message:\n" + long.mail
			var asked struct {
				Input []struct {
					Type   string `json:"type"`
					Output any    `json:"output"`
				} `json:"input"`
			}
			if err := json.Unmarshal([]byte(ended.Body), &asked); err != nil || len(asked.Input) == 0 || asked.Input[len(asked.Input)-1].Type != "function_call_output" {
				t.Fatalf("the request after the model waited for the child %s does not end with the result of a call: %v", long.name, err)
			}
			read, _ := asked.Input[len(asked.Input)-1].Output.(string)
			if len(returned) > 512*1024 {
				if len(read) > 512*1024 {
					t.Fatalf("the model that waited for the child %s reads %d bytes; a stored result holds at most %d", long.name, len(read), 512*1024)
				}
				if _, _, _, cut := theCutKeepsWhatFits(t, "the model that waited for the child "+long.name, read, returned, 512*1024, len(returned)); !cut {
					t.FailNow()
				}
			} else if got, want := withLongRunsCounted([]string{quoted(read)}), withLongRunsCounted([]string{quoted(returned)}); !reflect.DeepEqual(got, want) {
				t.Fatalf("the model that waited for the child %s reads\n%q\nwant its mail whole, since a stored result holds it\n%q", long.name, got, want)
			}
		} else if said := `"text":` + quoted(fmt.Sprintf("%s ended idle %d %s", long.name, len(long.mail), quoted(long.mail[len(long.mail)-12:]))); !strings.Contains(ended.Body, said) {
			t.Fatalf("the request after the script that waited for the child %s holds no %s; want the script to read the child's mail whole", long.name, said)
		}
		var mail string
		if at := strings.LastIndex(noted.Body, `"Message Type: FINAL_ANSWER`); at != -1 {
			if err := json.NewDecoder(strings.NewReader(noted.Body[at:])).Decode(&mail); err != nil {
				t.Fatalf("the mail of the child %s in its parent's request is no JSON text: %v", long.name, err)
			}
		}
		if got, want := withLongRunsCounted([]string{mail}), withLongRunsCounted([]string{long.mail}); !reflect.DeepEqual(got, want) {
			t.Fatalf("the parent reads the answer of its child %s as\n%q\nwant it cut to what one delivery holds and marked\n%q", long.name, got, want)
		}
		if rows := strings.SplitN(c.rowsOfTheThread(lead, child), " ", 2)[0]; rows != "idle" {
			t.Fatalf("the child %s whose answer was too long to deliver whole is stored %s; want idle", long.name, rows)
		}
		if state := c.inputsOfTheThread(lead, c.mainThread(lead)); state != "messages committed, agent_mail committed" {
			t.Fatalf("the inputs of the parent of %s are stored as %q; want its message and its child's mail committed", long.name, state)
		}
	}
}

func (c *engineChain) inputsOfTheThread(session, thread string) string {
	c.t.Helper()
	var state string
	if err := c.admin.QueryRow(`SELECT COALESCE(string_agg(input_kind || ' ' || status, ', ' ORDER BY created_at, runtime_input_id), '') FROM session_runtime_inbox WHERE session_id = $1 AND session_thread_id = $2`,
		session, thread).Scan(&state); err != nil {
		c.t.Fatal(err)
	}
	return state
}
