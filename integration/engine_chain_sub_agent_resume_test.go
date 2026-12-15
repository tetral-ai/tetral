package integration

import (
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	agentruntimev1 "github.com/tetral-ai/tetral/services/agent-runtime/gen/tetral/agent_runtime/v1"
)

func TestAnApprovalGivenBeforeItsOpenChildIsResumedIsTakenByARuntimeThatLoadsTheChildAfterTheResumeAndItsCommandRunsOnce(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	toRuntime := v.reachTheRuntimeThroughARelay()
	laptop := c.connectMachine(v.key, "laptop")
	session, computers := c.createSessionOn(v.key, c.createAgentAs(v.key, withToolsAndSubAgents("lead", "always_ask")), onTheLaptop(laptop))
	main := func(id, contains string, held bool, answer providerAnswer) {
		v.provider.expect(providerExpectation{ID: id, Thread: "main", Contains: contains, Held: held, Answer: answer})
	}
	main("opens", "start it", false, calls(spawn("worker", map[string]any{"fork_turns": "none"})))
	main("resumes", "do the part of worker", true, calls(about("resume_agent", "worker")))
	v.provider.expect(providerExpectation{ID: "asks", Thread: "worker", Answer: calls(callOf("exec_command", map[string]any{"cmd": "make", "computer_id": computers[0]}))})
	c.sendMessage(v.key, session, "start it")
	v.provider.reached("resumes", "arrived", 60*time.Second)
	c.awaitStoredChildren(session, "worker idle")
	worker := c.childrenByName(v.key, session, "worker")["worker"]
	var asked string
	c.eventually("the child's command waits for an answer", 30*time.Second, func() (bool, string) {
		lines := transcript(c.threadEvents(v.key, session, worker))
		for _, event := range c.threadEvents(v.key, session, worker) {
			if event["type"] == "agent.tool_use" {
				asked = fmt.Sprint(event["id"])
			}
		}
		return asked != "" && strings.HasPrefix(lines[len(lines)-1], "session.thread_status_idle"), strings.Join(lines, ", ")
	})

	approval := toRuntime.hold("ResolveToolConfirmation", beforeTheCall, func([]byte) bool { return true })
	c.allow(v.key, session, asked)
	approval.await(30 * time.Second)
	main("resumed", "resume_agent", false, textReply("Resumed."))
	v.provider.release("resumes")
	resumed := v.provider.reached("resumed", "finished", 60*time.Second).asked(t)
	if got, want := resultsOf(resumed.history, "resume_agent"), []string{"task_name: worker\nsession_thread_id: " + worker + "\nstatus: idle"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the resume of the open child ended with %q; want %q", got, want)
	}
	c.eventually("the main thread is stored idle after its turn", 30*time.Second, func() (bool, string) {
		rows := c.rowsOfTheThread(session, c.mainThread(session))
		return strings.HasPrefix(rows, "idle no run "), rows
	})
	var inOrder string
	if err := c.admin.QueryRow(`SELECT string_agg(input_kind || ' ' || status, ', ' ORDER BY accept_order) FROM session_runtime_inbox
		WHERE session_id = $1 AND session_thread_id = $2 AND input_kind IN ('tool_confirmation', 'resume_control')`, session, worker).Scan(&inOrder); err != nil {
		t.Fatal(err)
	}
	if want := "tool_confirmation delivering, resume_control committed"; inOrder != want {
		t.Fatalf("the child holds the rows %q; the test needs the approval in delivery before the committed resume, %q", inOrder, want)
	}
	loadsOfTheChild := func() int {
		loads := 0
		for _, call := range v.controller.callsOf("LoadContext") {
			if ofTheThread(worker, func([]byte) bool { return true })(call.request) {
				loads++
			}
		}
		return loads
	}
	loadedBefore := loadsOfTheChild()

	v.killRuntime()
	approval.lose()
	v.provider.expect(providerExpectation{ID: "ends", Thread: "worker", Contains: "made", Answer: textReply("Made.")})
	main("hears", "Made.", false, textReply("Heard."))
	v.startRuntime()
	var answers []string
	c.eventually("the Runtime that started after the resume has answered the approval", 60*time.Second, func() (bool, string) {
		answers = nil
		for _, call := range toRuntime.callsOf("ResolveToolConfirmation") {
			if len(call.answers) != 1 {
				continue
			}
			var answer agentruntimev1.ResolveToolConfirmationResponse
			if err := proto.Unmarshal(call.answers[0], &answer); err != nil {
				t.Fatal(err)
			}
			switch {
			case answer.GetAccepted() != nil:
				answers = append(answers, "accepted")
			case answer.GetRejected() != nil:
				answers = append(answers, "rejected "+answer.GetRejected().GetReason().String())
			default:
				answers = append(answers, fmt.Sprintf("%T", answer.GetOutcome()))
			}
		}
		return len(answers) > 0, fmt.Sprintf("%d calls are out", len(toRuntime.callsOf("ResolveToolConfirmation")))
	})
	if want := []string{"accepted"}; !reflect.DeepEqual(answers[:1], want) || loadsOfTheChild() <= loadedBefore {
		t.Fatalf("the approval was first answered %q after %d loads of the child by the Runtime that started after the resume; want it accepted, %q, from a load of the child", answers, loadsOfTheChild()-loadedBefore, want)
	}
	command := laptop.nextTool(60 * time.Second)
	if input, _ := command.payload["input"].(map[string]any); command.kind != "tool.execute" || command.payload["tool_use_event_id"] != asked || input["cmd"] != "make" {
		t.Fatalf("the machine was sent %s %v for the call %v; want the approved command of the call %s", command.kind, input["cmd"], command.payload["tool_use_event_id"], asked)
	}
	laptop.ends(command, 0, "made\n", "")
	v.provider.reached("hears", "finished", 60*time.Second)
	c.awaitRest(v.key, session)
	laptop.wasSentNoOtherTool()
}
