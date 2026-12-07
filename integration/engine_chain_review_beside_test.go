package integration

import (
	"slices"
	"strings"
	"testing"
	"time"
)

func TestAnAllowOfACallThatWaitedForTheDeveloperEndsTheReviewOfTheCommandAfterItAndTheCommandIsReviewedAgainWithThatCallsResult(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	laptop := c.connectMachine(v.key, "laptop")
	agent := c.createAgentWithToolset(v.key, "judged", toolset("auto", map[string]map[string]any{"edit": {"permission_policy": map[string]any{"type": "always_ask"}}}))
	session, computers := c.createSessionOn(v.key, agent, onTheLaptop(laptop))
	r := &reviewedCommands{v: v, laptop: laptop, session: session, computer: computers[0]}
	edit := map[string]any{"path": "/home/dev/project/a.txt", "old_string": "a", "new_string": "b", "computer_id": computers[0]}
	command := r.reviewed("sudo make")
	early := r.willBeJudged(command, allowing())
	v.provider.expect(providerExpectation{ID: "calls", Contains: "do it", Answer: calls(providerReplyEvent{Type: "text", Text: "I run them."}, callOf("edit", edit), callOf("exec_command", command))})
	c.sendMessage(v.key, session, "do it")
	said := []string{"user: do it", "assistant: I run them.", "tool_call: edit " + quoted(edit)}
	r.isAskedAbout(early, numbered(said...)...)
	waiting := []string{"session.thread_created", "user.message do it", "session.status_running", "span.model_request_start", "agent.message I run them.", "agent.tool_use edit ask"}
	r.shows("with the review awaited", waiting...)
	r.hasTheRecords()

	late := r.willBeAnswered(command, denying("Not after that edit."))
	r.asks("ends", "Not after that edit.", providerReplyEvent{Type: "text", Text: "Stopped."})
	c.allow(v.key, session, c.toolUses(v.key, session)[0])
	sent := laptop.nextTool(30 * time.Second)
	if got, want := quoted([]any{sent.kind, sent.payload["input"]}), `["tool.execute",{"new_string":"b","old_string":"a","path":"/home/dev/project/a.txt"}]`; got != want {
		t.Fatalf("after the allow the machine was sent %s; want the edit %s", got, want)
	}
	c.eventually("the review that began before the allow is ended at the provider", 30*time.Second, func() (bool, string) { return r.hasEnded(early), "" })
	if state, err := v.provider.state(); err != nil || !slices.Contains(state.Unmet, late.id) {
		t.Fatalf("while the edit runs the command was reviewed again already, or the state is not read: %v, unmet %q", err, state.Unmet)
	}
	const edited = "Edited /home/dev/project/a.txt\nReplacements: 1\nBytes written: 5"
	laptop.edits(sent)
	v.provider.reached(late.id, "finished", 30*time.Second)
	if asked := r.isAskedAbout(late, numbered(with(said, resulting(edited), "tool_confirmation: Approval allowed")...)...); asked.Review.Actions != 1 {
		t.Fatalf("the review after the edit holds %d actions; want one, the first of a new conversation", asked.Review.Actions)
	}
	v.provider.reached("ends", "finished", 60*time.Second)
	c.awaitIdle(v.key, session, 1)
	laptop.wasSentNoOtherTool()
	r.shows("at the end", with(waiting, "user.tool_confirmation allow", "agent.tool_result ok "+edited, "agent.tool_use exec_command deny",
		"agent.tool_result error "+deniedBecause("exec_command", "Not after that edit."), "span.model_request_end is_error=false",
		"span.model_request_start", "agent.message Stopped.", "span.model_request_end is_error=false", "session.status_idle end_turn")...)
	r.hasTheRecords(denial("Not after that edit."))
	if got, want := r.requestsOfReviewers(), "interrupted runtime_interrupted, completed"; got != want {
		t.Fatalf("the reviewers' requests ended as %q; want %q", got, want)
	}
	r.nothingOfAReviewIsLeftOpen()
}

func (r *reviewedCommands) mails() string {
	r.v.c.t.Helper()
	rows, err := r.v.c.admin.Query(`SELECT status || ' ' || left(content_json, 120) FROM session_runtime_inbox WHERE session_id = $1 AND input_kind = 'agent_mail' ORDER BY accept_order`, r.session)
	if err != nil {
		r.v.c.t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	var mails []string
	for rows.Next() {
		var mail string
		if err := rows.Scan(&mail); err != nil {
			r.v.c.t.Fatal(err)
		}
		mails = append(mails, mail)
	}
	return strings.Join(mails, " | ")
}

func TestAMessageOfTheMainThreadToAChildWhoseReviewIsAwaitedIsDeliveredAndTheReviewOfTheRunThatTakesItGivesItAsAnAgentsMessage(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	laptop := c.connectMachine(v.key, "laptop")
	session, computers := c.createSessionOn(v.key, c.createAgentAs(v.key, withToolsAndSubAgents("lead", "auto")), onTheLaptop(laptop))
	r := &reviewedCommands{v: v, laptop: laptop, session: session, computer: computers[0]}
	once, twice := r.reviewed("sudo make once"), r.reviewed("sudo make twice")
	written := named("fresh", "and mind the tests")
	r.asThread("main", "opens", "split the work", calls(spawn("fresh", map[string]any{"fork_turns": "none"})))
	r.asThread("fresh", "fresh calls", "do the part of fresh", calls(callOf("exec_command", once)))
	awaited := r.willBeJudged(once, denying("Not yet."))
	v.provider.expect(providerExpectation{ID: "writes", Thread: "main", Contains: "do the part of fresh", Held: true, Answer: calls(callOf("send_message", map[string]any{"task_name": "fresh", "message": written}))})
	r.asThread("main", "rests", "and mind the tests", textReply("Written."))
	c.sendMessage(v.key, session, "split the work")
	v.provider.reached(awaited.id, "arrived", 60*time.Second)
	v.provider.reached("writes", "arrived", 60*time.Second)
	v.provider.release("writes")
	v.provider.reached("rests", "finished", 60*time.Second)
	prompt := `[{"content":[{"text":"` + named("fresh", "do the part of fresh") + `","type":"text"}]}]`
	c.eventually("the message is given to the Runtime of the child, whose review is awaited", 30*time.Second, func() (bool, string) {
		mails := r.mails()
		return mails == "committed "+prompt+" | accepted "+`[{"content":[{"text":"`+written+`","type":"text"}]}]`, mails
	})
	if r.hasEnded(awaited) {
		t.Fatal("the message to the child ended its awaited review at the provider; want the review still awaited")
	}

	r.asThread("fresh", "fresh ends", "Not yet.", textReply("Done by fresh."))
	r.asThread("main", "notes", "Done by fresh.", textReply("Noted."))
	v.provider.expect(providerExpectation{ID: "fresh takes the message", Thread: "fresh", Contains: "and mind the tests", Held: true, Answer: calls(callOf("exec_command", twice))})
	r.answers(awaited)
	v.provider.reached("notes", "finished", 60*time.Second)
	v.provider.reached("fresh takes the message", "arrived", 60*time.Second)
	later := r.willBeAnswered(twice, denying("Still not."))
	r.asThread("fresh", "fresh writes", "Still not.", calls(callOf("send_message", map[string]any{"task_name": "main", "message": "let me"})))
	r.asThread("fresh", "fresh ends again", "let me", textReply("Done again by fresh."))
	r.asThread("main", "notes again", "Done again by fresh.", textReply("Noted again."))
	v.provider.release("fresh takes the message")
	v.provider.reached(later.id, "finished", 60*time.Second)
	first := append(untaken("user: split the work"), numbered("agent_message: "+named("fresh", "do the part of fresh"))...)
	r.isAskedAbout(awaited, first...)
	if asked := r.isAskedAbout(later, with(first, numbered(calling(once), resulting(deniedBecause("exec_command", "Not yet.")), "assistant: Done by fresh.", "agent_message: "+written)...)...); asked.Review.Actions != 2 {
		t.Fatalf("the review of the run that took the message holds %d actions; want two, the child's conversation continued", asked.Review.Actions)
	}
	refused := timeless(v.provider.reached("fresh ends again", "finished", 60*time.Second).asked(t).history)
	if got, want := refused[len(refused)-1], `user: result of send_message failed "Agent depth limit reached. Solve the task yourself."`; got != want {
		t.Fatalf("the child's own message to the main thread ended as %q; want %q", got, want)
	}
	v.provider.reached("notes again", "finished", 60*time.Second)
	c.awaitRest(v.key, session)
	r.nothingOfAReviewIsLeftOpen()
}

func TestTheFinalAnswerOfAChildToAMainThreadWhoseReviewIsAwaitedIsDeliveredAndTheReviewOfTheRunThatTakesItGivesItAsAnAgentsMessage(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	laptop := c.connectMachine(v.key, "laptop")
	session, computers := c.createSessionOn(v.key, c.createAgentAs(v.key, withToolsAndSubAgents("lead", "auto")), onTheLaptop(laptop))
	r := &reviewedCommands{v: v, laptop: laptop, session: session, computer: computers[0]}
	once, twice := r.reviewed("sudo make once"), r.reviewed("sudo make twice")
	opened := spawn("fresh", map[string]any{"fork_turns": "none"})
	r.asThread("main", "opens", "split the work", calls(opened))
	v.provider.expect(providerExpectation{ID: "fresh ends", Thread: "fresh", Contains: "do the part of fresh", Held: true, Answer: textReply("Done by fresh.")})
	r.asThread("main", "calls", "do the part of fresh", calls(callOf("exec_command", once)))
	awaited := r.willBeJudged(once, denying("Not yet."))
	c.sendMessage(v.key, session, "split the work")
	v.provider.reached(awaited.id, "arrived", 60*time.Second)
	v.provider.reached("fresh ends", "arrived", 60*time.Second)
	v.provider.release("fresh ends")
	c.awaitStoredChildren(session, "fresh idle")
	answer := finalAnswer("fresh", "Done by fresh.")
	c.eventually("the child's final answer is given to the Runtime of the main thread", 30*time.Second, func() (bool, string) {
		mails := r.mails()
		return strings.Contains(mails, " | accepted ") && strings.Contains(mails, "FINAL_ANSWER"), mails
	})
	if r.hasEnded(awaited) {
		t.Fatal("the child's final answer ended the main thread's awaited review at the provider; want the review still awaited")
	}

	r.asThread("main", "rests", "Not yet.", textReply("Stopped."))
	r.asThread("main", "takes the answer", "Stopped.", calls(callOf("exec_command", twice)))
	later := r.willBeAnswered(twice, denying("Still not."))
	r.asThread("main", "ends", "Still not.", textReply("Stopped again."))
	r.answers(awaited)
	v.provider.reached("ends", "finished", 60*time.Second)
	c.awaitRest(v.key, session)
	ids := c.childrenByName(v.key, session, "fresh")
	opening := []string{"tool_call: spawn_agent " + quoted(opened.Arguments), `tool_result: task_name: fresh\nsession_thread_id: ` + ids["fresh"] + `\nstatus: delivered`}
	first := numbered(with([]string{"user: split the work"}, opening...)...)
	r.isAskedAbout(awaited, first...)
	if asked := r.isAskedAbout(later, with(first, numbered(with(opening, calling(once), resulting(deniedBecause("exec_command", "Not yet.")), "assistant: Stopped.",
		"agent_message: "+strings.ReplaceAll(answer, "\n", `\n`))...)...)...); asked.Review.Actions != 2 {
		t.Fatalf("the review of the run that took the final answer holds %d actions; want two, the main thread's conversation continued", asked.Review.Actions)
	}
	r.nothingOfAReviewIsLeftOpen()
}

func TestTheDenialsOfAChildsRunAreCountedApartFromItsParents(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t, "TETRAL_RUNTIME_APPROVAL_REVIEW_MAX_DENIALS_PER_TURN=1")
	c := v.c
	laptop := c.connectMachine(v.key, "laptop")
	session, computers := c.createSessionOn(v.key, c.createAgentAs(v.key, withToolsAndSubAgents("lead", "auto")), onTheLaptop(laptop))
	r := &reviewedCommands{v: v, laptop: laptop, session: session, computer: computers[0]}
	command := func(of string) map[string]any { return r.reviewed("sudo make " + of) }
	r.asThread("main", "opens", "split the work", calls(spawn("fresh", map[string]any{"fork_turns": "none"})))
	v.provider.expect(providerExpectation{ID: "fresh calls", Thread: "fresh", Contains: "do the part of fresh", Held: true, Answer: calls(callOf("exec_command", command("in the child")))})
	r.asThread("main", "calls", "do the part of fresh", calls(callOf("exec_command", command("in the main thread"))))
	r.willBeAnswered(command("in the main thread"), denying("Main no."))
	r.asThread("main", "calls again", "Main no.", calls(callOf("exec_command", command("in the main thread again"))))
	r.asThread("main", "waits", denialLimitReached, calls(about("wait_agent", "fresh")))
	c.sendMessage(v.key, session, "split the work")
	v.provider.reached("waits", "finished", 60*time.Second)
	r.hasTheRecords(denial("Main no."), limitReached())
	r.reviewerIsAsked(1)
	r.willBeAnswered(command("in the child"), denying("Child no."))
	r.asThread("fresh", "fresh calls again", "Child no.", calls(callOf("exec_command", command("in the child again"))))
	r.asThread("fresh", "fresh ends", denialLimitReached, textReply("Done by fresh."))
	r.asThread("main", "ends", "Done by fresh.", textReply("Stopped."))
	r.asThread("main", "notes", "Stopped.", textReply("Noted."))
	v.provider.release("fresh calls")
	v.provider.reached("notes", "finished", 60*time.Second)
	c.awaitRest(v.key, session)
	r.reviewerIsAsked(2)
	child := c.childrenByName(v.key, session, "fresh")["fresh"]
	ofTheChild := func(record map[string]any) map[string]any {
		record["parent_thread_id"] = child
		return record
	}
	r.hasTheRecords(denial("Main no."), limitReached(), ofTheChild(denial("Child no.")), ofTheChild(limitReached()))
	ended := timeless(v.provider.reached("fresh ends", "finished", 30*time.Second).asked(t).history)
	if got, want := ended[len(ended)-1], "user: result of exec_command failed "+quoted(failedReview(denialLimitReached)); got != want {
		t.Fatalf("the child's second command ended as %q; want %q", got, want)
	}
	r.nothingOfAReviewIsLeftOpen()
}
