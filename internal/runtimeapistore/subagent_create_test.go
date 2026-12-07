package runtimeapistore

import (
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/tetral-ai/tetral/internal/storage"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

func (h *heldThread) agentOf(thread string) map[string]any {
	h.t.Helper()
	var stored string
	if err := h.admin.QueryRowContext(h.ctx, `SELECT agent_json FROM session_threads WHERE session_id = $1 AND id = $2`, h.session, thread).Scan(&stored); err != nil {
		h.t.Fatalf("the agent of %s: %v", thread, err)
	}
	var agent map[string]any
	if err := json.Unmarshal([]byte(stored), &agent); err != nil {
		h.t.Fatalf("the agent of %s is no JSON: %v", thread, err)
	}
	return agent
}

func TestACreatedChildHoldsTheAgentItsCallNamedAndACallForAnAgentThatIsNotListedCreatesNothing(t *testing.T) {
	t.Parallel()
	bench := newEngineBench(t)
	h := bench.threadOf("named_agents")
	h.lists("reviewer")
	h.startRun(h.say("split the work"))
	predefined := func(task, name string) *agentcontrollerv1.CreateSubagentThreadRequest {
		return &agentcontrollerv1.CreateSubagentThreadRequest{TaskName: task, InitialPrompt: "do " + task,
			Agent: &agentcontrollerv1.CreateSubagentThreadRequest_Predefined{Predefined: &agentcontrollerv1.PredefinedAgent{Name: name}}}
	}
	described := inlineAgent("described")
	described.GetInline().Description, described.GetInline().System = new("reads the code"), new("You read code.")
	named := []struct {
		request *agentcontrollerv1.CreateSubagentThreadRequest
		agent   map[string]any
	}{
		{predefined("listed", "reviewer"), map[string]any{"type": "agent", "id": "agent_" + h.session + "_reviewer", "version": float64(1), "name": "reviewer"}},
		{&agentcontrollerv1.CreateSubagentThreadRequest{TaskName: "copy", InitialPrompt: "do copy", Agent: &agentcontrollerv1.CreateSubagentThreadRequest_SelfCopy{SelfCopy: &agentcontrollerv1.SelfCopyAgent{}}},
			map[string]any{"type": "agent", "id": "agent_" + h.session, "version": float64(1), "name": "agent"}},
		{described, map[string]any{"type": "inline", "name": "described", "description": "reads the code", "system": "You read code."}},
	}
	for i, one := range named {
		use := h.calls("spawn_agent", "child_create", fmt.Sprintf("toolu_spawn_%d", i))
		created, err := h.creates(use, one.request)
		if err != nil || created.GetCommitted() == nil {
			t.Fatalf("the creation of %s: %v, %v", one.request.GetTaskName(), created, err)
		}
		if agent := h.agentOf(created.GetCommitted().GetChildThreadId()); !reflect.DeepEqual(agent, one.agent) {
			t.Fatalf("the child %s holds the agent %v; want %v", one.request.GetTaskName(), agent, one.agent)
		}
	}
	h.store.MaxOpenSubagents = 5
	plain := h.calls("spawn_agent", "child_create", "toolu_spawn_plain")
	created, err := h.creates(plain, inlineAgent("plain"))
	if err != nil || created.GetCommitted() == nil {
		t.Fatalf("the creation of an inline child without a description: %v, %v", created, err)
	}
	if agent, want := h.agentOf(created.GetCommitted().GetChildThreadId()), (map[string]any{"type": "inline", "name": "plain", "description": nil, "system": nil}); !reflect.DeepEqual(agent, want) {
		t.Fatalf("the inline child without a description holds the agent %v; want %v", agent, want)
	}
	stranger := h.calls("spawn_agent", "child_create", "toolu_spawn_stranger")
	before := h.everything()
	refused, err := h.creates(stranger, predefined("unlisted", "stranger"))
	if status.Code(err) != codes.InvalidArgument || h.everything() != before {
		t.Fatalf("a call for an agent that is not listed answered %v, %v and left\n%s\nwant it refused as an invalid argument with the rows as they were\n%s", refused, err, h.everything(), before)
	}
}

const delivered = `ok "task_name: %s\nsession_thread_id: %s\nstatus: delivered"`

func TestACreationAndASendStoreTheirResultWithTheirEffectOrNeither(t *testing.T) {
	t.Parallel()
	effects := []struct {
		name   string
		tool   string
		route  string
		effect func(h *heldThread, worker *heldThread, use string) (first, again string, err error)
	}{
		{"a creation", "spawn_agent", "child_create", func(h, _ *heldThread, use string) (string, string, error) {
			created, err := h.creates(use, inlineAgent("second"))
			if created.GetLimitReached() != nil {
				return "", "", fmt.Errorf("the limit is reached")
			}
			return textOf(created.GetCommitted().GetResult()), textOf(created.GetDuplicate().GetResult()), err
		}},
		{"a send", "send_message", "child_message", func(h, worker *heldThread, use string) (string, string, error) {
			sent, err := h.sendsTo(use, worker, "one more thing")
			if sent.GetClosing() != nil || sent.GetNotReceivable() != nil {
				return "", "", fmt.Errorf("the mail is refused: %v", sent)
			}
			return textOf(sent.GetCommitted().GetResult()), textOf(sent.GetDuplicate().GetResult()), err
		}},
	}
	bench := newEngineBench(t)
	for e, effect := range effects {
		t.Run(effect.name, func(t *testing.T) {
			h := bench.threadOf(fmt.Sprintf("with_effect_%d", e))
			h.t = t
			worker := h.parentOf("worker")[0]
			use := h.calls(effect.tool, effect.route, "toolu_effect")
			before := h.everything()
			allow := h.refusesTheResultOf(use)
			if first, _, err := effect.effect(h, worker, use); err == nil || h.everything() != before {
				t.Fatalf("with the write of its result refused, the effect answered %q, %v and left\n%s\nwant an error and the rows as they were\n%s", first, err, h.everything(), before)
			}
			allow()
			first, _, err := effect.effect(h, worker, use)
			if err != nil {
				t.Fatalf("the effect without the fault: %v", err)
			}
			call, stored := h.rowsOf(use), h.everything()
			target := worker.thread
			if effect.tool == "spawn_agent" {
				var second string
				if err := h.admin.QueryRowContext(h.ctx, `SELECT id FROM session_threads WHERE session_id = $1 AND task_name = 'second'`, h.session).Scan(&second); err != nil {
					t.Fatalf("the created child: %v", err)
				}
				target = second
			}
			name := map[string]string{"spawn_agent": "second", "send_message": "worker"}[effect.tool]
			if want := fmt.Sprintf(delivered, name, target); first != want {
				t.Fatalf("the effect answered the result %s; want %s", first, want)
			}
			if call.Call != "resolved allow" || len(call.Results) != 1 || stored == before {
				t.Fatalf("the effect left the call %+v and the rows\n%s\nwant one result, a resolved route and the effect's rows", call, stored)
			}
			_, again, err := effect.effect(h, worker, use)
			if err != nil || again != first || h.everything() != stored {
				t.Fatalf("the repeated request answered %q, %v and left\n%s\nwant the stored result %q and the rows as they were\n%s", again, err, h.everything(), first, stored)
			}
			receiver := h.childOf(target)
			h.closed(receiver)
			if mail := receiver.mailbox(); !slices.Contains(mail, "agent_mail cancelled") {
				t.Fatalf("the close of the receiver left its rows as %q; want its mail withdrawn", mail)
			}
			call, stored = h.rowsOf(use), h.everything()
			_, again, err = effect.effect(h, worker, use)
			if err != nil || again != first || h.everything() != stored {
				t.Fatalf("after a close withdrew the mail, the repeated request answered %q, %v and left\n%s\nwant the stored result %q and the rows as they were\n%s", again, err, h.everything(), first, stored)
			}
			h.interrupt()
			if after := h.rowsOf(use); !reflect.DeepEqual(after, call) {
				t.Fatalf("an interrupt of the caller left the call as %+v; want it as its effect left it, %+v", after, call)
			}
		})
		t.Run(effect.name+" after the interrupt of its caller", func(t *testing.T) {
			h := bench.threadOf(fmt.Sprintf("after_interrupt_%d", e))
			h.t = t
			worker := h.parentOf("worker")[0]
			use := h.calls(effect.tool, effect.route, "toolu_effect")
			h.interrupt()
			before := h.everything()
			first, _, err := effect.effect(h, worker, use)
			call := h.rowsOf(use)
			if err == nil || h.everything() != before || !reflect.DeepEqual(call.Results, []string{noEffect}) {
				t.Fatalf("after the interrupt the effect answered %q, %v, the call is %+v and the rows are\n%s\nwant the request refused, the no-effect result and the rows as the interrupt left them\n%s", first, err, call, h.everything(), before)
			}
		})
	}
}

func (h *heldThread) holdsTheSessionsLock() (release func()) {
	h.t.Helper()
	resource, err := storage.SessionRuntimeMutationAdvisoryLockResource("default", h.session)
	if err != nil {
		h.t.Fatal(err)
	}
	holder, err := h.admin.BeginTx(h.ctx, nil)
	if err != nil {
		h.t.Fatal(err)
	}
	if _, err := holder.ExecContext(h.ctx, `SELECT pg_advisory_xact_lock($1, $2)`, storage.SessionRuntimeMutationAdvisoryLockCategory, resource); err != nil {
		h.t.Fatalf("the Session's lock: %v", err)
	}
	return func() {
		h.t.Helper()
		until(h.t, "two requests wait for the Session's lock", func() bool {
			var waiting int
			if err := h.admin.QueryRowContext(h.ctx, `SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND NOT granted AND classid = $1::oid AND objid = $2::oid
				  AND database = (SELECT oid FROM pg_database WHERE datname = current_database())`,
				uint32(storage.SessionRuntimeMutationAdvisoryLockCategory), uint32(resource)).Scan(&waiting); err != nil {
				h.t.Fatal(err)
			}
			return waiting == 2
		})
		if err := holder.Commit(); err != nil {
			h.t.Fatal(err)
		}
	}
}

func TestNoMoreChildrenAreOpenThanTheLimitWhetherTheyAreCreatedInARowOrAtOnce(t *testing.T) {
	t.Parallel()
	bench := newEngineBench(t)
	h := bench.threadOf("limit")
	children := h.parentOf("first", "second", "third")
	fourth := h.calls("spawn_agent", "child_create", "toolu_spawn_fourth")
	before := h.everything()
	refused, err := h.creates(fourth, inlineAgent("fourth"))
	if err != nil || refused.GetLimitReached().GetLimit() != 3 || h.everything() != before {
		t.Fatalf("a fourth creation answered %v, %v and left\n%s\nwant the answer that the limit of 3 is reached and the rows as they were\n%s", refused, err, h.everything(), before)
	}
	h.closed(children[0])
	children[1].terminate()
	if open := h.open(); open != 1 {
		t.Fatalf("with one child closed and one failed %d children are open; want one", open)
	}
	if created, err := h.creates(fourth, inlineAgent("fourth")); err != nil || created.GetCommitted() == nil {
		t.Fatalf("the creation beside a closed and a failed child: %v, %v", created, err)
	}

	type answered struct {
		created, limit bool
		err            error
	}
	atOnce := func(requests ...func() (bool, bool, error)) []answered {
		t.Helper()
		release := h.holdsTheSessionsLock()
		answers := make(chan answered, len(requests))
		for _, request := range requests {
			go func() {
				created, limit, err := request()
				answers <- answered{created, limit, err}
			}()
		}
		release()
		got := make([]answered, len(requests))
		for i := range got {
			got[i] = <-answers
		}
		return got
	}
	creation := func(task string) func() (bool, bool, error) {
		use := h.calls("spawn_agent", "child_create", "toolu_spawn_"+task)
		return func() (bool, bool, error) {
			created, err := h.creates(use, inlineAgent(task))
			return created.GetCommitted() != nil, created.GetLimitReached().GetLimit() == 3, err
		}
	}
	oneOfTwo := func(what string, answers []answered) {
		t.Helper()
		created, limited := 0, 0
		for _, answer := range answers {
			if answer.err != nil {
				t.Fatalf("%s: one of the two requests failed: %v", what, answer.err)
			}
			if answer.created {
				created++
			}
			if answer.limit {
				limited++
			}
		}
		if created != 1 || limited != 1 || h.open() != 3 {
			t.Fatalf("%s: %d requests got their child, %d were told that the limit is reached, and %d children are open; want one, one and three", what, created, limited, h.open())
		}
	}
	oneOfTwo("two creations at once for the last place", atOnce(creation("fifth"), creation("sixth")))

	h.closed(children[2])
	resume := h.calls("resume_agent", "child_resume", "toolu_resume_first")
	oneOfTwo("a creation and a resume at once for the last place", atOnce(creation("seventh"), func() (bool, bool, error) {
		resumed, err := h.resumes(resume, children[0])
		return resumed.GetCommitted() != nil, resumed.GetLimitReached().GetLimit() == 3, err
	}))
}

type storedEntry struct {
	Sequence int64
	Kind     string
	Source   string
	InputKey string
	Request  string
	Parts    string
}

func (h *heldThread) historyBelow(boundary int64) []storedEntry {
	h.t.Helper()
	rows, err := h.admin.QueryContext(h.ctx, `SELECT m.sequence, m.kind, COALESCE(m.source, ''), COALESCE(m.input_key, ''), COALESCE(m.model_request_id, ''),
		(SELECT COALESCE(string_agg(part.data_json, ',' ORDER BY part.part_index), '') FROM session_message_parts part WHERE part.workspace_id = m.workspace_id AND part.message_id = m.message_id)
		FROM session_messages m WHERE m.session_id = $1 AND m.session_thread_id = $2 AND m.sequence < $3 ORDER BY m.sequence`, h.session, h.thread, boundary)
	if err != nil {
		h.t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	var entries []storedEntry
	for rows.Next() {
		var entry storedEntry
		if err := rows.Scan(&entry.Sequence, &entry.Kind, &entry.Source, &entry.InputKey, &entry.Request, &entry.Parts); err != nil {
			h.t.Fatal(err)
		}
		entries = append(entries, entry)
	}
	if err := rows.Err(); err != nil {
		h.t.Fatal(err)
	}
	return entries
}

func TestAForkedChildGetsTheNamedEntriesBeforeItsCallsReplyEachWithItsOrigin(t *testing.T) {
	t.Parallel()
	bench := newEngineBench(t)
	h := bench.threadOf("fork")
	h.startRun(h.say("split the work"))
	h.askedWith(declared{Model: "toolu_reads", Tool: "read_file", Input: `{"path":"a.go"}`, Permission: "deny", Refusal: "not now", Route: "machine_tool"})
	use := h.calls("spawn_agent", "child_create", "toolu_spawn_fork")
	var boundary, last int64
	if err := h.admin.QueryRowContext(h.ctx, `SELECT m.sequence, (SELECT max(sequence) FROM session_messages WHERE session_id = $1)
		FROM session_tool_calls call JOIN session_messages m ON m.session_id = call.session_id AND m.model_request_id = call.model_request_id
		WHERE call.session_id = $1 AND call.tool_use_event_id = $2`, h.session, use).Scan(&boundary, &last); err != nil {
		t.Fatalf("the entry of the reply that made the call: %v", err)
	}
	parent := h.historyBelow(boundary)
	origins := map[string]bool{}
	for _, entry := range parent {
		origins[entry.Kind] = true
		if entry.Kind == "user" && (entry.Source == "" || entry.InputKey == "") || entry.Kind == "assistant" && entry.Request == "" {
			t.Fatalf("the parent's entry %+v names no origin; the test needs entries that do", entry)
		}
	}
	if len(parent) < 2 || !origins["user"] || !origins["assistant"] || last < boundary {
		t.Fatalf("the parent holds the entries %+v before the reply %d of its call, and its last entry is %d; want a user entry and a reply before it", parent, boundary, last)
	}
	var named []int64
	for _, entry := range parent {
		named = append(named, entry.Sequence)
	}
	named = append(named, boundary, boundary+7)
	request := inlineAgent("forked")
	request.ParentMessageSequences = named
	created, err := h.creates(use, request)
	if err != nil || created.GetCommitted() == nil {
		t.Fatalf("the creation of a fork that names the reply of its call and an entry after it: %v, %v", created, err)
	}
	child := h.childOf(created.GetCommitted().GetChildThreadId())
	loaded, err := h.store.LoadContext(child.caller, &agentcontrollerv1.LoadContextRequest{Scope: child.scope})
	if err != nil || loaded.GetForkCopy() == nil {
		t.Fatalf("the load of the forked child: %v, %v", loaded, err)
	}
	var copied []storedEntry
	for _, entry := range loaded.GetForkCopy().GetEntries() {
		copied = append(copied, storedEntry{Sequence: entry.GetSequence(), Kind: entry.GetKind(), Source: entry.GetSource(), InputKey: entry.GetInputKey(), Request: entry.GetModelRequestId(),
			Parts: strings.Join(entry.GetPartsJson(), ",")})
	}
	if !reflect.DeepEqual(copied, parent) {
		t.Fatalf("the forked child loads the copy\n%+v\nwant the parent's entries before the reply of its call, each with its origin\n%+v", copied, parent)
	}
}

func (h *heldThread) runsItsSecondVersionWithItsFirstListedAs(name string) {
	h.t.Helper()
	agentID := "agent_" + h.session
	second := `{"name":"agent","model":"openai/gpt-6.2-astra","tools":[{"type":"tetral_agent_toolset"}],"multiagent":{"type":"multiagent_20261001","subagents":{"type":"enabled","inline_agents":{"type":"enabled"},"predefined_agents":[{"type":"self"},{"type":"agent","id":"` + agentID + `","version":1}]}}}`
	for _, statement := range []struct {
		query string
		args  []any
	}{
		{`UPDATE agent_versions SET config_json = $2 WHERE workspace_id = 'default' AND id = $1`, []any{"agv_" + h.session, `{"name":"` + name + `","model":"openai/gpt-6.2-astra"}`}},
		{`INSERT INTO agent_versions (workspace_id, id, agent_id, version, config_json, config_hash, created_at) VALUES ('default', $1, $2, 2, $3, $4, now())`,
			[]any{"agv_" + h.session + "_second", agentID, second, "hash_" + h.session + "_second"}},
		{`UPDATE agents SET version = 2 WHERE workspace_id = 'default' AND id = $1`, []any{agentID}},
		{`UPDATE sessions SET agent_version = 2, agent_version_id = $2 WHERE workspace_id = 'default' AND id = $1`, []any{h.session, "agv_" + h.session + "_second"}},
	} {
		if _, err := h.admin.ExecContext(h.ctx, statement.query, statement.args...); err != nil {
			h.t.Fatalf("the second version of the Session's agent: %v", err)
		}
	}
}

func TestAChildThatRunsAsAnEarlierVersionOfTheSessionsAgentIsLoadedAsThatListedAgentAndNotAsACopyOfTheMainAgent(t *testing.T) {
	t.Parallel()
	bench := newEngineBench(t)
	h := bench.threadOf("earlier_version")
	h.runsItsSecondVersionWithItsFirstListedAs("worker")
	h.startRun(h.say("split the work"))
	agentID := "agent_" + h.session
	type child struct {
		Stored map[string]any
		Loaded string
	}
	var got []child
	for i, request := range []*agentcontrollerv1.CreateSubagentThreadRequest{
		{TaskName: "earlier", InitialPrompt: "do earlier", Agent: &agentcontrollerv1.CreateSubagentThreadRequest_Predefined{Predefined: &agentcontrollerv1.PredefinedAgent{Name: "worker"}}},
		{TaskName: "copy", InitialPrompt: "do copy", Agent: &agentcontrollerv1.CreateSubagentThreadRequest_SelfCopy{SelfCopy: &agentcontrollerv1.SelfCopyAgent{}}},
	} {
		created, err := h.creates(h.calls("spawn_agent", "child_create", fmt.Sprintf("toolu_spawn_%d", i)), request)
		if err != nil || created.GetCommitted() == nil {
			t.Fatalf("the creation of %s: %v, %v", request.GetTaskName(), created, err)
		}
		made := h.childOf(created.GetCommitted().GetChildThreadId())
		loaded, err := h.store.LoadContext(made.caller, &agentcontrollerv1.LoadContextRequest{Scope: made.scope})
		if err != nil {
			t.Fatalf("the load of %s: %v", request.GetTaskName(), err)
		}
		as := fmt.Sprintf("%T", loaded.GetThread().GetAgent())
		if listed := loaded.GetThread().GetPredefined(); listed != nil {
			as = "the listed agent " + listed.GetName()
		}
		if loaded.GetThread().GetSelfCopy() != nil {
			as = "a copy of the main agent"
		}
		got = append(got, child{h.agentOf(made.thread), as})
	}
	want := []child{
		{map[string]any{"type": "agent", "id": agentID, "version": float64(1), "name": "worker"}, "the listed agent worker"},
		{map[string]any{"type": "agent", "id": agentID, "version": float64(2), "name": "agent"}, "a copy of the main agent"},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("the two children hold and are loaded as\n%+v\nwant the earlier version of the Session's agent as the agent the list names, and the Session's own version as a copy\n%+v", got, want)
	}
}

func (h *heldThread) mailTexts() []string {
	h.t.Helper()
	rows, err := h.admin.QueryContext(h.ctx, `SELECT content_json FROM session_runtime_inbox
		WHERE session_id = $1 AND session_thread_id = $2 AND input_kind = 'agent_mail' ORDER BY accept_order`, h.session, h.thread)
	if err != nil {
		h.t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	texts := []string{}
	for rows.Next() {
		var content string
		if err := rows.Scan(&content); err != nil {
			h.t.Fatal(err)
		}
		var mails []struct {
			Content []struct {
				Type string `json:"type"`
				Text string `json:"text"`
			} `json:"content"`
		}
		if err := json.Unmarshal([]byte(content), &mails); err != nil || len(mails) != 1 || len(mails[0].Content) != 1 || mails[0].Content[0].Type != "text" {
			h.t.Fatalf("the mail %s is not one text: %v", content, err)
		}
		texts = append(texts, mails[0].Content[0].Text)
	}
	if err := rows.Err(); err != nil {
		h.t.Fatal(err)
	}
	return texts
}

func TestATaskNameIsHeldToItsCharactersAndAPromptOrAMailIsKeptAsItWasGivenUnlessItIsBlank(t *testing.T) {
	t.Parallel()
	bench := newEngineBench(t)
	h := bench.threadOf("given_texts")
	h.store.MaxOpenSubagents = 8
	h.startRun(h.say("split the work"))
	creates := func(task, prompt string) (*heldThread, error) {
		t.Helper()
		request := inlineAgent(task)
		request.InitialPrompt = prompt
		use := h.calls("spawn_agent", "child_create", fmt.Sprintf("toolu_spawn_%d", h.eventsOf("agent.tool_use")))
		before := h.everything()
		created, err := h.creates(use, request)
		if err != nil {
			if h.everything() != before {
				t.Fatalf("the refused creation of a task of %d characters left\n%s\nwant the rows as they were\n%s", len([]rune(task)), h.everything(), before)
			}
			return nil, err
		}
		if created.GetCommitted() == nil {
			t.Fatalf("the creation of a task of %d characters: %v", len([]rune(task)), created)
		}
		return h.childOf(created.GetCommitted().GetChildThreadId()), nil
	}
	type outcome struct {
		Code  codes.Code
		Name  string
		Texts []string
	}
	of := func(child *heldThread, err error) outcome {
		if err != nil {
			return outcome{Code: status.Code(err)}
		}
		var name string
		if err := h.admin.QueryRowContext(h.ctx, `SELECT task_name FROM session_threads WHERE session_id = $1 AND id = $2`, h.session, child.thread).Scan(&name); err != nil {
			t.Fatal(err)
		}
		return outcome{Name: name, Texts: child.mailTexts()}
	}
	sign := func(count int) string { return strings.Repeat("界", count) }
	spaced := " lines \n\twith space\n"
	got := []outcome{
		of(creates(sign(43), "do it")),
		of(creates(sign(128), "do it")),
		of(creates(sign(129), "do it")),
		of(creates(strings.Repeat("a", 129), "do it")),
		of(creates(" spaced name ", "do it")),
		of(creates("", "do it")),
		of(creates("kept", spaced)),
		of(creates("empty", "")),
		of(creates("blank", " \n\t ")),
	}
	want := []outcome{
		{Name: sign(43), Texts: []string{"do it"}},
		{Name: sign(128), Texts: []string{"do it"}},
		{Code: codes.InvalidArgument},
		{Code: codes.InvalidArgument},
		{Name: " spaced name ", Texts: []string{"do it"}},
		{Code: codes.InvalidArgument},
		{Name: "kept", Texts: []string{spaced}},
		{Code: codes.InvalidArgument},
		{Code: codes.InvalidArgument},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("the creations answered and stored\n%q\nwant a task name of 1 to 128 characters whatever its bytes, and a prompt kept as it was given unless it is empty or blank\n%q", got, want)
	}

	worker, err := creates("worker", "do it")
	if err != nil {
		t.Fatalf("the creation of the worker: %v", err)
	}
	var answers []string
	for i, text := range []string{spaced, "", " \n\t ", "last"} {
		use := h.calls("send_message", "child_message", fmt.Sprintf("toolu_sends_%d", i))
		before := h.everything()
		answer, err := h.sendsTo(use, worker, text)
		switch {
		case err != nil && h.everything() != before:
			t.Fatalf("the refused mail %q left\n%s\nwant the rows as they were\n%s", text, h.everything(), before)
		case err != nil:
			answers = append(answers, status.Code(err).String())
		case answer.GetCommitted() != nil:
			answers = append(answers, "accepted")
		default:
			answers = append(answers, fmt.Sprint(answer))
		}
	}
	if texts, want := [][]string{answers, worker.mailTexts()}, [][]string{{"accepted", "InvalidArgument", "InvalidArgument", "accepted"}, {"do it", spaced, "last"}}; !reflect.DeepEqual(texts, want) {
		t.Fatalf("the four mails answered, and the worker holds\n%q\nwant the mail with space at its ends kept as it was given and the empty and the blank one refused\n%q", texts, want)
	}
}
