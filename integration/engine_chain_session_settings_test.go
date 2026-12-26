package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/integration/enginetest"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
)

const (
	deepseekModel = "deepseek/deepseek-flash"
	lunaModel     = "openai/gpt-6-luna"
	keyOfA        = "test-deepseek-key-a"
	keyOfARotated = "test-deepseek-key-a-rotated"
	keyOfB        = "test-deepseek-key-b"
	keyOfTheOther = "test-openai-key-of-the-reader"
)

var effortFields = map[string]string{"openai-chat": "reasoning_effort", "openai-responses": "reasoning.effort", "anthropic-messages": "output_config.effort"}

func effortsStated(body map[string]any) map[string]any {
	stated := map[string]any{}
	for name, value := range body {
		if strings.EqualFold(name, "reasoning_effort") {
			stated[name] = value
		}
		if !strings.EqualFold(name, "reasoning") && !strings.EqualFold(name, "output_config") {
			continue
		}
		fields, isObject := value.(map[string]any)
		if !isObject {
			stated[name] = value
		}
		for field, value := range fields {
			if strings.EqualFold(field, "effort") {
				stated[name+"."+field] = value
			}
		}
	}
	return stated
}

func wireEffort(t *testing.T, arrival providerArrival) string {
	t.Helper()
	var body map[string]any
	if err := json.Unmarshal([]byte(arrival.Body), &body); err != nil {
		t.Fatalf("read the request of %s: %v", arrival.Expectation, err)
	}
	own, known := effortFields[arrival.Route]
	if !known {
		t.Fatalf("%s came on the route %q, which states no effort", arrival.Expectation, arrival.Route)
	}
	effort := ""
	var wrong []string
	for field, value := range effortsStated(body) {
		if level, isText := value.(string); field == own && isText && level != "" {
			effort = level
			continue
		}
		stated, _ := json.Marshal(value)
		wrong = append(wrong, fmt.Sprintf(" (%s is %s)", field, stated))
	}
	slices.Sort(wrong)
	return effort + strings.Join(wrong, "")
}

func sentTo(t *testing.T, arrival providerArrival) string {
	t.Helper()
	return strings.Join([]string{arrival.URL, arrival.Credential, wireModel(arrival.Body), wireEffort(t, arrival)}, " ")
}

type payers struct {
	c          *engineChain
	key        string
	vaults     []any
	credential map[string]string
}

func (c *engineChain) payersOf(key string, tokens map[string][2]string) *payers {
	c.t.Helper()
	p := &payers{c: c, key: key, credential: map[string]string{}}
	for name, token := range tokens {
		vault := objectOf(c.t, "create the vault of "+name, c.call(http.MethodPost, "/v1/vaults", apiKey(key), map[string]any{"display_name": name}), http.StatusOK)["id"].(string)
		p.vaults = append(p.vaults, vault)
		p.credential[name] = objectOf(c.t, "store the key of "+name, c.call(http.MethodPost, "/v1/vaults/"+vault+"/credentials", apiKey(key), map[string]any{
			"auth": map[string]any{"type": "provider_api_key", "provider_id": token[0], "access_mode": "user_api_key", "token": token[1]}}), http.StatusOK)["id"].(string)
		p.credential["vault of "+name] = vault
	}
	return p
}

func (p *payers) choose(selected map[string]string) map[string]any {
	providers := map[string]any{}
	for provider, name := range selected {
		providers[provider] = map[string]any{"credential_id": p.credential[name]}
	}
	return providers
}

func (p *payers) session(agent any, selected map[string]string, with map[string]any) string {
	p.c.t.Helper()
	request := map[string]any{"agent": agent, "vault_ids": p.vaults, "providers": p.choose(selected)}
	for name, value := range with {
		request[name] = value
	}
	return objectOf(p.c.t, "create a Session", p.c.call(http.MethodPost, "/v1/sessions", apiKey(p.key), request), http.StatusOK)["id"].(string)
}

func (p *payers) edit(session string, change map[string]any) publicAnswer {
	p.c.t.Helper()
	return p.c.call(http.MethodPost, "/v1/sessions/"+session, apiKey(p.key), change)
}

func (p *payers) switches(session, provider, name string) {
	p.c.t.Helper()
	if answer := p.edit(session, map[string]any{"providers": p.choose(map[string]string{provider: name})}); answer.status != http.StatusOK {
		p.c.t.Fatalf("the switch of %s to %s: %d %s%s", provider, name, answer.status, answer.body, p.c.recordedFailures())
	}
}

func (p *payers) mayNotSwitchYet(what, session, provider, name string) {
	p.c.t.Helper()
	p.switchRefused(http.StatusConflict, what, session, provider, name)
}

func (p *payers) switchRefused(status int, what, session, provider, name string) {
	p.c.t.Helper()
	before := p.selected(session) + " " + p.effortOf(session)
	answer := p.c.callMeantToBeRefused(http.MethodPost, "/v1/sessions/"+session, apiKey(p.key), map[string]any{"title": "never kept", "providers": p.choose(map[string]string{provider: name})})
	if answer.status != status {
		p.c.t.Errorf("%s: the switch of %s to %s was answered %d %s; want %d", what, provider, name, answer.status, answer.body, status)
	}
	if after := p.selected(session) + " " + p.effortOf(session); after != before {
		p.c.t.Fatalf("%s: the refused switch changed what the Session shows from %s to %s", what, before, after)
	}
}

func (p *payers) selected(session string) string {
	p.c.t.Helper()
	shown := objectOf(p.c.t, "read the Session", p.c.call(http.MethodGet, "/v1/sessions/"+session, apiKey(p.key), nil), http.StatusOK)
	providers, _ := json.Marshal(shown["providers"])
	return fmt.Sprint(shown["title"], " ", string(providers))
}

func effortShown(object any) string {
	shown := object.(map[string]any)
	model := shown["model"].(map[string]any)
	effort, _ := model["effort"].(map[string]any)
	return fmt.Sprint(model["id"], " ", effort["type"], " ", shown["model_effort_source"], " v", shown["version"])
}

func (p *payers) effortOf(session string) string {
	p.c.t.Helper()
	return effortShown(objectOf(p.c.t, "read the Session", p.c.call(http.MethodGet, "/v1/sessions/"+session, apiKey(p.key), nil), http.StatusOK)["agent"])
}

func atLevel(model, level string) map[string]any {
	return map[string]any{"id": model, "effort": level}
}

func historyOf(t *testing.T, arrival providerArrival) []string {
	t.Helper()
	received, err := wireReader{}.providerReceived(arrival.Route, arrival.Body)
	if err != nil {
		t.Fatalf("read the request of %s: %v", arrival.Expectation, err)
	}
	var history []string
	for _, part := range received {
		if part.kind == "text" {
			history = append(history, part.role+": "+part.text)
		}
	}
	return history
}

func TestTwoSessionsOfOneAgentKeepTheirOwnEffortAndHistoryAcrossANewVersionARotatedKeyAnEmptyAccountAndALostRuntime(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t, "TETRAL_AGENT_CONTROLLER_MAX_OPEN_SUBAGENTS=9")
	c, toRuntime := v.c, v.reachTheRuntimeThroughARelay()
	p := c.payersOf(v.key, map[string][2]string{"a": {"deepseek", keyOfA}, "b": {"deepseek", keyOfB}, "reader": {"openai", keyOfTheOther}})
	solver := c.createAgentAs(v.key, map[string]any{"name": "solver", "model": atLevel(deepseekModel, "low")})
	reader := c.createAgentAs(v.key, map[string]any{"name": "reader", "model": map[string]any{"id": lunaModel, "effort": map[string]any{"type": "none"}}})
	lead := c.createAgentAs(v.key, map[string]any{"name": "lead", "model": atLevel(deepseekModel, "high"), "multiagent": subAgents("enabled", solver, reader, map[string]any{"type": "self"})})
	selected := map[string]string{"deepseek": "a", "openai": "reader"}
	s := p.session(lead, selected, nil)
	overridden := map[string]any{"agent": map[string]any{"type": "agent_with_overrides", "id": lead, "version": 1, "model": atLevel(deepseekModel, "max")}, "vault_ids": p.vaults, "providers": p.choose(selected)}
	made := objectOf(t, "create T", c.call(http.MethodPost, "/v1/sessions", withIdempotencyKey(v.key, "the-session-t"), overridden), http.StatusOK)
	tt := made["id"].(string)

	want, received := map[string]string{}, func(id string) providerArrival {
		t.Helper()
		return v.provider.reached(id, "finished", 60*time.Second)
	}
	const chat, responses = "https://api.deepseek.com/chat/completions ", "https://api.openai.com/v1/responses "
	expect := func(id, thread, contains, sent string, held bool, answer providerAnswer) {
		t.Helper()
		want[id] = sent
		v.provider.expect(providerExpectation{ID: id, Thread: thread, Contains: contains, Held: held, Answer: answer})
	}
	turns := map[string]int{}
	turn := func(session, message, sent string) providerArrival {
		t.Helper()
		expect(message, "", message, sent, false, textReply("answered "+message))
		c.sendMessage(v.key, session, message)
		arrival := received(message)
		turns[session]++
		c.awaitIdle(v.key, session, turns[session])
		return arrival
	}
	atA, atRotated, atB := chat+keyOfA+" deepseek-flash ", chat+keyOfARotated+" deepseek-flash ", chat+keyOfB+" deepseek-flash "
	turn(s, "S opens", atA+"high")
	turn(tt, "T opens", atA+"max")

	expect("T is held", "", "T is held", atA+"max", true, textReply("answered T is held"))
	c.sendMessage(v.key, tt, "T is held")
	v.provider.reached("T is held", "arrived", 30*time.Second)
	objectOf(t, "publish the second version", c.call(http.MethodPost, "/v1/agents/"+lead, apiKey(v.key), map[string]any{"version": 1, "model": atLevel(deepseekModel, "low")}), http.StatusOK)
	latest := p.session(lead, selected, nil)
	for session, shows := range map[string]string{s: deepseekModel + " high explicit v1", tt: deepseekModel + " max explicit v1", latest: deepseekModel + " low explicit v2"} {
		if got := p.effortOf(session); got != shows {
			t.Fatalf("after the second version a Session shows %s; want %s", got, shows)
		}
	}
	p.switches(s, "deepseek", "b")
	turn(s, "S pays with B", atB+"high")
	p.switches(s, "deepseek", "a")
	p.mayNotSwitchYet("while T is held", tt, "deepseek", "b")

	helpers := []string{"inline", "self", "solver", "reader"}
	expect("S splits", "main", "S splits", atA+"high", false, calls(spawn("inline", map[string]any{"fork_turns": "none"}), spawn("self", map[string]any{"agent": "lead", "fork_turns": "none"}),
		spawn("solver", map[string]any{"agent": "solver"}), spawn("reader", map[string]any{"agent": "reader"})))
	for _, helper := range helpers {
		sent := map[string]string{"solver": atA + "low", "reader": responses + keyOfTheOther + " gpt-6-luna none"}[helper]
		if sent == "" {
			sent = atA + "high"
		}
		expect("S's "+helper, helper, "do the part of "+helper, sent, false, textReply("Done by "+helper+"."))
	}
	expect("S waits", "main", "do the part of reader", atA+"high", false, calls(about("wait_agent", "inline"), about("wait_agent", "self"), about("wait_agent", "solver"), about("wait_agent", "reader")))
	expect("S ends", "main", "Done by reader.", atA+"high", true, textReply("All are done."))
	expect("S notes", "main", "All are done.", atA+"high", false, textReply("Noted."))
	answers := toRuntime.holdEvery("AcceptAgentMail", answersOf())
	c.sendMessage(v.key, s, "S splits")
	v.provider.reached("S ends", "arrived", 60*time.Second)
	answers.release()
	c.awaitMailsTakenByTheMainThread(s, 4)
	v.provider.release("S ends")
	received("S notes")
	c.awaitRest(v.key, s)
	var threads []string
	for _, thread := range c.threads(v.key, s) {
		threads = append(threads, effortShown(thread["agent"]))
	}
	slices.Sort(threads)
	if got := strings.Join(threads, ", "); strings.Count(got, deepseekModel+" high explicit") != 3 || strings.Count(got, deepseekModel+" low explicit v1") != 1 || strings.Count(got, lunaModel+" none explicit v1") != 1 {
		t.Errorf("the threads of S show %s; want its own effort on its main thread, its inline helper and its copy, and each listed helper's own", got)
	}
	v.provider.release("T is held")
	received("T is held")
	turns[tt]++
	c.awaitIdle(v.key, tt, turns[tt])

	expect("S is held", "main", "S is held", atA+"high", true, textReply("answered S is held"))
	c.sendMessage(v.key, s, "S is held")
	v.provider.reached("S is held", "arrived", 30*time.Second)
	objectOf(t, "rotate A", c.call(http.MethodPost, "/v1/vaults/"+p.credential["vault of a"]+"/credentials/"+p.credential["a"], apiKey(v.key), map[string]any{"auth": map[string]any{"token": keyOfARotated}}), http.StatusOK)
	expect("T finds A empty", "", "T finds A empty", atRotated+"max", false, refusedWith(402, map[string]any{"type": "unknown_error", "code": "invalid_request_error", "message": "Insufficient Balance"}))
	c.sendMessage(v.key, tt, "T finds A empty")
	received("T finds A empty")
	turns[tt]++
	c.awaitIdle(v.key, tt, turns[tt])
	if lines := transcript(c.sessionEvents(v.key, tt)); !slices.Contains(lines, "session.error model_request_failed_error: The provider account of the Session's credential has no quota or credit left.") {
		t.Fatalf("the turn on the empty account ended with %q", lines)
	}
	before := len(v.provider.arrivals())
	p.switches(tt, "deepseek", "b")
	if got, asked := p.effortOf(tt), len(v.provider.arrivals())-before; got != deepseekModel+" max explicit v1" || asked != 0 {
		t.Fatalf("after its switch T shows %s and %d models were asked; want its version and effort kept and none asked", got, asked)
	}
	again := objectOf(t, "ask for T again", c.call(http.MethodPost, "/v1/sessions", withIdempotencyKey(v.key, "the-session-t"), overridden), http.StatusOK)
	if again["id"] != tt || effortShown(again["agent"]) != deepseekModel+" max explicit v1" || !reflect.DeepEqual(again["providers"], p.choose(map[string]string{"deepseek": "b", "openai": "reader"})) {
		t.Fatalf("the request that made T answers %v on %v; want T as it stands", again["id"], again["providers"])
	}
	overridden["agent"].(map[string]any)["model"] = atLevel(deepseekModel, "low")
	if other := c.callMeantToBeRefused(http.MethodPost, "/v1/sessions", withIdempotencyKey(v.key, "the-session-t"), overridden); other.status != http.StatusConflict {
		t.Fatalf("the key of T's request with another effort: %d %s; want 409", other.status, other.body)
	}

	goesOn := turn(tt, "T goes on", atB+"max")
	if got, want := historyOf(t, goesOn), []string{"user: T opens", "assistant: answered T opens", "user: T is held", "assistant: answered T is held", "user: T finds A empty", "user: T goes on"}; !reflect.DeepEqual(got, want) {
		t.Errorf("after its switch T asked B with\n%q\nwant all it said before\n%q", got, want)
	}
	expect("T asks its helpers", "main", "T asks its helpers", atB+"max", false, calls(spawn("solver", map[string]any{"agent": "solver"}), spawn("reader", map[string]any{"agent": "reader"})))
	expect("T's solver", "solver", "do the part of solver", atB+"low", false, textReply("Solved for T."))
	expect("T's reader", "reader", "do the part of reader", responses+keyOfTheOther+" gpt-6-luna none", false, textReply("Read for T."))
	expect("T waits", "main", "do the part of reader", atB+"max", false, calls(about("wait_agent", "solver"), about("wait_agent", "reader")))
	expect("T ends", "main", "Read for T.", atB+"max", true, textReply("Both are done."))
	expect("T notes", "main", "Both are done.", atB+"max", false, textReply("Noted for T."))
	answers = toRuntime.holdEvery("AcceptAgentMail", answersOf())
	c.sendMessage(v.key, tt, "T asks its helpers")
	v.provider.reached("T ends", "arrived", 60*time.Second)
	answers.release()
	c.awaitMailsTakenByTheMainThread(tt, 2)
	v.provider.release("T ends")
	received("T notes")
	c.awaitRest(v.key, tt)
	v.provider.release("S is held")
	received("S is held")
	c.awaitRest(v.key, s)
	rests := func(session, message, sent string) {
		t.Helper()
		expect(message, "main", message, sent, false, textReply("answered "+message))
		c.sendMessage(v.key, session, message)
		received(message)
		c.awaitAnsweredLast(v.key, session, "answered "+message)
	}
	rests(s, "S goes on", atRotated+"high")

	v.killRuntime()
	v.startRuntime()
	rests(s, "S on the next Runtime", atRotated+"high")
	rests(tt, "T on the next Runtime", atB+"max")

	got := map[string]string{}
	for _, arrival := range v.provider.arrivals() {
		if _, twice := got[arrival.Expectation]; twice {
			t.Errorf("%s was asked twice", arrival.Expectation)
		}
		got[arrival.Expectation] = sentTo(t, arrival)
	}
	for id, sent := range want {
		if got[id] != sent {
			t.Errorf("%s reached\n%s\nwant\n%s", id, got[id], sent)
		}
	}
	if len(got) != len(want) {
		t.Errorf("the models were asked %d times; want %d", len(got), len(want))
	}
}

func (c *engineChain) holdsAChangeOfCredentials(session string) (unfinished bool) {
	c.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	opened, err := dbconnect.OpenDSN(ctx, c.databaseURL, "", "")
	if err != nil {
		c.t.Fatal(err)
	}
	defer func() { _ = opened.Client.Close() }()
	owner := c.workspaceOf(session)
	if err := opened.Client.WithWorkspaceTx(ctx, owner, "test.unfinished_work", func(tx *dbconnect.Tx) error {
		unfinished, err = runtimecontrol.SessionHasUnfinishedWorkTx(ctx, tx, owner, session)
		return err
	}); err != nil {
		c.t.Fatal(err)
	}
	return unfinished
}

func (c *engineChain) awaitAnsweredLast(key, session, reply string) {
	c.t.Helper()
	c.eventually("the Session rests after "+reply, 30*time.Second, func() (bool, string) {
		lines := transcript(c.sessionEvents(key, session))
		at := slices.Index(lines, "agent.message "+reply)
		return at >= 0 && slices.Contains(lines[at:], "session.status_idle end_turn"), fmt.Sprint(lines)
	})
}

func TestACredentialIsSwitchedOnlyWhenNoSummaryCommandOrApprovalOfTheSessionCanStillAskAModel(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c, toRuntime := v.c, v.reachTheRuntimeThroughARelay()
	p := c.payersOf(v.key, map[string][2]string{"a": {"deepseek", keyOfA}, "b": {"deepseek", keyOfB}, "claude a": {"anthropic", keyOfA}, "claude b": {"anthropic", keyOfB}})
	onA := map[string]string{"deepseek": "a"}
	paying := map[string][2]string{}
	windowed := c.createAgentAs(v.key, map[string]any{"name": "windowed", "model": map[string]any{"id": anthropicModel, "context_window_tokens": 64_000}})
	atMax := map[string]any{"type": "agent_with_overrides", "id": windowed, "model": atLevel(anthropicModel, "max")}

	summarizes := func(name string) string {
		t.Helper()
		session := p.session(atMax, map[string]string{"anthropic": "claude a"}, nil)
		paying[name] = [2]string{"anthropic", "claude b"}
		v.provider.expect(providerExpectation{ID: name + " opens", Route: "anthropic-messages", Contains: "first of " + name, Answer: reportedReply("opened "+name, 42_000)})
		c.sendMessage(v.key, session, "first of "+name)
		c.awaitIdle(v.key, session, 1)
		v.provider.expect(providerExpectation{ID: name + " summary", Contains: firstSummaryPrompt, Held: true, Answer: textReply("## Objective\nKeep the notes of " + name + ".")})
		v.provider.expect(providerExpectation{ID: name + " goes on", Route: "anthropic-messages", Contains: "second of " + name, Answer: reportedReply("went on "+name, 43_000)})
		c.sendMessage(v.key, session, "second of "+name)
		if arrival := v.provider.reached(name+" summary", "arrived", 30*time.Second); arrival.Credential != keyOfA || wireEffort(t, arrival) != "max" {
			t.Fatalf("the summary of %s was asked with %s at %q; want A at max", name, arrival.Credential, wireEffort(t, arrival))
		}
		v.provider.reached(name+" goes on", "finished", 30*time.Second)
		c.awaitIdle(v.key, session, 2)
		p.mayNotSwitchYet("while a summary of the idle Session "+name+" is asked for", session, "anthropic", "claude b")
		return session
	}
	paysWithB := func(name, session string) {
		t.Helper()
		if by, stated := paying[name]; stated {
			p.switches(session, by[0], by[1])
		} else {
			p.switches(session, "deepseek", "b")
		}
		v.provider.expect(providerExpectation{ID: name + " on B", Credential: keyOfB, Contains: "third of " + name, Answer: textReply("went on " + name + " with B")})
		c.sendMessage(v.key, session, "third of "+name)
		v.provider.reached(name+" on B", "finished", 60*time.Second)
		c.awaitAnsweredLast(v.key, session, "went on "+name+" with B")
	}

	whole := summarizes("whole")
	if answer := p.edit(whole, map[string]any{"title": "renamed while summarized", "metadata": map[string]any{"round": "two"}}); answer.status != http.StatusOK || !strings.Contains(string(answer.body), "renamed while summarized") {
		t.Fatalf("a new title while the Session is summarized: %d %s", answer.status, answer.body)
	}
	v.provider.release("whole summary")
	c.awaitSummaries(whole, "background stored")
	paysWithB("whole", whole)
	if got := c.summariesOf(whole); !slices.Equal(got, []string{"background swapped"}) {
		t.Fatalf("after the switch the summary asked on A is %q; want it taken in", got)
	}

	lost := summarizes("lost")
	v.killRuntime()
	v.startRuntime()
	c.eventually("the Session whose summary ended with its Runtime may switch", 90*time.Second, func() (bool, string) {
		answer := p.edit(lost, map[string]any{"providers": p.choose(map[string]string{"anthropic": "claude b"})})
		return answer.status == http.StatusOK, fmt.Sprint(answer.status, " ", string(answer.body))
	})
	v.provider.expect(providerExpectation{ID: "lost is summarized again", Credential: keyOfB, Contains: firstSummaryPrompt, Answer: textReply("## Objective\nKeep the notes of lost.")})
	paysWithB("lost", lost)
	if arrival := v.provider.reached("lost is summarized again", "finished", 30*time.Second); wireEffort(t, arrival) != "max" {
		t.Fatalf("the summary asked on B is at %q; want max", wireEffort(t, arrival))
	}

	helped := withToolsAndSubAgents("mailing", "always_allow")
	helped["model"] = deepseekModel
	mailing := p.session(c.createAgentAs(v.key, helped), onA, nil)
	v.provider.expect(providerExpectation{ID: "spawns", Thread: "main", Contains: "first of mailing", Answer: calls(spawn("child", map[string]any{"fork_turns": "none"}))})
	v.provider.expect(providerExpectation{ID: "spawned", Thread: "main", Contains: "do the part of child", Answer: textReply("It works.")})
	v.provider.expect(providerExpectation{ID: "works", Thread: "child", Held: true, Answer: textReply("Done by child.")})
	v.provider.expect(providerExpectation{ID: "reads its mail", Thread: "main", Credential: keyOfA, Contains: "Done by child.", Answer: textReply("Read.")})
	mail := toRuntime.holdEvery("AcceptAgentMail", answersOf())
	t.Cleanup(mail.release)
	c.sendMessage(v.key, mailing, "first of mailing")
	v.provider.reached("spawned", "finished", 30*time.Second)
	v.provider.reached("works", "arrived", 30*time.Second)
	p.mayNotSwitchYet("while a child works", mailing, "deepseek", "b")
	v.provider.release("works")
	c.awaitStoredChildren(mailing, "child idle")
	mail.await(30 * time.Second)
	p.mayNotSwitchYet("while the child's answer is on its way", mailing, "deepseek", "b")
	mail.release()
	v.provider.reached("reads its mail", "finished", 30*time.Second)
	c.awaitIdle(v.key, mailing, 2)
	paysWithB("mailing", mailing)

	laptop := c.connectMachine(v.key, "laptop")
	computers := map[string]any{"computers": []any{onTheLaptop(laptop)}}
	asking := func(name, policy string) (string, string) {
		t.Helper()
		agent := withToolsAndSubAgents(name, policy)
		agent["model"] = deepseekModel
		request := map[string]any{"agent": c.createAgentAs(v.key, agent), "vault_ids": p.vaults, "providers": p.choose(onA), "computers": computers["computers"]}
		session, ids := c.createSessionWith(v.key, request)
		return session, ids[0]
	}

	serving, computer := asking("serving", "always_allow")
	v.provider.expect(providerExpectation{ID: "serves", Contains: "first of serving", Answer: calls(callOf("exec_command", map[string]any{"cmd": "serve", "computer_id": computer}))})
	v.provider.expect(providerExpectation{ID: "serving", Contains: "it is up", Answer: textReply("It runs.")})
	c.sendMessage(v.key, serving, "first of serving")
	server := laptop.plays(enginetest.CaseRanThenEnded, laptop.nextTool(30*time.Second))
	server.keepsRunning("it is up\n")
	c.awaitIdle(v.key, serving, 1)
	p.mayNotSwitchYet("while a command runs whose end asks the model", serving, "deepseek", "b")
	v.provider.expect(providerExpectation{ID: "told of the end", Credential: keyOfA, Contains: "has ended", Held: true, Answer: textReply("It ended.")})
	server.ends(2, 0, "bye\n")
	v.provider.reached("told of the end", "arrived", 30*time.Second)
	p.mayNotSwitchYet("while the end of the command is answered", serving, "deepseek", "b")
	v.provider.release("told of the end")
	c.awaitIdle(v.key, serving, 2)
	paysWithB("serving", serving)

	waiting, computer := asking("waiting", "always_ask")
	v.provider.expect(providerExpectation{ID: "asks", Contains: "first of waiting", Answer: calls(callOf("exec_command", map[string]any{"cmd": "make", "computer_id": computer}))})
	c.sendMessage(v.key, waiting, "first of waiting")
	c.eventually("the Session waits for an approval", 30*time.Second, func() (bool, string) {
		last := lastStatusOf(transcript(c.sessionEvents(v.key, waiting)))
		return last == "session.status_idle requires_action", last
	})
	p.mayNotSwitchYet("while an approval is awaited", waiting, "deepseek", "b")
	c.interrupt(v.key, waiting)
	c.eventually("the interrupt has settled", 30*time.Second, func() (bool, string) {
		last := lastStatusOf(transcript(c.sessionEvents(v.key, waiting)))
		return last == "session.status_idle end_turn", last
	})
	paysWithB("waiting", waiting)
	laptop.wasSentNoOtherTool()
}

func TestAClosedChildWhoseNoticeWaitsForItsReopeningHoldsNoSwitchBackAndIsReopenedOnTheNewCredential(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	p := c.payersOf(v.key, map[string][2]string{"a": {"deepseek", keyOfA}, "b": {"deepseek", keyOfB}})
	laptop := c.connectMachine(v.key, "laptop")
	agent := withToolsAndSubAgents("lead", "always_allow")
	agent["model"] = atLevel(deepseekModel, "low")
	session, computers := c.createSessionWith(v.key, map[string]any{"agent": c.createAgentAs(v.key, agent), "vault_ids": p.vaults,
		"providers": p.choose(map[string]string{"deepseek": "a"}), "computers": []any{onTheLaptop(laptop)}})
	main := func(id, contains string, answer providerAnswer) {
		v.provider.expect(providerExpectation{ID: id, Thread: "main", Contains: contains, Answer: answer})
	}
	main("opens", "start it", calls(spawn("child", map[string]any{"fork_turns": "none"})))
	main("opened", "do the part of child", textReply("Opened."))
	v.provider.expect(providerExpectation{ID: "serves", Thread: "child", Answer: calls(callOf("exec_command", map[string]any{"cmd": "serve", "computer_id": computers[0]}))})
	v.provider.expect(providerExpectation{ID: "started", Thread: "child", Contains: "it is up", Answer: textReply("Started.")})
	main("noted", "Started.", textReply("Noted."))
	c.sendMessage(v.key, session, "start it")
	server := laptop.plays(enginetest.CaseRanThenEnded, laptop.nextTool(30*time.Second))
	server.keepsRunning("it is up\n")
	v.provider.reached("noted", "finished", 60*time.Second)
	c.awaitRest(v.key, session)
	p.mayNotSwitchYet("while the open child's command runs", session, "deepseek", "b")

	main("closes", "close it", calls(about("close_agent", "child")))
	main("closed", "status: closed_for_runtime", textReply("Closed."))
	c.sendMessage(v.key, session, "close it")
	v.provider.reached("closed", "finished", 60*time.Second)
	c.awaitStoredChildren(session, "child closed_for_runtime")
	server.ends(2, 0, "bye\n")
	c.eventually("the end of the closed child's command waits for its reopening", 30*time.Second, func() (bool, string) {
		got := c.notifications(session)
		return reflect.DeepEqual(got, []string{"parked"}), fmt.Sprint(got)
	})
	c.awaitRest(v.key, session)
	p.switches(session, "deepseek", "b")

	main("reopens", "reopen it", calls(about("resume_agent", "child")))
	main("reopened", "reopen it", textReply("Reopened."))
	v.provider.expect(providerExpectation{ID: "sees", Thread: "child", Contains: "has ended", Answer: textReply("Seen.")})
	main("done", "Seen.", textReply("Done."))
	c.sendMessage(v.key, session, "reopen it")
	v.provider.reached("done", "finished", 60*time.Second)
	c.awaitRest(v.key, session)
	for _, arrival := range v.provider.arrivals() {
		want := keyOfA
		if slices.Contains([]string{"reopens", "reopened", "sees", "done"}, arrival.Expectation) {
			want = keyOfB
		}
		if arrival.Credential != want || wireEffort(t, arrival) != "low" {
			t.Errorf("%s was asked with %s at %q; want %s at low", arrival.Expectation, arrival.Credential, wireEffort(t, arrival), want)
		}
	}
}

func TestAMessageAndASwitchAtTheSameMomentLeaveTheWholeTurnOnTheCredentialOfWhicheverCameFirst(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t)
	c := v.c
	p := c.payersOf(v.key, map[string][2]string{"a": {"deepseek", keyOfA}, "b": {"deepseek", keyOfB}})
	agent := c.createAgentOf(v.key, "racing", deepseekModel)
	came := map[int]int{}
	for round := range 12 {
		message := fmt.Sprintf("message %d", round)
		session := p.session(agent, map[string]string{"deepseek": "a"}, nil)
		v.provider.expect(providerExpectation{ID: message, Contains: message, Held: true, Answer: textReply("answered " + message)})
		start := make(chan struct{})
		var both sync.WaitGroup
		var edited publicAnswer
		both.Go(func() {
			<-start
			c.sendMessage(v.key, session, message)
		})
		both.Go(func() {
			<-start
			time.Sleep(time.Duration(round%4) * time.Millisecond)
			edited = p.edit(session, map[string]any{"providers": p.choose(map[string]string{"deepseek": "b"})})
		})
		close(start)
		both.Wait()
		arrival := v.provider.reached(message, "arrived", 30*time.Second)
		want, known := map[int]string{http.StatusOK: keyOfB, http.StatusConflict: keyOfA}[edited.status]
		if !known || arrival.Credential != want {
			t.Fatalf("round %d: the switch was answered %d %s and the turn was asked with %s; want a switch that came first to carry the turn and one that came second refused", round, edited.status, edited.body, arrival.Credential)
		}
		came[edited.status]++
		v.provider.release(message)
		c.awaitIdle(v.key, session, 1)
	}
	t.Logf("the switch came first %d times and second %d times", came[http.StatusOK], came[http.StatusConflict])
	if got := len(v.provider.arrivals()); got != 12 {
		t.Fatalf("the model was asked %d times; want once for each message", got)
	}
}
