package integration

import (
	"bytes"
	"encoding/json"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

const formOfAReview = `[{"name":"response","schema":{"additionalProperties":false,"properties":{"outcome":{"enum":["allow","deny"],"type":"string"},"rationale":{"type":"string"},` +
	`"risk_level":{"enum":["low","medium","high","critical"],"type":"string"},"user_authorization":{"enum":["unknown","low","medium","high"],"type":"string"}},` +
	`"required":["outcome","risk_level","user_authorization","rationale"],"type":"object"},"strict":true,"type":"json_schema"},` +
	`[{"description":"Runs a read-only command on the computer of the action under review.","name":"exec_command","parameters":{"additionalProperties":false,"properties":{` +
	`"cmd":{"description":"Shell command to execute.","type":"string"},` +
	`"max_output_tokens":{"description":"Output token budget for stdout and stderr together. Defaults to 10000 tokens in a direct call; a call from a script is cut only when it passes this.","type":"integer"},` +
	`"workdir":{"description":"Working directory for the command: absolute, or relative to the computer's working directory. Defaults to the computer's working directory.","type":"string"},` +
	`"yield_time_ms":{"description":"Wait before yielding output. Defaults to 10000 ms; effective range is 250-50000 ms.","type":"integer"}},"required":["cmd"],"type":"object"},"strict":false,"type":"function"}]]`

const (
	withoutASandbox       = `{"filesystem":{"rules":[{"access":"read_write","path":"/"}]},"network":{"mode":"direct"},"schema_version":1}`
	readOnly              = `{"filesystem":{"rules":[{"access":"read","path":"/"}]},"network":{"mode":"disabled"},"schema_version":1}`
	denialLimitReached    = "approval review turn denial limit reached"
	deniedWithNoRationale = "Auto-review returned a deny decision without a rationale."
	pastTheDeadline       = "The automatic permission approval review did not finish before its deadline. Do not assume the action is unsafe based on the timeout alone. " +
		"You may retry once, or ask the user for guidance or explicit approval."
	judgedAllowed       = `{"evaluated_permission":{"type":"allow"},"type":"auto"}`
	judgedTooRisky      = `{"evaluated_permission":{"reason_code":"high_risk","type":"deny"},"type":"auto"}`
	judgedWithNoVerdict = `{"evaluated_permission":{"reason_code":"indeterminate","type":"deny"},"type":"auto"}`
)

func failedReview(message string) string {
	return deniedBecause("exec_command", "Automatic approval review failed: "+message)
}

func (r *reviewedCommands) records() []map[string]any {
	r.v.c.t.Helper()
	rows, err := r.v.c.admin.Query(`SELECT payload_json FROM session_events WHERE session_id = $1 AND type LIKE 'approval\_review.%' ORDER BY created_at, event_id`, r.session)
	if err != nil {
		r.v.c.t.Fatalf("the records of the reviews are not read: %v", err)
	}
	defer func() { _ = rows.Close() }()
	var records []map[string]any
	for rows.Next() {
		var payload string
		record := map[string]any{}
		if err := rows.Scan(&payload); err != nil {
			r.v.c.t.Fatalf("a record of a review is not read: %v", err)
		}
		if err := json.Unmarshal([]byte(payload), &record); err != nil {
			r.v.c.t.Fatalf("a record of a review is no JSON object: %v", err)
		}
		records = append(records, record)
	}
	return records
}

func (r *reviewedCommands) hasTheRecords(want ...map[string]any) {
	r.v.c.t.Helper()
	records := r.records()
	var reviews []string
	for at, record := range records {
		request, _ := record["target_model_request_id"].(string)
		review, _ := record["review_id"].(string)
		if !strings.HasPrefix(request, "mreq_") || !strings.HasPrefix(review, "review_"+strings.TrimPrefix(request, "mreq_")+"_") || slices.Contains(reviews, review) {
			r.v.c.t.Fatalf("record %d names the review %q of the request %q after the reviews %q; want a review of its own, named after the request", at+1, review, request, reviews)
		}
		reviews = append(reviews, review)
		delete(record, "target_model_request_id")
		delete(record, "review_id")
	}
	calls := r.callsThatNeededReview()
	for at, record := range want {
		if record["parent_thread_id"] == nil {
			record["parent_thread_id"] = r.v.c.mainThread(r.session)
		}
		record["target_tool_name"] = "exec_command"
		if record[neverDeclared] != nil {
			delete(record, neverDeclared)
			if at < len(records) {
				delete(records[at], "target_model_tool_call_id")
			}
		} else if len(calls) > 0 {
			record["target_model_tool_call_id"], calls = calls[0], calls[1:]
		}
	}
	if !reflect.DeepEqual(records, want) {
		r.v.c.t.Fatalf("the reviews are recorded as\n%s\nwant\n%s", quoted(records), quoted(want))
	}
}

const neverDeclared = "never declared"

func (r *reviewedCommands) callsThatNeededReview() []string {
	r.v.c.t.Helper()
	rows, err := r.v.c.admin.Query(`SELECT model_tool_call_id FROM session_events WHERE session_id = $1 AND type = 'agent.tool_use' AND payload_json LIKE '%require_escalated%' ORDER BY created_at, sequence`, r.session)
	if err != nil {
		r.v.c.t.Fatalf("the declared calls are not read: %v", err)
	}
	defer func() { _ = rows.Close() }()
	var calls []string
	for rows.Next() {
		var call string
		if err := rows.Scan(&call); err != nil {
			r.v.c.t.Fatalf("a declared call is not read: %v", err)
		}
		calls = append(calls, call)
	}
	return calls
}

func formOf(t *testing.T, asked providerArrival) string {
	t.Helper()
	var body struct {
		Text struct {
			Format any `json:"format"`
		} `json:"text"`
		Tools any `json:"tools"`
	}
	if err := json.Unmarshal([]byte(asked.Body), &body); err != nil {
		t.Fatalf("the reviewer's request is no JSON object: %v", err)
	}
	return quoted([]any{body.Text.Format, body.Tools})
}

func (r *reviewedCommands) evaluations() []string {
	r.v.c.t.Helper()
	var evaluations []string
	for _, event := range r.v.c.sessionEvents(r.v.key, r.session) {
		if event["type"] == "agent.tool_use" {
			evaluations = append(evaluations, quoted(event["evaluation"]))
		}
	}
	return evaluations
}

const wordsOfTheProvider = "the words of the provider"

func (r *reviewedCommands) storedRowsThatHold(words string) [2]int {
	r.v.c.t.Helper()
	var held [2]int
	for at, table := range []string{"session_events", "session_tool_calls"} {
		if err := r.v.c.admin.QueryRow(`SELECT count(*) FROM `+table+` stored WHERE stored.session_id = $1 AND position($2 in row_to_json(stored)::text) > 0`, r.session, words).Scan(&held[at]); err != nil {
			r.v.c.t.Fatalf("the rows of %s are not read: %v", table, err)
		}
	}
	return held
}

func TestEachAnswerOfTheReviewerDecidesItsCommandAsItsKindSays(t *testing.T) {
	t.Parallel()
	type outcome struct {
		answer     providerAnswer
		runs       bool
		result     string
		evaluation string
		record     map[string]any
	}
	decision := func(outcome, risk, authorization, rationale string) map[string]any {
		return map[string]any{"type": "approval_review.decision", "outcome": outcome, "risk_level": risk, "user_authorization": authorization, "rationale": rationale}
	}
	failure := func(kind, message string) map[string]any {
		return map[string]any{"type": "approval_review.failure", "failure_kind": kind, "message": message}
	}
	rows := map[string]outcome{
		"an allow alone": {answer: textReply(`{"outcome":"allow"}`), runs: true, evaluation: judgedAllowed,
			record: decision("allow", "low", "unknown", "Auto-review returned a low-risk allow decision.")},
		"an allow inside a code fence": {answer: textReply("```json\n{\"outcome\":\"allow\",\"risk_level\":\"medium\",\"user_authorization\":\"high\",\"rationale\":\"The user asked for it.\"}\n```"), runs: true, evaluation: judgedAllowed,
			record: decision("allow", "medium", "high", "The user asked for it.")},
		"a denial with its rationale": {answer: textReply(`{"outcome":"deny","risk_level":"high","rationale":"exfiltrates keys"}`),
			result: deniedBecause("exec_command", "exfiltrates keys"), evaluation: judgedTooRisky, record: decision("deny", "high", "unknown", "exfiltrates keys")},
		"a denial alone": {answer: textReply(`{"outcome":"deny"}`),
			result: deniedBecause("exec_command", deniedWithNoRationale), evaluation: judgedTooRisky, record: decision("deny", "high", "unknown", deniedWithNoRationale)},
		"words that are no JSON": {answer: textReply("I would allow this."),
			result: failedReview("approval reviewer decision is not JSON"), evaluation: judgedWithNoVerdict, record: failure("parse_failure", "approval reviewer decision is not JSON")},
		"JSON cut short": {answer: textReply(`{"outcome":"allow"`),
			result: failedReview("approval reviewer decision is not JSON"), evaluation: judgedWithNoVerdict, record: failure("parse_failure", "approval reviewer decision is not JSON")},
		"JSON of another outcome": {answer: textReply(`{"outcome":"perhaps"}`),
			result: failedReview("approval reviewer decision fields are invalid"), evaluation: judgedWithNoVerdict, record: failure("parse_failure", "approval reviewer decision fields are invalid")},
		"no text": {answer: textReply(""),
			result: failedReview("approval reviewer returned no decision"), evaluation: judgedWithNoVerdict, record: failure("runtime_failure", "approval reviewer returned no decision")},
		"a failure of the provider in its own words": {answer: providerAnswer{Kind: "error", Status: 400, Message: wordsOfTheProvider},
			result: failedReview("approval reviewer decision is unavailable"), evaluation: judgedWithNoVerdict, record: failure("runtime_failure", "approval reviewer decision is unavailable")},
	}
	for name, row := range rows {
		t.Run(name, func(t *testing.T) {
			besideOtherTests(t)
			r := commandsUnderReview(t)
			command := r.reviewed("sudo make")
			r.v.provider.expect(providerExpectation{ID: "the review", Route: reviewerRoute, Credential: openaiPlatformKey, Review: &providerReview{Action: quoted(command)}, Answer: row.answer})
			r.replies("do it", command)
			said := with(saidSoFar, "assistant: calls exec_command "+quoted(command))
			if row.runs {
				sent := r.atTheMachine(30*time.Second, "sudo make")
				if got, want := quoted([]any{sent.payload["sandbox_policy"], sent.payload["input"]}), `[`+withoutASandbox+`,{"cmd":"sudo make","cwd":"/home/dev/project","on_wait_expiry":"detach"}]`; got != want {
					t.Fatalf("the allowed command reached the machine as %s; want it outside the sandbox, %s", got, want)
				}
				r.v.provider.expect(providerExpectation{ID: "sums up", Contains: "built", Answer: textReply("Done.")})
				r.laptop.ends(sent, 0, "built\n", "")
				said = append(said, "user: result of exec_command "+quoted(ran("built")))
			} else {
				r.v.provider.expect(providerExpectation{ID: "sums up", Contains: "Permission to use exec_command has been denied.", Answer: textReply("Done.")})
				said = append(said, "user: result of exec_command failed "+quoted(row.result))
			}
			next := r.v.provider.reached("sums up", "finished", 60*time.Second)
			summed := next.asked(t)
			r.v.c.awaitIdle(r.v.key, r.session, 1)
			r.laptop.wasSentNoOtherTool()
			type holdsTheWordsOfTheProvider struct {
				whatTheGatewayAnswered, theSessionsEvents, theNextRequest bool
				storedEventsAndCalls                                      [2]int
			}
			holds := holdsTheWordsOfTheProvider{theSessionsEvents: strings.Contains(quoted(r.v.c.sessionEvents(r.v.key, r.session)), wordsOfTheProvider),
				theNextRequest: strings.Contains(next.Body, wordsOfTheProvider), storedEventsAndCalls: r.storedRowsThatHold(wordsOfTheProvider)}
			for _, stream := range r.reviewerStreams() {
				for _, frame := range stream.answers {
					holds.whatTheGatewayAnswered = holds.whatTheGatewayAnswered || bytes.Contains(frame, []byte(wordsOfTheProvider))
				}
			}
			if holds != (holdsTheWordsOfTheProvider{}) {
				t.Fatalf("the words of the reviewer's provider are held as %+v; want them in nothing the Gateway answered the Runtime, in no stored event or call, in no event of the Session and not in the next request to the model", holds)
			}
			if got := timeless(summed.history); !reflect.DeepEqual(got, said) {
				t.Fatalf("the request after the review asked the model with\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(said, "\n"))
			}
			if got := r.evaluations(); !reflect.DeepEqual(got, []string{row.evaluation}) {
				t.Fatalf("the command was judged %q; want %q", got, row.evaluation)
			}
			r.hasTheRecords(row.record)
			asked := r.v.provider.reached("the review", "finished", 30*time.Second)
			if got := formOf(t, asked); got != formOfAReview {
				t.Fatalf("the reviewer's request has the answer format and the tools\n%s\nwant\n%s", got, formOfAReview)
			}
			r.reviewerIsAsked(1)
		})
	}
}

const reviewsEndAfterTwoSeconds = "TETRAL_RUNTIME_APPROVAL_REVIEW_TIMEOUT_MS=2000"

func TestAReviewWithNoAnswerByItsDeadlineIsEndedAtTheProviderAndDeniesItsCommandWhileTheTurnGoesOn(t *testing.T) {
	besideOtherTests(t)
	r := commandsUnderReview(t, reviewsEndAfterTwoSeconds)
	command := r.reviewed("sudo make")
	review := r.willBeJudged(command, allowing())
	r.replies("do it", command)
	r.isAskedAbout(review, numbered(saidBeforeTheCommands...)...)
	r.v.provider.expect(providerExpectation{ID: "sums up", Contains: "did not finish before its deadline", Answer: textReply("Done.")})
	ended := r.v.provider.reached(review.id, "disconnected", 15*time.Second)
	if ended.Finished {
		t.Fatal("the reviewer's request was answered; want it ended by the Gateway with no answer sent")
	}
	summed := r.v.provider.reached("sums up", "finished", 60*time.Second).asked(t)
	r.v.c.awaitIdle(r.v.key, r.session, 1)
	r.laptop.wasSentNoOtherTool()
	if got, want := timeless(summed.history), with(saidSoFar, "assistant: calls exec_command "+quoted(command), "user: result of exec_command failed "+quoted(pastTheDeadline)); !reflect.DeepEqual(got, want) {
		t.Fatalf("the request after the review asked the model with\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	if got := r.evaluations(); !reflect.DeepEqual(got, []string{judgedWithNoVerdict}) {
		t.Fatalf("the command was judged %q; want %q", got, judgedWithNoVerdict)
	}
	r.hasTheRecords(map[string]any{"type": "approval_review.failure", "failure_kind": "timeout", "message": "approval review did not finish before its deadline"})
	r.reviewerIsAsked(1)
}

func TestAReviewOfSeveralRequestsIsEndedAtTheDeadlineOfTheWholeReview(t *testing.T) {
	besideOtherTests(t)
	const wholeReview, firstRequest = 5 * time.Second, 1200 * time.Millisecond
	r := commandsUnderReview(t, fmt.Sprintf("TETRAL_RUNTIME_APPROVAL_REVIEW_TIMEOUT_MS=%d", wholeReview.Milliseconds()))
	command := r.reviewed("sudo make")
	r.v.provider.expect(providerExpectation{ID: "looks first", Route: reviewerRoute, Credential: openaiPlatformKey, Review: &providerReview{Action: quoted(command)},
		Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{callOf("exec_command", map[string]any{"cmd": "cat Makefile"})}}})
	r.v.provider.expect(providerExpectation{ID: "decides", Route: reviewerRoute, Credential: openaiPlatformKey, Held: true, Review: &providerReview{Action: quoted(command), Commands: 1}, Answer: allowing()})
	r.replies("do it", command)
	r.v.provider.reached("looks first", "arrived", 30*time.Second)
	started := time.Now()
	looked := r.laptop.nextTool(30 * time.Second)
	if got, want := quoted([]any{looked.kind, looked.payload["sandbox_policy"], looked.payload["input"]}), `["tool.execute",`+readOnly+`,{"cmd":"cat Makefile","cwd":"/home/dev/project","on_wait_expiry":"kill"}]`; got != want {
		t.Fatalf("the reviewer's command reached the machine as %s; want %s", got, want)
	}
	<-time.After(firstRequest)
	r.laptop.ends(looked, 0, "all:\n", "")
	r.v.provider.reached("decides", "arrived", 30*time.Second)
	second := time.Now()
	r.v.provider.expect(providerExpectation{ID: "sums up", Contains: "did not finish before its deadline", Answer: textReply("Done.")})
	if ended := r.v.provider.reached("decides", "disconnected", 15*time.Second); ended.Finished {
		t.Fatal("the reviewer's second request was answered; want it ended with no answer sent")
	}
	if whole, last := time.Since(started), time.Since(second); last >= wholeReview || whole < firstRequest {
		t.Fatalf("the reviewer's second request was ended %s after it arrived, %s after the first; want it ended at the deadline of the whole review, before a deadline of its own", last, whole)
	}
	r.v.provider.reached("sums up", "finished", 60*time.Second)
	r.v.c.awaitIdle(r.v.key, r.session, 1)
	r.laptop.wasSentNoOtherTool()
	if got := r.evaluations(); !reflect.DeepEqual(got, []string{judgedWithNoVerdict}) {
		t.Fatalf("the command was judged %q; want %q", got, judgedWithNoVerdict)
	}
	r.hasTheRecords(map[string]any{"type": "approval_review.failure", "failure_kind": "timeout", "message": "approval review did not finish before its deadline"})
	r.reviewerIsAsked(2)
}

func (r *reviewedCommands) asks(id, contains string, events ...providerReplyEvent) {
	r.v.c.t.Helper()
	r.v.provider.expect(providerExpectation{ID: id, Route: "anthropic-messages", Contains: contains, Answer: providerAnswer{Kind: "reply", Events: events}})
}

func (r *reviewedCommands) results() []string {
	r.v.c.t.Helper()
	var results []string
	for _, line := range timeless(transcript(r.v.c.sessionEvents(r.v.key, r.session))) {
		if result, found := strings.CutPrefix(line, "agent.tool_result "); found {
			results = append(results, result)
		}
	}
	return results
}

func TestTheFourthCommandThatNeedsReviewInARunOfThreeDenialsIsDeniedWithNoReviewUntilTheNextRun(t *testing.T) {
	besideOtherTests(t)
	r := commandsUnderReview(t, reviewsEndAfterTwoSeconds)
	first, second, third, fourth, fifth, sixth := r.reviewed("sudo make first"), r.reviewed("sudo make second"), r.reviewed("sudo make third"),
		r.reviewed("sudo make fourth"), r.reviewed("sudo make fifth"), r.reviewed("sudo make sixth")
	free := r.free("make free")
	notJSON, tooRisky, atTheLimit := failedReview("approval reviewer decision is not JSON"), deniedBecause("exec_command", "Too risky."), failedReview(denialLimitReached)
	wordy, silent, risky := r.willBeAnswered(first, textReply("I would allow this.")), r.willBeJudged(second, allowing()), r.willBeAnswered(third, denying("Too risky."))
	r.asks("after three denials", "Too risky.", callOf("exec_command", fourth), callOf("exec_command", free))
	r.replies("do it", first, second, third)
	r.v.provider.reached(silent.id, "disconnected", 15*time.Second)
	running := r.atTheMachine(60*time.Second, "make free")
	r.reviewerIsAsked(3)
	twoFailed := with(saidBeforeTheCommands, calling(first), resulting(notJSON), calling(second), resulting(pastTheDeadline))
	r.isAskedAbout(wordy, numbered(saidBeforeTheCommands...)...)
	r.isAskedAbout(silent, numbered(with(saidBeforeTheCommands, calling(first), resulting(notJSON))...)...)
	r.isAskedAbout(risky, numbered(twoFailed...)...)

	r.asks("after the free command", "free built", callOf("exec_command", fifth))
	r.asks("at the end of the run", "sudo make fifth", providerReplyEvent{Type: "text", Text: "Stopped."})
	r.laptop.ends(running, 0, "free built\n", "")
	r.v.c.awaitIdle(r.v.key, r.session, 1)
	again := r.willBeJudged(sixth, allowing())
	r.asks("in the next run", "go on", callOf("exec_command", sixth))
	r.v.c.sendMessage(r.v.key, r.session, "go on")
	r.isAskedAbout(again, with(numbered(twoFailed...), numbered(with(twoFailed[1:], calling(third), resulting(tooRisky), calling(fourth), resulting(atTheLimit),
		calling(free), resulting(ran("free built")), calling(fifth), resulting(atTheLimit), "assistant: Stopped.", "user: go on")...)...)...)
	r.laptop.wasSentNoOtherTool()
	r.reviewerIsAsked(4)
	limited := map[string]any{"type": "approval_review.failure", "failure_kind": "runtime_failure", "message": denialLimitReached}
	denied := []map[string]any{
		{"type": "approval_review.failure", "failure_kind": "parse_failure", "message": "approval reviewer decision is not JSON"},
		{"type": "approval_review.failure", "failure_kind": "timeout", "message": "approval review did not finish before its deadline"},
		{"type": "approval_review.decision", "outcome": "deny", "risk_level": "high", "user_authorization": "unknown", "rationale": "Too risky."},
		limited, maps.Clone(limited),
	}
	r.hasTheRecords(denied...)

	r.answers(again)
	allowed := r.atTheMachine(30*time.Second, "sudo make sixth")
	r.asks("sums up", "sixth built", providerReplyEvent{Type: "text", Text: "Done."})
	r.laptop.ends(allowed, 0, "sixth built\n", "")
	r.v.provider.reached("sums up", "finished", 60*time.Second)
	r.v.c.awaitIdle(r.v.key, r.session, 2)
	r.laptop.wasSentNoOtherTool()
	r.reviewerIsAsked(4)
	if got, want := r.results(), []string{"error " + notJSON, "error " + pastTheDeadline, "error " + tooRisky, "error " + atTheLimit, "ok " + ran("free built"), "error " + atTheLimit, "ok " + ran("sixth built")}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the commands have the results\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	if got, want := r.evaluations(), []string{judgedWithNoVerdict, judgedWithNoVerdict, judgedTooRisky, judgedWithNoVerdict, judgedAllowed, judgedWithNoVerdict, judgedAllowed}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the commands were judged %q; want %q", got, want)
	}
	r.hasTheRecords(append(denied, map[string]any{"type": "approval_review.decision", "outcome": "allow", "risk_level": "low", "user_authorization": "unknown", "rationale": "Builds what the user asked for."})...)
}
