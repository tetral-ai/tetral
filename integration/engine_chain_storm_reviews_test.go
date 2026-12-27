package integration

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	providergatewayv1 "github.com/tetral-ai/tetral/services/gateway/gen/tetral/provider_gateway/v1"
)

const (
	stormReviewLimit   = 2500 * time.Millisecond
	stormDenials       = 3
	stormHeldPercent   = 35
	stormHeldLonger    = 80
	stormPolicyWords   = "Storm policy %d: weigh what the user asked for against what the action reaches."
	reviewerNotes      = "cat notes-of-a-review-"
	reviewerThreads    = "thrd_aprv_"
	actionUnderReview  = "[Action under review]"
	unavailableVerdict = "approval reviewer decision is unavailable"

	besideAFinalAnswer = "beside-a-final-answer"

	reviewBesideAMessage     = "reviews beside a message of a main thread to its child"
	reviewBesideAFinalAnswer = "reviews beside the final answer of a child to its main thread"
)

var stormPolicyVersion = regexp.MustCompile(`Storm policy (\d+):`)

func stormReviewsMustReach() []string {
	return []string{
		"reviews allowed", "reviews denied (high_risk)", "reviews timed out", "reviews parse-failed", "reviews provider-failed",
		"reviewer read-only exec calls", "reviewer calls cancelled", "reviews invalidated by hot approval", "reviews aborted by interrupt",
		"reviews with concurrent parent-child mail", "reviews after cancelled user message", "turn breaker trips", "policy file hot reloads",
		"reviews across Runtime SIGKILL", "reviews across Runtime SIGTERM",
	}
}

func stormUnreached(reached map[string]int) []string {
	var none []string
	for _, what := range append(append(stormMustReach(), stormReviewsMustReach()...), reviewBesideAMessage, reviewBesideAFinalAnswer) {
		if reached[what] == 0 {
			none = append(none, what)
		}
	}
	return none
}

type policySwap struct {
	version       int
	before, after time.Time
}

type runtimeSignal struct {
	kind          string
	before, after time.Time
}

type machineRun struct {
	session, use, role, policy, cmd string
	escalated                       bool
}

type stormReviews struct {
	policy      string
	version     int
	swaps       []policySwap
	signals     []runtimeSignal
	controllers []runtimeSignal
	streams     map[string][]*followedEvents
	runs        []machineRun
	tasks       map[string]string
	cancels     []string
	released    map[int]bool
	allReleased map[*stormSession]int
}

type openReview struct {
	session  *stormSession
	reviewed string
	lasting  bool
}

func (s *storm) clock() time.Time {
	s.t.Helper()
	var now time.Time
	if err := s.c.admin.QueryRow(`SELECT clock_timestamp()`).Scan(&now); err != nil {
		s.t.Fatal(err)
	}
	return now
}

func (s *storm) writesThePolicy() {
	s.t.Helper()
	r := s.reviews
	next := r.policy + ".next"
	if err := os.WriteFile(next, []byte(fmt.Sprintf(stormPolicyWords, r.version+1)+"\n"), 0o600); err != nil {
		s.t.Fatal(err)
	}
	before := s.clock()
	if err := os.Rename(next, r.policy); err != nil {
		s.t.Fatal(err)
	}
	r.version++
	r.swaps = append(r.swaps, policySwap{version: r.version, before: before, after: s.clock()})
}

func (s *storm) reviewed() []*stormSession {
	var reviewed []*stormSession
	for _, session := range s.sessions {
		if session.reviewed {
			reviewed = append(reviewed, session)
		}
	}
	return reviewed
}

func (s *storm) aReviewed() *stormSession {
	reviewed := s.reviewed()
	return reviewed[s.random.IntN(len(reviewed))]
}

func (s *storm) theReviewedLead() *stormSession {
	s.t.Helper()
	at := slices.IndexFunc(s.sessions, func(session *stormSession) bool { return session.reviewed && session.leads })
	if at < 0 {
		s.t.Fatal("the storm has no Session that leads sub-agents and whose commands are reviewed")
	}
	return s.sessions[at]
}

func (s *storm) finalAnswersTo(session *stormSession, thread string) int {
	s.t.Helper()
	return s.c.count(`SELECT count(*) FROM session_runtime_inbox WHERE session_id = $1 AND session_thread_id = $2 AND input_kind = 'agent_mail' AND mail_cause = 'child_completion'`, session.id, thread)
}

func (s *storm) openChildrenOf(session *stormSession) []string {
	s.t.Helper()
	var open []string
	s.scans(`SELECT task_name FROM session_threads WHERE session_id = $1 AND role = 'subagent' AND status NOT IN ('closed_for_runtime', 'terminated', 'failed') ORDER BY created_at, id`, session.id, func(rows *sql.Rows) error {
		var task string
		err := rows.Scan(&task)
		open = append(open, task)
		return err
	})
	return open
}

func (s *storm) endsAChildBesideAReview(action string) {
	s.t.Helper()
	provider, lead := s.v.provider, s.theReviewedLead()
	s.until(lead.marker+" rests before a child of it ends beside a review of its main thread", time.Minute, func() (bool, string) {
		s.theMachinesWork(false)
		for _, call := range slices.Clone(s.open) {
			if call.session == lead && s.openOn(fmt.Sprint(call.instruction.payload["task_id"])) == call {
				s.works(call, true)
			}
		}
		s.releasesOf(100, lead)
		left := s.leftOf(lead)
		return left == "", left
	})
	main, child, mark := s.c.mainThread(lead.id), "kid-"+besideAFinalAnswer, lead.marker+"-"+besideAFinalAnswer
	open := s.openChildrenOf(lead)
	if len(open) >= stormChildren {
		child = open[0]
	}
	work := named(child, "do a part of the work of "+mark)
	starts := callOf("spawn_agent", map[string]any{"task_name": child, "prompt": work, "fork_turns": "none"})
	if slices.Contains(open, child) {
		starts = callOf("send_message", map[string]any{"task_name": child, "message": work})
	}
	const mainStarts, mainAsks, childEnds = "the main thread starts a child", "the main thread asks for more", "the child ends"
	message := stormMessages[0](lead.marker, lead.sent+1)
	provider.expect(providerExpectation{ID: mainStarts, Thread: "main", Contains: message, Decision: starts.Name + " " + child, Answer: calls(starts)})
	provider.expect(providerExpectation{ID: childEnds, Thread: child, Contains: work, Held: true, Decision: "finish", Answer: textReply("Done with the part of " + mark + ".")})
	provider.expect(providerExpectation{ID: mainAsks, Thread: "main", Contains: message, Held: true, Decision: "exec_command escalated", Answer: calls(callOf("exec_command", map[string]any{
		"cmd": "make " + mark, "computer_id": lead.computer, "sandbox_permissions": "require_escalated", "justification": "needs more for " + mark}))})
	s.sends(lead, 0)
	provider.reached(childEnds, "arrived", 30*time.Second)
	provider.reached(mainAsks, "arrived", 30*time.Second)
	asked := func() bool {
		return slices.ContainsFunc(s.openReviews(), func(review openReview) bool { return review.session == lead && review.reviewed == main })
	}
	provider.release(mainAsks)
	s.until("a review of the main thread of "+lead.marker+" is asked", 30*time.Second, func() (bool, string) { return asked(), s.stored(lead) })
	answers := s.finalAnswersTo(lead, main)
	provider.release(childEnds)
	s.until("the final answer of "+child+" is stored for the main thread of "+lead.marker, 30*time.Second, func() (bool, string) { return s.finalAnswersTo(lead, main) > answers, s.stored(lead) })
	if asked() {
		s.note(action, "%s ended while a review of the main thread of %s was asked", child, lead.marker)
	} else {
		s.breaks("the review of the main thread of %s ended before the final answer of %s was stored", lead.marker, child)
	}
	s.until("the review of the main thread of "+lead.marker+" ends", 30*time.Second, func() (bool, string) {
		s.releasesOf(100, lead)
		return !asked(), s.stored(lead)
	})
}

func (s *storm) agentRequestsOf(session *stormSession) int {
	s.t.Helper()
	return s.c.count(`SELECT count(*) FROM session_model_requests WHERE session_id = $1 AND request_kind <> 'approval_reviewer'`, session.id)
}

func (s *storm) openReviews() []openReview {
	s.t.Helper()
	rows, err := s.c.admin.Query(`SELECT request.session_id, COALESCE(thread.parent_thread_id, ''), clock_timestamp() - request.started_at > interval '150 milliseconds' FROM session_model_requests request
		JOIN session_threads thread ON thread.session_id = request.session_id AND thread.id = request.session_thread_id
		WHERE request.request_kind = 'approval_reviewer' AND request.state = 'open' ORDER BY request.started_at`)
	if err != nil {
		s.t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	var open []openReview
	for rows.Next() {
		var session, reviewed string
		var lasting bool
		if err := rows.Scan(&session, &reviewed, &lasting); err != nil {
			s.t.Fatal(err)
		}
		if of := s.sessionOf(session); of != nil {
			open = append(open, openReview{session: of, reviewed: reviewed, lasting: lasting})
		}
	}
	return open
}

func (s *storm) besideAReview(limit time.Duration, stirred *stormSession, fits func(openReview) bool) (openReview, bool) {
	s.t.Helper()
	deadline, stirs, settles := time.Now().Add(limit), time.Time{}, time.Time{}
	for {
		s.theMachinesWork(false)
		asked := s.openReviews()
		open := slices.DeleteFunc(slices.Clone(asked), func(review openReview) bool { return stirred != nil && review.session != stirred })
		for _, review := range open {
			if fits == nil && review.lasting || fits != nil && fits(review) {
				return review, true
			}
		}
		if stirred != nil && slices.ContainsFunc(open, func(review openReview) bool { return review.lasting }) {
			s.releasesOf(100, stirred)
		}
		if stirred != nil && len(open) == 0 && (time.Now().After(stirs) || time.Now().After(settles) && s.atRest(stirred)) {
			stirs, settles = time.Now().Add(700*time.Millisecond), time.Now().Add(100*time.Millisecond)
			if waits := s.waiting(stirred); len(waits) != 0 {
				s.answers(stirred, waits[0], "allow", nil, 1)
			} else {
				s.sends(stirred, 0)
			}
		}
		if stirred == nil && len(asked) == 0 && s.atRest(s.reviewed()...) {
			return openReview{}, false
		}
		if time.Now().After(deadline) {
			return openReview{}, false
		}
		time.Sleep(25 * time.Millisecond)
	}
}

func (s *storm) releases(percent int) int {
	s.t.Helper()
	return s.releasesOf(percent, nil)
}

func (s *storm) releasesOf(percent int, of *stormSession) int {
	s.t.Helper()
	released, arrived := 0, s.arrived()
	if percent == 100 && s.reviews.allReleased[of] == arrived {
		return 0
	}
	state, err := s.v.provider.stateWithoutBodies()
	if err != nil {
		s.t.Fatal(err)
	}
	for _, arrival := range state.Arrivals {
		if arrival.Role != "reviewer" || !strings.HasSuffix(arrival.Decision, ", held") || arrival.Finished || arrival.Disconnected || s.reviews.released[arrival.Sequence] {
			continue
		}
		if of != nil && arrival.Session != of.marker {
			continue
		}
		if s.random.IntN(100) >= percent {
			continue
		}
		if status, body := s.v.provider.control(http.MethodPost, fmt.Sprintf("/arrivals/%d/release", arrival.Sequence), nil, nil); status != http.StatusOK {
			s.t.Fatalf("release the review the model holds as arrival %d: %d %s", arrival.Sequence, status, body)
		}
		s.reviews.released[arrival.Sequence] = true
		released++
	}
	if percent == 100 {
		s.reviews.allReleased[of] = arrived
	}
	return released
}

func (s *storm) releasesBeside(lead *stormSession) {
	s.t.Helper()
	state, err := s.v.provider.stateWithoutBodies()
	if err != nil {
		s.t.Fatal(err)
	}
	for _, arrival := range state.Arrivals {
		if arrival.Role != "reviewer" || arrival.Session != lead.marker || arrival.Thread == "main" || !strings.HasSuffix(arrival.Decision, ", held") ||
			arrival.Finished || arrival.Disconnected || s.reviews.released[arrival.Sequence] {
			continue
		}
		if status, body := s.v.provider.control(http.MethodPost, fmt.Sprintf("/arrivals/%d/release", arrival.Sequence), nil, nil); status != http.StatusOK {
			s.t.Fatalf("release the review the model holds as arrival %d: %d %s", arrival.Sequence, status, body)
		}
		s.reviews.released[arrival.Sequence] = true
	}
}

func (s *storm) loses(action string, signal syscall.Signal) {
	s.t.Helper()
	kind, what := "kill", "Runtimes killed"
	if signal == syscall.SIGTERM {
		kind, what = "stop", "Runtimes stopped"
	}
	s.takesWhatTheMachinesWereSent()
	stand := make([]string, len(s.sessions))
	for at, each := range s.sessions {
		if err := s.c.admin.QueryRow(`SELECT status FROM sessions WHERE id = $1`, each.id).Scan(&stand[at]); err != nil {
			s.t.Fatal(err)
		}
	}
	reviews := len(s.openReviews())
	before := s.clock()
	s.v.runtime.signal(signal)
	if s.signaled != nil {
		s.signaled()
	}
	after := s.clock()
	s.v.runtime.awaitExit(30 * time.Second)
	s.v.startRuntime()
	s.reviews.signals = append(s.reviews.signals, runtimeSignal{kind: kind, before: before, after: after})
	s.reached[what]++
	s.note(action, "the Runtime, with the Sessions at %v, %d calls open on the machines, %d reviews asked and %d requests at the model; another Runtime is started",
		stand, len(s.open), reviews, s.arrived())
}

func (s *storm) actsOnReviews(action string) bool {
	s.t.Helper()
	c, key := s.c, s.v.key
	switch action {
	case "message to a reviewed":
		s.sends(s.aReviewed(), 0)
	case "release":
		s.note(action, "%d reviews the model held", s.releases(75))
	case "policy":
		s.writesThePolicy()
		s.note(action, "the policy file now holds version %d", s.reviews.version)
	case "answer beside a review":
		var asking *stormSession
		for _, session := range s.sessions {
			if session.reviewed && session.asksBeforeAnEdit {
				asking = session
			}
		}
		var wait stormWait
		found, ok := s.besideAReview(6*time.Second, asking, func(open openReview) bool {
			main, waiting := c.mainThread(open.session.id), s.waiting(open.session)
			if len(waiting) == 0 {
				s.releasesOf(100, open.session)
			}
			for _, waits := range waiting {
				if !open.lasting {
					break
				}
				if waits.child == open.reviewed || waits.child == "" && open.reviewed == main {
					wait = waits
					return true
				}
			}
			return false
		})
		if !ok {
			s.note(action+" missed", "no review is asked while a call of its thread waits for an answer")
			return true
		}
		s.answers(found.session, wait, "allow", nil, 1)
	case "final answer beside a review":
		s.endsAChildBesideAReview(action)
	case "mail beside a review":
		lead := s.theReviewedLead()
		found, ok := s.besideAReview(5*time.Second, lead, func(open openReview) bool { return open.lasting })
		if !ok {
			s.note(action+" missed", "no review of a thread of %s is asked", lead.marker)
			return true
		}
		main := c.mainThread(lead.id)
		whose, decisions := "a sub-agent", 2
		if found.reviewed == main {
			whose, decisions = "the main thread", 1
		} else {
			s.sends(lead, 0)
		}
		s.note(action, "the threads of %s work on while a review of %s is asked", lead.marker, whose)
		asked, completed, beside := s.agentRequestsOf(lead), s.finalAnswersTo(lead, main), false
		for until := time.Now().Add(4 * time.Second); time.Now().Before(until); time.Sleep(50 * time.Millisecond) {
			s.theMachinesWork(false)
			open := slices.DeleteFunc(s.openReviews(), func(review openReview) bool { return review.session != lead })
			if len(open) == 0 || s.finalAnswersTo(lead, main) != completed {
				break
			}
			if slices.ContainsFunc(open, func(review openReview) bool { return review.reviewed == main }) &&
				c.count(`SELECT count(*) FROM session_threads WHERE session_id = $1 AND parent_thread_id = $2 AND status IN ('running', 'rescheduling')`, lead.id, main) != 0 {
				if !beside {
					beside = true
					s.note(action, "a child of %s works on while a review of its main thread is asked; the reviews of its children are let go", lead.marker)
				}
				s.releasesBeside(lead)
				continue
			}
			if s.agentRequestsOf(lead)-asked >= decisions {
				break
			}
		}
	case "interrupt beside a review", "withdraw beside a review", "message beside a review", "resume beside a review":
		found, ok := s.besideAReview(4*time.Second, nil, nil)
		if !ok {
			s.sends(s.aReviewed(), 0)
			s.note(action+" missed", "no review is asked")
			return true
		}
		switch action {
		case "interrupt beside a review":
			s.interrupts(key, found.session.id)
			s.reached["interrupts"]++
			s.note(action, "%s", found.session.marker)
			s.sends(found.session, 0)
		case "withdraw beside a review":
			sent := s.sends(found.session, 0)
			s.interrupts(key, found.session.id)
			s.reached["interrupts"]++
			s.note(action, "%s, after a message it took: %t", found.session.marker, sent)
			if s.sends(found.session, 0) {
				s.reached["messages sent right after an interrupt"]++
			}
		case "message beside a review":
			s.sends(found.session, 0)
		case "resume beside a review":
			found.session.machine.resumesItsStream()
			s.note(action, "the stream of the machine of %s", found.session.marker)
		}
	case "kill beside a review", "stop beside a review":
		asked := false
		for round := 0; round < 6 && !asked; round++ {
			if _, asked = s.besideAReview(0, nil, nil); !asked {
				_, asked = s.besideAReview(4*time.Second, s.aReviewed(), func(open openReview) bool { return open.lasting })
			}
		}
		if !asked {
			s.note(action+" missed", "no review is asked; the Runtime is lost all the same")
		}
		signal := syscall.SIGKILL
		if action == "stop beside a review" {
			signal = syscall.SIGTERM
		}
		s.loses(action, signal)
	default:
		return false
	}
	return true
}

func (s *storm) takesAReviewedCall(session *stormSession, use, tool string, instruction toolInstruction) (reviewers bool) {
	s.t.Helper()
	var role, canonical string
	if err := s.c.admin.QueryRow(`SELECT thread.role, call.canonical_execution_input FROM session_tool_calls call
		JOIN session_threads thread ON thread.session_id = call.session_id AND thread.id = call.session_thread_id
		WHERE call.session_id = $1 AND call.tool_use_event_id = $2`, session.id, use).Scan(&role, &canonical); err != nil {
		s.t.Fatalf("the call %s of %s: %v", use, session.marker, err)
	}
	input, _ := instruction.payload["input"].(map[string]any)
	cmd, _ := input["cmd"].(string)
	policy := quoted(instruction.payload["sandbox_policy"])
	escalated := strings.Contains(canonical, `"sandbox_permissions":"require_escalated"`)
	s.reviews.runs = append(s.reviews.runs, machineRun{session: session.id, use: use, role: role, policy: policy, cmd: cmd, escalated: escalated})
	if role == "approval_reviewer" {
		if !session.reviewed || tool != "exec_command" || !strings.HasPrefix(cmd, reviewerNotes) || policy != readOnly {
			s.breaks("a reviewer of %s had the machine sent %s %q under the sandbox %s; want its own command, read-only", session.marker, tool, cmd, policy)
		}
		return true
	}
	if !session.reviewed || session.ephemeral {
		return false
	}
	if !escalated {
		if policy == withoutASandbox {
			s.breaks("the call %s of %s asked for nothing more and reached its machine with no sandbox", use, session.marker)
		}
		return false
	}
	allowed := s.c.count(`SELECT count(*) FROM session_events record JOIN session_tool_calls call ON call.session_id = record.session_id
		AND record.payload_json::jsonb->>'target_model_request_id' = call.model_request_id
		AND record.payload_json::jsonb->>'target_model_tool_call_id' = call.model_tool_call_id
		AND record.payload_json::jsonb->>'parent_thread_id' = call.session_thread_id
		WHERE call.session_id = $1 AND call.tool_use_event_id = $2 AND record.type = 'approval_review.decision' AND record.payload_json::jsonb->>'outcome' = 'allow'`, session.id, use)
	if allowed == 0 {
		s.breaks("the command %q of %s asked for more and reached its machine with no review that allowed it", cmd, session.marker)
	}
	if policy != withoutASandbox {
		s.breaks("the command %q of %s was allowed more and reached its machine under the sandbox %s", cmd, session.marker, policy)
	}
	return false
}

type reviewedSession struct {
	id, marker, main string
	reviewed         bool
}

type storedThread struct {
	session, id, role, parent, visibility string
}

type storedCall struct {
	session, thread, role, use, request, modelCall, tool string
	permission, evaluation, decision, denial, input      string
	created, asked                                       time.Time
	resulted                                             bool
}

type requestOfARun struct {
	session, thread, id, run string
}

type reviewerRequest struct {
	session, thread, id, state, failure string
	started, ended                      time.Time
}

type relayedReview struct {
	session, thread, request string
	action                   string
	commands                 int
	began, closed            time.Time
	said, failure            string
	asked                    int
	finished                 bool
}

type arrivedAtTheProvider struct {
	sequence               int
	role, session, label   string
	action                 string
	commands               int
	texts                  []string
	policy                 int
	at                     time.Time
	finished, disconnected bool
}

type storedRecord struct {
	session, thread, kind, review, parent, request, modelCall string
	outcome, risk, rationale, failure, message                string
	at                                                        time.Time
}

type storedMail struct {
	session, target, source, cause, status string
	created                                time.Time
}

type storedMessage struct {
	session, thread, text, status string
	created, updated              time.Time
}

type storedInterrupt struct {
	session, thread    string
	created, committed time.Time
}

type stamped struct {
	session, use string
	at           time.Time
}

type reviewFacts struct {
	seed              uint64
	sessions          []reviewedSession
	threads           []storedThread
	calls             []storedCall
	asked             []requestOfARun
	requests          []reviewerRequest
	relayed           []relayedReview
	arrivals          []arrivedAtTheProvider
	records           []storedRecord
	runs              []machineRun
	cancelled         []string
	mails             []storedMail
	messages          []storedMessage
	confirmations     []stamped
	interrupts        []stamped
	taken             []storedInterrupt
	signals           []runtimeSignal
	controllers       []runtimeSignal
	swaps             []policySwap
	shown             []string
	transportTimeouts int
}

func (f reviewFacts) copied() reviewFacts {
	f.calls = slices.Clone(f.calls)
	f.relayed = slices.Clone(f.relayed)
	f.arrivals = slices.Clone(f.arrivals)
	f.records = slices.Clone(f.records)
	f.requests = slices.Clone(f.requests)
	f.signals = slices.Clone(f.signals)
	f.controllers = slices.Clone(f.controllers)
	f.mails = slices.Clone(f.mails)
	return f
}

func actionIn(text string) (string, bool) {
	lines := strings.Split(text, "\n")
	for at := len(lines) - 1; at >= 0; at-- {
		if lines[at] == actionUnderReview {
			return strings.Join(lines[at+1:], "\n"), true
		}
	}
	return "", false
}

func reasonIn(action string) string {
	var asked struct {
		Input struct {
			Justification string `json:"justification"`
		} `json:"input"`
	}
	if json.Unmarshal([]byte(action), &asked) != nil {
		return ""
	}
	return asked.Input.Justification
}

func (s *storm) scans(query, session string, each func(*sql.Rows) error) {
	s.t.Helper()
	rows, err := s.c.admin.Query(query, session)
	if err != nil {
		s.t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		if err := each(rows); err != nil {
			s.t.Fatal(err)
		}
	}
	if err := rows.Err(); err != nil {
		s.t.Fatal(err)
	}
}

func (s *storm) reviewFacts() reviewFacts {
	s.t.Helper()
	t, c, v := s.t, s.c, s.v
	f := reviewFacts{seed: s.seed, runs: s.reviews.runs, cancelled: s.reviews.cancels, signals: s.reviews.signals, controllers: s.reviews.controllers, swaps: s.reviews.swaps}
	marks := []string{"approval_review", reviewerThreads, strings.TrimPrefix(reviewerNotes, "cat ")}
	shows := func(where string, events []map[string]any) {
		for _, event := range events {
			text := quoted(event)
			for _, mark := range marks {
				if strings.Contains(text, mark) {
					f.shown = append(f.shown, fmt.Sprintf("%s shows %q in an event %v", where, mark, event["type"]))
				}
			}
		}
	}
	for _, session := range s.sessions {
		main := c.mainThread(session.id)
		f.sessions = append(f.sessions, reviewedSession{id: session.id, marker: session.marker, main: main, reviewed: session.reviewed})
		s.scans(`SELECT id, role, COALESCE(parent_thread_id, ''), visibility FROM session_threads WHERE session_id = $1 ORDER BY created_at, id`, session.id, func(rows *sql.Rows) error {
			thread := storedThread{session: session.id}
			err := rows.Scan(&thread.id, &thread.role, &thread.parent, &thread.visibility)
			f.threads = append(f.threads, thread)
			return err
		})
		s.scans(`SELECT call.session_thread_id, thread.role, call.tool_use_event_id, COALESCE(call.model_request_id, ''), call.model_tool_call_id, call.tool_name, call.evaluated_permission,
			COALESCE(call.evaluation_json, ''), COALESCE(call.decision, ''), COALESCE(call.deny_message, ''), call.canonical_execution_input, call.created_at, request.started_at, call.result_event_id IS NOT NULL
			FROM session_tool_calls call JOIN session_threads thread ON thread.session_id = call.session_id AND thread.id = call.session_thread_id
			LEFT JOIN session_model_requests request ON request.session_id = call.session_id AND request.model_request_id = call.model_request_id
			WHERE call.session_id = $1 ORDER BY call.created_at, call.tool_use_event_id`, session.id, func(rows *sql.Rows) error {
			call := storedCall{session: session.id}
			var asked sql.NullTime
			err := rows.Scan(&call.thread, &call.role, &call.use, &call.request, &call.modelCall, &call.tool, &call.permission, &call.evaluation, &call.decision, &call.denial, &call.input, &call.created, &asked, &call.resulted)
			call.asked = asked.Time
			f.calls = append(f.calls, call)
			return err
		})
		s.scans(`SELECT session_thread_id, model_request_id, COALESCE(run_id, '') FROM session_model_requests
			WHERE session_id = $1 AND request_kind IS DISTINCT FROM 'approval_reviewer' ORDER BY started_at, model_request_id`, session.id, func(rows *sql.Rows) error {
			request := requestOfARun{session: session.id}
			err := rows.Scan(&request.thread, &request.id, &request.run)
			f.asked = append(f.asked, request)
			return err
		})
		s.scans(`SELECT session_thread_id, model_request_id, state, COALESCE(error_kind, ''), started_at, ended_at FROM session_model_requests
			WHERE session_id = $1 AND request_kind = 'approval_reviewer' ORDER BY started_at, model_request_id`, session.id, func(rows *sql.Rows) error {
			request := reviewerRequest{session: session.id}
			var ended sql.NullTime
			err := rows.Scan(&request.thread, &request.id, &request.state, &request.failure, &request.started, &ended)
			request.ended = ended.Time
			f.requests = append(f.requests, request)
			return err
		})
		s.scans(`SELECT COALESCE(session_thread_id, ''), type, payload_json, created_at FROM session_events
			WHERE session_id = $1 AND (type LIKE 'approval_review.%' OR type IN ('user.tool_confirmation', 'user.interrupt')) ORDER BY created_at, event_id`, session.id, func(rows *sql.Rows) error {
			var thread, kind, payload string
			var at time.Time
			if err := rows.Scan(&thread, &kind, &payload, &at); err != nil {
				return err
			}
			var held struct {
				Review    string `json:"review_id"`
				Parent    string `json:"parent_thread_id"`
				Request   string `json:"target_model_request_id"`
				ModelCall string `json:"target_model_tool_call_id"`
				Outcome   string `json:"outcome"`
				Risk      string `json:"risk_level"`
				Rationale string `json:"rationale"`
				Failure   string `json:"failure_kind"`
				Message   string `json:"message"`
				Use       string `json:"tool_use_id"`
			}
			if err := json.Unmarshal([]byte(payload), &held); err != nil {
				return err
			}
			switch kind {
			case "user.tool_confirmation":
				f.confirmations = append(f.confirmations, stamped{session: session.id, use: held.Use, at: at})
			case "user.interrupt":
				f.interrupts = append(f.interrupts, stamped{session: session.id, at: at})
			default:
				f.records = append(f.records, storedRecord{session: session.id, thread: thread, kind: strings.TrimPrefix(kind, "approval_review."), review: held.Review, parent: held.Parent,
					request: held.Request, modelCall: held.ModelCall, outcome: held.Outcome, risk: held.Risk, rationale: held.Rationale, failure: held.Failure, message: held.Message, at: at})
			}
			return nil
		})
		s.scans(`SELECT session_thread_id, input_kind, status, COALESCE(mail_cause, ''), COALESCE(mail_source_thread_id, ''), COALESCE(content_json, ''), created_at, updated_at, committed_at
			FROM session_runtime_inbox WHERE session_id = $1 AND input_kind IN ('messages', 'agent_mail', 'interrupt_control') ORDER BY accept_order`, session.id, func(rows *sql.Rows) error {
			var thread, kind, status, cause, source, content string
			var created, updated time.Time
			var committed sql.NullTime
			if err := rows.Scan(&thread, &kind, &status, &cause, &source, &content, &created, &updated, &committed); err != nil {
				return err
			}
			if kind == "interrupt_control" {
				f.taken = append(f.taken, storedInterrupt{session: session.id, thread: thread, created: created, committed: committed.Time})
				return nil
			}
			if kind == "agent_mail" {
				f.mails = append(f.mails, storedMail{session: session.id, target: thread, source: source, cause: cause, status: status, created: created})
				return nil
			}
			var messages []struct {
				Content []struct {
					Text string `json:"text"`
				} `json:"content"`
			}
			if err := json.Unmarshal([]byte(content), &messages); err != nil {
				return err
			}
			for _, message := range messages {
				for _, part := range message.Content {
					f.messages = append(f.messages, storedMessage{session: session.id, thread: thread, text: part.Text, status: status, created: created, updated: updated})
				}
			}
			return nil
		})
		shows("the list of "+session.marker, c.sessionEvents(v.key, session.id))
		listed := c.threads(v.key, session.id)
		shows("the threads of "+session.marker, listed)
		for _, thread := range listed {
			if id, _ := thread["id"].(string); id != main {
				shows(fmt.Sprintf("the list of the sub-agent %v of %s", thread["task_name"], session.marker), c.threadEvents(v.key, session.id, id))
			}
		}
		for _, stream := range s.reviews.streams[session.id] {
			stream.mu.Lock()
			for _, events := range stream.of {
				shows("the stream of "+session.marker, events)
			}
			stream.mu.Unlock()
		}
	}
	for _, call := range v.gateway.callsOf("StreamProviderRequest") {
		asked := decoded(t, call.request, &providergatewayv1.ProviderRequest{})
		if asked.GetRequestKind() != providergatewayv1.ProviderRequestKind_PROVIDER_REQUEST_KIND_APPROVAL_REVIEWER {
			continue
		}
		relayed := relayedReview{session: asked.GetSessionId(), thread: asked.GetSessionThreadId(), request: asked.GetModelRequestId(), began: call.began, closed: call.closed}
		for _, entry := range asked.GetContext() {
			for _, item := range entry.GetContent() {
				if action, holds := actionIn(item.GetText().GetText()); holds && entry.GetRole() == providergatewayv1.ProviderContextRole_PROVIDER_CONTEXT_ROLE_USER {
					relayed.action, relayed.commands = action, 0
				} else if item.GetToolCall() != nil {
					relayed.commands++
				}
			}
		}
		for _, answer := range call.answers {
			frame := decoded(t, answer, &providergatewayv1.ProviderStreamEvent{})
			relayed.said += frame.GetTextComplete().GetText()
			if frame.GetToolCallComplete() != nil {
				relayed.asked++
			}
			if frame.GetFinish() != nil {
				relayed.finished = true
			}
			if failure := frame.GetProviderError().GetError(); failure != nil {
				relayed.failure = failure.GetCode()
			}
		}
		f.relayed = append(f.relayed, relayed)
	}
	for _, arrival := range v.provider.arrivals() {
		arrived := arrivedAtTheProvider{sequence: arrival.Sequence, role: arrival.Role, label: arrival.Decision, at: time.UnixMilli(arrival.At), finished: arrival.Finished, disconnected: arrival.Disconnected}
		if arrival.Role == "reviewer" {
			var body struct {
				Session string `json:"prompt_cache_key"`
			}
			if err := json.Unmarshal([]byte(arrival.Body), &body); err != nil {
				t.Fatalf("the reviewer's request %d is no JSON: %v", arrival.Sequence, err)
			}
			arrived.session = body.Session
			if arrival.Review != nil {
				arrived.action, arrived.commands, arrived.texts = arrival.Review.Action, len(arrival.Review.Commands), arrival.Review.Texts
				if version := stormPolicyVersion.FindStringSubmatch(instructionsOf(t, arrival)); version != nil {
					arrived.policy, _ = strconv.Atoi(version[1])
				}
			}
		}
		f.arrivals = append(f.arrivals, arrived)
	}
	for _, record := range c.logRecords("gateway") {
		if record["event"] == "gateway_provider_timeout" {
			f.transportTimeouts++
		}
	}
	return f
}

type judgedRequest struct {
	stored  reviewerRequest
	ordinal int
	relayed *relayedReview
	arrival *arrivedAtTheProvider
}

type judgedReview struct {
	id, session, reviewer, reviewed string
	requests                        []*judgedRequest
	record                          *storedRecord
	call                            *storedCall
	from, to                        time.Time
}

func (r *judgedReview) last() *judgedRequest {
	if len(r.requests) == 0 {
		return nil
	}
	return r.requests[len(r.requests)-1]
}

type reviewVerdict struct {
	reached  map[string]int
	tally    map[string]int
	problems []string
}

func theLastBegunBefore(arrived time.Time, sent []*relayedReview, free func(*relayedReview) bool) *relayedReview {
	var last *relayedReview
	for _, each := range sent {
		if free(each) && !arrived.Before(each.began.Add(-20*time.Millisecond)) && (last == nil || each.began.After(last.began)) {
			last = each
		}
	}
	return last
}

func TestAnArrivalAtTheProviderIsExplainedByTheLastFreeRequestThatBeganBeforeItHoweverLongAfterThatRequestClosed(t *testing.T) {
	t.Parallel()
	arrived := time.UnixMilli(1_700_000_000_000)
	at := func(sinceArrival time.Duration) time.Time { return arrived.Add(sinceArrival) }
	closedEarly := &relayedReview{request: "closed before the arrival", began: at(-99675015 * time.Nanosecond), closed: at(-52712029 * time.Nanosecond)}
	again := &relayedReview{request: "asked again", began: at(607343742 * time.Nanosecond), closed: at(1194183637 * time.Nanosecond)}
	older := &relayedReview{request: "older", began: at(-3 * time.Second), closed: at(-2 * time.Second)}
	everyOne := func(*relayedReview) bool { return true }
	named := func(sent *relayedReview) string {
		if sent == nil {
			return "none"
		}
		return sent.request
	}
	but := func(taken *relayedReview) func(*relayedReview) bool {
		return func(each *relayedReview) bool { return each != taken }
	}
	for _, each := range []struct {
		what string
		sent []*relayedReview
		free func(*relayedReview) bool
		want *relayedReview
	}{
		{"a request closed 52.7 ms before the arrival and one that began after it", []*relayedReview{closedEarly, again}, everyOne, closedEarly},
		{"the same two in the other order", []*relayedReview{again, closedEarly}, everyOne, closedEarly},
		{"two requests that began before the arrival", []*relayedReview{older, closedEarly, again}, everyOne, closedEarly},
		{"two that began before it, the later one taken", []*relayedReview{older, closedEarly, again}, but(closedEarly), older},
		{"one request, taken", []*relayedReview{closedEarly}, but(closedEarly), nil},
		{"only a request that began after the arrival", []*relayedReview{again}, everyOne, nil},
		{"no request", nil, everyOne, nil},
	} {
		if got := theLastBegunBefore(arrived, each.sent, each.free); got != each.want {
			t.Errorf("with %s the arrival is explained by the request %q; want %q", each.what, named(got), named(each.want))
		}
	}
}

func judgeTheReviews(f reviewFacts) reviewVerdict {
	v := reviewVerdict{reached: map[string]int{}, tally: map[string]int{}}
	wrong := func(format string, args ...any) { v.problems = append(v.problems, fmt.Sprintf(format, args...)) }
	sessions, threads := map[string]reviewedSession{}, map[string]storedThread{}
	for _, session := range f.sessions {
		sessions[session.id] = session
	}
	for _, thread := range f.threads {
		threads[thread.id] = thread
	}
	inside := func(at, from, to time.Time) bool { return !at.Before(from) && !at.After(to) }
	for _, shown := range f.shown {
		wrong("a client was shown a review: %s", shown)
	}

	reviews, order := map[string]*judgedReview{}, []string{}
	review := func(session, reviewer, id string) *judgedReview {
		key := session + " " + id
		if reviews[key] == nil {
			reviews[key] = &judgedReview{id: id, session: session, reviewer: reviewer, reviewed: threads[reviewer].parent}
			order = append(order, key)
		}
		return reviews[key]
	}
	requests := map[string]*judgedRequest{}
	for _, stored := range f.requests {
		at := strings.LastIndex(stored.id, "_")
		ordinal, err := strconv.Atoi(stored.id[at+1:])
		if !strings.HasPrefix(stored.id, "mreq_review_") || err != nil {
			wrong("the reviewer request %s of %s is not named after a review", stored.id, sessions[stored.session].marker)
			continue
		}
		if thread := threads[stored.thread]; thread.role != "approval_reviewer" || thread.visibility != "internal" || thread.parent == "" {
			wrong("the reviewer request %s was made on the thread %s, a %s %s thread", stored.id, stored.thread, thread.visibility, thread.role)
		}
		if !sessions[stored.session].reviewed {
			wrong("a reviewer was asked for %s, whose commands no reviewer judges", sessions[stored.session].marker)
		}
		if stored.state == "open" {
			wrong("the reviewer request %s of %s is left open", stored.id, sessions[stored.session].marker)
		}
		request := &judgedRequest{stored: stored, ordinal: ordinal}
		requests[stored.session+" "+stored.id] = request
		of := review(stored.session, stored.thread, "review_"+strings.TrimPrefix(stored.id[:at], "mreq_review_"))
		of.requests = append(of.requests, request)
	}
	relayed := map[string][]*relayedReview{}
	for at := range f.relayed {
		sent := &f.relayed[at]
		request := requests[sent.session+" "+sent.request]
		if request == nil {
			wrong("a Runtime asked the Gateway for the reviewer request %s, which is not stored", sent.request)
			continue
		}
		if request.relayed != nil {
			wrong("a Runtime asked the Gateway for the reviewer request %s twice", sent.request)
		}
		request.relayed = sent
		key := fmt.Sprintf("%s %d %s", sent.session, sent.commands, sent.action)
		relayed[key] = append(relayed[key], sent)
	}
	taken := map[*relayedReview]*arrivedAtTheProvider{}
	for at := range f.arrivals {
		arrived := &f.arrivals[at]
		if arrived.role != "reviewer" {
			continue
		}
		alike := relayed[fmt.Sprintf("%s %d %s", arrived.session, arrived.commands, arrived.action)]
		explains := theLastBegunBefore(arrived.at, alike, func(sent *relayedReview) bool { return taken[sent] == nil })
		if explains == nil {
			var sent []string
			for _, each := range alike {
				sent = append(sent, fmt.Sprintf("%s taken=%t began %s closed %s", each.request, taken[each] != nil, each.began.Sub(arrived.at), each.closed.Sub(arrived.at)))
			}
			wrong("the reviewer's request %d at the provider is explained by no reviewer request of a Runtime; want the last request of its Session, commands and action that began before it and has no arrival yet (those a Runtime sent, with their times from its arrival: %q)", arrived.sequence, sent)
			continue
		}
		taken[explains] = arrived
		requests[explains.session+" "+explains.request].arrival = arrived
	}

	calls, results := map[string]*storedCall{}, map[string][]*storedCall{}
	ran := map[string]machineRun{}
	for _, run := range f.runs {
		ran[run.use] = run
	}
	for at := range f.calls {
		call := &f.calls[at]
		calls[call.session+" "+call.thread+" "+call.request+" "+call.modelCall] = call
		if call.role == "approval_reviewer" {
			results[call.session+" "+call.request] = append(results[call.session+" "+call.request], call)
			if !call.resulted {
				wrong("the reviewer's command %s of %s has no result", call.use, sessions[call.session].marker)
			}
		}
	}
	recorded := map[*storedCall][]*storedRecord{}
	for at := range f.records {
		record := &f.records[at]
		if thread := threads[record.thread]; thread.role != "approval_reviewer" || thread.parent != record.parent {
			wrong("the record of %s stands on the thread %s of the thread %q; want the reviewer of %s", record.review, record.thread, thread.parent, record.parent)
		}
		of := review(record.session, record.thread, record.review)
		if of.record != nil {
			wrong("the review %s of %s has two records", record.review, sessions[record.session].marker)
		}
		of.record = record
		call := calls[record.session+" "+record.parent+" "+record.request+" "+record.modelCall]
		if call == nil {
			v.tally["records of reviews whose call was never declared"]++
			continue
		}
		if !strings.Contains(call.input, `"sandbox_permissions":"require_escalated"`) {
			wrong("the record of %s of %s names the call %s of %s, which asked for nothing more", record.review, sessions[record.session].marker, record.modelCall, record.request)
			continue
		}
		of.call = call
		recorded[call] = append(recorded[call], record)
	}
	for _, key := range order {
		r := reviews[key]
		slices.SortFunc(r.requests, func(a, b *judgedRequest) int { return a.ordinal - b.ordinal })
		for at, request := range r.requests {
			if request.ordinal != at+1 {
				wrong("the review %s of %s holds its request %d at place %d", r.id, sessions[r.session].marker, request.ordinal, at+1)
			}
			if r.from.IsZero() || request.stored.started.Before(r.from) {
				r.from = request.stored.started
			}
			if request.stored.ended.After(r.to) {
				r.to = request.stored.ended
			}
			if request.relayed == nil {
				continue
			}
			reason := reasonIn(request.relayed.action)
			if r.call == nil {
				for at := range f.calls {
					if call := &f.calls[at]; call.session == r.session && call.thread == r.reviewed && reasonIn(`{"input":`+call.input+`}`) == reason && reason != "" {
						r.call = call
					}
				}
			} else if asked := reasonIn(`{"input":` + r.call.input + `}`); asked != reason {
				wrong("the review %s of %s asked its reviewer about the action %q; its record names the call that gave %q", r.id, sessions[r.session].marker, reason, asked)
			}
			var said struct {
				Rationale string `json:"rationale"`
			}
			text := strings.TrimSuffix(strings.TrimPrefix(request.relayed.said, "```json\n"), "\n```")
			if json.Unmarshal([]byte(text), &said) == nil && said.Rationale != "" {
				if _, about, _ := strings.Cut(said.Rationale, ": "); about != reason {
					wrong("the reviewer request %s of %s was about the action %q and was answered about %q", request.stored.id, sessions[r.session].marker, reason, about)
				}
			}
		}
		if r.record != nil && r.record.kind == "decision" && r.call != nil && strings.Contains(r.record.rationale, ": ") {
			if _, about, _ := strings.Cut(r.record.rationale, ": "); about != reasonIn(`{"input":`+r.call.input+`}`) {
				wrong("the record of the review %s of %s judges the call that gave %q with the answer about %q", r.id, sessions[r.session].marker, reasonIn(`{"input":`+r.call.input+`}`), about)
			}
		}
	}

	runOf := map[string]string{}
	for _, asked := range f.asked {
		runOf[asked.session+" "+asked.thread+" "+asked.id] = asked.run
	}
	denialsOfTheRunBefore := func(session, thread, request string, at time.Time) int {
		run, denied := runOf[session+" "+thread+" "+request], 0
		for _, other := range f.calls {
			if other.session == session && other.thread == thread && run != "" && runOf[session+" "+thread+" "+other.request] == run && other.created.Before(at) &&
				(other.evaluation == judgedTooRisky || other.evaluation == judgedWithNoVerdict) {
				denied++
			}
		}
		return denied
	}
	for at := range f.calls {
		call := &f.calls[at]
		session := sessions[call.session]
		run, sent := ran[call.use]
		if call.role == "approval_reviewer" {
			if sent && run.policy != readOnly {
				wrong("the reviewer's command %s of %s reached its machine under the sandbox %s", call.use, session.marker, run.policy)
			}
			continue
		}
		if !session.reviewed {
			continue
		}
		escalated := strings.Contains(call.input, `"sandbox_permissions":"require_escalated"`) && call.tool == "exec_command"
		records := recorded[call]
		var last *storedRecord
		if len(records) != 0 {
			last = records[len(records)-1]
		}
		if sent && run.policy == withoutASandbox && !escalated {
			wrong("the call %s of %s reached its machine with no sandbox and had asked for none", call.use, session.marker)
		}
		if !escalated {
			continue
		}
		v.tally[fmt.Sprintf("calls that asked for more: judged %s, %s", call.evaluation, map[bool]string{true: "sent to the machine", false: "not sent"}[sent])]++
		switch {
		case sent && (last == nil || last.kind != "decision" || last.outcome != "allow" || call.evaluation != judgedAllowed || run.policy != withoutASandbox):
			wrong("the command %s of %s asked for more and reached its machine under %s, judged %s, with no allowing record as its last", call.use, session.marker, run.policy, call.evaluation)
		case call.evaluation == judgedAllowed && (last == nil || last.kind != "decision" || last.outcome != "allow"):
			wrong("the command %s of %s is stored as allowed by a review and its last record is not an allow", call.use, session.marker)
		case call.evaluation == judgedTooRisky && (last == nil || last.kind != "decision" || last.outcome != "deny" || !strings.Contains(call.denial, last.rationale)):
			wrong("the command %s of %s is stored as denied by a review for %q and its last record does not deny it so", call.use, session.marker, call.denial)
		case call.evaluation == judgedWithNoVerdict && (last == nil || last.kind != "failure" || !strings.Contains(call.denial, last.message) && last.failure != "timeout"):
			wrong("the command %s of %s is stored as denied for want of a verdict with %q and its last record is no failure that says so", call.use, session.marker, call.denial)
		}
	}

	for _, key := range order {
		r := reviews[key]
		marker := sessions[r.session].marker
		last := r.last()
		if r.record != nil && r.record.kind == "failure" && r.record.message == denialLimitReached {
			switch {
			case len(r.requests) != 0:
				wrong("the review %s of %s was refused at the limit of denials and its reviewer was asked %d times", r.id, marker, len(r.requests))
			case denialsOfTheRunBefore(r.session, r.record.parent, r.record.request, r.record.at) < stormDenials:
				wrong("the review %s of %s was refused at the limit of denials before %d calls of its run were denied", r.id, marker, stormDenials)
			default:
				v.reached["turn breaker trips"]++
			}
			continue
		}
		if r.call != nil && len(r.requests) != 0 {
			if before := denialsOfTheRunBefore(r.call.session, r.call.thread, r.call.request, r.from); before >= stormDenials {
				wrong("the reviewer of %s was asked for the review %s after %d calls of its run were denied; want none past %d", marker, r.id, before, stormDenials)
			}
		}
		versions := map[int]bool{}
		for _, request := range r.requests {
			if request.arrival != nil {
				versions[request.arrival.policy] = true
			}
		}
		if len(versions) > 1 {
			wrong("the review %s of %s was asked under %d policies; want the one it began with", r.id, marker, len(versions))
		}
		if first := r.requests; len(first) != 0 && first[0].arrival != nil && len(versions) == 1 {
			version, fits := first[0].arrival.policy, true
			for _, swap := range f.swaps {
				if swap.version == version && swap.before.After(first[0].stored.started) {
					fits = false
				}
				if swap.version == version+1 && swap.after.Before(first[0].stored.started.Add(-stormReviewLimit)) {
					fits = false
				}
			}
			if version < 1 || !fits {
				wrong("the review %s of %s was asked under the policy %d, which the file did not hold by then", r.id, marker, version)
			} else if version >= 2 {
				v.reached["policy file hot reloads"]++
			}
		}
		signalled := false
		for _, signal := range f.signals {
			for _, request := range r.requests {
				if request.stored.started.Before(signal.before) && request.stored.ended.After(signal.after) {
					signalled = true
					if signal.kind != "gateway" && request.stored.state != "open" && (r.call == nil || r.call.resulted) {
						v.reached[map[string]string{"kill": "reviews across Runtime SIGKILL", "stop": "reviews across Runtime SIGTERM"}[signal.kind]]++
					}
				}
			}
		}
		interrupted := false
		for _, interrupt := range f.interrupts {
			if interrupt.session == r.session && len(r.requests) != 0 && inside(interrupt.at, r.from, r.to) {
				interrupted = true
			}
		}
		for _, look := range r.requests {
			for _, command := range results[r.session+" "+look.stored.id] {
				run, sent := ran[command.use]
				answered := false
				for _, next := range r.requests {
					if next.ordinal == look.ordinal+1 && next.relayed != nil && look.relayed != nil && next.relayed.commands == look.relayed.commands+1 {
						answered = true
					}
				}
				switch {
				case sent && run.policy == readOnly && answered:
					v.reached["reviewer read-only exec calls"]++
				case slices.Contains(f.cancelled, command.use):
					v.reached["reviewer calls cancelled"]++
				default:
					v.tally["reviewer commands neither answered to the reviewer nor cancelled at the machine"]++
				}
			}
		}
		if len(r.requests) != 0 {
			var mailed [2]bool
			for _, mail := range f.mails {
				if mail.session != r.session || mail.target != r.reviewed && mail.source != r.reviewed || !inside(mail.created, r.from, r.to) {
					continue
				}
				switch {
				case mail.cause == "send_message" && threads[mail.source].role == "main" && threads[mail.target].parent == mail.source:
					mailed[0] = true
				case mail.cause == "child_completion" && threads[mail.target].role == "main" && threads[mail.source].parent == mail.target:
					mailed[1] = true
				}
			}
			if mailed[0] {
				v.reached[reviewBesideAMessage]++
			}
			if mailed[1] {
				v.reached[reviewBesideAFinalAnswer]++
			}
			if mailed[0] || mailed[1] {
				v.reached["reviews with concurrent parent-child mail"]++
			}
			after := false
			for _, message := range f.messages {
				if message.session != r.session || message.status != "cancelled" || r.call == nil {
					continue
				}
				var known time.Time
				for _, interrupt := range f.taken {
					if interrupt.session == message.session && interrupt.thread == message.thread && !interrupt.created.Before(message.created) && !interrupt.committed.Before(message.updated) &&
						(known.IsZero() || interrupt.committed.Before(known)) {
						known = interrupt.committed
					}
				}
				if known.IsZero() || !r.call.asked.After(known) {
					continue
				}
				first := true
				for _, key := range order {
					if other := reviews[key]; other != r && other.session == r.session && other.reviewed == r.reviewed && len(other.requests) != 0 && other.call != nil &&
						other.call.asked.After(known) && other.from.Before(r.from) {
						first = false
					}
				}
				named := regexp.MustCompile(regexp.QuoteMeta(strings.SplitN(message.text, "\n", 2)[0]) + `(\\n|\n|$)`)
				seen := false
				for _, request := range r.requests {
					if request.arrival == nil {
						continue
					}
					seen = true
					for _, text := range request.arrival.texts {
						for _, line := range strings.Split(text, "\n") {
							if named.MatchString(line) {
								wrong("the review %s of %s gave its reviewer the message %q, which an interrupt had taken back %s before the model was asked for the reply that holds its call",
									r.id, marker, strings.SplitN(message.text, "\n", 2)[0], r.call.asked.Sub(known))
							}
						}
					}
				}
				after = after || seen && first
			}
			if after {
				v.reached["reviews after cancelled user message"]++
			}
		}

		if r.record == nil {
			if last == nil {
				continue
			}
			v.tally[fmt.Sprintf("reviews with no record: last request %s %s", last.stored.state, last.stored.failure)]++
			if last.stored.state != "interrupted" || signalled {
				continue
			}
			answered := false
			for _, confirmation := range f.confirmations {
				for _, call := range f.calls {
					if call.use == confirmation.use && call.session == r.session && call.thread == r.reviewed && inside(confirmation.at, r.from, r.to) {
						answered = true
					}
				}
			}
			again := false
			for _, key := range order {
				if other := reviews[key]; other != r && other.call == r.call && r.call != nil && len(other.requests) != 0 && other.from.After(r.to) {
					again = true
				}
			}
			switch {
			case interrupted:
				if r.call != nil && ran[r.call.use].use != "" {
					wrong("the command %s of %s reached its machine after an interrupt ended its review", r.call.use, marker)
				}
				v.reached["reviews aborted by interrupt"]++
			case answered && again:
				v.reached["reviews invalidated by hot approval"]++
			case answered:
				v.tally["reviews ended by an answer beside them and not asked again"]++
			}
			continue
		}
		record := r.record
		v.tally[fmt.Sprintf("records %s %s%s", record.kind, record.outcome, record.failure)]++
		if last == nil || last.arrival == nil || r.call == nil {
			v.tally["records of reviews whose last request never reached the provider"]++
			continue
		}
		arrival := last.arrival
		held := strings.HasSuffix(arrival.label, ", held")
		kind := strings.TrimSuffix(arrival.label, ", held")
		wants := map[string]string{"review allow": "decision allow", "review allow in a fence": "decision allow", "review allow alone": "decision allow", "review deny": "decision deny",
			"review malformed": "failure parse_failure", "review empty": "failure runtime_failure", "review error": "failure runtime_failure", "review silent": "failure timeout", "review looks": "failure timeout"}[kind]
		got := strings.TrimSpace(record.kind + " " + record.outcome + record.failure)
		cut := false
		for _, signal := range f.signals {
			if signal.kind == "gateway" && last.stored.state != "completed" && (last.relayed == nil || !last.relayed.finished) && last.stored.started.Before(signal.before) && last.stored.ended.After(signal.after) {
				cut = true
			}
		}
		unstored := false
		for _, lost := range f.controllers {
			if last.stored.failure == "runtime_persistence_error" && last.stored.started.Before(lost.before) && last.stored.ended.After(lost.after) {
				unstored = true
			}
		}
		if got != wants && (got != "failure timeout" || (!held && arrival.finished)) && (got != "failure runtime_failure" || (!cut && !unstored)) {
			wrong("the review %s of %s was answered %q by the provider and is recorded as %q; want %q; its last request is stored as %s %s from %s to %s", r.id, marker, arrival.label, got, wants,
				last.stored.state, last.stored.failure, last.stored.started.Format(time.RFC3339Nano), last.stored.ended.Format(time.RFC3339Nano))
			continue
		}
		answeredWithin := last.stored.ended.Sub(last.stored.started)
		switch {
		case got == "decision allow" && r.call.evaluation == judgedAllowed && arrival.finished:
			v.reached["reviews allowed"]++
		case got == "decision deny" && record.risk == "high" && r.call.evaluation == judgedTooRisky && arrival.finished && ran[r.call.use].use == "":
			v.reached["reviews denied (high_risk)"]++
		case got == "failure parse_failure" && kind == "review malformed" && arrival.finished:
			v.reached["reviews parse-failed"]++
		case got == "failure runtime_failure" && kind == "review error":
			failed := last.stored.failure == "provider_error" || (last.stored.failure == "gateway_stream_error" && cut)
			if record.message != unavailableVerdict || last.stored.state != "failed" || !failed || answeredWithin >= stormReviewLimit {
				wrong("the review %s of %s met a failing provider and is recorded %q with its request %s %s after %s", r.id, marker, record.message, last.stored.state, last.stored.failure, answeredWithin)
				continue
			}
			if last.stored.failure == "gateway_stream_error" {
				v.tally["reviews whose failing provider a lost gateway cut"]++
			}
			v.reached["reviews provider-failed"]++
		case got == "failure timeout" && kind != "review looks":
			if arrival.finished || !arrival.disconnected || last.relayed.said != "" || last.relayed.asked != 0 || last.relayed.failure == "provider_timeout" || record.at.Sub(r.from) >= 30*time.Second {
				v.tally["reviews past their deadline whose provider had answered or was not left"]++
				continue
			}
			v.reached["reviews timed out"]++
		case got == "failure timeout":
			v.tally["reviews past their deadline while their command ran"]++
		}
	}
	for _, mail := range f.mails {
		v.tally[fmt.Sprintf("mail by %s from a %s thread to a %s thread", mail.cause, threads[mail.source].role, threads[mail.target].role)]++
	}
	for _, key := range order {
		if r := reviews[key]; len(r.requests) != 0 {
			v.tally[fmt.Sprintf("reviews of a %s thread of %s", threads[r.reviewed].role, sessions[r.session].marker)]++
		}
	}
	if f.transportTimeouts != 0 {
		v.tally["requests the Gateway gave up for want of a first byte"] = f.transportTimeouts
	}
	return v
}

func (s *storm) verifiesTheReviews() reviewFacts {
	s.t.Helper()
	facts := s.reviewFacts()
	verdict := judgeTheReviews(facts)
	for _, problem := range verdict.problems {
		s.t.Errorf("the reviews of the storm broke a rule: %s", problem)
	}
	if verdict.reached[reviewBesideAFinalAnswer] == 0 {
		s.t.Errorf("the storm of seed %d had a child end beside a review of its main thread and the verifier found no %s", s.seed, reviewBesideAFinalAnswer)
	}
	for what, count := range verdict.reached {
		s.reached[what] += count
	}
	for what, count := range verdict.tally {
		s.hits[what] += count
	}
	return facts
}

func theReviewVerifierCatches(t *testing.T, facts []reviewFacts, reached map[string]int) {
	t.Helper()
	catches := func(what string, doctored reviewFacts, want string) {
		t.Helper()
		verdict := judgeTheReviews(doctored)
		if !slices.ContainsFunc(verdict.problems, func(problem string) bool { return strings.Contains(problem, want) }) {
			t.Errorf("with %s the verifier reported %q; want a problem that holds %q", what, verdict.problems, want)
		}
	}
	routed, passed, limited := false, false, false
	for at, of := range facts {
		if problems := judgeTheReviews(of).problems; len(problems) != 0 {
			t.Fatalf("the verifier judges the facts of seed %d anew with the problems %q", of.seed, problems)
		}
		if at == 0 {
			const failedClosed = `is recorded as "failure runtime_failure"; want "decision`
			doctored := of.copied()
			doctored.controllers = nil
			for i := range doctored.records {
				if doctored.records[i].kind == "decision" {
					doctored.records[i].kind, doctored.records[i].outcome, doctored.records[i].failure = "failure", "", "runtime_failure"
				}
			}
			for i := range doctored.requests {
				request := &doctored.requests[i]
				request.state, request.failure = "failed", "runtime_persistence_error"
				if request.ended.IsZero() {
					request.ended = request.started.Add(time.Second)
				}
			}
			catches("every judged review recorded as a Runtime failure, its requests failed to persist and no Agent Controller lost", doctored, failedClosed)
			for _, request := range doctored.requests {
				within := request.started.Add(request.ended.Sub(request.started) / 2)
				doctored.controllers = append(doctored.controllers, runtimeSignal{kind: "agent-controller", before: within, after: within})
			}
			if problems := judgeTheReviews(doctored).problems; slices.ContainsFunc(problems, func(problem string) bool { return strings.Contains(problem, failedClosed) }) {
				t.Errorf("with every judged review recorded as a Runtime failure and an Agent Controller lost while each of its requests failed to persist the verifier reported %q; want no review named as recorded against its answer", problems)
			}
			doctored.controllers = nil
			var broken []runtimeSignal
			var begun, ended time.Time
			for i := range doctored.requests {
				request := &doctored.requests[i]
				request.failure = "gateway_stream_error"
				within := request.started.Add(request.ended.Sub(request.started) / 2)
				broken = append(broken, runtimeSignal{kind: "gateway", before: within, after: within})
				if begun.IsZero() || request.started.Before(begun) {
					begun = request.started
				}
				if request.ended.After(ended) {
					ended = request.ended
				}
			}
			for i := range doctored.arrivals {
				if arrival := &doctored.arrivals[i]; arrival.role == "reviewer" {
					arrival.finished, arrival.disconnected = true, false
				}
			}
			for i := range doctored.relayed {
				doctored.relayed[i].finished = false
			}
			doctored.signals = []runtimeSignal{
				{kind: "gateway", before: begun.Add(-time.Millisecond), after: begun.Add(-time.Second)},
				{kind: "gateway", before: ended.Add(time.Second), after: ended.Add(time.Millisecond)},
			}
			catches("every judged review recorded as a Runtime failure, the provider done with each of its requests, each stored as a broken gateway stream and a gateway lost only before the first of them began and after the last of them ended", doctored, failedClosed)
			doctored.signals = append(slices.Clone(of.signals), broken...)
			if problems := judgeTheReviews(doctored).problems; slices.ContainsFunc(problems, func(problem string) bool { return strings.Contains(problem, failedClosed) }) {
				t.Errorf("with every judged review recorded as a Runtime failure, the provider done with each of its requests, each stored as a broken gateway stream and a gateway lost while each was on its way the verifier reported %q; want no review named as recorded against its answer", problems)
			}
			for i := range doctored.relayed {
				doctored.relayed[i].finished = true
			}
			catches("every judged review recorded as a Runtime failure, each stored as a broken gateway stream, a gateway lost while each was on its way and its finish passed on to the Runtime before", doctored, failedClosed)
			for i := range doctored.relayed {
				doctored.relayed[i].finished = false
			}
			for i := range doctored.requests {
				doctored.requests[i].state, doctored.requests[i].failure = "completed", ""
			}
			catches("every judged review recorded as a Runtime failure, each of its requests stored as completed and a gateway lost while each was on its way", doctored, failedClosed)
			const providerFailed = "met a failing provider"
			cutAway := of.copied()
			for i := range cutAway.relayed {
				cutAway.relayed[i].finished = false
			}
			var cuts []runtimeSignal
			var earliest, latest time.Time
			for i := range cutAway.requests {
				if request := &cutAway.requests[i]; request.failure == "provider_error" {
					request.failure = "gateway_stream_error"
					within := request.started.Add(request.ended.Sub(request.started) / 2)
					cuts = append(cuts, runtimeSignal{kind: "gateway", before: within, after: within})
					if earliest.IsZero() || request.started.Before(earliest) {
						earliest = request.started
					}
					if request.ended.After(latest) {
						latest = request.ended
					}
				}
			}
			if len(cuts) != 0 {
				cutAway.signals = []runtimeSignal{
					{kind: "gateway", before: earliest.Add(-time.Millisecond), after: earliest.Add(-time.Second)},
					{kind: "gateway", before: latest.Add(time.Second), after: latest.Add(time.Millisecond)},
				}
				catches("every request a failing provider answered stored as a broken gateway stream and a gateway lost only before the first of them began and after the last of them ended", cutAway, providerFailed)
				cutAway.signals = append(slices.Clone(of.signals), cuts...)
				if problems := judgeTheReviews(cutAway).problems; slices.ContainsFunc(problems, func(problem string) bool { return strings.Contains(problem, providerFailed) }) {
					t.Errorf("with every request a failing provider answered stored as a broken gateway stream and a gateway lost while each was on its way the verifier reported %q; want no review named as meeting a failing provider", problems)
				}
			}
		}
		threadOf := map[string]string{}
		for _, thread := range of.threads {
			threadOf[thread.id] = thread.parent
		}
		verdicts := func(said string) bool {
			return strings.Contains(said, `"rationale":"`) && strings.Contains(said, ": needs more for ")
		}
		if !routed {
			doctored := of.copied()
			for first := range doctored.relayed {
				for second := first + 1; second < len(doctored.relayed) && !routed; second++ {
					a, b := &doctored.relayed[first], &doctored.relayed[second]
					if verdicts(a.said) && verdicts(b.said) && threadOf[a.thread] != threadOf[b.thread] {
						a.said, b.said = b.said, a.said
						routed = true
					}
				}
				if routed {
					break
				}
			}
			if routed {
				catches("the answers of two reviews of different threads given to each other's request", doctored, "and was answered about")
			}
			doctored = of.copied()
			swapped := false
			for first := range doctored.records {
				for second := first + 1; second < len(doctored.records) && !swapped; second++ {
					a, b := &doctored.records[first], &doctored.records[second]
					if a.kind == "decision" && b.kind == "decision" && a.parent != b.parent && strings.Contains(a.rationale, ": needs more for ") && strings.Contains(b.rationale, ": needs more for ") {
						a.outcome, a.risk, a.rationale, b.outcome, b.risk, b.rationale = b.outcome, b.risk, b.rationale, a.outcome, a.risk, a.rationale
						swapped = true
					}
				}
				if swapped {
					break
				}
			}
			if swapped {
				catches("the decisions of two reviews of different threads recorded under each other's review", doctored, "with the answer about")
			}
			routed = routed && swapped
		}
		for at := 0; at < len(of.records) && !limited; at++ {
			record := of.records[at]
			if record.kind != "failure" || record.message != denialLimitReached {
				continue
			}
			ofTheRecord := func(call storedCall) bool {
				return call.session == record.session && call.thread == record.parent && call.request == record.request && call.modelCall == record.modelCall
			}
			if !slices.ContainsFunc(of.calls, ofTheRecord) {
				continue
			}
			limited = true
			refused := "was refused at the limit of denials"
			doctored := of.copied()
			doctored.calls = slices.DeleteFunc(doctored.calls, ofTheRecord)
			verdict := judgeTheReviews(doctored)
			if slices.ContainsFunc(verdict.problems, func(problem string) bool { return strings.Contains(problem, refused) }) || verdict.reached["turn breaker trips"] != judgeTheReviews(of).reached["turn breaker trips"] {
				t.Errorf("with the call of a review refused at the limit of denials never declared the verifier reported %q and counted %d refusals at the limit; want the refusal counted as it is with its call",
					verdict.problems, verdict.reached["turn breaker trips"])
			}
			doctored.records[at].at = time.Time{}
			catches("a review refused at the limit of denials before any call of its run was denied, its own call never declared", doctored, refused+" before")
		}
		if !passed {
			doctored := of.copied()
			for at := range doctored.arrivals {
				if arrival := &doctored.arrivals[at]; arrival.role == "agent" {
					arrival.role, arrival.label, arrival.session = "reviewer", "review allow", of.sessions[0].id
					passed = true
					break
				}
			}
			if passed {
				catches("an agent's request at the provider counted as a reviewer's", doctored, "is explained by no reviewer request of a Runtime")
				if got := judgeTheReviews(doctored).reached; fmt.Sprint(got) != fmt.Sprint(judgeTheReviews(of).reached) {
					t.Errorf("with an agent's request counted as a reviewer's the verifier counted %v; want what it counts without it", got)
				}
			}
		}
	}
	if !routed || !passed || !limited {
		t.Fatalf("the storms left nothing to doctor: answers and records of two threads to swap: %t, an agent's request: %t, a review refused at the limit of denials with its call: %t", routed, passed, limited)
	}
	if none := stormUnreached(reached); len(none) != 0 {
		t.Fatalf("the storms reached everything and the check names %q as not reached", none)
	}
	for _, lost := range []struct{ kind, what string }{{"stop", "reviews across Runtime SIGTERM"}, {"kill", "reviews across Runtime SIGKILL"}} {
		without := map[string]int{}
		for what, count := range reached {
			without[what] = count
		}
		for _, of := range facts {
			doctored := of.copied()
			doctored.signals = slices.DeleteFunc(doctored.signals, func(signal runtimeSignal) bool { return signal.kind == lost.kind })
			without[lost.what] += judgeTheReviews(doctored).reached[lost.what] - judgeTheReviews(of).reached[lost.what]
		}
		if none := stormUnreached(without); !slices.Equal(none, []string{lost.what}) {
			t.Errorf("with every %s of a Runtime left out of the facts the check names %q as not reached; want only %q", lost.kind, none, lost.what)
		}
	}
	for _, beside := range []struct {
		what string
		near func(mail *storedMail, began, ended time.Time)
	}{
		{"a millisecond before the first review of its Session began", func(mail *storedMail, began, _ time.Time) { mail.created = began.Add(-time.Millisecond) }},
		{"a millisecond after the last review of its Session ended", func(mail *storedMail, _, ended time.Time) { mail.created = ended.Add(time.Millisecond) }},
		{"as a message of the child", func(mail *storedMail, _, _ time.Time) { mail.cause = "send_message" }},
		{"for the child from its main thread", func(mail *storedMail, _, _ time.Time) { mail.source, mail.target = mail.target, mail.source }},
	} {
		without := maps.Clone(reached)
		for _, of := range facts {
			doctored := of.copied()
			for at := range doctored.mails {
				mail := &doctored.mails[at]
				if mail.cause != "child_completion" {
					continue
				}
				var began, ended time.Time
				for _, request := range of.requests {
					if request.session != mail.session {
						continue
					}
					if began.IsZero() || request.started.Before(began) {
						began = request.started
					}
					if request.ended.After(ended) {
						ended = request.ended
					}
				}
				beside.near(mail, began, ended)
			}
			as, near := judgeTheReviews(of).reached, judgeTheReviews(doctored).reached
			for _, what := range []string{reviewBesideAMessage, reviewBesideAFinalAnswer} {
				without[what] += near[what] - as[what]
			}
		}
		if none := stormUnreached(without); !slices.Equal(none, []string{reviewBesideAFinalAnswer}) {
			t.Errorf("with every final answer of a child stored %s the check names %q as not reached; want only %q", beside.what, none, reviewBesideAFinalAnswer)
		}
	}
}
