package integration

import (
	"bytes"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"

	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
	providergatewayv1 "github.com/tetral-ai/tetral/services/gateway/gen/tetral/provider_gateway/v1"
)

const (
	reviewWithNoDecision = "approval reviewer decision is unavailable"
	lostOnItsWay         = "Unavailable"
)

func declaring(cmd string) func(request []byte) bool {
	return func(request []byte) bool {
		var write agentcontrollerv1.WriteEventRequest
		return proto.Unmarshal(request, &write) == nil && bytes.Contains(request, []byte(cmd))
	}
}

func (r *reviewedCommands) loses(times int, method string, point holdPoint, matches func(request []byte) bool) {
	for range times {
		r.v.controller.hold(method, point, matches).lose()
	}
}

func (r *reviewedCommands) wasCalled(method string, matches func(request []byte) bool) []string {
	var ends []string
	for _, call := range r.v.controller.callsOf(method) {
		if matches != nil && !matches(call.request) {
			continue
		}
		end := "unanswered"
		if call.ended {
			end = fmt.Sprintf("%s after %d answers", call.code, len(call.answers))
		}
		ends = append(ends, end)
	}
	return ends
}

func (r *reviewedCommands) isCalled(method string, matches func(request []byte) bool, want ...string) {
	r.v.c.t.Helper()
	r.v.c.eventually(fmt.Sprintf("the calls of %s have ended as %q", method, want), 60*time.Second, func() (bool, string) {
		got := r.wasCalled(method, matches)
		return slices.Equal(got, want), fmt.Sprint(got)
	})
}

func (r *reviewedCommands) beginsWithTheCalls(method string, matches func(request []byte) bool, want ...string) {
	r.v.c.t.Helper()
	r.v.c.eventually(fmt.Sprintf("the first calls of %s have ended as %q", method, want), 60*time.Second, func() (bool, string) {
		got := r.wasCalled(method, matches)
		for at := range min(len(got), len(want)) {
			if got[at] != want[at] && got[at] != "unanswered" {
				r.v.c.t.Fatalf("call %d of %s ended as %q; want %q, and the calls so far are %q", at+1, method, got[at], want[at], got)
			}
		}
		return len(got) >= len(want) && slices.Equal(got[:len(want)], want), fmt.Sprint(got)
	})
}

func lostAfter(answers int) string {
	return fmt.Sprintf("%s after %d answers", lostOnItsWay, answers)
}

func (r *reviewedCommands) theRuntimeToldToStopHandsTheSessionOver() {
	r.v.c.t.Helper()
	r.v.runtime.signal(syscall.SIGTERM)
	if failed := r.v.runtime.awaitExit(30 * time.Second); failed {
		r.v.c.t.Fatal("the Runtime told to stop ended with a failure; want it to end clean after handing its Session over")
	}
	releases := r.v.controller.callsOf("ReleaseRuntimeBinding")
	if len(releases) != 1 || len(releases[0].answers) != 1 || decoded(r.v.c.t, releases[0].answers[0], &agentcontrollerv1.ReleaseRuntimeBindingResponse{}).GetHandoffId() == "" {
		r.v.c.t.Fatalf("the Runtime released its Session by %d calls; want one call answered with a handoff", len(releases))
	}
}

func TestAReviewersCommandWhoseDeclarationHasNoKnownAnswerIsLookedUpByItsWriteAfterItsRequestEndedAndHoldsOneResultOnlyWhenItIsStoredAndTheSessionIsHandedOver(t *testing.T) {
	t.Parallel()
	const ok = "OK after 1 answers"
	for _, declaration := range []struct {
		name         string
		lost         holdPoint
		closeoutLost int
		refused      string
		declared     []string
		closedOut    []string
		stored       []string
		shown        []string
	}{
		{name: "when Agent Controller never stored it", lost: beforeTheCall, refused: "model request is already sealed",
			declared: []string{lostAfter(0), lostAfter(0), lostAfter(0), "FailedPrecondition after 0 answers"}, closedOut: []string{}, stored: []string{},
			shown: []string{"session.thread_created", "span.model_request_start", "approval_review.failure", "span.model_request_end is_error=true"}},
		{name: "when Agent Controller stored it and none of its answers arrived", lost: beforeItsAnswer,
			declared: []string{lostAfter(1), lostAfter(1), lostAfter(1), ok}, closedOut: []string{ok},
			stored: []string{"call cancelled allow, machine none, instruction none, command none"},
			shown: []string{"session.thread_created", "span.model_request_start", "agent.tool_use exec_command allow", "approval_review.failure", "span.model_request_end is_error=true",
				"agent.tool_result error Tool execution was cancelled; the call took no effect."}},
		{name: "when Agent Controller stored it and none of its answers arrived nor the first answers of its closeout", lost: beforeItsAnswer, closeoutLost: 3,
			declared: []string{lostAfter(1), lostAfter(1), lostAfter(1), ok}, closedOut: []string{lostAfter(1), lostAfter(1), lostAfter(1), ok},
			stored: []string{"call cancelled allow, machine none, instruction none, command none"},
			shown: []string{"session.thread_created", "span.model_request_start", "agent.tool_use exec_command allow", "approval_review.failure", "span.model_request_end is_error=true",
				"agent.tool_result error Tool execution was cancelled; the call took no effect."}},
	} {
		t.Run(declaration.name, func(t *testing.T) {
			besideOtherTests(t)
			r := commandsUnderReview(t)
			if declaration.refused != "" {
				r.v.c.expectsErrors("agent-controller", "runtime_declaration_rejected").naming(declaration.refused)
			}
			command := r.reviewed("sudo make")
			r.looksFirst(command, "cat Makefile")
			r.loses(3, "WriteEvent", declaration.lost, declaring("cat Makefile"))
			r.loses(declaration.closeoutLost, "CloseOutApprovalReviewerCall", beforeItsAnswer, nil)
			r.asks("sums up", reviewWithNoDecision, providerReplyEvent{Type: "text", Text: "Stopped."})
			r.replies("do it", command)
			r.beginsWithTheCalls("WriteEvent", declaring("cat Makefile"), declaration.declared[:3]...)
			r.v.provider.reached("sums up", "finished", 60*time.Second)
			r.v.c.awaitIdle(r.v.key, r.session, 1)
			r.isCalled("WriteEvent", declaring("cat Makefile"), declaration.declared...)
			r.isCalled("CloseOutApprovalReviewerCall", nil, declaration.closedOut...)
			if got := r.reviewerCalls(); !reflect.DeepEqual(got, declaration.stored) {
				t.Fatalf("the reviewer's calls are stored as %q; want %q", got, declaration.stored)
			}
			r.theReviewerThreadShows(declaration.shown...)
			r.laptop.wasSentNoOtherTool()
			r.hasTheResults("error " + failedReview(reviewWithNoDecision))
			r.hasTheRecords(map[string]any{"type": "approval_review.failure", "failure_kind": "runtime_failure", "message": reviewWithNoDecision})
			r.reviewerIsAsked(1)
			if got, want := r.requestsOfReviewers(), "failed runtime_persistence_error"; got != want {
				t.Fatalf("the reviewer's request ended as %q; want %q", got, want)
			}
			r.nothingOfAReviewIsLeftOpen()
			r.theRuntimeToldToStopHandsTheSessionOver()
			r.isCalled("WriteEvent", declaring("cat Makefile"), declaration.declared...)
			r.isCalled("CloseOutApprovalReviewerCall", nil, declaration.closedOut...)
			r.theReviewerThreadShows(declaration.shown...)
			r.nothingOfAReviewIsLeftOpen()
		})
	}
}

func TestACancelOrASettlementOfAReviewersCommandAtItsMachineOfWhichNoAnswerArrivesIsAskedAgainAndTheMachineIsToldToCancelOnceAndTheCallHoldsOneResult(t *testing.T) {
	t.Parallel()
	const ok = "OK after 1 answers"
	for _, unanswered := range []struct {
		name   string
		method string
		lost   holdPoint
		ends   string
	}{
		{"when the cancel never reached Agent Controller", "CancelToolCall", beforeTheCall, lostAfter(0)},
		{"when the cancel was stored and none of its answers arrived", "CancelToolCall", beforeItsAnswer, lostAfter(1)},
		{"when the settlement never reached Agent Controller", "SettleMachineCallResult", beforeTheCall, lostAfter(0)},
		{"when the settlement was stored and none of its answers arrived", "SettleMachineCallResult", beforeItsAnswer, lostAfter(1)},
	} {
		t.Run(unanswered.name, func(t *testing.T) {
			besideOtherTests(t)
			r := commandsUnderReview(t)
			command := r.reviewed("sudo make")
			r.looksFirst(command, "cat Makefile")
			r.loses(3, unanswered.method, unanswered.lost, nil)
			r.replies("do it", command)
			looked := r.laptop.nextTool(30 * time.Second)
			r.v.c.interrupt(r.v.key, r.session)
			r.v.c.eventually("the cleanup of the interrupted review asked Agent Controller to cancel or to settle the reviewer's command", 30*time.Second, func() (bool, string) {
				return len(r.v.controller.callsOf("CancelToolCall"))+len(r.v.controller.callsOf("SettleMachineCallResult")) > 0, "neither yet"
			})
			if cancels, settlements := r.v.controller.callsOf("CancelToolCall"), r.v.controller.callsOf("SettleMachineCallResult"); len(cancels) == 0 || (len(settlements) > 0 && !cancels[0].began.Before(settlements[0].began)) {
				t.Fatalf("the cleanup of the interrupted review asked Agent Controller for %d cancels and %d settlements of the reviewer's command, the settlement first; want the cancel before any settlement", len(cancels), len(settlements))
			}
			if unanswered.method == "CancelToolCall" {
				r.beginsWithTheCalls("CancelToolCall", nil, unanswered.ends, unanswered.ends, unanswered.ends)
			}
			if cancelled := r.laptop.nextTool(30 * time.Second); cancelled.kind != "tool.cancel" || cancelled.payload["task_id"] != looked.payload["task_id"] {
				t.Fatalf("after the interrupt the machine was sent %s of the task %v; want the cancel of the reviewer's command, the task %v", cancelled.kind, cancelled.payload["task_id"], looked.payload["task_id"])
			}
			r.v.c.awaitIdle(r.v.key, r.session, 1)
			for _, method := range []string{"CancelToolCall", "SettleMachineCallResult"} {
				want := []string{ok}
				if method == unanswered.method {
					want = []string{unanswered.ends, unanswered.ends, unanswered.ends, ok}
				}
				r.isCalled(method, nil, want...)
			}
			r.laptop.wasSentNoOtherTool()
			r.theReviewerThreadShows("session.thread_created", "span.model_request_start", "agent.tool_use exec_command allow", "span.model_request_end is_error=false",
				"agent.tool_result error Tool execution outcome is unknown because the turn ended: the call may have run; check effects before retrying.")
			r.hasTheRecords()
			r.nothingOfAReviewIsLeftOpen()
			r.theRuntimeToldToStopHandsTheSessionOver()
		})
	}
}

func TestTheCleanupOfAReviewWhoseSessionWentToANewProcessWritesNothingAfterItsFirstAnswerThatSaysSo(t *testing.T) {
	besideOtherTests(t)
	r := commandsUnderReview(t, "TETRAL_AGENT_CONTROLLER_WRITE_REQUEST_END_TIMEOUT_MS=120000")
	v, c := r.v, r.v.c
	command := r.reviewed("sudo make")
	r.looksFirst(command, "cat Makefile")
	r.loses(3, "WriteEvent", beforeItsAnswer, declaring("cat Makefile"))
	main := c.mainThread(r.session)
	ofTheReviewer := func(request []byte) bool {
		var end agentcontrollerv1.WriteRequestEndRequest
		return proto.Unmarshal(request, &end) == nil && end.GetScope().GetSessionThreadId() != main
	}
	end := v.controller.hold("WriteRequestEnd", beforeTheCall, ofTheReviewer)
	v.provider.expect(providerExpectation{ID: "sums up on the process that lost the Session", Route: "anthropic-messages", Contains: reviewWithNoDecision, Held: true, Answer: textReply("Never said.")})
	r.replies("do it", command)
	r.beginsWithTheCalls("WriteEvent", declaring("cat Makefile"), lostAfter(1), lostAfter(1), lostAfter(1))
	end.await(30 * time.Second)
	v.provider.reached("sums up on the process that lost the Session", "arrived", 60*time.Second)
	first, _, _ := c.currentProcess("runtime-1")
	report := v.controller.holdEvery("ReportRuntimeProcess", func(request []byte) bool {
		var told agentcontrollerv1.ReportRuntimeProcessRequest
		return proto.Unmarshal(request, &told) == nil && told.GetRuntimeProcessId() == first
	})
	report.await(30 * time.Second)
	firstProcess := v.runtime
	r.asks("sums up", reviewWithNoDecision, providerReplyEvent{Type: "text", Text: "Stopped."})
	c.startRuntime("runtime-1", 44, 45, 4, "TETRAL_AGENT_CONTROLLER_GRPC_ADDR="+v.controller.address, "TETRAL_PROVIDER_GATEWAY_GRPC_ADDR="+v.gateway.address)
	v.provider.reached("sums up", "finished", 60*time.Second)
	c.awaitIdle(v.key, r.session, 1)
	stored := []string{"call cancelled allow, machine none, instruction none, command none"}
	if got := r.reviewerCalls(); !reflect.DeepEqual(got, stored) {
		t.Fatalf("after the Session went to a new process the reviewer's calls are stored as %q; want the one call closed by the repair, %q", got, stored)
	}
	if got, want := r.requestsOfReviewers(), "failed runtime_lost"; got != want {
		t.Fatalf("after the Session went to a new process the reviewer's request is stored as %q; want it closed by the repair, %q", got, want)
	}
	refused := c.expectsErrors("agent-controller", "runtime_declaration_rejected").naming(`"operation":"write_request_end"`, "runtime binding is stale")
	end.release()
	c.eventually("the end of the reviewer's request by the process that lost the Session is answered that the Session is another's", 30*time.Second, func() (bool, string) {
		ends := v.controller.callsOf("WriteRequestEnd")
		for _, call := range ends {
			if ofTheReviewer(call.request) && call.ended && call.code == codes.OK && len(call.answers) == 1 {
				return decoded(t, call.answers[0], &agentcontrollerv1.WriteRequestEndResponse{}).GetStale() != nil, "answered, and not as another's"
			}
		}
		return false, "unanswered"
	})
	refused.end()
	report.release()
	if failed := firstProcess.awaitExit(30 * time.Second); !failed {
		t.Fatal("the process told that it is no longer its Runtime's current one ended clean; want it to end with a failure")
	}
	r.isCalled("WriteEvent", declaring("cat Makefile"), lostAfter(1), lostAfter(1), lostAfter(1))
	r.isCalled("CloseOutApprovalReviewerCall", nil)
	r.isCalled("WriteRequestEnd", ofTheReviewer, "OK after 1 answers")
	if got := r.reviewerCalls(); !reflect.DeepEqual(got, stored) {
		t.Fatalf("after the cleanup of the process that lost the Session the reviewer's calls are stored as %q; want them as its repair left them, %q", got, stored)
	}
	r.nothingOfAReviewIsLeftOpen()
}

func TestAReviewWhoseReviewerThreadIsGivenAfterItsDeadlineAsksNoModelAndDeniesItsCommandAndOneWhoseThreadIsGivenInTimeIsAsked(t *testing.T) {
	t.Parallel()
	t.Run("given after the deadline", func(t *testing.T) {
		besideOtherTests(t)
		r := commandsUnderReview(t, reviewsEndAfterTwoSeconds)
		command := r.reviewed("sudo make")
		given := r.v.controller.hold("EnsureApprovalReviewerTrunk", beforeItsAnswer, nil)
		admission := r.v.controller.hold("AdmitApprovalReviewInput", beforeTheCall, nil)
		defer admission.lose()
		r.asks("sums up", "did not finish before its deadline", providerReplyEvent{Type: "text", Text: "Stopped."})
		r.replies("do it", command)
		given.await(30 * time.Second)
		stored := time.Now()
		r.v.c.eventually("the answer that gives the reviewer thread was kept past the deadline of the review", 10*time.Second, func() (bool, string) {
			return time.Since(stored) > 2400*time.Millisecond, ""
		})
		r.reviewerIsAsked(0)
		given.release()
		r.isCalled("EnsureApprovalReviewerTrunk", nil, "OK after 1 answers")
		if asked := r.v.controller.callsOf("EnsureApprovalReviewerTrunk")[0]; asked.closed.Sub(asked.began) <= 2*time.Second {
			t.Fatalf("the call that gives the reviewer thread was answered after %s; this run is of one answered after the review's two seconds", asked.closed.Sub(asked.began))
		}
		failures := func() int {
			return r.v.c.count(`SELECT count(*) FROM session_events WHERE session_id = $1 AND type = 'approval_review.failure'`, r.session)
		}
		r.v.c.eventually("the review that was given its reviewer thread late asked to admit an input of its reviewer or stored its failure", 30*time.Second, func() (bool, string) {
			return len(r.wasCalled("AdmitApprovalReviewInput", nil)) > 0 || failures() > 0, "neither yet"
		})
		if admissions := r.wasCalled("AdmitApprovalReviewInput", nil); len(admissions) != 0 || failures() != 1 {
			t.Fatalf("a review whose reviewer thread was given after its deadline asked Agent Controller to admit an input of its reviewer by the calls %q and stored %d failures; want no such call and one failure", admissions, failures())
		}
		summed := r.v.provider.reached("sums up", "finished", 60*time.Second).asked(t)
		r.v.c.awaitIdle(r.v.key, r.session, 1)
		if got, want := timeless(summed.history), with(saidSoFar, "assistant: calls exec_command "+quoted(command), "user: result of exec_command failed "+quoted(pastTheDeadline)); !reflect.DeepEqual(got, want) {
			t.Fatalf("the request after the review asked the model with %q; want %q", got, want)
		}
		r.isCalled("EnsureApprovalReviewerTrunk", nil, "OK after 1 answers")
		r.reviewerIsAsked(0)
		r.laptop.wasSentNoOtherTool()
		r.hasTheResults("error " + pastTheDeadline)
		r.hasTheRecords(map[string]any{"type": "approval_review.failure", "failure_kind": "timeout", "message": "approval review did not finish before its deadline"})
		if got := r.evaluations(); !reflect.DeepEqual(got, []string{judgedWithNoVerdict}) {
			t.Fatalf("the command was judged %q; want %q", got, judgedWithNoVerdict)
		}
		if got := r.requestsOfReviewers(); got != "" {
			t.Fatalf("the reviewer's requests are stored as %q; want none", got)
		}
		r.theReviewerThreadShows("session.thread_created", "approval_review.failure")
		r.nothingOfAReviewIsLeftOpen()
	})
	t.Run("given in time", func(t *testing.T) {
		besideOtherTests(t)
		r := commandsUnderReview(t, reviewsEndAfterTwoSeconds)
		command := r.reviewed("sudo make")
		given := r.v.controller.hold("EnsureApprovalReviewerTrunk", beforeItsAnswer, nil)
		r.willBeAnswered(command, allowing())
		r.replies("do it", command)
		given.await(30 * time.Second)
		given.release()
		allowed := r.atTheMachine(30*time.Second, "sudo make")
		r.endsAndIsSummedUp(allowed, "built", with(saidSoFar, "assistant: calls exec_command "+quoted(command), "user: result of exec_command "+quoted(ran("built")))...)
		r.isCalled("EnsureApprovalReviewerTrunk", nil, "OK after 1 answers")
		r.isJudged(judgedAllowed)
		r.nothingOfAReviewIsLeftOpen()
	})
}

type reviewEnds int

const (
	atItsDeadline reviewEnds = iota
	byAnInterrupt
	byAReplyThatFails
)

func TestAReviewThatEndsWhileTheWriteOfABlockOfItsReplyHasNoAnswerEndsItsReplyBeforeThatAnswerAndSettlesWhatTheWriteStoredOnceItArrives(t *testing.T) {
	t.Parallel()
	const (
		said     = "Reads the build file first."
		thought  = "weighs what the command changes"
		declared = "agent.tool_use exec_command allow"
		noEffect = "agent.tool_result error Tool execution was cancelled; the call took no effect."
		ended    = "span.model_request_end is_error=true"
	)
	look := callOf("exec_command", map[string]any{"cmd": "cat Makefile"})
	for _, block := range []struct {
		name    string
		reply   []providerReplyEvent
		written func(main string) func(request []byte) bool
		stores  string
	}{
		{"of text", []providerReplyEvent{{Type: "text", Text: said}, look}, func(string) func([]byte) bool {
			return func(request []byte) bool { return bytes.Contains(request, []byte(said)) }
		}, "agent.message " + said},
		{"that begins a thought", []providerReplyEvent{{Type: "reasoning", Text: thought}, look}, func(main string) func([]byte) bool {
			return func(request []byte) bool {
				var write agentcontrollerv1.WriteEventRequest
				return proto.Unmarshal(request, &write) == nil && write.GetEventType() == "agent.thinking" && write.GetScope().GetSessionThreadId() != main
			}
		}, "agent.thinking"},
		{"that declares a command", []providerReplyEvent{look}, func(string) func([]byte) bool { return declaring("cat Makefile") }, declared},
	} {
		for _, ends := range []struct {
			name string
			by   reviewEnds
		}{{"at its deadline", atItsDeadline}, {"by an interrupt", byAnInterrupt}, {"by a reply that fails for good", byAReplyThatFails}} {
			t.Run(ends.name+" during a write "+block.name, func(t *testing.T) {
				besideOtherTests(t)
				var settings []string
				if ends.by == atItsDeadline {
					settings = append(settings, reviewsEndAfterTwoSeconds)
				}
				r := commandsUnderReview(t, settings...)
				command := r.reviewed("sudo make")
				events := slices.Clone(block.reply)
				if ends.by == byAReplyThatFails {
					events = append(events, providerReplyEvent{Type: "reasoning", Text: strings.Repeat("x", 2200000)})
				}
				r.v.provider.expect(providerExpectation{ID: "looks", Route: reviewerRoute, Credential: openaiPlatformKey, Review: &providerReview{Action: quoted(command)},
					Answer: providerAnswer{Kind: "reply", Events: events, PauseAfterToolCalls: 1}})
				written := block.written(r.v.c.mainThread(r.session))
				write := r.v.controller.hold("WriteEvent", beforeItsAnswer, written)
				r.replies("do it", command)
				write.await(30 * time.Second)
				if held := r.wasCalled("WriteEvent", written); !slices.Equal(held, []string{"unanswered"}) {
					t.Fatalf("when the write of the block reached its hold the writes of that block were %q; this run is of one write with no answer yet", held)
				}
				shown := []string{"session.thread_created", "span.model_request_start", block.stores}
				calls, request, writes := []string{}, "interrupted runtime_interrupted", []string{"OK after 1 answers"}
				var records []map[string]any
				var results []string
				if block.stores == declared {
					calls = append(calls, "call cancelled allow, machine none, instruction none, command none")
				}
				switch ends.by {
				case atItsDeadline:
					r.asks("sums up", "did not finish before its deadline", providerReplyEvent{Type: "text", Text: "Stopped."})
					r.v.provider.reached("looks", "disconnected", 15*time.Second)
					shown = append(shown, "approval_review.failure", ended)
					records = append(records, map[string]any{"type": "approval_review.failure", "failure_kind": "timeout", "message": "approval review did not finish before its deadline"})
					results = append(results, "error "+pastTheDeadline)
				case byAnInterrupt:
					r.v.c.interrupt(r.v.key, r.session)
					r.v.provider.reached("looks", "disconnected", 30*time.Second)
					shown = append(shown, ended)
				case byAReplyThatFails:
					r.asks("sums up", reviewWithNoDecision, providerReplyEvent{Type: "text", Text: "Stopped."})
					r.v.provider.release("looks")
					r.v.c.eventually("the Gateway ended the reviewer's reply for good", 30*time.Second, func() (bool, string) {
						streams := r.reviewerStreams()
						if len(streams) != 1 || len(streams[0].answers) == 0 {
							return false, fmt.Sprint(len(streams))
						}
						last := decoded(t, streams[0].answers[len(streams[0].answers)-1], &providergatewayv1.ProviderStreamEvent{}).GetProviderError().GetError()
						return last.GetCode() == "provider_stream_limit_exceeded" && !last.GetRetryable(), last.GetCode()
					})
					if block.stores != declared {
						shown = append(shown, declared)
						calls = append(calls, "call cancelled allow, machine none, instruction none, command none")
					}
					if block.stores == "agent.thinking" {
						writes = append(writes, "OK after 1 answers")
					}
					shown = append(shown, "agent.thinking", "approval_review.failure", ended)
					request = "failed provider_error"
					records = append(records, map[string]any{"type": "approval_review.failure", "failure_kind": "runtime_failure", "message": reviewWithNoDecision})
					results = append(results, "error "+failedReview(reviewWithNoDecision))
				}
				closeouts := []string{}
				for range calls {
					shown = append(shown, noEffect)
					closeouts = append(closeouts, "OK after 1 answers")
				}
				if got, want := r.wasCalled("WriteEvent", written), []string{"unanswered"}; !reflect.DeepEqual(got, want) {
					t.Fatalf("when the reviewer's reply had ended the write of its block was %q; want it still with no answer, %q", got, want)
				}
				write.release()
				if ends.by != byAnInterrupt {
					r.v.provider.reached("sums up", "finished", 60*time.Second)
				}
				r.v.c.awaitIdle(r.v.key, r.session, 1)
				r.v.c.eventually("the reviewer's request has ended as "+request, 30*time.Second, func() (bool, string) {
					state := r.requestsOfReviewers()
					return state == request, state
				})
				r.isCalled("CloseOutApprovalReviewerCall", nil, closeouts...)
				r.isCalled("WriteEvent", written, writes...)
				if got := r.reviewerCalls(); !reflect.DeepEqual(got, calls) {
					t.Fatalf("the reviewer's calls are stored as %q; want %q", got, calls)
				}
				r.theReviewerThreadShows(shown...)
				r.laptop.wasSentNoOtherTool()
				r.hasTheRecords(records...)
				r.hasTheResults(results...)
				if ends.by == byAnInterrupt {
					r.shows("after the interrupt", with(readSoFar, "user.interrupt", ended, "session.status_idle end_turn")...)
				}
				r.reviewerIsAsked(1)
				r.nothingOfAReviewIsLeftOpen()
			})
		}
	}
}
