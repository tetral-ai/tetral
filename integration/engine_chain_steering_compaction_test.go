package integration

import (
	"fmt"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/tetral-ai/tetral/internal/protocol"
	agentruntimev1 "github.com/tetral-ai/tetral/services/agent-runtime/gen/tetral/agent_runtime/v1"
	providergatewayv1 "github.com/tetral-ai/tetral/services/gateway/gen/tetral/provider_gateway/v1"
)

const (
	smallCeiling   = 16_000
	pictureTokens  = 1_500
	paperTokens    = 2_000
	reportedOutput = 20
)

func tokensOf(text string) int { return (len(text) + 3) / 4 }

type steeredWindow struct {
	v       *conversation
	laptop  *connectedMachine
	session string
	name    string
}

func (v *conversation) opensAWindowToSteer(laptop *connectedMachine, name string, reported int, opens ...providerReplyEvent) *steeredWindow {
	c := v.c
	c.t.Helper()
	agent := c.createAgentAs(v.key, map[string]any{"name": name, "model": modelOf(leadModel, 2*smallCeiling), "multiagent": subAgents("enabled")})
	session, _ := c.createSessionOn(v.key, agent, onTheLaptop(laptop))
	s := &steeredWindow{v: v, laptop: laptop, session: session, name: name}
	history := reportedReply("opened "+name+" "+strings.Repeat("o", 20_000), reported)
	if len(opens) > 0 {
		s.expects("opens", "first of "+name, false, calls(opens...))
		s.expects("opened", "status: delivered", false, history)
	} else {
		s.expects("opened", "first of "+name, false, history)
	}
	c.sendMessage(v.key, session, "first of "+name)
	s.reached("opened", "finished")
	c.eventually("the main thread rests", 30*time.Second, func() (bool, string) {
		rows := c.rowsOfTheThread(session, c.mainThread(session))
		return strings.HasPrefix(rows, "idle no run "), rows
	})
	return s
}

func (s *steeredWindow) expects(id, contains string, held bool, answer providerAnswer) {
	s.v.provider.expect(providerExpectation{ID: s.name + " " + id, Thread: "main", Route: "anthropic-messages", Contains: contains, Held: held, Answer: answer})
}

func (s *steeredWindow) reached(id, reached string) providerArrival {
	s.v.c.t.Helper()
	return s.v.provider.reached(s.name+" "+id, reached, 60*time.Second)
}

func (s *steeredWindow) release(id string) { s.v.provider.release(s.name + " " + id) }

func (s *steeredWindow) asked() (agents []string, summaries int) {
	s.v.c.t.Helper()
	main := s.v.c.mainThread(s.session)
	for _, request := range s.v.requestsOfTheSession(s.session) {
		if request.GetSessionThreadId() != main {
			continue
		}
		if request.GetRequestKind() == providergatewayv1.ProviderRequestKind_PROVIDER_REQUEST_KIND_COMPACTION_SUMMARY {
			summaries++
			agents = append(agents, "summary")
			continue
		}
		agents = append(agents, "agent")
	}
	return agents, summaries
}

func (s *steeredWindow) restsAfterOneMoreTurn() {
	c := s.v.c
	c.t.Helper()
	c.awaitRest(s.v.key, s.session)
	starts := 0
	main := c.mainThread(s.session)
	for _, event := range c.threadEvents(s.v.key, s.session, main) {
		if event["type"] == "session.thread_status_running" || event["type"] == "session.status_running" {
			starts++
		}
	}
	if starts != 2 {
		c.t.Fatalf("the main thread of %s started %d runs; want its first turn's and one for everything after it", s.name, starts)
	}
	c.errorsAre(s.v.key, s.session)
}

func acceptsTheMessage(session, text string) func(request []byte) bool {
	return func(request []byte) bool {
		var input agentruntimev1.AcceptInputRequest
		return proto.Unmarshal(request, &input) == nil && input.GetSessionId() == session && strings.Contains(input.GetMessagesJson(), text)
	}
}

type driveAddedInTheRun struct {
	joins, config *heldCall
	unread        *heldCall
}

func (s *steeredWindow) startsARunThatADriveIsAddedTo(toRuntime *relay, starts string, joins func()) *driveAddedInTheRun {
	v, c := s.v, s.v.c
	c.t.Helper()
	first := toRuntime.hold("AcceptInput", beforeTheCall, acceptsTheMessage(s.session, starts))
	added := &driveAddedInTheRun{
		joins:  toRuntime.holdEvery("AcceptInput", func(request []byte) bool { return !acceptsTheMessage(s.session, starts)(request) }),
		config: toRuntime.hold("ApplyRuntimeConfig", beforeTheCall, configures(s.session)),
		unread: v.controller.hold("ReadDriveSettings", beforeTheCall, of(s.session)),
	}
	c.sendMessage(v.key, s.session, starts)
	first.await(30 * time.Second)
	joins()
	drive, _ := objectOf(c.t, "create a drive", c.call(http.MethodPost, "/v1/drives", apiKey(v.key), map[string]any{}), http.StatusCreated)["id"].(string)
	objectOf(c.t, "add the drive", c.call(http.MethodPost, "/v1/sessions/"+s.session+"/drives", apiKey(v.key), map[string]any{"drive_id": drive, "access": "read_only"}), http.StatusCreated)
	first.release()
	return added
}

func occurrences(history []string, line string) int {
	count := 0
	for _, held := range history {
		if held == line {
			count++
		}
	}
	return count
}

func TestWhatJoinsARunIsReadWholeByTheRequestThatFollowsThoughTheConversationFillsBeforeThatRequestIsMade(t *testing.T) {
	t.Parallel()
	for _, joins := range []string{"a message with a picture and a paper", "the mail of a sub-agent"} {
		for _, fills := range []string{"a notice", "a background summary that is stored", "a drive whose settings are not read at first beside a long message"} {
			for _, by := range []string{"the Runtime that committed it", "a Runtime that loads it"} {
				mail := joins == "the mail of a sub-agent"
				if mail && fills != "a notice" {
					continue
				}
				t.Run(joins+", "+fills+", "+by, func(t *testing.T) {
					besideOtherTests(t)
					lost, name := by == "a Runtime that loads it", "steered"
					inTheBackground, beside := fills == "a background summary that is stored", strings.HasPrefix(fills, "a drive")
					settings := []string{"TETRAL_RUNTIME_COMPACTION_BACKGROUND=" + fmt.Sprint(inTheBackground)}
					v := newRelayedConversation(t, settings...)
					c := v.c
					toRuntime := v.reachTheRuntimeThroughARelay()
					laptop := c.connectMachine(v.key, "laptop")
					picture, pictureAsked := pictureBlock(t, 24, 16)
					paper, paperAsked := paperBlock(2)
					text, asks := "look at both", "look at both"
					answer := "Done by worker. " + strings.Repeat("w", 12_000)

					opened := 5_000
					if inTheBackground {
						opened = 14_000
					}
					var opens []providerReplyEvent
					if mail {
						asks = "Done by worker."
						opens = append(opens, spawn("worker", map[string]any{"fork_turns": "none"}))
						v.provider.expect(providerExpectation{ID: "worker", Thread: "worker", Held: true, Answer: textReply(answer)})
					}
					s := v.opensAWindowToSteer(laptop, name, opened, opens...)
					joined, wanted := tokensOf(text)+pictureTokens+paperTokens, []string{"user: " + text, "user: " + pictureAsked, "user: " + paperAsked}
					if mail {
						joined, wanted = tokensOf(`[{"content":[{"text":`+quoted(finalAnswer("worker", answer))+`,"type":"text"}]}]`), []string{"user: " + finalAnswer("worker", answer)}
					}
					if inTheBackground {
						s.expects("background", firstSummaryPrompt, true, textReply("## Objective\nOpen "+name+"."))
					}
					s.expects("second", "second of "+name, true, reportedReply("the second reply", smallCeiling-1-reportedOutput-joined))
					later := "later of " + name
					var added *driveAddedInTheRun
					if beside {
						added = s.startsARunThatADriveIsAddedTo(toRuntime, "second of "+name, func() { c.sendContent(v.key, s.session, textBlock(text), picture, paper) })
					} else {
						c.sendMessage(v.key, s.session, "second of "+name)
					}
					s.reached("second", "arrived")
					committed := v.controller.hold("CommitInputs", beforeItsAnswer, of(s.session))
					switch {
					case mail:
						v.provider.release("worker")
						c.awaitMailsTakenByTheMainThread(s.session, 1)
					case beside:
						added.joins.release()
						c.awaitDelivered(s.session, 3, "runtime-1")
					default:
						c.sendContent(v.key, s.session, textBlock(text), picture, paper)
						c.awaitDelivered(s.session, 3, "runtime-1")
					}
					next := reportedReply("read it", smallCeiling+1_000)
					switch {
					case inTheBackground:
						next = reportedReply("read it", 9_000)
						s.reached("background", "arrived")
					case beside:
						later += " " + strings.Repeat("v", 24_000)
						next = reportedReply("read it", smallCeiling-1_000)
					}
					s.expects("reads it", asks, true, next)
					s.release("second")

					committed.await(30 * time.Second)
					var cut *heldCall
					switch {
					case beside:
						added.config.release()
						c.sendMessage(v.key, s.session, later)
						c.awaitDelivered(s.session, 4, "runtime-1")
						if lost {
							cut = v.controller.hold("WriteRequestEnd", beforeItsAnswer, endsOf(s.session))
						}
						committed.release()
						added.unread.await(30 * time.Second)
						added.unread.lose()
					default:
						laptop.reportDriveSync(s.session, "sync_1", protocol.DriveSyncOutcome{Committed: 2, Deleted: 1, Rejected: []protocol.DriveRejection{}, NotSynced: []protocol.DriveNotSynced{}})
						c.awaitReportHeldByTheRuntime(s.session, 1)
						if inTheBackground {
							s.release("background")
							c.awaitSummaries(s.session, "background stored")
						}
						if lost {
							cut = v.controller.hold("AppendRuntimeNotification", beforeItsAnswer, of(s.session))
						}
						committed.release()
					}
					if cut != nil {
						cut.await(30 * time.Second)
						v.killRuntime()
						v.startRuntime()
					}

					reads := s.reached("reads it", "arrived").asked(t).history
					for _, line := range wanted {
						if occurrences(reads, line) != 1 {
							t.Fatalf("the first request after the commit holds %q %d times in\n%q\nwant it once, as it was sent", line, occurrences(reads, line), reads)
						}
					}
					if !slices.ContainsFunc(reads, func(line string) bool { return strings.HasPrefix(line, "assistant: opened "+name+" ooo") }) || strings.Contains(strings.Join(reads, "\n"), later) {
						t.Fatalf("the first request after the commit holds\n%q\nwant the conversation as it was and nothing that came after the commit", reads)
					}
					wantBefore := []string{"agent", "agent", "agent"}
					if inTheBackground {
						wantBefore = append(wantBefore, "summary")
					}
					if len(opens) > 0 {
						wantBefore = append(wantBefore, "agent")
					}
					before, _ := s.asked()
					slices.Sort(before)
					slices.Sort(wantBefore)
					if !slices.Equal(before, wantBefore) {
						t.Fatalf("up to the first request after the commit the model was asked %q; want %q", before, wantBefore)
					}
					if !beside {
						c.sendMessage(v.key, s.session, later)
						c.eventually("the later message is held by the Runtime", 30*time.Second, func() (bool, string) {
							runs := c.runsOfMessages(s.session)
							return runs[len(runs)-1] == "accepted in no run", fmt.Sprint(runs)
						})
					}
					if !inTheBackground {
						s.expects("summary", firstSummaryPrompt, false, textReply("## Objective\nOpen "+name+"."))
					}
					s.expects("reads the later", "later of "+name, false, textReply("went on "+name))
					s.release("reads it")
					last := s.reached("reads the later", "finished").asked(t).history
					if got := occurrences(last, "user: "+later); got != 1 {
						t.Fatalf("the last request holds the later message %d times; want once", got)
					}
					s.restsAfterOneMoreTurn()
					swapped, followed := "sync swapped", []string{"summary", "agent"}
					if inTheBackground {
						swapped, followed = "background swapped", []string{"agent"}
					}
					c.awaitSummaries(s.session, swapped)
					if all, _ := s.asked(); !slices.Equal(all[len(before):], followed) {
						t.Fatalf("after the message was read the model was asked %q; want %q", all[len(before):], followed)
					}
				})
			}
		}
	}
}

func TestMessagesThatFillTheConversationBeforeARequestIsMadeWaitUntilItIsCompactedAndAreThenReadWhole(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t, "TETRAL_RUNTIME_COMPACTION_BACKGROUND=false")
	c := v.c
	s := v.opensAWindowToSteer(c.connectMachine(v.key, "laptop"), "filled", 5_000)
	picture, pictureAsked := pictureBlock(t, 24, 16)
	paper, paperAsked := paperBlock(2)
	s.expects("second", "second of filled", true, reportedReply("the second reply", smallCeiling-1_000))
	s.expects("summary", firstSummaryPrompt, true, textReply("## Objective\nOpen filled."))
	s.expects("reads both", "look at both", false, textReply("read both"))
	c.sendMessage(v.key, s.session, "second of filled")
	s.reached("second", "arrived")
	c.sendContent(v.key, s.session, textBlock("look at both"), picture, paper)
	c.sendMessage(v.key, s.session, "and then this")
	c.awaitDelivered(s.session, 4, "runtime-1")
	s.release("second")
	s.reached("summary", "arrived")
	if runs := c.runsOfMessages(s.session); !slices.Equal(runs[2:], []string{"accepted in no run", "accepted in no run"}) {
		t.Fatalf("while the conversation is summarized the messages are stored as %q; want the last two in no run", runs)
	}
	s.release("summary")
	history := s.reached("reads both", "finished").asked(t).history
	if got, want := history[len(history)-4:], []string{"user: look at both", "user: " + pictureAsked, "user: " + paperAsked, "user: and then this"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the request after the summary ends with %q; want both messages as they were sent, %q", got, want)
	}
	s.restsAfterOneMoreTurn()
	c.awaitSummaries(s.session, "sync swapped")
	if asked, _ := s.asked(); !slices.Equal(asked, []string{"agent", "agent", "summary", "agent"}) {
		t.Fatalf("the model was asked %q; want one summary before the two messages were read", asked)
	}
}

func TestAMessageThatTheProviderRejectsAsTooLongIsCompactedAndAskedAgainInItsRun(t *testing.T) {
	t.Parallel()
	for _, by := range []string{"the Runtime that sent it", "a Runtime that loads it"} {
		t.Run(by, func(t *testing.T) {
			besideOtherTests(t)
			v := newRelayedConversation(t, "TETRAL_RUNTIME_COMPACTION_BACKGROUND=false")
			c := v.c
			s := v.opensAWindowToSteer(c.connectMachine(v.key, "laptop"), "rejected", 5_000)
			s.expects("second", "second of rejected", true, reportedReply("the second reply", 6_000))
			s.expects("too long", "a correction", true, tooLong())
			s.expects("summary", firstSummaryPrompt, false, textReply("## Objective\nOpen rejected."))
			s.expects("goes on", "a correction", false, textReply("went on"))
			c.sendMessage(v.key, s.session, "second of rejected")
			s.reached("second", "arrived")
			c.sendMessage(v.key, s.session, "a correction")
			c.awaitDelivered(s.session, 3, "runtime-1")
			s.release("second")
			s.reached("too long", "arrived")
			if by == "a Runtime that loads it" {
				end := v.controller.hold("WriteRequestEnd", beforeItsAnswer, endsOf(s.session))
				s.release("too long")
				end.await(30 * time.Second)
				v.killRuntime()
				v.startRuntime()
			} else {
				s.release("too long")
			}
			history := s.reached("goes on", "finished").asked(t).history
			if count := strings.Count(strings.Join(history, "\n"), "a correction"); count != 1 {
				t.Fatalf("the request after the summary holds the message %d times in %q; want once", count, history)
			}
			s.restsAfterOneMoreTurn()
			c.awaitSummaries(s.session, "sync swapped")
			if asked, _ := s.asked(); !slices.Equal(asked, []string{"agent", "agent", "agent", "summary", "agent"}) {
				t.Fatalf("the model was asked %q; want one summary once the message was rejected, then the message again", asked)
			}
		})
	}
}

func TestASummaryThatFailsForGoodTakesNeitherTheMailNorTheRefusedMessageThatWaitBesideItAndTheNextRunReadsBoth(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t, "TETRAL_RUNTIME_COMPACTION_BACKGROUND=false", "TETRAL_COMPACTION_RESCHEDULE_BUDGET=0")
	c := v.c
	toRuntime := v.reachTheRuntimeThroughARelay()
	v.provider.expect(providerExpectation{ID: "worker", Thread: "worker", Held: true, Answer: textReply("Done by worker.")})
	s := v.opensAWindowToSteer(c.connectMachine(v.key, "laptop"), "failing", smallCeiling, spawn("worker", map[string]any{"fork_turns": "none"}))
	s.expects("failed summary", firstSummaryPrompt, true, providerAnswer{Kind: "error", Status: http.StatusInternalServerError, Message: "the provider broke"})
	started := v.controller.hold("WriteEvent", beforeItsAnswer, writes(s.session, "session.status_running"))
	c.sendMessage(v.key, s.session, "second of failing")
	started.await(30 * time.Second)
	v.provider.release("worker")
	c.awaitMailsTakenByTheMainThread(s.session, 1)
	refusesTheMessage(toRuntime, s.session, "a private correction")
	c.sendMessage(v.key, s.session, "a private correction")
	c.awaitRefusedInputHeld(s.session)
	started.release()
	s.reached("failed summary", "arrived")
	s.expects("summary", firstSummaryPrompt, false, textReply("## Objective\nOpen failing."))
	s.expects("reads both", "Done by worker.", false, textReply("read both"))
	s.release("failed summary")
	history := s.reached("reads both", "finished").asked(t).history
	c.awaitRest(v.key, s.session)
	if occurrences(history, "user: "+finalAnswer("worker", "Done by worker.")) != 1 || occurrences(history, "assistant: internal error") != 1 {
		t.Fatalf("the run after the failed summary asks with %q; want the mail and the error once each", history)
	}
	ids, _ := c.messagesOf(s.session)
	counted := c.countedBySummaries(s.session)
	if len(counted) != 2 || !slices.Equal(counted[0], ids[1:2]) || slices.Contains(counted[1], ids[1]) {
		t.Fatalf("the summaries counted %q; want the failed one to count only its own run's message %q", counted, ids[1])
	}
	c.awaitSummaries(s.session, "sync swapped")
}
