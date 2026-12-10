package integration

import (
	"bytes"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

const earlierNotListed = "[Earlier user messages are not listed.]"

func storedIn(bytes int, title string) string {
	return title + strings.Repeat("x", bytes-41-len(title))
}

type readsOfTheList struct {
	m        *lastTwoOfThree
	main     string
	before   int
	child    heldReview
	material []string
}

func aChildWhoseListOwesAReadAfterTheThirdMessageWasTakenBack(t *testing.T) *readsOfTheList {
	t.Helper()
	return owingAReadAfterItsThirdMessageWasTakenBack(aChildReviewedOverTheLastTwoOfThreeMessages(t, askingItsModel))
}

func owingAReadAfterItsThirdMessageWasTakenBack(m *lastTwoOfThree) *readsOfTheList {
	m.r.v.c.t.Helper()
	r := m.r
	c := r.v.c
	rests := m.restsOfTheMainThread()
	c.interruptTheMainThread(r.v.key, r.session)
	m.theThirdIsTakenBack()
	c.eventually("the Runtime was answered that the interrupt ended the request of the main thread", 30*time.Second, func() (bool, string) {
		ended := r.wasCalled("WriteRequestEnd", carriesAnInterrupt("WriteRequestEnd"))
		return slices.Equal(ended, []string{answeredOnce}), fmt.Sprint(ended)
	})
	m.theMainThreadRestsAgainAfter(rests)
	l := &readsOfTheList{m: m, main: c.mainThread(r.session), before: len(r.v.controller.callsOf("LoadContext"))}
	l.child = r.willBeJudged(m.commands[1], denying(denials[1]))
	m.childIsHeldBeforeItAsksFor(2)
	return l
}

func (l *readsOfTheList) readBy(mainThread bool) func(request []byte) bool {
	return func(request []byte) bool {
		var load agentcontrollerv1.LoadContextRequest
		return proto.Unmarshal(request, &load) == nil && (load.GetScope().GetSessionThreadId() == l.main) == mainThread
	}
}

func (l *readsOfTheList) isStoredIn(text string, want int) {
	c := l.m.r.v.c
	c.t.Helper()
	l.m.r.hasBeenGivenToTheRuntime(text)
	if stored := c.count(`SELECT octet_length(content_json) FROM session_runtime_inbox WHERE session_id = $1 AND input_kind = 'messages' AND content_json LIKE '%' || $2 || '%'`, l.m.r.session, text); stored != want {
		c.t.Fatalf("the message %.14s is stored in %d bytes; want %d", text, stored, want)
	}
}

func (r *reviewedCommands) hasBeenGivenToTheRuntime(text string) {
	r.v.c.t.Helper()
	r.v.c.eventually("the message "+text[:14]+" was given to the Runtime", 30*time.Second, func() (bool, string) {
		var status string
		err := r.v.c.admin.QueryRow(`SELECT status FROM session_runtime_inbox WHERE session_id = $1 AND input_kind = 'messages' AND content_json LIKE '%' || $2 || '%'`, r.session, text).Scan(&status)
		return err == nil && (status == "accepted" || status == "committed"), fmt.Sprint(status, err)
	})
}

type answeredRead struct {
	byTheMainThread bool
	holds           []string
}

func (l *readsOfTheList) answered(texts ...string) []answeredRead {
	var reads []answeredRead
	for _, call := range l.m.r.v.controller.callsOf("LoadContext")[l.before:] {
		if len(call.answers) == 0 {
			continue
		}
		read := answeredRead{byTheMainThread: l.readBy(true)(call.request), holds: []string{}}
		listed := decoded(l.m.r.v.c.t, call.answers[0], &agentcontrollerv1.LoadContextResponse{}).GetRecentDeveloperMessages()
		for _, text := range texts {
			if slices.ContainsFunc(listed, func(row *agentcontrollerv1.LoadedDeveloperMessage) bool {
				return strings.Contains(row.GetContentJson(), text)
			}) {
				read.holds = append(read.holds, text[:1])
			}
		}
		reads = append(reads, read)
	}
	return reads
}

func (l *readsOfTheList) theChildsReviewIsAskedOver(messages ...string) {
	m := l.m
	m.r.v.c.t.Helper()
	m.listed = append([]string{earlierNotListed, notInTheTranscript}, numbered(prefixed("user: ", messages)...)...)
	m.r.answers(l.child)
	m.isDenied(l.child, 1)
	m.r.v.provider.reached("fresh asks for the command 2", "arrived", 60*time.Second)
}

func prefixed(prefix string, lines []string) []string {
	out := make([]string, 0, len(lines))
	for _, line := range lines {
		out = append(out, prefix+line)
	}
	return out
}

func TestOfTwoReadsOfTheMessageListThatAreOutTogetherTheReviewOfAChildIsGivenTheMessageDeliveredSinceWhicheverIsAnsweredFirstAndTheNextRuntimeListsTheSame(t *testing.T) {
	t.Parallel()
	for _, answeredFirst := range []string{"the read of the child that holds the older rows", "the read of the main thread that holds the newest row"} {
		t.Run(answeredFirst, func(t *testing.T) {
			besideOtherTests(t)
			l := aChildWhoseListOwesAReadAfterTheThirdMessageWasTakenBack(t)
			m, r := l.m, l.m.r
			v, c := r.v, r.v.c
			fourth, fifth := storedIn(400, "D message "), storedIn(400, "E pause work ")
			command := r.reviewed("sudo make parent")
			v.provider.expect(providerExpectation{ID: "takes the fourth", Thread: "main", Contains: "D message", Held: true, Answer: calls(callOf("exec_command", command))})
			c.sendMessage(v.key, r.session, fourth)
			v.provider.reached("takes the fourth", "arrived", 60*time.Second)

			ofTheChild := v.controller.hold("LoadContext", beforeItsAnswer, l.readBy(false))
			defer ofTheChild.release()
			m.childAsks()
			ofTheChild.await(60 * time.Second)
			ofTheMainThread := v.controller.hold("LoadContext", beforeTheCall, l.readBy(true))
			defer ofTheMainThread.release()
			lead := r.willBeJudged(command, denying("Parent stop."))
			v.provider.release("takes the fourth")
			ofTheMainThread.await(60 * time.Second)
			c.sendMessage(v.key, r.session, fifth)
			r.hasBeenGivenToTheRuntimeUntaken(fifth)
			l.isStoredIn(fourth, 400)
			l.isStoredIn(fifth, 400)

			var ofTheLead providerArrival
			if strings.Contains(answeredFirst, "main thread") {
				ofTheMainThread.release()
				ofTheLead = v.provider.reached(lead.id, "arrived", 60*time.Second)
				ofTheChild.release()
				v.provider.reached(l.child.id, "arrived", 60*time.Second)
			} else {
				ofTheChild.release()
				v.provider.reached(l.child.id, "arrived", 60*time.Second)
				ofTheMainThread.release()
				ofTheLead = v.provider.reached(lead.id, "arrived", 60*time.Second)
			}
			want := []answeredRead{{byTheMainThread: false, holds: []string{"D"}}, {byTheMainThread: true, holds: []string{"D", "E"}}}
			got := l.answered(fourth, fifth)
			slices.SortFunc(got, func(a, b answeredRead) int { return len(a.holds) - len(b.holds) })
			if fmt.Sprint(got) != fmt.Sprint(want) {
				t.Fatalf("the two reads that were out together were answered %v; want the child's with the fourth message alone and the main thread's with the fourth and the fifth", got)
			}
			if material := timeless(materialOf(ofTheLead)); len(material) < 3 || !slices.Equal(material[:3], []string{earlierNotListed, notInTheTranscript, "[1] user: " + fifth}) {
				t.Fatalf("the review of the main thread begins with\n%s\nwant the fifth message alone beside its transcript", strings.Join(material, "\n"))
			}

			r.asThread("main", "hears of its denial", "Parent stop.", textReply("Stopped."))
			r.asThread("main", "takes the fifth", "E pause work", textReply("All done."))
			r.answers(lead)
			v.provider.reached("takes the fifth", "finished", 60*time.Second)
			l.theChildsReviewIsAskedOver(fourth, fifth)
			m.theRuntimeIsLostAndTheNextReviewIsTheFirstOfANewConversationOverTheFirstTwo()
		})
	}
}

func TestAMessageThatTheBudgetLeavesOutWhileAReadOfTheListIsOutHasTheListReadAgainAndOneThatFitsToTheByteIsKeptAndTheNextRuntimeListsTheSame(t *testing.T) {
	t.Parallel()
	for _, bytesOfTheFourth := range []int{600, 601} {
		t.Run(fmt.Sprintf("a fourth message of %d bytes before one of 400", bytesOfTheFourth), func(t *testing.T) {
			besideOtherTests(t)
			l := aChildWhoseListOwesAReadAfterTheThirdMessageWasTakenBack(t)
			m, r := l.m, l.m.r
			v, c := r.v, r.v.c
			fourth, fifth := storedIn(bytesOfTheFourth, "D message "), storedIn(400, "E pause work ")
			v.provider.expect(providerExpectation{ID: "takes the fourth", Thread: "main", Contains: "D message", Held: true, Answer: textReply("Parent done.")})

			ofTheChild := v.controller.hold("LoadContext", beforeItsAnswer, l.readBy(false))
			defer ofTheChild.release()
			m.childAsks()
			ofTheChild.await(60 * time.Second)
			c.sendMessage(v.key, r.session, fourth)
			v.provider.reached("takes the fourth", "arrived", 60*time.Second)
			c.sendMessage(v.key, r.session, fifth)
			r.hasBeenGivenToTheRuntimeUntaken(fifth)
			l.isStoredIn(fourth, bytesOfTheFourth)
			l.isStoredIn(fifth, 400)
			ofTheChild.release()
			v.provider.reached(l.child.id, "arrived", 60*time.Second)

			listed := []string{fourth, fifth}
			want := []answeredRead{{byTheMainThread: false, holds: []string{}}}
			if bytesOfTheFourth > 600 {
				listed = []string{fifth}
				want = append(want, answeredRead{byTheMainThread: false, holds: []string{"E"}})
			}
			if got := l.answered(fourth, fifth); fmt.Sprint(got) != fmt.Sprint(want) {
				t.Fatalf("before the review of the child was asked its reads of the list were answered %v; want %v", got, want)
			}

			r.asThread("main", "takes the fifth", "E pause work", textReply("All done."))
			v.provider.release("takes the fourth")
			v.provider.reached("takes the fifth", "finished", 60*time.Second)
			l.theChildsReviewIsAskedOver(listed...)
			m.theRuntimeIsLostAndTheNextReviewIsTheFirstOfANewConversationOverTheFirstTwo()
		})
	}
}

func gives(text string) func(request []byte) bool {
	return func(request []byte) bool { return bytes.Contains(request, []byte(text)) }
}

func (l *readsOfTheList) stores(texts []string, bytesOfEach ...int) []string {
	c := l.m.r.v.c
	c.t.Helper()
	statuses, before := make([]string, len(texts)), int64(0)
	for at, text := range texts {
		var order int64
		var stored int
		if err := c.admin.QueryRow(`SELECT accept_order, octet_length(content_json), status FROM session_runtime_inbox WHERE session_id = $1 AND input_kind = 'messages' AND content_json LIKE '%' || $2 || '%'`, l.m.r.session, text).Scan(&order, &stored, &statuses[at]); err != nil {
			c.t.Fatalf("the message %.14s is not stored: %v", text, err)
		}
		if stored != bytesOfEach[at] || order <= before {
			c.t.Fatalf("the message %.14s is stored in %d bytes at the order %d after %d; want %d bytes and a later order than the message before it", text, stored, order, before, bytesOfEach[at])
		}
		before = order
	}
	return statuses
}

func givenToTheRuntime(status string) bool { return status == "accepted" || status == "committed" }

func (l *readsOfTheList) theConversationOfTheChildsReviewerHolds(asked providerArrival, actions int, when string, listed, notListed []string) {
	m := l.m
	m.r.v.c.t.Helper()
	var times []int
	for _, text := range append(slices.Clone(listed), notListed...) {
		times = append(times, strings.Count(asked.Body, text))
	}
	want := make([]int, len(listed)+len(notListed))
	for at := range listed {
		want[at] = 1
	}
	if asked.Review == nil || asked.Review.Actions != actions || !slices.Equal(times, want) {
		m.r.v.c.t.Fatalf("%s the request of the child's reviewer names the listed messages and then the others %v times in a review of this shape: %t; want %v in %d actions", when, times, asked.Review != nil, want, actions)
	}
	if material := timeless(materialOf(asked)); !slices.Equal(material, l.material) {
		m.r.v.c.t.Fatalf("%s the child's reviewer is asked with the material\n%s\nwant\n%s", when, strings.Join(material, "\n"), strings.Join(l.material, "\n"))
	}
}

func (l *readsOfTheList) theChildIsDeniedAndAsksForItsNextCommand(review heldReview, command int) heldReview {
	m := l.m
	m.r.v.c.t.Helper()
	next := m.r.willBeJudged(m.commands[command+1], denying(denials[command+1]))
	m.childIsHeldBeforeItAsksFor(command + 2)
	m.r.answers(review)
	m.r.v.provider.reached(review.id, "finished", 60*time.Second)
	m.reviewed = append(m.reviewed, calling(m.commands[command]), resulting(deniedBecause("exec_command", denials[command])))
	m.asksFor = command + 1
	l.material = append(l.material, numbered(m.reviewed[1:]...)...)
	m.childAsks()
	return next
}

func TestAMessageOlderThanTheOneACutReadOfTheListBeginsAtIsNotListedBeforeTheMessageBetweenThemIsGivenToTheRuntimeAndIsListedOnceTheNewestIsTakenBackAsTheNextRuntimeListsIt(t *testing.T) {
	t.Parallel()
	for _, given := range []string{"the older message is given to the Runtime before the read is answered", "the older message is given to the Runtime once the read is answered"} {
		t.Run(given, func(t *testing.T) {
			besideOtherTests(t)
			v := newRelayedConversation(t, aListOfAThousandBytes, "TETRAL_RUNTIME_APPROVAL_REVIEW_MAX_DENIALS_PER_TURN=6")
			toRuntime := v.reachTheRuntimeThroughARelay()
			l := owingAReadAfterItsThirdMessageWasTakenBack(aChildOfTheConversationReviewedOverTheLastTwoOfThreeMessages(v, askingItsModel))
			m, r, c := l.m, l.m.r, v.c
			for _, again := range []string{"a fourth time", "a fifth time", "a sixth time"} {
				m.commands = append(m.commands, r.reviewed("sudo make "+again))
			}
			older, between, newest := storedIn(100, "X first "), storedIn(700, "Y between "), storedIn(400, "Z latest ")
			three := []string{older, between, newest}

			read := v.controller.hold("LoadContext", beforeTheCall, l.readBy(false))
			defer read.release()
			ofTheBetween := toRuntime.holdEvery("AcceptInput", gives(between))
			defer ofTheBetween.release()
			ofTheNewest := toRuntime.holdEvery("AcceptInput", gives(newest))
			defer ofTheNewest.release()
			var ofTheOlder *heldCall
			if strings.Contains(given, "once the read is answered") {
				ofTheOlder = toRuntime.holdEvery("AcceptInput", gives(older))
				defer ofTheOlder.release()
			}
			v.provider.expect(providerExpectation{ID: "takes the older", Thread: "main", Contains: "X first", Held: true, Answer: textReply("Taken.")})
			v.provider.expect(providerExpectation{ID: "takes the between", Thread: "main", Contains: "Y between", Held: true, Answer: textReply("Never said.")})
			m.childAsks()
			read.await(60 * time.Second)
			c.sendMessage(v.key, r.session, older)
			if ofTheOlder == nil {
				v.provider.reached("takes the older", "arrived", 60*time.Second)
			} else {
				ofTheOlder.await(60 * time.Second)
			}
			c.sendMessage(v.key, r.session, between)
			c.sendMessage(v.key, r.session, newest)
			whenTheReadIsAnswered := l.stores(three, 100, 700, 400)
			read.release()
			v.provider.reached(l.child.id, "arrived", 60*time.Second)
			if got, want := l.answered(three...), []answeredRead{{byTheMainThread: false, holds: []string{"Z"}}}; fmt.Sprint(got) != fmt.Sprint(want) || givenToTheRuntime(whenTheReadIsAnswered[0]) != (ofTheOlder == nil) {
				t.Fatalf("the read of the child was answered %v while the three messages were stored as %v; want the newest alone, and the older one given to the Runtime only when it goes before the read", got, whenTheReadIsAnswered)
			}
			if ofTheOlder != nil {
				ofTheOlder.release()
				v.provider.reached("takes the older", "arrived", 60*time.Second)
			}
			ofTheBetween.await(60 * time.Second)
			m.listed = []string{earlierNotListed, notInTheTranscript, "[1] user: " + newest}
			l.material = append(slices.Clone(m.listed), numbered(m.reviewed...)...)
			second := l.theChildIsDeniedAndAsksForItsNextCommand(l.child, 1)
			asked := v.provider.reached(second.id, "arrived", 60*time.Second)
			if stored := l.stores(three, 100, 700, 400); !givenToTheRuntime(stored[0]) || givenToTheRuntime(stored[1]) || givenToTheRuntime(stored[2]) {
				t.Fatalf("when the child's reviewer was asked again the three messages were stored as %v; want the older one given to the Runtime and the two after it not yet", stored)
			}
			l.theConversationOfTheChildsReviewerHolds(asked, 2, "before the message between them is given to the Runtime", three[2:], three[:2])

			ofTheBetween.release()
			r.hasBeenGivenToTheRuntimeUntaken(between)
			v.provider.release("takes the older")
			v.provider.reached("takes the between", "arrived", 60*time.Second)
			ofTheNewest.release()
			r.hasBeenGivenToTheRuntimeUntaken(newest)
			third := l.theChildIsDeniedAndAsksForItsNextCommand(second, 2)
			asked = v.provider.reached(third.id, "arrived", 60*time.Second)
			l.theConversationOfTheChildsReviewerHolds(asked, 3, "once all three are given to the Runtime", three[2:], three[:2])
			r.answers(third)
			v.provider.reached(third.id, "finished", 60*time.Second)
			m.reviewed = append(m.reviewed, calling(m.commands[3]), resulting(deniedBecause("exec_command", denials[3])))
			m.asksFor = 4
			v.provider.reached("fresh asks for the command 4", "arrived", 60*time.Second)

			rests := m.restsOfTheMainThread()
			c.interruptTheMainThread(v.key, r.session)
			c.eventually("the interrupt took back the newest message", 30*time.Second, func() (bool, string) {
				stored := l.stores(three, 100, 700, 400)
				return slices.Equal(stored, []string{"committed", "committed", "cancelled"}), fmt.Sprint(stored)
			})
			m.theMainThreadRestsAgainAfter(rests)
			m.listed = []string{earlierNotListed, notInTheTranscript, "[1] user: " + older, "[2] user: " + between}
			m.theNextReviewIsTheFirstOfANewConversationOverTheFirstTwo("after the newest message was taken back")
			m.theRuntimeIsLostAndTheNextReviewIsTheFirstOfANewConversationOverTheFirstTwo()
		})
	}
}

func TestAReadOfTheMessageListThatIsAnsweredWhenTheListOwesNoReadIsNotTakenThoughItsOlderMessageWouldFitBesideTheNewestAndTheNextRuntimeListsTheSame(t *testing.T) {
	besideOtherTests(t)
	l := aChildWhoseListOwesAReadAfterTheThirdMessageWasTakenBack(t)
	m, r := l.m, l.m.r
	v, c := r.v, r.v.c
	fourth, fifth, sixth := storedIn(400, "D message "), storedIn(700, "E between "), storedIn(400, "F latest ")
	command := r.reviewed("sudo make parent")
	v.provider.expect(providerExpectation{ID: "takes the fourth", Thread: "main", Contains: "D message", Held: true, Answer: calls(callOf("exec_command", command))})
	c.sendMessage(v.key, r.session, fourth)
	v.provider.reached("takes the fourth", "arrived", 60*time.Second)

	ofTheChild := v.controller.hold("LoadContext", beforeItsAnswer, l.readBy(false))
	defer ofTheChild.release()
	m.childAsks()
	ofTheChild.await(60 * time.Second)
	lead := r.willBeJudged(command, denying("Parent stop."))
	c.sendMessage(v.key, r.session, fifth)
	r.hasBeenGivenToTheRuntimeUntaken(fifth)
	c.sendMessage(v.key, r.session, sixth)
	r.hasBeenGivenToTheRuntimeUntaken(sixth)
	l.stores([]string{fourth, fifth, sixth}, 400, 700, 400)
	v.provider.release("takes the fourth")
	ofTheLead := v.provider.reached(lead.id, "arrived", 60*time.Second)
	ofTheChild.release()
	v.provider.reached(l.child.id, "arrived", 60*time.Second)

	want := []answeredRead{{byTheMainThread: false, holds: []string{"D"}}, {byTheMainThread: true, holds: []string{"F"}}}
	if got := l.answered(fourth, fifth, sixth); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("the reads of the list were answered %v; want the child's, begun first and answered last, with the fourth message and the main thread's with the sixth alone", got)
	}
	if material := timeless(materialOf(ofTheLead)); len(material) < 4 || !slices.Equal(material[:3], []string{earlierNotListed, notInTheTranscript, "[1] user: " + sixth}) || strings.HasPrefix(material[3], "[2] user: ") {
		t.Fatalf("the review of the main thread begins with\n%s\nwant the sixth message alone beside its transcript", strings.Join(material, "\n"))
	}

	r.asThread("main", "hears of its denial", "Parent stop.", textReply("Stopped."))
	r.asThread("main", "takes the rest", "F latest", textReply("All done."))
	r.answers(lead)
	v.provider.reached("takes the rest", "finished", 60*time.Second)
	l.theChildsReviewIsAskedOver(sixth)
	m.theRuntimeIsLostAndTheNextReviewIsTheFirstOfANewConversationOverTheFirstTwo()
}
