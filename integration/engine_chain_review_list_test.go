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
	m      *lastTwoOfThree
	main   string
	before int
	child  heldReview
}

func aChildWhoseListOwesAReadAfterTheThirdMessageWasTakenBack(t *testing.T) *readsOfTheList {
	t.Helper()
	m := aChildReviewedOverTheLastTwoOfThreeMessages(t, askingItsModel)
	r := m.r
	c := r.v.c
	c.interrupt(r.v.key, r.session)
	m.theThirdIsTakenBack()
	c.eventually("the Runtime was answered that the interrupt ended the request of the main thread", 30*time.Second, func() (bool, string) {
		ended := r.wasCalled("WriteRequestEnd", carriesAnInterrupt("WriteRequestEnd"))
		return slices.Equal(ended, []string{answeredOnce}), fmt.Sprint(ended)
	})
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
		for _, text := range texts {
			if bytes.Contains(call.answers[0], []byte(text)) {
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
	for _, answeredFirst := range []string{"the read of the child that holds the older rows", "the read of the main thread that holds the newest row"} {
		t.Run(answeredFirst, func(t *testing.T) {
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
	for _, bytesOfTheFourth := range []int{600, 601} {
		t.Run(fmt.Sprintf("a fourth message of %d bytes before one of 400", bytesOfTheFourth), func(t *testing.T) {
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
