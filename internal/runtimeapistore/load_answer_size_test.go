package runtimeapistore

import (
	"fmt"
	"reflect"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/tetral-ai/tetral/internal/sessionrpc"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

const (
	largestAnswerOfALoad = 1 << 20
	bytesOfARow          = largestAnswerOfALoad / 16
)

func TestTheStoreAnswersALoadWithinTheControllersTransportOfSixtyFourMebibytes(t *testing.T) {
	t.Parallel()
	if limit := NewPostgreSQLStore(nil).loadAnswerLimitBytes; limit != 64<<20 || limit != sessionrpc.MaxAgentControllerGRPCMessageBytes {
		t.Fatalf("an answer of a load holds at most %d bytes; want 64 MiB, the %d bytes the Controller's transport carries", limit, sessionrpc.MaxAgentControllerGRPCMessageBytes)
	}
}

type loadsAtTheLargestAnswer struct {
	l         *developerMessageLoads
	thread    string
	developer string
	ofTheList string
	inputs    []string
	own       map[string]string
}

func aThreadWithRowsOfASixteenthOfAnAnswer(t *testing.T, name string, ofAChild bool, rows int, shorter map[int]int) *loadsAtTheLargestAnswer {
	t.Helper()
	mainThread, childThread := "sthr_"+name+"_main", "sthr_"+name+"_child"
	e := &loadsAtTheLargestAnswer{l: newDeveloperMessageLoads(t, "sesn_"+name, mainThread, childThread), thread: mainThread, own: map[string]string{}}
	e.l.store.loadAnswerLimitBytes = largestAnswerOfALoad
	if ofAChild {
		e.thread, e.developer = childThread, "rin_committed"
		e.ofTheList = messageOfBytes(t, e.developer, bytesOfARow)
		e.l.seed(mainThread, e.developer, "messages", "committed", e.ofTheList)
	}
	for i := range rows {
		input := fmt.Sprintf("rin_own_%02d", i)
		e.own[input] = messageOfBytes(t, input, bytesOfARow-shorter[i])
		e.l.seed(e.thread, input, "messages", "accepted", e.own[input])
		e.inputs = append(e.inputs, input)
	}
	if !ofAChild {
		e.developer = e.inputs[rows-1]
		e.ofTheList = e.own[e.developer]
	}
	return e
}

func (e *loadsAtTheLargestAnswer) grows(input string, by int) {
	e.l.t.Helper()
	e.own[input] = messageOfBytes(e.l.t, input, len(e.own[input])+by)
	if len(e.own[input]) > bytesOfARow {
		e.l.t.Fatalf("the input %s would hold %d bytes; a row of this test holds at most %d", input, len(e.own[input]), bytesOfARow)
	}
	if _, err := e.l.admin.ExecContext(e.l.ctx, `UPDATE session_runtime_inbox SET content_json = $1 WHERE session_id = $2 AND runtime_input_id = $3`, e.own[input], e.l.session, input); err != nil {
		e.l.t.Fatalf("store the input %s again: %v", input, err)
	}
	if developer := e.developer; developer == input {
		e.ofTheList = e.own[input]
	}
}

type loadedAtTheLargestAnswer struct {
	first       int
	inTheFirst  int
	pages       []int
	whole       bool
	leftToAPage []string
}

func (e *loadsAtTheLargestAnswer) loads() loadedAtTheLargestAnswer {
	t := e.l.t
	t.Helper()
	first, err := e.l.load(e.thread, bytesOfARow)
	if err != nil {
		t.Fatalf("LoadContext: %v", err)
	}
	wantList := developerMessagesLoaded{Rows: []string{e.developer}, HasEarlier: e.developer != "rin_committed"}
	if got := developerMessagesOf(t, map[string]string{e.developer: e.ofTheList}, first); !reflect.DeepEqual(got, wantList) {
		t.Fatalf("the first answer lists the developer messages %+v; want %+v whole", got, wantList)
	}
	loaded := loadedAtTheLargestAnswer{first: proto.Size(first), leftToAPage: []string{}}
	read := map[string]string{}
	var listed []string
	for _, input := range first.GetInputs() {
		listed = append(listed, input.GetRuntimeInputId())
		if input.ContentJson == nil {
			loaded.leftToAPage = append(loaded.leftToAPage, input.GetRuntimeInputId())
			continue
		}
		read[input.GetRuntimeInputId()] = input.GetContentJson()
		loaded.inTheFirst++
	}
	if !reflect.DeepEqual(listed, e.inputs) {
		t.Fatalf("the first answer lists the inputs %q; want %q", listed, e.inputs)
	}
	for continuation := first.GetContinuation(); continuation != ""; {
		if len(loaded.pages) > len(e.inputs) {
			t.Fatalf("the inputs are not whole after %d pages", len(loaded.pages))
		}
		answer, err := e.l.store.ReadInputContent(e.l.ctx, &agentcontrollerv1.ReadInputContentRequest{Scope: e.l.scope(e.thread), Continuation: continuation})
		if err != nil {
			t.Fatalf("ReadInputContent of page %d: %v", len(loaded.pages)+1, err)
		}
		loaded.pages = append(loaded.pages, proto.Size(answer))
		for _, content := range answer.GetPage().GetContents() {
			if _, ofTheThread := e.own[content.GetRuntimeInputId()]; !ofTheThread {
				t.Fatalf("page %d holds the content of %s; want only the thread's own inputs", len(loaded.pages), content.GetRuntimeInputId())
			}
			read[content.GetRuntimeInputId()] += content.GetContentJson()
		}
		continuation = answer.GetPage().GetContinuation()
	}
	loaded.whole = reflect.DeepEqual(read, e.own)
	return loaded
}

func TestAFirstAnswerOfExactlyTheLargestAnswerCarriesEveryInputAndOneByteMoreLeavesAnInputWholeToALaterPage(t *testing.T) {
	t.Parallel()
	for _, ofAChild := range []bool{false, true} {
		name, kept := "the main thread whose newest accepted message is also the developer message", "exact_main"
		if ofAChild {
			name, kept = "a sub-agent thread that is given a committed message of the main thread", "exact_child"
		}
		t.Run(name, func(t *testing.T) {
			const rows = 15
			e := aThreadWithRowsOfASixteenthOfAnAnswer(t, kept, ofAChild, rows, map[int]int{0: bytesOfARow / 4})
			below := e.loads()
			if len(below.pages) != 0 || !below.whole || below.first >= largestAnswerOfALoad {
				t.Fatalf("before the first input is grown the load is %+v; want every input whole in one answer below %d bytes", below, largestAnswerOfALoad)
			}
			e.grows(e.inputs[0], largestAnswerOfALoad-below.first)
			exact := e.loads()
			if want := (loadedAtTheLargestAnswer{first: largestAnswerOfALoad, inTheFirst: rows, whole: true, leftToAPage: []string{}}); !reflect.DeepEqual(exact, want) {
				t.Fatalf("a load whose answer is %d bytes is %+v; want %+v", largestAnswerOfALoad, exact, want)
			}
			e.grows(e.inputs[0], 1)
			over := e.loads()
			largest := over.first
			for _, page := range over.pages {
				largest = max(largest, page)
			}
			if largest > largestAnswerOfALoad || len(over.pages) != 1 || !over.whole || len(over.leftToAPage) != 1 {
				t.Fatalf("a load of one byte more is %+v; want a first answer and one later page of at most %d bytes each, with one input left to the page and every input whole", over, largestAnswerOfALoad)
			}
			if !ofAChild && over.leftToAPage[0] != e.developer {
				t.Fatalf("the load of one byte more left %q to its later page; want the input %s, whose message the answer already carries as a developer message", over.leftToAPage, e.developer)
			}
		})
	}
}

func TestALaterPageOfExactlyTheLargestAnswerEndsTheReadAndOneByteMoreLeavesAnInputWholeToAnotherPage(t *testing.T) {
	t.Parallel()
	const rows = 30
	e := aThreadWithRowsOfASixteenthOfAnAnswer(t, "exact_page", true, rows, map[int]int{rows - 1: bytesOfARow / 8})
	last := e.inputs[rows-1]
	below := e.loads()
	if len(below.pages) != 1 || !below.whole || below.pages[0] >= largestAnswerOfALoad {
		t.Fatalf("before the last input is grown the load is %+v; want one later page below %d bytes and every input whole", below, largestAnswerOfALoad)
	}
	e.grows(last, largestAnswerOfALoad-below.pages[0])
	exact := e.loads()
	if want := (loadedAtTheLargestAnswer{first: below.first, inTheFirst: below.inTheFirst, pages: []int{largestAnswerOfALoad}, whole: true, leftToAPage: below.leftToAPage}); !reflect.DeepEqual(exact, want) {
		t.Fatalf("a load whose later page is %d bytes is %+v; want %+v", largestAnswerOfALoad, exact, want)
	}
	e.grows(last, 1)
	over := e.loads()
	if len(over.pages) != 2 || over.pages[0] > largestAnswerOfALoad || over.pages[1] > largestAnswerOfALoad || !over.whole || over.first != below.first {
		t.Fatalf("a load whose later inputs hold one byte more is %+v; want the same first answer, two later pages of at most %d bytes each and every input whole", over, largestAnswerOfALoad)
	}
}
