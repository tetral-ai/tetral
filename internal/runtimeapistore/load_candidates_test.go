package runtimeapistore

import (
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

const (
	rowsBeyondOneAnswer     = 35
	rowsOneAnswerHasRoomFor = largestAnswerOfALoad / bytesOfARow
)

func TestTheFirstAnswerOfALoadFillsNoMoreInputsBeforeItIsFittedThanTheirCostsSayFit(t *testing.T) {
	t.Parallel()
	e := aThreadWithRowsOfASixteenthOfAnAnswer(t, "filled", true, rowsBeyondOneAnswer, nil)
	scope := e.l.scope(e.thread)
	var response *agentcontrollerv1.LoadContextResponse
	var contents []loadedInputContent
	if err := e.l.store.withScopeTx(e.l.ctx, scope, "runtimeapi.load_context", func(tx *dbconnect.Tx) error {
		var err error
		response, contents, err = e.l.store.loadThreadRowsTx(e.l.ctx, tx, scope, bytesOfARow)
		return err
	}); err != nil {
		t.Fatalf("read the rows of the thread: %v", err)
	}
	items := contentOfALoad(response, contents)
	if len(items) != rowsBeyondOneAnswer || len(items) <= rowsOneAnswerHasRoomFor {
		t.Fatalf("the thread's load holds %d contents; want the %d stored, more than the %d one answer has room for", len(items), rowsBeyondOneAnswer, rowsOneAnswerHasRoomFor)
	}
	filled := fillWhatItsCostSaysFits(items, proto.Size(response), e.l.store.loadAnswerLimitBytes)
	carried := 0
	for _, input := range response.GetInputs() {
		if input.ContentJson != nil {
			carried++
		}
	}
	loaded := e.loads()
	if filled != carried || filled > rowsOneAnswerHasRoomFor || filled < loaded.inTheFirst || !loaded.whole {
		t.Fatalf("before the answer is fitted %d of the %d inputs are filled, %d of them carried; the answer that is sent carries %d and the pages make the inputs whole: %t; want what is filled carried, at most the %d an answer has room for, no fewer than the answer sends, and the inputs whole",
			filled, len(items), carried, loaded.inTheFirst, loaded.whole, rowsOneAnswerHasRoomFor)
	}
}

func TestALaterPageTakesNoMoreInputsToReadThanTheirCostsSayFit(t *testing.T) {
	t.Parallel()
	e := aThreadWithRowsOfASixteenthOfAnAnswer(t, "taken", true, rowsBeyondOneAnswer, nil)
	scope := e.l.scope(e.thread)
	first, err := e.l.load(e.thread, bytesOfARow)
	if err != nil {
		t.Fatalf("LoadContext: %v", err)
	}
	listed, err := e.l.store.verifyInputContentContinuation(scope, first.GetContinuation())
	if err != nil {
		t.Fatalf("the first answer's continuation is not one of this store: %v", err)
	}
	var units []contentUnit
	if err := e.l.store.withScopeTx(e.l.ctx, scope, "runtimeapi.read_input_content", func(tx *dbconnect.Tx) error {
		partBytes, _, err := listedEntryPartBytesTx(e.l.ctx, tx, scope, listed.Entries)
		if err != nil {
			return err
		}
		inputBytes, err := listedInputBytesTx(e.l.ctx, tx, scope, listed.RuntimeInputIDs)
		if err != nil {
			return err
		}
		units, err = contentUnitsOf(listed, partBytes, inputBytes)
		return err
	}); err != nil {
		t.Fatalf("read the sizes of the rows the continuation names: %v", err)
	}
	if len(units) != len(listed.RuntimeInputIDs) || len(units) <= rowsOneAnswerHasRoomFor {
		t.Fatalf("the first answer leaves %d inputs to later pages, named as %d; want more than the %d one page has room for", len(units), len(listed.RuntimeInputIDs), rowsOneAnswerHasRoomFor)
	}
	taken := unitsItsCostSaysFit(units, e.l.store.loadAnswerLimitBytes)
	page, err := e.l.store.ReadInputContent(e.l.ctx, &agentcontrollerv1.ReadInputContentRequest{Scope: scope, Continuation: first.GetContinuation()})
	if err != nil {
		t.Fatalf("ReadInputContent: %v", err)
	}
	sent := len(page.GetPage().GetContents())
	if taken > rowsOneAnswerHasRoomFor || taken < sent || sent == 0 || proto.Size(page) > largestAnswerOfALoad {
		t.Fatalf("of the %d inputs left to later pages %d are taken to be read for the next one, which sends %d in %d bytes; want at most the %d a page has room for taken, no fewer than the page sends, and a page within %d bytes",
			len(units), taken, sent, proto.Size(page), rowsOneAnswerHasRoomFor, largestAnswerOfALoad)
	}
}
