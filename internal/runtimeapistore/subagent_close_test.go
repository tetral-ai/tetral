package runtimeapistore

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"reflect"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/runtimecontrol/resultnotify"
	"github.com/tetral-ai/tetral/internal/runtimeinput"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/runtimefixture"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

type closedPicture struct {
	Row         threadRow
	Idles       int
	Closed      bool
	ClosedAgain bool
}

func TestTheCommitOfAClosesInterruptClosesTheChildWhateverItWasDoingAndTellsItsRuntimeSo(t *testing.T) {
	t.Parallel()
	stopping := threadRow{Status: "running", Run: true, Interrupted: "true by a row: true"}
	resting := threadRow{Status: "idle", Interrupted: "false by a row: false", Stop: "end_turn"}
	doing := []struct {
		name        string
		reach       func(child *heldThread)
		request     bool
		interrupted closedPicture
	}{
		{"between two model requests", func(*heldThread) {}, false, closedPicture{Row: stopping}},
		{"in a model request", func(child *heldThread) { child.openRequest() }, true, closedPicture{Row: stopping}},
		{"waiting for an approval", func(child *heldThread) {
			use := child.askedWith(commandOn(child.laptop.ComputerID, "toolu_asks", "make", "ask"))[0]
			child.rest("requires_action", use)
		}, false, closedPicture{Row: resting, Idles: 1}},
		{"at rest after its turn", func(child *heldThread) { child.rest("end_turn") }, false, closedPicture{Row: resting}},
	}
	bench := newEngineBench(t)
	for d, state := range doing {
		for _, action := range []agentcontrollerv1.ChildControlAction{closeOf, interruptOf} {
			t.Run(fmt.Sprintf("%s/%s", state.name, childControlActionName(action)), func(t *testing.T) {
				h := bench.threadOf(fmt.Sprintf("closes_%d_%d", d, action))
				h.t = t
				child := h.parentOf("worker")[0]
				state.reach(child)
				idles := child.eventsOf("session.thread_status_idle")
				tool, route := "close_agent", "child_close"
				if action == interruptOf {
					tool, route = "interrupt_agent", "child_interrupt"
				}
				h.accepted(tool, route, child, action)
				if row := child.row(); row.Status == "closed_for_runtime" {
					t.Fatalf("the child is %+v when the command is accepted; want it open until its interrupt is committed", row)
				}
				child.holdsItsInterrupt()
				if state.request {
					child.endsItsRequestForTheHeldInterrupt()
				}
				first, err := child.commitsTheHeldInterrupt()
				if err != nil || first.GetInterrupt() == nil {
					t.Fatalf("the commit of the interrupt: %v, %v", first, err)
				}
				again, err := child.commitsTheHeldInterrupt()
				if err != nil || again.GetInterrupt() == nil {
					t.Fatalf("the repeated commit of the interrupt: %v, %v", again, err)
				}
				got := closedPicture{Row: child.row(), Idles: child.eventsOf("session.thread_status_idle") - idles,
					Closed: first.GetInterrupt().GetThreadClosed(), ClosedAgain: again.GetInterrupt().GetThreadClosed()}
				want := closedPicture{Row: threadRow{Status: "closed_for_runtime", Interrupted: "false by a row: false", Stop: "end_turn", Closed: true}, Closed: true, ClosedAgain: true}
				if action == interruptOf {
					want = state.interrupted
				}
				if !reflect.DeepEqual(got, want) {
					t.Fatalf("the commit left %+v; want %+v", got, want)
				}
			})
		}
	}
}

func TestAnInterruptReceiptThatIsReadInPagesSaysThatItClosedTheThread(t *testing.T) {
	t.Parallel()
	bench := newEngineBench(t)
	h := bench.threadOf("paged_close")
	child := h.parentOf("worker")[0]
	asked := make([]declared, 24)
	for i := range asked {
		asked[i] = commandOn(child.laptop.ComputerID, fmt.Sprintf("toolu_asks_%d", i), "make", "ask")
	}
	child.rest("requires_action", child.askedWith(asked...)...)
	h.closes(child)
	child.holdsItsInterrupt()
	bench.store.loadAnswerLimitBytes = 1500
	for _, form := range []string{"the first answer", "the repeated answer"} {
		committed, err := child.commitsTheHeldInterrupt()
		if err != nil || committed.GetReceiptContinuation() == "" {
			t.Fatalf("%s to the commit: %v, %v; want a receipt to read in pages", form, committed, err)
		}
		var receipt []byte
		pages := 0
		for continuation := committed.GetReceiptContinuation(); continuation != ""; pages++ {
			read, err := h.store.ReadInputContent(child.caller, &agentcontrollerv1.ReadInputContentRequest{Scope: child.scope, Continuation: continuation})
			if err != nil || read.GetPage().GetReceipt() == nil {
				t.Fatalf("the page %d of %s: %v, %v", pages, form, read, err)
			}
			receipt = append(receipt, read.GetPage().GetReceipt().GetData()...)
			continuation = read.GetPage().GetContinuation()
		}
		stored := &agentcontrollerv1.CommitInputsCommitted{}
		if err := proto.Unmarshal(receipt, stored); err != nil {
			t.Fatalf("the pages of %s are no receipt: %v", form, err)
		}
		if pages < 2 || !stored.GetInterrupt().GetThreadClosed() {
			t.Fatalf("%s came in %d pages and reads %v; want more than one page and a receipt that says the thread is closed", form, pages, stored)
		}
	}
}

func TestACommandForAChildThatTakesNoDeliveryIsDoneWhenItIsAccepted(t *testing.T) {
	t.Parallel()
	states := []struct {
		name    string
		reach   func(parent, child *heldThread)
		status  string
		row     string
		outcome string
	}{
		{"closed", func(parent, child *heldThread) { parent.closed(child) }, "closed_for_runtime", "already_closed", "DUPLICATE"},
		{"failed", func(_, child *heldThread) { child.terminate() }, "failed", "preserved_failed", "PRESERVED_FAILED"},
		{"terminated", func(_, child *heldThread) { child.stored("terminated") }, "terminated", "preserved_terminated", "PRESERVED_TERMINATED"},
	}
	commands := []struct {
		tool, route, action string
		control             agentcontrollerv1.ChildControlAction
	}{{"close_agent", "child_close", "close", closeOf}, {"interrupt_agent", "child_interrupt", "interrupt", interruptOf}}
	bench := newEngineBench(t)
	for s, state := range states {
		for c, command := range commands {
			t.Run(state.name+"/"+command.tool, func(t *testing.T) {
				h := bench.threadOf(fmt.Sprintf("done_at_once_%d_%d", s, c))
				h.t = t
				child := h.parentOf("worker")[0]
				state.reach(h, child)
				before, rows := child.row(), len(child.mailbox())
				if before.Status != state.status {
					t.Fatalf("the child is %+v before the command; want it %s", before, state.status)
				}
				use, operation := h.accepted(command.tool, command.route, child, command.control)
				bounded, cancel := context.WithTimeout(h.caller, 10*time.Second)
				defer cancel()
				waited, err := h.store.AwaitChildInterrupt(bounded, &agentcontrollerv1.AwaitChildInterruptRequest{Scope: h.scope, ControlOperationId: operation})
				mailbox := child.mailbox()
				got := []string{mailbox[len(mailbox)-1], outcomesOf(commandWaited{waited, err}), fmt.Sprint(len(mailbox)-rows, len(child.owedHere())), h.settledAsItsEffectSays(use)}
				want := []string{"interrupt_control committed " + command.action + " " + state.row, state.outcome, "1 0",
					"ok \"task_name: worker\\nsession_thread_id: " + child.thread + "\\n" + command.tool + " was accepted. Use list_agents to read the sub-agent's current status.\""}
				if !reflect.DeepEqual(got, want) || child.row() != before {
					t.Fatalf("the command left the row, the wait's answer, the rows added and owed, and the call's result as %q and the child as %+v; want %q and the child as it was, %+v", got, child.row(), want, before)
				}
			})
		}
	}
}

func TestAChildThatFailsBeforeItCommitsTheInterruptOfACloseStaysFailedAndTheCloseIsDone(t *testing.T) {
	t.Parallel()
	bench := newEngineBench(t)
	bench.listens()
	h := bench.threadOf("fails_in_close")
	child := h.parentOf("worker")[0]
	_, operation := h.closes(child)
	waiting := h.waitingFor(h.caller, operation)
	until(t, "the wait for the close waits", func() bool { return h.waiters(operationSource(h, operation)) == 1 })
	child.terminate()
	select {
	case waited := <-waiting:
		if got := outcomesOf(waited); got != "PRESERVED_FAILED" || child.row().Status != "failed" {
			t.Fatalf("the wait answered %s and the child is %+v; want the outcome PRESERVED_FAILED and a failed child", got, child.row())
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the wait for a close whose child failed did not answer within 10s")
	}
}

func TestAWaitForAChildCommandWhoseRuntimeLeftIsAnsweredCancelledAndRecordsNoFailure(t *testing.T) {
	t.Parallel()
	h := newEngineBench(t).threadOf("left_wait")
	var logged bytes.Buffer
	h.store.Logger = slog.New(slog.NewJSONHandler(&logged, nil))
	child := h.parentOf("worker")[0]
	_, operation := h.closes(child)
	left, leave := context.WithCancel(h.caller)
	leave()
	waited, err := h.store.AwaitChildInterrupt(left, &agentcontrollerv1.AwaitChildInterruptRequest{Scope: h.scope, ControlOperationId: operation})
	if status.Code(err) != codes.Canceled || strings.Contains(logged.String(), `"thread_control_failed"`) {
		t.Fatalf("the wait of a Runtime that left answered %v, %v and recorded %s; want Canceled and no failure record", waited, err, logged.String())
	}
}

func TestAChildCommandWhoseCallAnInterruptGaveItsResultIsRecordedAsARefusalAndOneWhoseRouteCannotRunAsAFailure(t *testing.T) {
	t.Parallel()
	for i, step := range []struct {
		name  string
		takes func(h, child *heldThread) error
		want  string
	}{
		{"an admission that reaches the service after the interrupt", func(h, child *heldThread) error {
			late := h.calls("interrupt_agent", "child_interrupt", "toolu_late_interrupt")
			h.interrupt()
			_, err := h.commands(late, child, interruptOf)
			return err
		}, "WARN actor_boundary_rejected admit_child_interrupt admission FailedPrecondition"},
		{"a wait that reaches the service after the interrupt", func(h, child *heldThread) error {
			_, operation := h.accepted("interrupt_agent", "child_interrupt", child, interruptOf)
			h.interrupt()
			bounded, cancel := context.WithTimeout(h.caller, 10*time.Second)
			defer cancel()
			_, err := h.store.AwaitChildInterrupt(bounded, &agentcontrollerv1.AwaitChildInterruptRequest{Scope: h.scope, ControlOperationId: operation})
			return err
		}, "WARN actor_boundary_rejected await_child_interrupt delivery FailedPrecondition"},
		{"an admission of a call never declared", func(h, child *heldThread) error {
			_, err := h.commands("toolu_never_declared", child, interruptOf)
			return err
		}, "ERROR thread_control_failed thread_control admission failed_precondition"},
		{"an admission of a call that waits for the developer's answer", func(h, child *heldThread) error {
			waiting := h.askedWith(declared{Model: "toolu_asks_to_interrupt", Tool: "interrupt_agent", Input: `{"task_name":"worker"}`, Permission: "ask", Route: "child_interrupt"})[0]
			_, err := h.commands(waiting, child, interruptOf)
			return err
		}, "ERROR thread_control_failed thread_control admission failed_precondition"},
	} {
		t.Run(step.name, func(t *testing.T) {
			t.Parallel()
			h := newEngineBench(t).threadOf(fmt.Sprintf("held_result_%d", i))
			child := h.parentOf("worker")[0]
			var logged bytes.Buffer
			h.store.Logger = slog.New(slog.NewJSONHandler(&logged, nil))
			err := step.takes(h, child)
			var records []string
			for _, line := range strings.Split(strings.TrimSpace(logged.String()), "\n") {
				var record map[string]any
				if json.Unmarshal([]byte(line), &record) != nil || record["level"] == "INFO" {
					continue
				}
				field := func(keys ...string) string {
					for _, key := range keys {
						if value, ok := record[key]; ok {
							return fmt.Sprint(value)
						}
					}
					return "-"
				}
				records = append(records, strings.Join([]string{field("level"), field("event.kind"), field("operation"), field("phase", "stage"), field("reason", "error.code")}, " "))
			}
			if status.Code(err) != codes.FailedPrecondition || !reflect.DeepEqual(records, []string{step.want}) {
				t.Fatalf("the command answered %v and recorded %q; want FailedPrecondition and %q", err, records, step.want)
			}
		})
	}
}

func operationSource(h *heldThread, operation string) string {
	h.t.Helper()
	var source string
	if err := h.admin.QueryRowContext(h.ctx, `SELECT DISTINCT control_source_tool_use_event_id FROM session_runtime_inbox WHERE session_id = $1 AND control_operation_id = $2`, h.session, operation).Scan(&source); err != nil {
		h.t.Fatalf("the source call of %s: %v", operation, err)
	}
	return source
}

func TestACloseStoresTheRowOfAReviewerBelowTheChildAsDoneAndWaitsForTheChildAlone(t *testing.T) {
	t.Parallel()
	bench := newEngineBench(t)
	bench.listens()
	h := bench.threadOf("closes_reviewer")
	child := h.parentOf("worker")[0]
	reviewer := child.reviewer()
	use, operation := h.closes(child)
	if rows, owed := reviewer.mailbox(), reviewer.owedHere(); !reflect.DeepEqual(rows, []string{"interrupt_control committed close pending_control"}) || len(owed) != 0 {
		t.Fatalf("the accepted close left the reviewer the rows %q and the deliveries %+v; want one row that is done and no delivery", rows, owed)
	}
	waiting := h.waitingFor(h.caller, operation)
	until(t, "the wait for the close waits", func() bool { return h.waiters(use) == 1 })
	select {
	case waited := <-waiting:
		t.Fatalf("the wait answered %s while the child has not committed its interrupt", outcomesOf(waited))
	default:
	}
	child.holdsItsInterrupt()
	if committed, err := child.commitsTheHeldInterrupt(); err != nil || !committed.GetInterrupt().GetThreadClosed() {
		t.Fatalf("the commit of the child's interrupt: %v, %v", committed, err)
	}
	select {
	case waited := <-waiting:
		if got := outcomesOf(waited); got != "COMPLETED COMPLETED" {
			t.Fatalf("the wait answered %s; want both targets completed", got)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the wait did not answer within 10s of the commit of the child's interrupt")
	}
	if child.row().Status != "closed_for_runtime" || reviewer.row().Status != "idle" {
		t.Fatalf("the close left the child %+v and its reviewer %+v; want the child closed and the reviewer's row as it was", child.row(), reviewer.row())
	}
}

const readOfATargetsOutcome = "SELECT inbox.status,thread.status FROM session_runtime_inbox inbox"

func (h *heldThread) controlRowOf(operation string) string {
	h.t.Helper()
	var input string
	if err := h.admin.QueryRowContext(h.ctx, `SELECT runtime_input_id FROM session_runtime_inbox WHERE session_id = $1 AND session_thread_id = $2 AND control_operation_id = $3`,
		h.session, h.thread, operation).Scan(&input); err != nil {
		h.t.Fatalf("the control row of %s for %s: %v", operation, h.thread, err)
	}
	return input
}

func completedWithin(t *testing.T, what string, waiting <-chan commandWaited) {
	t.Helper()
	select {
	case waited := <-waiting:
		if got := outcomesOf(waited); got != "COMPLETED" {
			t.Fatalf("%s answered %s; want that its one target completed", what, got)
		}
	case <-time.After(10 * time.Second):
		t.Fatalf("%s did not answer within 10s of the commit of the child's interrupt", what)
	}
}

func TestAWaitForAChildCommandEndsAtTheCommitOfItsLastTargetAndHoldsNoConnectionWhileItWaits(t *testing.T) {
	t.Parallel()
	gate := &heldRead{statement: readOfATargetsOutcome}
	bench := newEngineBench(t, gate)
	h := bench.threadOf("waits_for_children")
	children := h.parentOf("two_waits", "first_read", "after_read")
	bench.listens()
	commits := func(child *heldThread) {
		t.Helper()
		child.holdsItsInterrupt()
		if committed, err := child.commitsTheHeldInterrupt(); err != nil || committed.GetInterrupt() == nil {
			t.Fatalf("the commit of the interrupt of %s: %v, %v", child.thread, committed, err)
		}
	}

	twoWaits := children[0]
	use, operation := h.accepted("interrupt_agent", "child_interrupt", twoWaits, interruptOf)
	gate.readsOf(twoWaits.controlRowOf(operation))
	waits := []<-chan commandWaited{h.waitingFor(h.caller, operation), h.waitingFor(h.caller, operation)}
	noneHasAnswered := func() {
		t.Helper()
		for _, wait := range waits {
			select {
			case waited := <-wait:
				t.Fatalf("a wait answered %s while its command's target has not committed its interrupt", outcomesOf(waited))
			default:
			}
		}
	}
	until(t, "two waits for one command wait and hold no connection beside the listener's", func() bool {
		noneHasAnswered()
		return h.waiters(use) == 2 && bench.pool.Stats().InUse == 1
	})
	hub := h.store.executionResultWake()
	other := resultnotify.ExecutionResultHint{WorkspaceID: "default", SessionID: h.session, SessionThreadID: h.thread, ToolUseEventID: "evt_of_another_call"}
	mine := hub.register(other)
	before := mine.Snapshot()
	bounded, cancel := context.WithTimeout(h.ctx, 30*time.Second)
	defer cancel()
	if _, err := h.admin.ExecContext(h.ctx, `SELECT pg_notify($1, $2)`, resultnotify.ExecutionResultNotificationChannel,
		`{"workspace_id":"default","session_id":"`+h.session+`","session_thread_id":"`+h.thread+`","tool_use_event_id":"evt_of_another_call"}`); err != nil {
		t.Fatal(err)
	}
	if err := mine.WaitForWake(bounded, before); err != nil {
		t.Fatalf("the notice of another call did not reach its own waiter: %v", err)
	}
	hub.unregister(other)
	noneHasAnswered()
	if waiting := h.waiters(use); waiting != 2 {
		t.Fatalf("after the notice of another call %d waits wait for the command; want the two", waiting)
	}
	commits(twoWaits)
	for _, wait := range waits {
		completedWithin(t, "each of two waits for one command", wait)
	}
	until(t, "the two waits left no waiter", func() bool { return h.waiters(use) == 0 })
	if reads := gate.readsOf(twoWaits.controlRowOf(operation)); reads != 4 {
		t.Fatalf("the two waits read their target's row %d times; want four: each once when it began and once at the notice of the commit", reads)
	}

	firstRead := children[1]
	_, operation = h.accepted("interrupt_agent", "child_interrupt", firstRead, interruptOf)
	reached, release := gate.hold(firstRead.controlRowOf(operation), false)
	first := h.waitingFor(h.caller, operation)
	<-reached
	commits(firstRead)
	close(release)
	completedWithin(t, "a wait whose target committed while it read the row for the first time", first)

	afterRead := children[2]
	use, operation = h.accepted("interrupt_agent", "child_interrupt", afterRead, interruptOf)
	reached, release = gate.hold(afterRead.controlRowOf(operation), true)
	key := executionResultKey(h.scope, use)
	mine = hub.register(key)
	before = mine.Snapshot()
	second := h.waitingFor(h.caller, operation)
	<-reached
	commits(afterRead)
	if err := mine.WaitForWake(bounded, before); err != nil {
		t.Fatalf("the notice of the commit did not arrive: %v", err)
	}
	hub.unregister(key)
	close(release)
	completedWithin(t, "a wait whose target committed after its first read and before it waited", second)
	until(t, "no wait is left and the listener alone holds a connection", func() bool {
		hub.mu.Lock()
		defer hub.mu.Unlock()
		return len(hub.waiters) == 0 && bench.pool.Stats().InUse == 1
	})
}

func TestAChildReopenedBeforeTheCallThatClosedItHasAResultTakesMailAndNoticesAsAnOpenChild(t *testing.T) {
	t.Parallel()
	bench := newEngineBench(t)
	h := bench.threadOf("reopened_early")
	child := h.parentOf("worker")[0]
	command := child.runsInTheBackground("toolu_keeps_running")
	closeUse, _ := h.closes(child)
	child.holdsItsInterrupt()
	if committed, err := child.commitsTheHeldInterrupt(); err != nil || !committed.GetInterrupt().GetThreadClosed() {
		t.Fatalf("the commit of the close's interrupt: %v, %v", committed, err)
	}
	if call := h.rowsOf(closeUse); len(call.Results) != 0 || child.row().Status != "closed_for_runtime" {
		t.Fatalf("the call that closed the child is %+v and the child %+v; want a closed child and a call without a result", call, child.row())
	}
	resumed, err := h.resumes(h.calls("resume_agent", "child_resume", "toolu_resumes"), child)
	if err != nil || resumed.GetCommitted().GetDisposition() != agentcontrollerv1.ChildLifecycleDisposition_CHILD_LIFECYCLE_DISPOSITION_RESUMED {
		t.Fatalf("the resume of the closed child: %v, %v", resumed, err)
	}
	child.processEnds(command)
	if job := child.jobOf(command); job != "completed, session 1000, notice queued, owed to the Runtime, 0 cancels" {
		t.Fatalf("the command that ended after the reopening is %q; want its notice queued for the child", job)
	}
	sent, err := h.sendsTo(h.calls("send_message", "child_message", "toolu_sends"), child, "go on")
	if err != nil || sent.GetCommitted() == nil {
		t.Fatalf("mail for the reopened child answered %v, %v; want it accepted", sent, err)
	}
}

func TestACloseOfAChildAtRestInASessionThatNoRuntimeHoldsIsCommittedByItsDelivery(t *testing.T) {
	t.Parallel()
	bench := newEngineBench(t)
	h := bench.threadOf("close_unheld")
	child := h.parentOf("worker")[0]
	waiting := child.runsInTheBackground("toolu_waiting")
	child.rest("end_turn")
	child.processEnds(waiting)
	_, operation := h.closes(child)
	runtimefixture.Unbind(h.ctx, t, h.client, "default", h.session, h.binding)
	owed := child.owedHere()
	if len(owed) != 1 || owed[0].InputKind != "interrupt_control" {
		t.Fatalf("the child is owed %+v; want the interrupt of its close alone", owed)
	}
	if result := child.carry(owed[0]); !result.Settled {
		t.Fatalf("the delivery of the close's interrupt to a Session that no Runtime holds ended %+v; want it settled without a Runtime", result)
	}
	if row, want := child.row(), (threadRow{Status: "closed_for_runtime", Interrupted: "false by a row: false", Stop: "end_turn", Closed: true}); row != want {
		t.Fatalf("the child is %+v; want %+v", row, want)
	}
	if rows, want := child.mailbox(), []string{"agent_mail committed", "task_notification parked", "interrupt_control committed close pending_control"}; !reflect.DeepEqual(rows, want) {
		t.Fatalf("the child's rows are %q; want %q", rows, want)
	}
	var unfinished int
	if err := h.admin.QueryRowContext(h.ctx, `SELECT count(*) FROM session_runtime_inbox WHERE session_id = $1 AND control_operation_id = $2 AND status <> 'committed'`, h.session, operation).Scan(&unfinished); err != nil || unfinished != 0 {
		t.Fatalf("the close has %d control rows that are not committed (%v); want none", unfinished, err)
	}
	if owed := h.owed(); len(owed) != 0 || h.open() != 0 {
		t.Fatalf("the Session is owed %+v and has %d open children; want nothing owed and none open", owed, h.open())
	}
}

func TestARunOpenedForANoticeParkedForACloseAcceptedBesideItsDeliveryIsAnsweredAsSupersededAndTheChildStaysOpenForTheClosesInterrupt(t *testing.T) {
	t.Parallel()
	bench := newEngineBench(t)
	h := bench.threadOf("close_parks_a_taken_notice")
	child := h.parentOf("worker")[0]
	command := child.runsInTheBackground("toolu_keeps_running")
	child.rest("end_turn")
	child.processEnds(command)
	notice := runtimeinput.TaskNotificationID(command.task)
	var taken []string
	child.taking = func() {
		taken = child.mailbox()
		h.closes(child)
	}
	child.takes(command)
	if want := []string{"agent_mail committed", "task_notification delivering"}; !reflect.DeepEqual(taken, want) {
		t.Fatalf("when the Runtime takes the notice the child's rows are %q; want %q", taken, want)
	}
	if rows, want := child.mailbox(), []string{"agent_mail committed", "task_notification parked", "interrupt_control queued close pending_control"}; !reflect.DeepEqual(rows, want) {
		t.Fatalf("once the close is accepted beside the delivery the child's rows are %q; want %q", rows, want)
	}
	resting := threadRow{Status: "idle", Interrupted: "false by a row: false", Stop: "end_turn"}
	if row := child.row(); row != resting {
		t.Fatalf("once the close is accepted the child is %+v; want %+v", row, resting)
	}
	opens := func(write string, inputs ...string) error {
		_, err := child.store.WriteEvent(child.caller, &agentcontrollerv1.WriteEventRequest{Scope: child.scope, RuntimeWriteId: write,
			EventType: "session.status_running", PayloadJson: `{"type":"session.status_running"}`, RunInputIds: inputs})
		return err
	}
	if err := opens("run:"+notice, notice); !runtimecontrol.IsScopeSupersededError(err) {
		t.Fatalf("the run opened for the parked notice is answered %v; want the superseded error that the Runtime is told as stale", err)
	}
	if err := opens("run:unknown", runtimeinput.TaskNotificationID("task_unknown")); status.Code(err) != codes.FailedPrecondition || runtimecontrol.IsScopeSupersededError(err) {
		t.Fatalf("a run opened for an input the thread never had is answered %v; want a failed precondition that is not superseded", err)
	}
	if row := child.row(); row != resting {
		t.Fatalf("after the refused runs the child is %+v; want %+v", row, resting)
	}
	if errors := child.eventsOf("session.error"); errors != 0 {
		t.Fatalf("the child shows %d errors; want none", errors)
	}
	child.holdsItsInterrupt()
	if committed, err := child.commitsTheHeldInterrupt(); err != nil || !committed.GetInterrupt().GetThreadClosed() {
		t.Fatalf("the commit of the close's interrupt: %v, %v", committed, err)
	}
	if row, want := child.row(), (threadRow{Status: "closed_for_runtime", Interrupted: "false by a row: false", Stop: "end_turn", Closed: true}); row != want {
		t.Fatalf("the child is %+v; want %+v", row, want)
	}
}

func TestARunOpenedForANoticeThatAnotherRunHoldsIsRefusedAndNotAnsweredAsSuperseded(t *testing.T) {
	t.Parallel()
	bench := newEngineBench(t)
	h := bench.threadOf("notice_held_by_a_run")
	child := h.parentOf("worker")[0]
	command := child.runsInTheBackground("toolu_keeps_running")
	child.rest("end_turn")
	child.processEnds(command)
	child.takes(command)
	notice := runtimeinput.TaskNotificationID(command.task)
	opens := func(write string) (*agentcontrollerv1.WriteEventResponse, error) {
		return child.store.WriteEvent(child.caller, &agentcontrollerv1.WriteEventRequest{Scope: child.scope, RuntimeWriteId: write,
			EventType: "session.status_running", PayloadJson: `{"type":"session.status_running"}`, RunInputIds: []string{notice}})
	}
	if running, err := opens("run:" + notice); err != nil || running.GetCommitted() == nil {
		t.Fatalf("the run of the notice: %v, %v", running, err)
	}
	if _, err := opens("run:again"); status.Code(err) != codes.FailedPrecondition || runtimecontrol.IsScopeSupersededError(err) {
		t.Fatalf("a second run opened for the notice that a run holds is answered %v; want a failed precondition that is not superseded", err)
	}
}
