package runtimeapistore

import (
	"encoding/json"
	"math"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/tetral-ai/tetral/internal/internalgrpc/auth"
	"github.com/tetral-ai/tetral/internal/roletoken"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/runtimefixture"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

const cellCompletedStatus = "Script with cell ID 1 completed\nWall time 2.0 seconds\nOutput:\n"

func itemsOf(texts ...string) string {
	items := make([]map[string]string, len(texts))
	for i, text := range texts {
		items[i] = map[string]string{"type": "text", "text": text}
	}
	encoded, _ := json.Marshal(items)
	return string(encoded)
}

func (s *closingScript) completion(output string) *agentcontrollerv1.SettleScriptCompletionRequest {
	return &agentcontrollerv1.SettleScriptCompletionRequest{Scope: s.scope, ExecutionId: s.execution, OutputJson: output}
}

func (s *closingScript) tells(request *agentcontrollerv1.SettleScriptCompletionRequest) (*agentcontrollerv1.SettleScriptCompletionResponse, error) {
	s.t.Helper()
	s.reportsItsProcess()
	return s.store.SettleScriptCompletion(s.caller, request)
}

func (s *closingScript) told(request *agentcontrollerv1.SettleScriptCompletionRequest) *agentcontrollerv1.LoadedEntry {
	s.t.Helper()
	answered, err := s.tells(request)
	if err != nil || answered.GetCommitted().GetEntry() == nil {
		s.t.Fatalf("the end of %s answered %v, %v; want its stored entry", s.execution, answered, err)
	}
	return answered.GetCommitted().GetEntry()
}

type toldEnd struct {
	Rows     closeoutRows
	Receipts []string
	Entries  []string
}

func (s *closingScript) end() toldEnd {
	s.t.Helper()
	return toldEnd{
		Rows:     s.rows(),
		Receipts: s.column(`SELECT operation || ' ' || source_kind || ' ' || ack_status FROM session_runtime_operations WHERE session_id = $1 AND idempotency_key IN (SELECT execution_id FROM session_scripts WHERE session_id = $1) ORDER BY source_kind`),
		Entries:  s.column(`SELECT kind || ' ' || notice_key FROM session_messages WHERE session_id = $1 AND notice_key IS NOT NULL ORDER BY sequence`),
	}
}

func (s *closingScript) toldOnce() toldEnd {
	return toldEnd{
		Rows:     s.rows(),
		Receipts: []string{"settle_tool_result settle_script_completion committed"},
		Entries:  []string{"runtime_notification script_completed:" + s.execution},
	}
}

func partsOf(t *testing.T, entry *agentcontrollerv1.LoadedEntry) []string {
	t.Helper()
	parts := make([]string, len(entry.GetPartsJson()))
	for i, raw := range entry.GetPartsJson() {
		var part struct {
			Type, Text, AttachmentRef, MimeType string
		}
		if err := json.Unmarshal([]byte(raw), &part); err != nil {
			t.Fatalf("the part %s: %v", raw, err)
		}
		parts[i] = part.Text
		if part.Type == "media" {
			parts[i] = part.MimeType + " " + part.AttachmentRef
		}
	}
	return parts
}

func (s *closingScript) keepsAnAttachment(id, mediaType string) {
	s.t.Helper()
	if _, err := s.admin.ExecContext(s.ctx, `INSERT INTO session_attachments (workspace_id, attachment_id, session_id, session_thread_id, media_type, size_bytes, content_sha256)
		VALUES ('default', $1, $2, $3, $4, 5, $5)`, id, s.session, s.thread, mediaType, strings.Repeat("a", 64)); err != nil {
		s.t.Fatal(err)
	}
}

func TestTheEndOfAScriptThatTheRuntimeWatchedIsStoredOnceWithItsWholeOutputAndLeavesNoNoticeOfAStop(t *testing.T) {
	t.Parallel()
	bench := newEngineBench(t)
	s := closingScriptOf(bench, "completion")
	s.yields()
	s.keepsAnAttachment("att_picture", "image/png")
	s.keepsAnAttachment("att_words", "text/plain")
	media := func(ref string) string { return `{"type":"media","attachmentRef":` + strconv.Quote(ref) + `}` }
	output := `[{"type":"text","text":` + strconv.Quote(cellCompletedStatus) + `},{"type":"text","text":"one"},` +
		strings.Join([]string{media("att_picture"), media(""), media(strings.Repeat("x", 200)), media("att_nowhere"), media("att_words")}, ",") +
		`,{"type":"text","text":""},{"type":"text","text":"two"}]`
	request := s.completion(output)
	request.ScriptDriveSync = &agentcontrollerv1.ScriptDriveSync{Committed: 2, Deleted: 1}

	entry := s.told(request)
	want := []string{cellCompletedStatus, "one", "image/png att_picture",
		runtimecontrol.ImageNotFoundText, runtimecontrol.ImageNotFoundText, runtimecontrol.ImageNotFoundText, runtimecontrol.ImageNotFoundText,
		"two", "Drive sync of this script's tool calls: saved 2 written and 1 deleted files to the drives"}
	if got := partsOf(t, entry); !reflect.DeepEqual(got, want) || entry.GetKind() != "runtime_notification" || entry.GetNoticeKey() != "script_completed:"+s.execution ||
		entry.Source != nil || entry.InputKey != nil || entry.ModelRequestId != nil || entry.GetContentBytes() <= 0 {
		t.Fatalf("the stored end is %v with the parts %q; want the parts %q", entry, got, want)
	}
	after := s.end()
	if !reflect.DeepEqual(after, s.toldOnce()) || s.script() != "ended notice none" || s.notices() != nil {
		t.Fatalf("the end left %+v, the script %q and the notices %q; want one receipt, one entry and an ended script with no notice", after, s.script(), s.notices())
	}
	if visible := s.column(`SELECT visibility FROM session_events WHERE session_id = $1 AND type = 'runtime_notification'`); !reflect.DeepEqual(visible, []string{"internal"}) {
		t.Fatalf("the events of the end are %q; want one that no developer is served", visible)
	}

	var together sync.WaitGroup
	answers := make([]*agentcontrollerv1.LoadedEntry, 4)
	for i := range answers {
		together.Go(func() {
			if answered, err := s.store.SettleScriptCompletion(s.caller, request); err == nil {
				answers[i] = answered.GetDuplicate().GetEntry()
			}
		})
	}
	together.Wait()
	for _, again := range answers {
		if !proto.Equal(again, entry) {
			t.Fatalf("the end sent again is answered %v; want the stored entry %v", again, entry)
		}
	}
	other := proto.CloneOf(request)
	other.IsError = true
	if answered, err := s.tells(other); status.Code(err) != codes.AlreadyExists {
		t.Fatalf("another end of the same script answered %v, %v; want it refused as a conflict", answered, err)
	}
	load := s.loads(bench.served())
	if got := load.entries[entry.GetSequence()]; !reflect.DeepEqual(got, entry.GetPartsJson()) || len(load.first.GetThread().GetScriptNotices()) != 0 {
		t.Fatalf("the load holds the end as %q and the notices %v; want %q and none", got, load.first.GetThread().GetScriptNotices(), entry.GetPartsJson())
	}
	if got := s.end(); !reflect.DeepEqual(got, after) {
		t.Fatalf("the repeats changed the rows to\n%+v\nwant\n%+v", got, after)
	}
}

func TestTheEndsOfOneScriptSentAtTheSameTimeStoreOneEntryThatAllAreAnswered(t *testing.T) {
	t.Parallel()
	s := closingScriptOf(newEngineBench(t), "completion_race")
	s.yields()
	s.reportsItsProcess()
	request := s.completion(itemsOf(cellCompletedStatus, "one"))
	var together sync.WaitGroup
	var mu sync.Mutex
	outcomes := map[string]int{}
	sequences := map[int64]bool{}
	for range 6 {
		together.Go(func() {
			answered, err := s.store.SettleScriptCompletion(s.caller, request)
			mu.Lock()
			defer mu.Unlock()
			switch {
			case err != nil:
				outcomes[err.Error()]++
			case answered.GetCommitted() != nil:
				outcomes["committed"]++
				sequences[answered.GetCommitted().GetEntry().GetSequence()] = true
			case answered.GetDuplicate() != nil:
				outcomes["duplicate"]++
				sequences[answered.GetDuplicate().GetEntry().GetSequence()] = true
			}
		})
	}
	together.Wait()
	if want := map[string]int{"committed": 1, "duplicate": 5}; !reflect.DeepEqual(outcomes, want) || len(sequences) != 1 || !reflect.DeepEqual(s.end(), s.toldOnce()) {
		t.Fatalf("six ends at the same time answered %v at the sequences %v and left %+v; want %v, one sequence and one entry", outcomes, sequences, s.end(), want)
	}
}

func TestTheEndOfAScriptIsRefusedWhileACallOfTheModelStillOwnsItsResultAndThatCallIsThenSettledAsEver(t *testing.T) {
	t.Parallel()
	bench := newEngineBench(t)
	refused := func(s *closingScript, when string) {
		t.Helper()
		before := s.end()
		answered, err := s.tells(s.completion(itemsOf(cellCompletedStatus)))
		if status.Code(err) != codes.FailedPrecondition || answered != nil {
			t.Fatalf("%s: the end answered %v, %v; want a failed precondition", when, answered, err)
		}
		if got := s.end(); !reflect.DeepEqual(got, before) {
			t.Fatalf("%s: the refused end changed the rows to\n%+v\nwant\n%+v", when, got, before)
		}
	}
	s := closingScriptOf(bench, "completion_owned")
	refused(s, "before its execute has a result")
	s.yields()
	wait := s.waits(1)[0]
	refused(s, "while a wait of the model is open")
	output := itemsOf("Script completed\nWall time 0.3 seconds\nOutput:\n", "last")
	s.reportsItsProcess()
	settled, err := s.store.SettleToolResult(s.caller, &agentcontrollerv1.SettleToolResultRequest{Scope: s.scope,
		Settlement:  &agentcontrollerv1.RuntimeToolSettlement{ToolUseEventId: wait, OutputJson: &output},
		ScriptState: &agentcontrollerv1.ScriptResultState{ScriptExecutionId: s.execution, State: &agentcontrollerv1.ScriptResultState_Ended{Ended: &agentcontrollerv1.ScriptEnded{}}}})
	if err != nil || settled.GetCommitted() == nil || s.script() != "ended notice none" {
		t.Fatalf("the wait that owned the result settled %v, %v and left the script %q; want it settled and the script ended", settled, err, s.script())
	}
	if answered, err := s.tells(s.completion(itemsOf(cellCompletedStatus))); err != nil || answered.GetAlreadyClosed() == nil || s.end().Entries != nil {
		t.Fatalf("the end after the wait's result answered %v, %v and left %q; want it already closed and nothing stored", answered, err, s.end().Entries)
	}

	unknown := s.completion(itemsOf(cellCompletedStatus))
	unknown.ExecutionId = "exec_nobody"
	if answered, err := s.tells(unknown); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("the end of an unknown script answered %v, %v; want a failed precondition", answered, err)
	}
	elsewhere := closingScriptOf(bench, "completion_elsewhere")
	elsewhere.yields()
	foreign := elsewhere.completion(itemsOf(cellCompletedStatus))
	foreign.Scope = s.scope
	if answered, err := s.tells(foreign); status.Code(err) != codes.FailedPrecondition || elsewhere.script() != "running notice none" {
		t.Fatalf("the end of another thread's script answered %v, %v and left it %q; want a failed precondition and the script running", answered, err, elsewhere.script())
	}
}

func TestAnEndThatIsMalformedOrForgedOrToldByAnotherRuntimeStoresNothing(t *testing.T) {
	t.Parallel()
	bench := newEngineBench(t)
	s := closingScriptOf(bench, "completion_refused")
	s.yields()
	before := s.end()
	cutAt := func(cut *agentcontrollerv1.ScriptOutputCut) *agentcontrollerv1.SettleScriptCompletionRequest {
		request, whole := s.cutBy(100)
		whole(cut)
		request.ScriptOutputCut = cut
		return request
	}
	nameless := s.completion(itemsOf(cellCompletedStatus))
	nameless.ExecutionId = ""
	for name, request := range map[string]*agentcontrollerv1.SettleScriptCompletionRequest{
		"no script":                  nameless,
		"no output":                  s.completion(""),
		"an output of no items":      s.completion(`[]`),
		"an output that is a text":   s.completion(`"words"`),
		"an output that is an item":  s.completion(`{"type":"text","text":"words"}`),
		"an item of no known type":   s.completion(`[{"type":"sound"}]`),
		"a text item without text":   s.completion(`[{"type":"text"}]`),
		"an item that is null":       s.completion(`[null]`),
		"a cut of no bytes":          cutAt(&agentcontrollerv1.ScriptOutputCut{RemovedBytes: 0}),
		"a cut past the largest":     cutAt(&agentcontrollerv1.ScriptOutputCut{RemovedBytes: math.MaxInt64 + 1}),
		"a cut of other bytes":       cutAt(&agentcontrollerv1.ScriptOutputCut{RemovedBytes: 50}),
		"a cut in an item of no use": cutAt(&agentcontrollerv1.ScriptOutputCut{RemovedBytes: 100, Item: math.MaxInt32 + 1}),
	} {
		if answered, err := s.tells(request); status.Code(err) != codes.InvalidArgument {
			t.Fatalf("%s: answered %v, %v; want an invalid argument", name, answered, err)
		}
	}
	s.reportsItsProcess()
	if answered, err := s.store.AppendRuntimeNotification(s.caller, &agentcontrollerv1.AppendRuntimeNotificationRequest{Scope: s.scope,
		NoticeKey: "script_completed:" + s.execution, Text: "It ended.", AnnouncedStateJson: "{}", ExpectedPromptVersion: 1}); status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), "reserved") {
		t.Fatalf("a notice under the key of a script's end answered %v, %v; want the key refused as reserved", answered, err)
	}
	for name, caller := range map[string]auth.Identity{
		"another Runtime": {Role: roletoken.RoleRuntime, RuntimeID: "runtime-other"},
	} {
		if answered, err := s.store.SettleScriptCompletion(auth.ContextWithIdentity(s.ctx, caller), s.completion(itemsOf(cellCompletedStatus))); status.Code(err) != codes.PermissionDenied {
			t.Fatalf("the end told by %s answered %v, %v; want it denied", name, answered, err)
		}
	}
	if got := s.end(); !reflect.DeepEqual(got, before) {
		t.Fatalf("the refused ends changed the rows to\n%+v\nwant\n%+v", got, before)
	}

}

func TestAnEndThatIsSentAgainByARuntimeThatLostItsSessionOrItsPlaceIsAnsweredAsSupersededAndNotAsStored(t *testing.T) {
	t.Parallel()
	for name, loses := range map[string]func(s *closingScript){
		"session": func(s *closingScript) {
			runtimefixture.Unbind(s.ctx, s.t, s.client, "default", s.session, s.binding)
			runtimefixture.Bind(s.ctx, s.t, s.client, "default", s.session)
		},
		"place": func(s *closingScript) {
			runtimefixture.AcceptingProcess(s.ctx, s.t, s.client, runtimecontrol.ProcessIdentity{RuntimeID: benchRuntime, ID: "process-2"}, 256)
		},
	} {
		s := closingScriptOf(newEngineBench(t), "completion_superseded_"+name)
		s.yields()
		request := s.completion(itemsOf(cellCompletedStatus))
		s.told(request)
		before := s.end()
		loses(s)
		if answered, err := s.store.SettleScriptCompletion(s.caller, request); !runtimecontrol.IsScopeSupersededError(err) {
			t.Fatalf("the end sent again by a Runtime that lost its %s answered %v, %v; want the superseded error that it is told as stale", name, answered, err)
		}
		if got := s.end(); !reflect.DeepEqual(got, before) {
			t.Fatalf("the superseded end changed the rows to\n%+v\nwant\n%+v", got, before)
		}
	}
}

func TestAnOrdinaryReceiptUnderTheSameKeyIsNoReceiptOfAScriptsEnd(t *testing.T) {
	t.Parallel()
	s := closingScriptOf(newEngineBench(t), "completion_key")
	s.yields()
	if _, err := s.admin.ExecContext(s.ctx, `UPDATE session_runtime_operations SET idempotency_key = $2
		WHERE session_id = $1 AND operation = 'settle_tool_result' AND idempotency_key = $3`, s.session, s.execution, s.execute); err != nil {
		t.Fatal(err)
	}
	s.told(s.completion(itemsOf(cellCompletedStatus)))
	want := []string{"settle_tool_result settle_script_completion committed", "settle_tool_result settle_tool_result committed"}
	if got := s.end().Receipts; !reflect.DeepEqual(got, want) {
		t.Fatalf("the receipts under the script's key are %q; want %q", got, want)
	}
}

func TestAnEndWhoseReceiptCannotBeStoredStoresNothingAndIsStoredWhenItIsSentAgain(t *testing.T) {
	t.Parallel()
	s := closingScriptOf(newEngineBench(t), "completion_rolled_back")
	open := s.commandAtItsMachine()
	s.yields()
	before, call := s.end(), s.after(open)
	if _, err := s.admin.ExecContext(s.ctx, `ALTER TABLE session_runtime_operations ADD CONSTRAINT no_script_ends CHECK (source_kind <> 'settle_script_completion') NOT VALID`); err != nil {
		t.Fatal(err)
	}
	request := s.completion(itemsOf(cellCompletedStatus))
	if answered, err := s.tells(request); err == nil {
		t.Fatalf("the end whose receipt is refused answered %v; want an error", answered)
	}
	if got := s.end(); !reflect.DeepEqual(got, before) || !reflect.DeepEqual(s.after(open), call) {
		t.Fatalf("the rolled back end left\n%+v and the call %+v\nwant\n%+v and %+v", got, s.after(open), before, call)
	}
	if _, err := s.admin.ExecContext(s.ctx, `ALTER TABLE session_runtime_operations DROP CONSTRAINT no_script_ends`); err != nil {
		t.Fatal(err)
	}
	s.told(request)
	if got := s.end(); !reflect.DeepEqual(got, s.toldOnce()) || s.script() != "ended notice none" {
		t.Fatalf("the end sent again left %+v and the script %q; want it stored once", got, s.script())
	}
}

func TestAnEndAndACloseoutOfTheSameScriptLeaveOnlyWhatTheFirstOfThemStored(t *testing.T) {
	t.Parallel()
	bench := newEngineBench(t)

	first := closingScriptOf(bench, "completion_first")
	first.yields()
	first.told(first.completion(itemsOf(cellCompletedStatus)))
	told := first.end()
	if first.closes(runtimecontrol.ScriptCauseLost) || first.closes(runtimecontrol.ScriptCauseInterrupt) || first.closesLost() != nil || first.notices() != nil {
		t.Fatalf("a closeout after the stored end closed the script again; the notices are %q", first.notices())
	}
	if lost, err := first.settlesLost(first.caller); err != nil || lost.GetSettled().Notice != nil || !reflect.DeepEqual(first.end(), told) {
		t.Fatalf("the script settled as lost after its end answered %v, %v and left %+v; want no notice and %+v", lost, err, first.end(), told)
	}

	for _, cause := range []string{runtimecontrol.ScriptCauseLost, runtimecontrol.ScriptCauseInterrupt, runtimecontrol.ScriptCauseTurnEnd} {
		late := closingScriptOf(bench, "completion_after_"+cause)
		late.yields()
		if !late.closes(cause) {
			t.Fatalf("%s: the closeout closed nothing", cause)
		}
		before := late.end()
		if answered, err := late.tells(late.completion(itemsOf(cellCompletedStatus))); err != nil || answered.GetAlreadyClosed() == nil || !reflect.DeepEqual(late.end(), before) {
			t.Fatalf("%s: the end after the closeout answered %v, %v and left %+v; want it already closed and %+v", cause, answered, err, late.end(), before)
		}
		late.rest("end_turn")
		late.startRun(late.say("go on"))
	}

	interrupted := closingScriptOf(bench, "completion_interrupted")
	interrupted.yields()
	interrupted.postsAnInterrupt()
	before := interrupted.end()
	request := interrupted.completion(itemsOf(cellCompletedStatus))
	if answered, err := interrupted.tells(request); err != nil || answered.GetLeftToInterrupt() == nil || !reflect.DeepEqual(interrupted.end(), before) {
		t.Fatalf("the end under an accepted interrupt answered %v, %v and left %+v; want it left to the interrupt and %+v", answered, err, interrupted.end(), before)
	}
	interrupted.deadLettersTheInterrupt()
	interrupted.told(request)
}

func TestAScriptThatFailsUnwatchedTellsItsCallsAndEndsTheOneThatIsOpen(t *testing.T) {
	t.Parallel()
	s := closingScriptOf(newEngineBench(t), "completion_failed")
	open := s.commandAtItsMachine()
	s.yields()
	request := s.completion(itemsOf("Script with cell ID 1 failed\nWall time 2.0 seconds\nOutput:\n", "Script error:\nError: broken"))
	request.IsError = true
	entry := s.told(request)
	unknown := scriptCallUnknownBy[runtimecontrol.ScriptCauseEnded]
	want := []string{"Script with cell ID 1 failed\nWall time 2.0 seconds\nOutput:\n", "Script error:\nError: broken",
		scriptCallsHeading + "\n1. exec_command " + s.commandInput() + ": failed\n" + unknown}
	if got := partsOf(t, entry); !reflect.DeepEqual(got, want) {
		t.Fatalf("the stored end reads %q; want %q", got, want)
	}
	if got, want := s.after(open), (scriptCallAfter{Call: "cancelled allow", Result: `{"is_error":true,"output":"` + unknown + `"}`,
		Events: []string{"agent.tool_result error " + unknown}, Cancels: 1}); !reflect.DeepEqual(got, want) {
		t.Fatalf("the open call of the script ended as %+v; want %+v", got, want)
	}
}

func markerOf(removed uint64) string {
	tokens := removed / 4
	if removed%4 > 0 {
		tokens++
	}
	return "…" + strconv.FormatUint(tokens, 10) + " tokens truncated…"
}

func (s *closingScript) cutBy(removed uint64) (*agentcontrollerv1.SettleScriptCompletionRequest, func(*agentcontrollerv1.ScriptOutputCut)) {
	warning := "Warning: truncated output (original token count: 9)\n"
	request := s.completion(itemsOf(cellCompletedStatus, warning+"head"+markerOf(removed)+"tail"))
	return request, func(cut *agentcontrollerv1.ScriptOutputCut) {
		if cut.Item == 0 {
			cut.Item = 1
		}
		cut.WarningBytes = uint64(len(warning))
		cut.MarkerOffset = uint64(len(warning) + len("head"))
	}
}

var keptAroundTheMarker = regexp.MustCompile(`(h+)(…[0-9]+ tokens truncated…)(t+)`)

func TestTheBytesThatAScriptsOutputLostAreCountedPastTwoGigabytesByBothWritesThatStoreIt(t *testing.T) {
	t.Parallel()
	bench := newEngineBench(t)
	const warning = "Warning: truncated output (original token count: 9)\n"
	head, tail := strings.Repeat("h", 260_000), strings.Repeat("t", 260_000)
	last := strings.Repeat("e", 200)
	entries := make([]*agentcontrollerv1.ScriptDriveSyncEntry, 60)
	for i := range entries {
		entries[i] = &agentcontrollerv1.ScriptDriveSyncEntry{ComputerId: "computer_1", EntryJson: `{"path":"/drives/work/` + last + strconv.Itoa(i) + `","change":"write","reason":"conflict"}`}
	}
	for name, removed := range map[string]uint64{
		"100_bytes": 100, "just_below": math.MaxInt32, "just_above": math.MaxInt32 + 1, "far_above": 1 << 40, "the_largest": math.MaxInt64,
	} {
		output := itemsOf(cellCompletedStatus, warning+head+markerOf(removed)+tail)
		cut := func() *agentcontrollerv1.ScriptOutputCut {
			return &agentcontrollerv1.ScriptOutputCut{Item: 1, MarkerOffset: uint64(len(warning) + len(head)), RemovedBytes: removed, WarningBytes: uint64(len(warning))}
		}
		fits := func(write string, texts []string) {
			t.Helper()
			whole := strings.Join(texts, "")
			marked := keptAroundTheMarker.FindStringSubmatch(whole)
			if len(whole) > runtimecontrol.RuntimeToolOutputJSONMaxBytes || marked == nil || strings.Count(whole, "tokens truncated") != 1 || strings.Count(whole, "Warning:") != 1 {
				t.Fatalf("%s, %s: the stored text is %d bytes with %d markers; want at most %d and one", name, write, len(whole), strings.Count(whole, "tokens truncated"), runtimecontrol.RuntimeToolOutputJSONMaxBytes)
			}
			more := uint64(len(head) - len(marked[1]) + len(tail) - len(marked[3]))
			if want := markerOf(min(removed+more, math.MaxInt64)); more == 0 || marked[2] != want {
				t.Fatalf("%s, %s: this write cut %d bytes more and marks %q; want %q", name, write, more, marked[2], want)
			}
		}
		watched := closingScriptOf(bench, "cut_watched_"+name)
		watched.yields()
		request := watched.completion(output)
		request.ScriptOutputCut = cut()
		request.ScriptDriveSync = &agentcontrollerv1.ScriptDriveSync{Rejected: entries}
		fits("the end the Runtime watched", partsOf(t, watched.told(request)))

		waited := closingScriptOf(bench, "cut_waited_"+name)
		waited.reportsItsProcess()
		settled, err := waited.store.SettleToolResult(waited.caller, &agentcontrollerv1.SettleToolResultRequest{Scope: waited.scope,
			Settlement:      &agentcontrollerv1.RuntimeToolSettlement{ToolUseEventId: waited.execute, OutputJson: &output},
			ScriptState:     &agentcontrollerv1.ScriptResultState{ScriptExecutionId: waited.execution, State: &agentcontrollerv1.ScriptResultState_Ended{Ended: &agentcontrollerv1.ScriptEnded{}}},
			ScriptDriveSync: &agentcontrollerv1.ScriptDriveSync{Rejected: entries}, ScriptOutputCut: cut()})
		if err != nil || settled.GetCommitted() == nil {
			t.Fatalf("%s: the result of the execute answered %v, %v; want it settled", name, settled, err)
		}
		var stored struct {
			Output []struct{ Text string }
		}
		_, part := waited.storedResult(waited.execute)
		if err := json.Unmarshal([]byte(part), &stored); err != nil {
			t.Fatalf("%s: the stored result: %v", name, err)
		}
		texts := make([]string, len(stored.Output))
		for i, item := range stored.Output {
			texts[i] = item.Text
		}
		fits("the result of its execute", texts)
	}
}
