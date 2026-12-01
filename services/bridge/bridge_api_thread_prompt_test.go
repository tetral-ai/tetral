package agentruntimebridge

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/queue"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/sessionfixture"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"

	"google.golang.org/grpc/status"
)

type promptRow struct {
	version                          int64
	segments, definitions, announced string
}

func readPromptRow(t *testing.T, admin *sql.DB, sessionID, threadID string) promptRow {
	t.Helper()
	var row promptRow
	if err := admin.QueryRowContext(context.Background(),
		`SELECT prompt_version, system_segments_json, tool_definitions_json, announced_state_json FROM session_thread_prompts
		  WHERE workspace_id='default' AND session_id=$1 AND session_thread_id=$2`, sessionID, threadID,
	).Scan(&row.version, &row.segments, &row.definitions, &row.announced); err != nil {
		t.Fatalf("read the thread's prompt: %v", err)
	}
	return row
}

func noticeMessages(t *testing.T, admin *sql.DB, sessionID, threadID string) []string {
	t.Helper()
	rows, err := admin.QueryContext(context.Background(),
		`SELECT m.sequence, COALESCE(m.notice_key, ''), (SELECT count(*) FROM session_events e WHERE e.workspace_id=m.workspace_id AND e.session_id=m.session_id
		        AND e.session_thread_id=m.session_thread_id AND e.type='runtime_notification')
		   FROM session_messages m WHERE m.workspace_id='default' AND m.session_id=$1 AND m.session_thread_id=$2 AND m.kind='runtime_notification'
		  ORDER BY m.sequence`, sessionID, threadID)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	var out []string
	for rows.Next() {
		var sequence, events int64
		var key string
		if err := rows.Scan(&sequence, &key, &events); err != nil {
			t.Fatal(err)
		}
		out = append(out, fmt.Sprintf("%d %s events=%d", sequence, key, events))
	}
	return out
}

func acceptedMachineMessage(t *testing.T, runtime *sql.DB, mainThreadID string, scope *bridgev1.RuntimeScope, name string) string {
	t.Helper()
	ctx := context.Background()
	client := dbconnect.NewClientForTesting(runtime)
	inputID := queue.RuntimeInputKindMachineMessage + ":" + name
	now := time.Now().UTC()
	if err := client.WithWorkspaceTx(ctx, "default", "test.append_machine_message", func(tx *dbconnect.Tx) error {
		return runtimecontrol.AppendNonStartingInputTx(ctx, tx, "default", scope.GetSessionId(), mainThreadID, inputID, queue.RuntimeInputKindMachineMessage, now)
	}); err != nil {
		t.Fatalf("append the machine message: %v", err)
	}
	queueStore := queue.NewPostgreSQLStore(client)
	job := mustLeaseBridgeQueueJob(t, queueStore, "machine-message-delivery")
	binding := runtimecontrol.Binding{BindingID: scope.GetBinding().GetBindingId(), BindingGeneration: scope.GetBinding().GetBindingGeneration(), RuntimeID: scope.GetBinding().GetTargetRuntimeId()}
	if err := client.WithWorkspaceTx(ctx, "default", "test.accept_machine_message", func(tx *dbconnect.Tx) error {
		claimed, err := runtimecontrol.ClaimInputDeliveryTx(ctx, tx, runtimecontrol.InputDeliveryClaim{
			WorkspaceID: "default", SessionID: scope.GetSessionId(), SessionThreadID: mainThreadID,
			RuntimeInputID: inputID, InputKind: queue.RuntimeInputKindMachineMessage, EventIDsJSON: "[]",
		}, binding, now)
		if err != nil || !claimed {
			return fmt.Errorf("the machine message's delivery was not claimed: %v", err)
		}
		accepted, err := runtimecontrol.AcceptDeliveredInputTx(ctx, tx, "default", scope.GetSessionId(), inputID, binding, now)
		if err == nil && !accepted {
			return fmt.Errorf("the machine message was not accepted")
		}
		return err
	}); err != nil {
		t.Fatalf("accept the machine message: %v", err)
	}
	if acked, err := queueStore.Ack(ctx, queue.AckRequest{WorkspaceID: job.WorkspaceID, JobID: job.ID, LeaseToken: job.LeaseToken, Now: now}); err != nil || !acked {
		t.Fatalf("acknowledge the machine message's job = %t, %v", acked, err)
	}
	return inputID
}

func TestAThreadKeepsOnePromptAndEachNoticeIsAppendedOnceFromTheStateItWasComputedFrom(t *testing.T) {
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	const (
		sessionID = "sesn_thread_prompt"
		threadID  = "thrd_thread_prompt"
		bindingID = "bind_thread_prompt"
		runtimeID = "runtime_thread_prompt"
	)
	sessionfixture.SeedBridgeAPISession(t, admin, "default", sessionID, threadID)
	seedBridgeAPIRuntimeBinding(t, admin, "default", sessionID, bindingID, 1, runtimeID)
	store := NewPostgreSQLBridgeAPIStore(dbconnect.NewClientForTesting(runtime))
	server := NewBridgeAPIServer(store)
	ctx := context.Background()
	scope := sessionfixture.BridgeAPIScope(sessionID, threadID, bindingID, 1, runtimeID)
	stale := sessionfixture.BridgeAPIScope(sessionID, threadID, bindingID, 2, runtimeID)
	version := func(v int64) *int64 { return &v }

	store1 := &bridgev1.StoreThreadPromptRequest{Scope: scope, SystemSegmentsJson: `["first"]`, ToolDefinitionsJson: `[{"name":"a"}]`, AnnouncedStateJson: `{"generation":1}`}
	if stored, err := server.StoreThreadPrompt(ctx, store1); err != nil || stored.GetStored().GetPromptVersion() != 1 {
		t.Fatalf("the first build's store = %v, %v; want stored at version 1", stored, err)
	}
	if exists, err := server.StoreThreadPrompt(ctx, &bridgev1.StoreThreadPromptRequest{Scope: scope, SystemSegmentsJson: `["again"]`, ToolDefinitionsJson: `[]`, AnnouncedStateJson: `{}`}); err != nil || exists.GetExists() == nil {
		t.Fatalf("a second first build = %v, %v; want exists", exists, err)
	}
	if got := readPromptRow(t, admin, sessionID, threadID); got != (promptRow{1, `["first"]`, `[{"name":"a"}]`, `{"generation":1}`}) {
		t.Fatalf("after exists the row is %+v; want the first build unchanged", got)
	}
	replaced := &bridgev1.StoreThreadPromptRequest{Scope: scope, SystemSegmentsJson: `["second"]`, ToolDefinitionsJson: `[{"name":"b"}]`, AnnouncedStateJson: `{"generation":2}`, ExpectedPromptVersion: version(1)}
	if stored, err := server.StoreThreadPrompt(ctx, replaced); err != nil || stored.GetStored().GetPromptVersion() != 2 {
		t.Fatalf("the store at the row's version = %v, %v; want stored at version 2", stored, err)
	}
	if got := readPromptRow(t, admin, sessionID, threadID); got != (promptRow{2, `["second"]`, `[{"name":"b"}]`, `{"generation":2}`}) {
		t.Fatalf("after the replacement the row is %+v; want it replaced whole at version 2", got)
	}
	if conflict, err := server.StoreThreadPrompt(ctx, &bridgev1.StoreThreadPromptRequest{Scope: scope, SystemSegmentsJson: `["third"]`, ToolDefinitionsJson: `[]`, AnnouncedStateJson: `{}`, ExpectedPromptVersion: version(5)}); err != nil || conflict.GetConflict() == nil {
		t.Fatalf("a store at another version = %v, %v; want conflict", conflict, err)
	}
	if got := readPromptRow(t, admin, sessionID, threadID); got.version != 2 || got.segments != `["second"]` {
		t.Fatalf("after the conflict the row is %+v; want it unchanged", got)
	}

	incomplete := func(scope *bridgev1.RuntimeScope) string {
		t.Helper()
		stored, storeErr := server.StoreThreadPrompt(ctx, &bridgev1.StoreThreadPromptRequest{Scope: scope, SystemSegmentsJson: `["third"]`, AnnouncedStateJson: `{}`, ExpectedPromptVersion: version(2)})
		appended, appendErr := server.AppendRuntimeNotification(ctx, &bridgev1.AppendRuntimeNotificationRequest{Scope: scope, NoticeKey: "notice:incomplete", Text: "text", ExpectedPromptVersion: 2})
		return fmt.Sprintf("store stale=%t %v; append stale=%t %v", stored.GetStale() != nil, status.Code(storeErr), appended.GetStale() != nil, status.Code(appendErr))
	}
	if got, want := incomplete(scope)+" | "+incomplete(stale), "store stale=false InvalidArgument; append stale=false InvalidArgument | store stale=true OK; append stale=true OK"; got != want {
		t.Fatalf("an incomplete prompt and notice under the current and a stale binding = %s; want %s", got, want)
	}
	if got := readPromptRow(t, admin, sessionID, threadID); got.version != 2 || got.segments != `["second"]` {
		t.Fatalf("after the incomplete writes the row is %+v; want it unchanged", got)
	}

	appendNotice := func(scope *bridgev1.RuntimeScope, key, text, announced string, expected int64) *bridgev1.AppendRuntimeNotificationResponse {
		t.Helper()
		response, err := server.AppendRuntimeNotification(ctx, &bridgev1.AppendRuntimeNotificationRequest{Scope: scope, NoticeKey: key, Text: text, AnnouncedStateJson: announced, ExpectedPromptVersion: expected})
		if err != nil {
			t.Fatalf("the append of %s: %v", key, err)
		}
		return response
	}
	if conflict := appendNotice(scope, "notice:2:tools", "The tools changed.", `{"tools":2}`, 7); conflict.GetConflict() == nil {
		t.Fatalf("an append at another version = %v; want conflict", conflict)
	}
	if got := noticeMessages(t, admin, sessionID, threadID); len(got) != 0 {
		t.Fatalf("the conflict wrote the notices %v", got)
	}
	committed := appendNotice(scope, "notice:2:tools", "The tools changed.", `{"tools":2}`, 2)
	sequence := committed.GetCommitted().GetMessageSequence()
	if sequence <= 0 {
		t.Fatalf("the append at the row's version = %v; want committed with its sequence", committed)
	}
	if got := readPromptRow(t, admin, sessionID, threadID); got.version != 3 || got.announced != `{"tools":2}` || got.segments != `["second"]` {
		t.Fatalf("after the notice the row is %+v; want the announced state stored and version 3", got)
	}
	if duplicate := appendNotice(scope, "notice:2:tools", "The tools changed.", `{"tools":2}`, 3); duplicate.GetDuplicate().GetMessageSequence() != sequence {
		t.Fatalf("the same key again = %v; want duplicate with sequence %d", duplicate, sequence)
	}
	if staleAnswer := appendNotice(stale, "notice:2:tools", "The tools changed.", `{"tools":2}`, 3); staleAnswer.GetStale() == nil {
		t.Fatalf("an append from a stale binding under a key the history holds = %v; want stale", staleAnswer)
	}

	var wait sync.WaitGroup
	answers := make([]*bridgev1.AppendRuntimeNotificationResponse, 2)
	for index := range answers {
		wait.Add(1)
		go func() {
			defer wait.Done()
			answers[index], _ = server.AppendRuntimeNotification(ctx, &bridgev1.AppendRuntimeNotificationRequest{Scope: scope, NoticeKey: "notice:3:drives", Text: "The drives changed.", AnnouncedStateJson: `{"drives":3}`, ExpectedPromptVersion: 3})
		}()
	}
	wait.Wait()
	if (answers[0].GetCommitted() == nil) == (answers[1].GetCommitted() == nil) {
		t.Fatalf("two concurrent appends of one new key = %v and %v; want one committed and one duplicate", answers[0], answers[1])
	}
	if got := noticeMessages(t, admin, sessionID, threadID); len(got) != 2 {
		t.Fatalf("the thread's notices are %v; want one for each key", got)
	}

	inputID := acceptedMachineMessage(t, runtime, threadID, scope, "mmsg_thread_prompt")
	empty := appendNotice(scope, "input:"+inputID, "", `{"machines":1}`, 4)
	if empty.GetCommitted() == nil || empty.GetCommitted().GetMessageSequence() != 0 {
		t.Fatalf("the empty append for an accepted row = %v; want committed with sequence 0", empty)
	}
	var rowStatus string
	if err := admin.QueryRowContext(ctx, `SELECT status FROM session_runtime_inbox WHERE workspace_id='default' AND runtime_input_id=$1 AND committed_at IS NOT NULL`, inputID).Scan(&rowStatus); err != nil || rowStatus != "committed" {
		t.Fatalf("the machine message row after the empty append = %q, %v; want committed with its time", rowStatus, err)
	}
	before := readPromptRow(t, admin, sessionID, threadID)
	if repeat := appendNotice(scope, "input:"+inputID, "", `{"machines":1}`, 4); repeat.GetDuplicate() == nil || repeat.GetDuplicate().GetMessageSequence() != 0 {
		t.Fatalf("the repeated empty append = %v; want duplicate with sequence 0", repeat)
	}
	if after := readPromptRow(t, admin, sessionID, threadID); after != before || len(noticeMessages(t, admin, sessionID, threadID)) != 2 {
		t.Fatalf("the repeated empty append wrote the row %+v from %+v", after, before)
	}
}

func inboxRow(t *testing.T, admin *sql.DB, inputID string) string {
	t.Helper()
	var row string
	if err := admin.QueryRowContext(context.Background(),
		`SELECT i.status || ' ' || i.session_thread_id || ' bound=' || (i.binding_id IS NOT NULL)::text
		        || ' committed_at=' || COALESCE(to_char(i.committed_at AT TIME ZONE 'UTC', 'HH24:MI:SS.US'), '-')
		        || ' jobs=' || (SELECT COALESCE(string_agg(j.status, ',' ORDER BY j.created_at, j.id), '') FROM queue_jobs j
		              WHERE j.workspace_id = i.workspace_id AND j.dedupe_key = 'runtime_input:' || i.workspace_id || ':' || i.session_id || ':' || i.runtime_input_id)
		   FROM session_runtime_inbox i WHERE i.workspace_id='default' AND i.runtime_input_id=$1`, inputID,
	).Scan(&row); err != nil {
		t.Fatalf("read the mailbox row %s: %v", inputID, err)
	}
	return row
}

func TestAMachineMessageIsCommittedOnlyByTheMainThreadsNoticeAndNoHandBackMovesItAfterwards(t *testing.T) {
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	const (
		sessionID = "sesn_notice_commit"
		mainID    = "thrd_notice_commit_main"
		childID   = "thrd_notice_commit_child"
		bindingID = "bind_notice_commit"
		runtimeID = "runtime_notice_commit"
	)
	sessionfixture.SeedBridgeAPISession(t, admin, "default", sessionID, mainID)
	sessionfixture.SeedBridgeAPIChildThread(t, admin, "default", sessionID, mainID, childID)
	seedBridgeAPIRuntimeBinding(t, admin, "default", sessionID, bindingID, 1, runtimeID)
	server := NewBridgeAPIServer(NewPostgreSQLBridgeAPIStore(dbconnect.NewClientForTesting(runtime)))
	ctx := context.Background()
	mainScope := sessionfixture.BridgeAPIScope(sessionID, mainID, bindingID, 1, runtimeID)
	childScope := sessionfixture.BridgeAPIScope(sessionID, childID, bindingID, 1, runtimeID)
	for _, scope := range []*bridgev1.RuntimeScope{mainScope, childScope} {
		if stored, err := server.StoreThreadPrompt(ctx, &bridgev1.StoreThreadPromptRequest{Scope: scope, SystemSegmentsJson: `[]`, ToolDefinitionsJson: `[]`, AnnouncedStateJson: `{}`}); err != nil || stored.GetStored() == nil {
			t.Fatalf("store the prompt of %s = %v, %v", scope.GetSessionThreadId(), stored, err)
		}
	}
	committedID := acceptedMachineMessage(t, runtime, mainID, mainScope, "mmsg_notice_committed")
	keptID := acceptedMachineMessage(t, runtime, mainID, mainScope, "mmsg_notice_kept")
	accepted := inboxRow(t, admin, committedID)

	appendNotice := func(scope *bridgev1.RuntimeScope, inputID string) *bridgev1.AppendRuntimeNotificationResponse {
		t.Helper()
		response, err := server.AppendRuntimeNotification(ctx, &bridgev1.AppendRuntimeNotificationRequest{
			Scope: scope, NoticeKey: "input:" + inputID, Text: "A machine was replaced.", AnnouncedStateJson: `{"machines":1}`, ExpectedPromptVersion: 1,
		})
		if err != nil || response.GetCommitted().GetMessageSequence() <= 0 {
			t.Fatalf("the append of %s by %s = %v, %v; want committed with a sequence", inputID, scope.GetSessionThreadId(), response, err)
		}
		return response
	}
	appendNotice(childScope, committedID)
	if got := inboxRow(t, admin, committedID); got != accepted {
		t.Fatalf("after the sub-agent's append the row is %s; want it unchanged from %s", got, accepted)
	}
	if got := noticeMessages(t, admin, sessionID, childID); len(got) != 1 {
		t.Fatalf("the sub-agent's notices are %v; want its own entry", got)
	}
	sequence := appendNotice(mainScope, committedID).GetCommitted().GetMessageSequence()
	var sameTransaction bool
	if err := admin.QueryRowContext(ctx,
		`SELECT i.status = 'committed' AND i.committed_at = m.created_at AND i.committed_at = p.updated_at
		   FROM session_runtime_inbox i, session_messages m, session_thread_prompts p
		  WHERE i.workspace_id='default' AND i.runtime_input_id=$1
		    AND m.workspace_id='default' AND m.session_id=$2 AND m.session_thread_id=$3 AND m.sequence=$4
		    AND p.workspace_id='default' AND p.session_id=$2 AND p.session_thread_id=$3`,
		committedID, sessionID, mainID, sequence,
	).Scan(&sameTransaction); err != nil || !sameTransaction {
		t.Fatalf("after the main thread's append the row is %s; want committed with committed_at of the append's transaction (%v)", inboxRow(t, admin, committedID), err)
	}
	committed := inboxRow(t, admin, committedID)

	client := dbconnect.NewClientForTesting(runtime)
	binding := runtimecontrol.Binding{BindingID: bindingID, BindingGeneration: 1, RuntimeID: runtimeID}
	if err := client.WithWorkspaceTx(ctx, "default", "test.runtime_loss_hand_back", func(tx *dbconnect.Tx) error {
		_, err := runtimecontrol.HandBackRuntimeInputsTx(ctx, tx, "default", sessionID, binding, time.Now().UTC())
		return err
	}); err != nil {
		t.Fatalf("Job Runner's hand-back: %v", err)
	}
	if got := inboxRow(t, admin, committedID); got != committed {
		t.Fatalf("after Job Runner's hand-back the committed row is %s; want it unchanged from %s", got, committed)
	}
	if got := inboxRow(t, admin, keptID); !strings.HasPrefix(got, "queued "+mainID+" bound=false") {
		t.Fatalf("after Job Runner's hand-back the accepted row is %s; want it queued with no binding", got)
	}
}

func TestALeavingThreadHandsBackOnlyItsOwnAcceptedRows(t *testing.T) {
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	const (
		sessionID = "sesn_thread_hand_back"
		mainID    = "thrd_thread_hand_back_main"
		childID   = "thrd_thread_hand_back_child"
		bindingID = "bind_thread_hand_back"
		runtimeID = "runtime_thread_hand_back"
	)
	sessionfixture.SeedBridgeAPISession(t, admin, "default", sessionID, mainID)
	sessionfixture.SeedBridgeAPIChildThread(t, admin, "default", sessionID, mainID, childID)
	seedBridgeAPIRuntimeBinding(t, admin, "default", sessionID, bindingID, 1, runtimeID)
	server := NewBridgeAPIServer(NewPostgreSQLBridgeAPIStore(dbconnect.NewClientForTesting(runtime)))
	ctx := context.Background()
	mainScope := sessionfixture.BridgeAPIScope(sessionID, mainID, bindingID, 1, runtimeID)
	childScope := sessionfixture.BridgeAPIScope(sessionID, childID, bindingID, 1, runtimeID)
	staleScope := sessionfixture.BridgeAPIScope(sessionID, mainID, bindingID, 2, runtimeID)
	if stored, err := server.StoreThreadPrompt(ctx, &bridgev1.StoreThreadPromptRequest{Scope: mainScope, SystemSegmentsJson: `[]`, ToolDefinitionsJson: `[]`, AnnouncedStateJson: `{}`}); err != nil || stored.GetStored() == nil {
		t.Fatalf("store the main thread's prompt = %v, %v", stored, err)
	}
	handedID := acceptedMachineMessage(t, runtime, mainID, mainScope, "mmsg_hand_back_handed")
	committedID := acceptedMachineMessage(t, runtime, mainID, mainScope, "mmsg_hand_back_committed")
	if committed, err := server.AppendRuntimeNotification(ctx, &bridgev1.AppendRuntimeNotificationRequest{
		Scope: mainScope, NoticeKey: "input:" + committedID, AnnouncedStateJson: `{}`, ExpectedPromptVersion: 1,
	}); err != nil || committed.GetCommitted() == nil {
		t.Fatalf("commit the second machine message = %v, %v", committed, err)
	}
	otherBindingID := acceptedMachineMessage(t, runtime, mainID, staleScope, "mmsg_hand_back_other_binding")
	const messagesID = "rin_hand_back_messages"
	seedBridgeAPIEvent(t, admin, "default", sessionID, mainID, "evt_hand_back_messages", 1, "user.message", `{"type":"user.message","content":[{"type":"text","text":"hello"}]}`)
	sessionfixture.SeedBridgeAPIRuntimeInbox(t, admin, "default", sessionID, mainID, messagesID, "messages", `["evt_hand_back_messages"]`, "accepted", bindingID, runtimeID, 1, 1)
	before := map[string]string{handedID: inboxRow(t, admin, handedID), committedID: inboxRow(t, admin, committedID)}
	untouched := map[string]string{otherBindingID: inboxRow(t, admin, otherBindingID), messagesID: inboxRow(t, admin, messagesID)}

	handBack := func(scope *bridgev1.RuntimeScope) *bridgev1.HandBackThreadInputsResponse {
		t.Helper()
		response, err := server.HandBackThreadInputs(ctx, &bridgev1.HandBackThreadInputsRequest{Scope: scope, RuntimeInputIds: []string{handedID, committedID, otherBindingID, messagesID}})
		if err != nil {
			t.Fatalf("the hand-back of %s: %v", scope.GetSessionThreadId(), err)
		}
		return response
	}
	if stale := handBack(staleScope); stale.GetStale() == nil {
		t.Fatalf("the hand-back under a stale binding = %v; want stale", stale)
	}
	if child := handBack(childScope); len(child.GetHandedBack().GetRuntimeInputIds()) != 0 {
		t.Fatalf("the sub-agent's hand-back of the main thread's rows = %v; want none handed back", child)
	}
	for inputID, row := range before {
		if got := inboxRow(t, admin, inputID); got != row {
			t.Fatalf("after the stale and the sub-agent's hand-backs %s is %s; want it unchanged from %s", inputID, got, row)
		}
	}
	if main := handBack(mainScope); fmt.Sprint(main.GetHandedBack().GetRuntimeInputIds()) != fmt.Sprint([]string{handedID}) {
		t.Fatalf("the main thread's hand-back = %v; want only its accepted row", main)
	}
	if got := inboxRow(t, admin, handedID); got != "queued "+mainID+" bound=false committed_at=- jobs=acknowledged,pending" {
		t.Fatalf("the handed-back row is %s; want it queued with no binding and one new job under its identity", got)
	}
	if got := inboxRow(t, admin, committedID); got != before[committedID] {
		t.Fatalf("the committed row after the hand-back is %s; want it unchanged from %s", got, before[committedID])
	}
	for inputID, row := range untouched {
		if got := inboxRow(t, admin, inputID); got != row {
			t.Fatalf("after the main thread's hand-back %s is %s; want it unchanged from %s", inputID, got, row)
		}
	}
	if again := handBack(mainScope); len(again.GetHandedBack().GetRuntimeInputIds()) != 0 || inboxRow(t, admin, handedID) != "queued "+mainID+" bound=false committed_at=- jobs=acknowledged,pending" {
		t.Fatalf("the repeated hand-back = %v with the row %s; want nothing handed back and no second job", again, inboxRow(t, admin, handedID))
	}
}
