package runtimeapistore

import (
	"context"
	"database/sql"
	"reflect"
	"strings"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/internalgrpc/auth"
	"github.com/tetral-ai/tetral/internal/roletoken"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/runtimefixture"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/sessionfixture"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

type inboxSelectionKey struct{}

type inboxSelections struct {
	mu   sync.Mutex
	rows []int64
}

func (s *inboxSelections) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	return context.WithValue(ctx, inboxSelectionKey{}, strings.Contains(data.SQL, "FROM session_runtime_inbox i"))
}

func (s *inboxSelections) TraceQueryEnd(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryEndData) {
	if selects, _ := ctx.Value(inboxSelectionKey{}).(bool); selects {
		s.mu.Lock()
		s.rows = append(s.rows, data.CommandTag.RowsAffected())
		s.mu.Unlock()
	}
}

func (s *inboxSelections) taken() []int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	rows := s.rows
	s.rows = nil
	return rows
}

func messageOf(text string) string {
	return `[{"type":"user.message","content":[{"type":"text","text":"` + text + `"}]}]`
}

func TestALoadSelectsTheInputsStillOpenForItsThreadAndNoBodyOfACommittedMessage(t *testing.T) {
	const sessionID, mainThread, childThread, runtimeID = "sesn_load_inputs", "sthr_load_inputs_main", "sthr_load_inputs_child", "runtime-1"
	ctx := context.Background()
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	selections := &inboxSelections{}
	client := dbconnect.NewClientForTesting(storagetest.OpenRuntimeRoleDBWithTracer(t, runtime, selections))
	ctx, _ = runtimefixture.RegisterController(ctx, t, client)
	sessionfixture.SeedRuntimeAPISession(t, admin, "default", sessionID, mainThread)
	sessionfixture.SeedRuntimeAPIChildThread(t, admin, "default", sessionID, mainThread, childThread)

	padding := strings.Repeat("words ", 400)
	bodies := map[string]string{}
	seed := func(input, kind, status string, body sql.NullString) {
		t.Helper()
		var binding, target sql.NullString
		var generation sql.NullInt64
		if status == "delivering" || status == "accepted" {
			binding, target, generation = sql.NullString{String: "bind_load_inputs", Valid: true}, sql.NullString{String: runtimeID, Valid: true}, sql.NullInt64{Int64: 1, Valid: true}
		}
		if _, err := admin.ExecContext(ctx,
			`INSERT INTO session_runtime_inbox (workspace_id, session_id, session_thread_id, runtime_input_id, input_kind, content_json, status,
			        binding_id, binding_generation, target_runtime_id, created_at, updated_at)
			 VALUES ('default', $1, $2, $3, $4, $5, $6, $7, $8, $9, now(), now())`,
			sessionID, mainThread, input, kind, body, status, binding, generation, target); err != nil {
			t.Fatalf("seed the input %s: %v", input, err)
		}
		if body.Valid {
			bodies[input] = body.String
		}
	}
	for _, row := range []struct{ input, status string }{
		{"rin_committed", "committed"}, {"rin_cancelled", "cancelled"}, {"rin_queued", "queued"}, {"rin_delivering", "delivering"}, {"rin_accepted", "accepted"},
	} {
		seed(row.input, "messages", row.status, sql.NullString{String: messageOf(row.input + " " + padding), Valid: true})
	}
	for _, change := range []string{"replaced", "added"} {
		input := "rin_machine_" + change
		seed(input, "machine_message", "committed", sql.NullString{})
		payload := `{"change":"` + change + `"}`
		if _, err := admin.ExecContext(ctx,
			`INSERT INTO session_machine_messages (workspace_id, session_id, runtime_input_id, computer_id, change, payload_json, created_at)
			 VALUES ('default', $1, $2, $3, $4, $5, now())`, sessionID, input, "comp_"+sessionID, change, payload); err != nil {
			t.Fatalf("seed the machine message %s: %v", input, err)
		}
		bodies[input] = payload
	}

	type selected struct {
		Inputs []string
		Bodies map[string]string
		Rows   []int64
	}
	selectFor := func(thread string) selected {
		t.Helper()
		got := selected{Bodies: map[string]string{}}
		scope := &agentcontrollerv1.RuntimeScope{WorkspaceId: "default", SessionId: sessionID, SessionThreadId: thread}
		selections.taken()
		if err := client.WithWorkspaceTx(ctx, "default", "test.load_thread_inputs", func(tx *dbconnect.Tx) error {
			inputs, contents, err := loadThreadInputsTx(ctx, tx, scope)
			for _, input := range inputs {
				got.Inputs = append(got.Inputs, input.GetRuntimeInputId()+" "+input.GetStatus())
			}
			for _, content := range contents {
				got.Bodies[content.RuntimeInputID] = content.ContentJSON
			}
			return err
		}); err != nil {
			t.Fatalf("select the inputs of %s: %v", thread, err)
		}
		got.Rows = selections.taken()
		return got
	}
	open := []string{"rin_queued", "rin_delivering", "rin_accepted"}
	wantMain := selected{Inputs: []string{"rin_queued queued", "rin_delivering delivering", "rin_accepted accepted"}, Bodies: map[string]string{}, Rows: []int64{3}}
	for _, input := range open {
		wantMain.Bodies[input] = bodies[input]
	}
	if got := selectFor(mainThread); !reflect.DeepEqual(got, wantMain) {
		t.Fatalf("for the main thread the database returned %d rows and the load holds %q with the bodies of %d inputs; want %v rows and %q: no committed or cancelled message is read", got.Rows, got.Inputs, len(got.Bodies), wantMain.Rows, wantMain.Inputs)
	}
	wantChild := selected{Inputs: []string{"rin_machine_replaced committed"}, Bodies: map[string]string{"rin_machine_replaced": bodies["rin_machine_replaced"]}, Rows: []int64{1}}
	if got := selectFor(childThread); !reflect.DeepEqual(got, wantChild) {
		t.Fatalf("for the sub-agent thread the database returned %v rows and the load holds %q with the bodies %q; want %+v: the replaced computer it was not yet told of, and no input of another thread", got.Rows, got.Inputs, got.Bodies, wantChild)
	}

	process := runtimefixture.AcceptingProcess(ctx, t, client, runtimecontrol.ProcessIdentity{RuntimeID: runtimeID, ID: "process-1"}, 1)
	binding := runtimefixture.Bind(ctx, t, client, "default", sessionID)
	store := NewPostgreSQLStore(client)
	store.ProcessPolicy = runtimecontrol.DefaultProcessPolicy()
	store.RuntimeBindingTokenHMACKey = []byte("0123456789abcdef0123456789abcdef")
	caller := auth.ContextWithIdentity(ctx, auth.Identity{Role: roletoken.RoleRuntime, RuntimeID: runtimeID})
	scope := &agentcontrollerv1.RuntimeScope{
		WorkspaceId: "default", SessionId: sessionID, SessionThreadId: mainThread,
		Binding: &agentcontrollerv1.RuntimeBindingRef{BindingId: binding.BindingID, BindingGeneration: binding.BindingGeneration, TargetRuntimeId: runtimeID, RuntimeProcessId: process.ID},
	}
	whole := loadAnswerLimitBytes
	t.Cleanup(func() { loadAnswerLimitBytes = whole })
	selections.taken()
	fits, err := store.LoadContext(caller, &agentcontrollerv1.LoadContextRequest{Scope: scope})
	if err != nil {
		t.Fatalf("LoadContext: %v", err)
	}
	loadAnswerLimitBytes = len(fits.GetRuntimeConfigJson()) + len(fits.GetMachineTableJson()) + len(fits.GetRuntimeBindingToken()) + 2*len(bodies["rin_queued"])
	selections.taken()
	paged, err := store.LoadContext(caller, &agentcontrollerv1.LoadContextRequest{Scope: scope})
	if err != nil {
		t.Fatalf("LoadContext under a smaller answer: %v", err)
	}
	rows := selections.taken()
	read := map[string]string{}
	var listed []string
	for _, input := range paged.GetInputs() {
		listed = append(listed, input.GetRuntimeInputId())
		if input.ContentJson != nil {
			read[input.GetRuntimeInputId()] = input.GetContentJson()
		}
	}
	inTheLoad := len(read)
	pages := 0
	for continuation := paged.GetContinuation(); continuation != ""; pages++ {
		if pages > len(open) {
			t.Fatalf("the load's contents are not whole after %d pages", pages)
		}
		answer, err := store.ReadInputContent(caller, &agentcontrollerv1.ReadInputContentRequest{Scope: scope, Continuation: continuation})
		if err != nil {
			t.Fatalf("ReadInputContent: %v", err)
		}
		for _, content := range answer.GetPage().GetContents() {
			read[content.GetRuntimeInputId()] += content.GetContentJson()
		}
		continuation = answer.GetPage().GetContinuation()
	}
	if !reflect.DeepEqual(listed, open) || !reflect.DeepEqual(read, wantMain.Bodies) || !reflect.DeepEqual(rows, []int64{3}) || inTheLoad == len(open) || pages == 0 {
		t.Fatalf("an answer too small for every body listed %q from %v rows, carried %d bodies itself and %d inputs whole after %d pages; want %q from 3 rows, some bodies left to later pages, and each open input whole and no other", listed, rows, inTheLoad, len(read), pages, open)
	}
}
