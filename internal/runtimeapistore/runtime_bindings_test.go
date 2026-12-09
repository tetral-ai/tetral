package runtimeapistore_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"reflect"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/tetral-ai/tetral/internal/blob/blobtest"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/drive"
	"github.com/tetral-ai/tetral/internal/internalgrpc/auth"
	"github.com/tetral-ai/tetral/internal/roletoken"
	"github.com/tetral-ai/tetral/internal/runtimeapistore"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/session"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/runtimefixture"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/sessionfixture"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

const (
	runtimeID       = "runtime-1"
	otherWorkspace  = "ws_bindings_other"
	keptSession     = "sesn_binding_kept"
	releasedSession = "sesn_binding_released"
	otherSession    = "sesn_binding_elsewhere"
)

type processRecord struct {
	ReportedAt time.Time
	Retired    bool
	Current    bool
	Phase      string
	Bindings   int
}

func readProcessRecord(ctx context.Context, t *testing.T, admin *sql.DB, processID string) processRecord {
	t.Helper()
	var record processRecord
	if err := admin.QueryRowContext(ctx,
		`SELECT live.reported_at, process.retired_at IS NOT NULL, process.is_current, process.phase,
		        (SELECT count(*) FROM session_runtime_bindings binding
		          WHERE binding.runtime_id = process.runtime_id AND binding.runtime_process_id = process.runtime_process_id)
		   FROM runtime_processes process
		   JOIN runtime_process_liveness live USING (runtime_id, runtime_process_id)
		  WHERE process.runtime_id = $1 AND process.runtime_process_id = $2`, runtimeID, processID,
	).Scan(&record.ReportedAt, &record.Retired, &record.Current, &record.Phase, &record.Bindings); err != nil {
		t.Fatal(err)
	}
	return record
}

func bindingCheck(workspaceID, sessionID string, binding runtimecontrol.Binding) *agentcontrollerv1.RuntimeBindingCheck {
	return &agentcontrollerv1.RuntimeBindingCheck{
		WorkspaceId: workspaceID, SessionId: sessionID, BindingId: binding.BindingID, BindingGeneration: binding.BindingGeneration,
	}
}

func TestCheckRuntimeBindingsAnswersEachBindingInItsWorkspaceAndWritesNothing(t *testing.T) {
	t.Parallel()
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	client := dbconnect.NewClientForTesting(runtime)
	ctx, _ := runtimefixture.RegisterController(context.Background(), t, client)
	process := runtimefixture.AcceptingProcess(ctx, t, client, runtimecontrol.ProcessIdentity{RuntimeID: runtimeID, ID: "process-1"}, 3)
	sessionfixture.SeedRuntimeAPISession(t, admin, "default", keptSession, "sthr_binding_kept")
	sessionfixture.SeedRuntimeAPISession(t, admin, "default", releasedSession, "sthr_binding_released")
	sessionfixture.SeedRuntimeAPISession(t, admin, otherWorkspace, otherSession, "sthr_binding_elsewhere")
	kept := runtimefixture.Bind(ctx, t, client, "default", keptSession)
	released := runtimefixture.Bind(ctx, t, client, "default", releasedSession)
	elsewhere := runtimefixture.Bind(ctx, t, client, otherWorkspace, otherSession)
	runtimefixture.Unbind(ctx, t, client, "default", releasedSession, released)

	store := runtimeapistore.NewPostgreSQLStore(client)
	store.ProcessPolicy = runtimecontrol.DefaultProcessPolicy()
	caller := auth.ContextWithIdentity(ctx, auth.Identity{Role: roletoken.RoleRuntime, RuntimeID: runtimeID})
	laterGeneration := bindingCheck("default", keptSession, kept)
	laterGeneration.BindingGeneration++
	otherBinding := bindingCheck("default", keptSession, kept)
	otherBinding.BindingId = released.BindingID
	asked := []*agentcontrollerv1.RuntimeBindingCheck{
		bindingCheck("default", keptSession, kept),
		bindingCheck(otherWorkspace, otherSession, elsewhere),
		bindingCheck("default", releasedSession, released),
		laterGeneration,
		bindingCheck("default", keptSession, kept),
		bindingCheck(otherWorkspace, otherSession, elsewhere),
		otherBinding,
		bindingCheck(otherWorkspace, keptSession, kept),
		bindingCheck("default", otherSession, elsewhere),
		bindingCheck("ws_bindings_never_stored", keptSession, kept),
	}
	request := &agentcontrollerv1.CheckRuntimeBindingsRequest{
		RuntimeProcessId: process.ID, RegistrationReceipt: process.RegistrationReceipt, Bindings: asked,
	}
	present := agentcontrollerv1.RuntimeBindingPresence_RUNTIME_BINDING_PRESENCE_PRESENT
	absent := agentcontrollerv1.RuntimeBindingPresence_RUNTIME_BINDING_PRESENCE_ABSENT
	want := &agentcontrollerv1.CheckRuntimeBindingsResponse{}
	for index, presence := range []agentcontrollerv1.RuntimeBindingPresence{present, present, absent, absent, present, present, absent, absent, absent, absent} {
		want.Bindings = append(want.Bindings, &agentcontrollerv1.RuntimeBindingStanding{Binding: asked[index], Presence: presence})
	}

	before := readProcessRecord(ctx, t, admin, process.ID)
	response, err := store.CheckRuntimeBindings(caller, request)
	if err != nil || !proto.Equal(response, want) {
		t.Fatalf("CheckRuntimeBindings = %v, %v; want %v", response, err, want)
	}
	if after := readProcessRecord(ctx, t, admin, process.ID); after != before {
		t.Fatalf("the process record after the check: %+v; want it unchanged from %+v", after, before)
	}

	otherReceipt := proto.Clone(request).(*agentcontrollerv1.CheckRuntimeBindingsRequest)
	otherReceipt.RegistrationReceipt = "another-receipt"
	if response, err := store.CheckRuntimeBindings(caller, otherReceipt); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("a check under another receipt = %v, %v; want it denied", response, err)
	}
	otherRuntime := auth.ContextWithIdentity(ctx, auth.Identity{Role: roletoken.RoleRuntime, RuntimeID: "runtime-2"})
	if response, err := store.CheckRuntimeBindings(otherRuntime, request); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("a check by another Runtime = %v, %v; want it refused as stale", response, err)
	}
	otherProcess := runtimefixture.AcceptingProcess(ctx, t, client, runtimecontrol.ProcessIdentity{RuntimeID: "runtime-2", ID: "process-2"}, 1)
	notItsOwn := []*agentcontrollerv1.RuntimeBindingCheck{bindingCheck("default", keptSession, kept)}
	response, err = store.CheckRuntimeBindings(otherRuntime, &agentcontrollerv1.CheckRuntimeBindingsRequest{
		RuntimeProcessId: otherProcess.ID, RegistrationReceipt: otherProcess.RegistrationReceipt, Bindings: notItsOwn,
	})
	if want := (&agentcontrollerv1.CheckRuntimeBindingsResponse{Bindings: []*agentcontrollerv1.RuntimeBindingStanding{
		{Binding: notItsOwn[0], Presence: absent},
	}}); err != nil || !proto.Equal(response, want) {
		t.Fatalf("a check of a binding another process holds = %v, %v; want %v", response, err, want)
	}

	if _, err := admin.ExecContext(ctx,
		`UPDATE runtime_process_liveness SET reported_at = clock_timestamp() - interval '1 day' WHERE runtime_id = $1 AND runtime_process_id = $2`,
		runtimeID, process.ID); err != nil {
		t.Fatal(err)
	}
	overdue := readProcessRecord(ctx, t, admin, process.ID)
	if response, err := store.CheckRuntimeBindings(caller, request); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("a check by an overdue process = %v, %v; want it refused as stale", response, err)
	}
	if after, want := readProcessRecord(ctx, t, admin, process.ID), (processRecord{
		ReportedAt: overdue.ReportedAt, Current: true, Phase: runtimecontrol.ProcessAccepting, Bindings: 2,
	}); after != want {
		t.Fatalf("the overdue process after its refused check: %+v; want %+v", after, want)
	}
}

func TestLoadContextOfASessionChangedTwiceWhileUnboundCarriesTheLatestToolsAndDrives(t *testing.T) {
	t.Parallel()
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	client := dbconnect.NewClientForTesting(runtime)
	ctx, _ := runtimefixture.RegisterController(context.Background(), t, client)
	const sessionID, threadID = "sesn_changed_unbound", "sthr_changed_unbound"
	sessionfixture.SeedRuntimeAPISession(t, admin, "default", sessionID, threadID)
	drives, err := drive.NewService(client, blobtest.NewFakeBlobStore(), t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	created, err := drives.Create(ctx, "default", drive.Settings{})
	if err != nil {
		t.Fatal(err)
	}

	tools := `{"type":"tetral_agent_toolset","configs":[{"name":"edit","enabled":false}]}`
	sessions := session.NewPostgreSQLSessionStore(client)
	changes := []func(session.Transaction) error{
		func(tx session.Transaction) error {
			_, err := tx.UpdateSession(ctx, sessionID, session.UpdateSession{
				RuntimeAgentConfig: &session.RuntimeAgentConfig{Tools: []json.RawMessage{json.RawMessage(tools)}},
			})
			return err
		},
		func(tx session.Transaction) error {
			return tx.SetDriveBinding(ctx, sessionID, session.DriveBinding{DriveID: created.ID, Access: "read_only"})
		},
	}
	type stored struct {
		Generation       int64
		AfterAcceptOrder int64
		Bindings         int
	}
	for index, change := range changes {
		if err := sessions.WithRuntimeMutationTx(ctx, "default", sessionID, change); err != nil {
			t.Fatalf("change %d of the unbound Session: %v", index+1, err)
		}
		var got stored
		if err := admin.QueryRowContext(ctx,
			`SELECT config_generation, config_after_accept_order,
			        (SELECT count(*) FROM session_runtime_bindings WHERE workspace_id = 'default' AND session_id = $1)
			   FROM sessions WHERE workspace_id = 'default' AND id = $1`, sessionID,
		).Scan(&got.Generation, &got.AfterAcceptOrder, &got.Bindings); err != nil {
			t.Fatal(err)
		}
		if want := (stored{Generation: int64(index) + 2}); got != want {
			t.Fatalf("after change %d: %+v; want %+v", index+1, got, want)
		}
	}

	process := runtimefixture.AcceptingProcess(ctx, t, client, runtimecontrol.ProcessIdentity{RuntimeID: runtimeID, ID: "process-1"}, 1)
	binding := runtimefixture.Bind(ctx, t, client, "default", sessionID)
	store := runtimeapistore.NewPostgreSQLStore(client)
	store.ProcessPolicy = runtimecontrol.DefaultProcessPolicy()
	store.RuntimeBindingTokenHMACKey = []byte("0123456789abcdef0123456789abcdef")
	caller := auth.ContextWithIdentity(ctx, auth.Identity{Role: roletoken.RoleRuntime, RuntimeID: runtimeID})
	response, err := store.LoadContext(caller, &agentcontrollerv1.LoadContextRequest{Scope: &agentcontrollerv1.RuntimeScope{
		WorkspaceId: "default", SessionId: sessionID, SessionThreadId: threadID,
		Binding: &agentcontrollerv1.RuntimeBindingRef{
			BindingId: binding.BindingID, BindingGeneration: binding.BindingGeneration,
			TargetRuntimeId: runtimeID, RuntimeProcessId: process.ID,
		},
	}})
	if err != nil {
		t.Fatalf("LoadContext: %v", err)
	}
	type driveAccess struct {
		DriveID string `json:"drive_id"`
		Access  string `json:"access"`
	}
	type loaded struct {
		Generation int64         `json:"generation"`
		Drives     []driveAccess `json:"drives"`
		Tools      []any         `json:"tools"`
	}
	var got loaded
	if err := json.Unmarshal([]byte(response.GetRuntimeConfigJson()), &got); err != nil {
		t.Fatalf("runtime config %s: %v", response.GetRuntimeConfigJson(), err)
	}
	var tool any
	if err := json.Unmarshal([]byte(tools), &tool); err != nil {
		t.Fatal(err)
	}
	want := loaded{Generation: 3, Drives: []driveAccess{{DriveID: created.ID, Access: "read_only"}}, Tools: []any{tool}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("loaded runtime config: %+v; want %+v (from %s)", got, want, response.GetRuntimeConfigJson())
	}
}
