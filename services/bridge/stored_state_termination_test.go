package agentruntimebridge

import (
	"fmt"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
)

func (f *stateFixture) child(name string) *stateFixture {
	f.t.Helper()
	requestID := "spawn_" + name
	f.start(requestID, f.latestSequence())
	source := f.call(requestID, "call_"+name, "spawn_agent", fmt.Sprintf(`{"task_name":%q,"prompt":"do the task"}`, name), "allow")
	created, err := f.client.CreateSubagentThread(f.ctx, &bridgev1.CreateSubagentThreadRequest{
		Scope: f.scope, SourceToolUseEventId: source, TaskName: name, AgentType: "worker", InitialPrompt: "do the task",
	})
	if err != nil || created.GetCommitted().GetChildThreadId() == "" {
		f.t.Fatalf("spawn %s = %v, %v", name, created, err)
	}
	f.result(source, `{"text":"spawned","truncated":false}`)
	if response := f.end(&bridgev1.WriteRequestEndRequest{ModelRequestId: requestID, FinishReason: "tool_calls"}); response.GetCommitted() == nil {
		f.t.Fatalf("the end of the request that spawns %s = %v", name, response)
	}
	child := *f
	child.scope = proto.Clone(f.scope).(*bridgev1.RuntimeScope)
	child.scope.SessionThreadId = created.GetCommitted().GetChildThreadId()
	var opening string
	if err := f.admin.QueryRowContext(f.ctx, `SELECT runtime_input_id FROM session_runtime_inbox
		WHERE workspace_id='default' AND session_id=$1 AND session_thread_id=$2 AND status='queued'`, f.scope.GetSessionId(), child.scope.GetSessionThreadId()).Scan(&opening); err != nil {
		f.t.Fatalf("the opening mail of %s: %v", name, err)
	}
	child.deliver(opening)
	child.running(opening)
	child.commit(opening)
	return &child
}

func (f *stateFixture) latestSequence() int64 {
	f.t.Helper()
	var sequence int64
	if err := f.admin.QueryRowContext(f.ctx, `SELECT COALESCE(MAX(sequence), 0) FROM session_messages WHERE workspace_id='default' AND session_id=$1 AND session_thread_id=$2`,
		f.scope.GetSessionId(), f.scope.GetSessionThreadId()).Scan(&sequence); err != nil {
		f.t.Fatal(err)
	}
	return sequence
}

func (f *stateFixture) terminate() {
	f.t.Helper()
	response, err := f.client.CommitRuntimeTermination(f.ctx, &bridgev1.CommitRuntimeTerminationRequest{
		Scope: f.scope, RuntimeWriteId: f.writeID("terminate"),
		Failure: &bridgev1.RuntimeFailure{Type: "provider", Code: "provider_error", Message: "The provider failed."},
	})
	if err != nil || response.GetCommitted() == nil {
		f.t.Fatalf("termination of %s = %v, %v", f.scope.GetSessionThreadId(), response, err)
	}
}

func (f *stateFixture) threadState() (status string, turnError bool) {
	f.t.Helper()
	if err := f.admin.QueryRowContext(f.ctx, `SELECT status, turn_error IS NOT NULL FROM session_threads WHERE workspace_id='default' AND session_id=$1 AND id=$2`,
		f.scope.GetSessionId(), f.scope.GetSessionThreadId()).Scan(&status, &turnError); err != nil {
		f.t.Fatal(err)
	}
	return status, turnError
}

func TestAProviderFailureEndsTheRequestAndItsThreadInOneWrite(t *testing.T) {
	f := newStateFixture(t)
	f.openRun("hello")

	child := f.child("worker")
	child.start("c1", child.latestSequence())
	if loaded := child.load(); requestStates(loaded) != "c1=open" || loaded.GetThread().GetStatus() != "running" {
		t.Fatalf("the child before its termination: requests %s thread %v", requestStates(loaded), loaded.GetThread())
	}
	child.terminate()
	if state, _, _ := child.requestRow("c1"); state != "failed" {
		t.Fatalf("the child's request after its termination = %s; want failed", state)
	}
	if status, turnError := child.threadState(); status != "failed" || turnError {
		t.Fatalf("the child after its termination = %s with turn_error %t; want failed without", status, turnError)
	}
	if loaded := child.load(); requestStates(loaded) != "ended:c1=failed" || loaded.GetThread().GetStatus() != "failed" ||
		loaded.GetThread().RunId != nil || loaded.GetThread().GetTurnError() != nil {
		t.Fatalf("the child's cold load after its termination: requests %s thread %v", requestStates(loaded), loaded.GetThread())
	}

	unsent := f.child("unsent")
	unsent.start("u1", unsent.latestSequence())
	if loaded := unsent.load(); requestStates(loaded) != "u1=open" || loaded.GetThread().GetStatus() != "running" {
		t.Fatalf("the cold load without the termination: requests %s thread %v", requestStates(loaded), loaded.GetThread())
	}

	f.start("m1", f.latestSequence())
	if loaded := f.load(); requestStates(loaded) != "m1=open,ended:spawn_unsent=completed" || loaded.GetThread().GetStatus() != "running" {
		t.Fatalf("the main thread's load before its termination: requests %s thread %v", requestStates(loaded), loaded.GetThread())
	}
	f.terminate()
	if state, _, _ := f.requestRow("m1"); state != "failed" {
		t.Fatalf("the main request after the termination = %s; want failed", state)
	}
	if status, turnError := f.threadState(); status != "failed" || turnError {
		t.Fatalf("the main thread after the termination = %s with turn_error %t; want failed without", status, turnError)
	}
	if _, err := f.client.LoadContext(f.ctx, &bridgev1.LoadContextRequest{Scope: f.scope}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("the load under the ended binding = %v; want FailedPrecondition", err)
	}
}
