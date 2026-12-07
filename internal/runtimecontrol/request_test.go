package runtimecontrol

import (
	"testing"

	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

func TestScopeForThreadPreservesIndependentProcessCustody(t *testing.T) {
	t.Parallel()
	parent := &agentcontrollerv1.RuntimeScope{WorkspaceId: "workspace", SessionId: "session", SessionThreadId: "parent", Binding: &agentcontrollerv1.RuntimeBindingRef{BindingId: "binding", BindingGeneration: 9, TargetRuntimeId: "runtime", RuntimeProcessId: "boot"}}
	child := ScopeForThread(parent, "reviewer")
	if child.WorkspaceId != parent.WorkspaceId || child.SessionId != parent.SessionId || child.SessionThreadId != "reviewer" || child.Binding.BindingId != "binding" || child.Binding.BindingGeneration != 9 || child.Binding.TargetRuntimeId != "runtime" || child.Binding.RuntimeProcessId != "boot" {
		t.Fatalf("child lost custody: %v", child)
	}

	child.Binding.RuntimeProcessId = "replacement"
	child.SessionThreadId = "other"
	if parent.Binding.RuntimeProcessId != "boot" || parent.SessionThreadId != "parent" {
		t.Fatal("derived scope mutated parent authority")
	}
	sibling := ScopeForThread(parent, "sibling")
	if sibling.Binding.RuntimeProcessId != "boot" {
		t.Fatal("sibling inherited modified child authority")
	}
}
