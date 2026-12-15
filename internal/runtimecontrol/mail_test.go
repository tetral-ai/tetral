package runtimecontrol

import "testing"

func TestCompletionDeliveryIdentityIsScopedToTheSettlingChild(t *testing.T) {
	t.Parallel()
	first := completionDeliveryID("thr_child_a", "rwrite_shared")
	second := completionDeliveryID("thr_child_b", "rwrite_shared")
	if first == second {
		t.Fatalf("sender-scoped completion delivery ids collided: %q", first)
	}
	if first != completionDeliveryID("thr_child_a", "rwrite_shared") {
		t.Fatal("completion delivery identity is not deterministic")
	}
}

func TestTheDeliveryOfACallsMailIsNamedFromTheCallAndItsTarget(t *testing.T) {
	t.Parallel()
	if got, want := AgentMailDeliveryID("evt_4", "sthr_child_1"), "delivery_1a51c622cab22010d7a48d7d4bbec910"; got != want {
		t.Fatalf("the mail of the call evt_4 for sthr_child_1 is named %s; want %s, the name the Runtime sends", got, want)
	}
}
