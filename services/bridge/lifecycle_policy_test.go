package agentruntimebridge

import (
	"context"
	"reflect"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestBridgeLifecyclePolicyConfiguration(t *testing.T) {
	values := map[string]string{"TETRAL_DRAIN_TIMEOUT_MS": "90", "TETRAL_CANCEL_JOIN_TIMEOUT_MS": "20", "TETRAL_BRIDGE_ADMISSION_TIMEOUT_MS": "10", "TETRAL_BRIDGE_RELEASE_RUNTIME_BINDING_TIMEOUT_MS": "15"}
	p, err := BridgeLifecyclePolicyFromEnv(func(k string) string { return values[k] })
	if err != nil {
		t.Fatal(err)
	}
	if p.DrainTimeout != 90*time.Millisecond || p.AdmissionTimeout != 10*time.Millisecond {
		t.Fatalf("resolved policy=%+v", p)
	}
	for _, bad := range []string{"0", "-1", "x", "9223372036854775807"} {
		values["TETRAL_DRAIN_TIMEOUT_MS"] = bad
		if _, err := BridgeLifecyclePolicyFromEnv(func(k string) string { return values[k] }); err == nil {
			t.Fatalf("accepted invalid drain %q", bad)
		}
	}
	values["TETRAL_DRAIN_TIMEOUT_MS"] = "10"
	if _, err := BridgeLifecyclePolicyFromEnv(func(k string) string { return values[k] }); err == nil {
		t.Fatal("accepted admission exceeding enclosing drain")
	}
}
func TestBridgeLifecyclePolicyFailsClosed(t *testing.T) {
	if err := NewPostgreSQLBridgeAPIStore(nil).LifecyclePolicy.Validate(); err != nil {
		t.Fatalf("constructor default policy=%v", err)
	}
	for name, mutate := range map[string]func(*BridgeLifecyclePolicy){
		"zero drain":                  func(p *BridgeLifecyclePolicy) { p.DrainTimeout = 0 },
		"zero join":                   func(p *BridgeLifecyclePolicy) { p.CancelJoinTimeout = 0 },
		"admission reaches drain":     func(p *BridgeLifecyclePolicy) { p.AdmissionTimeout = p.DrainTimeout },
		"release reaches drain":       func(p *BridgeLifecyclePolicy) { p.ReleaseTimeout = p.DrainTimeout },
		"drain exceeds allocation":    func(p *BridgeLifecyclePolicy) { p.DrainTimeout = 50*time.Second + time.Millisecond },
		"drain and join exceed grace": func(p *BridgeLifecyclePolicy) { p.CancelJoinTimeout = 10*time.Second + time.Millisecond },
	} {
		policy := DefaultBridgeLifecyclePolicy()
		mutate(&policy)
		if policy.Validate() == nil {
			t.Fatalf("%s policy accepted", name)
		}
	}
}

func TestPostgreSQLBridgeAdmissionPhaseDeadlineRollsBack(t *testing.T) {
	for _, method := range []string{"ReleaseRuntimeBinding"} {
		t.Run(method, func(t *testing.T) {
			store, admin, rpc, release := handoffFixture(t)
			store.LifecyclePolicy = DefaultBridgeLifecyclePolicy()
			store.LifecyclePolicy.AdmissionTimeout = 40 * time.Millisecond
			store.LifecyclePolicy.ReleaseTimeout = 40 * time.Millisecond
			ctx, stop := context.WithTimeout(context.Background(), 5*time.Second)
			defer stop()
			before := receiptTenantSnapshot(t, admin)
			blocker, err := admin.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = blocker.Rollback() }()
			if _, err := blocker.ExecContext(ctx, `SELECT id FROM sessions WHERE workspace_id='default' AND id='sesn_handoff' FOR UPDATE`); err != nil {
				t.Fatal(err)
			}
			start := time.Now()
			switch method {
			case "ReleaseRuntimeBinding":
				_, err = rpc.ReleaseRuntimeBinding(ctx, release)
			}
			if status.Code(err) != codes.DeadlineExceeded || time.Since(start) < 30*time.Millisecond || time.Since(start) > time.Second {
				t.Fatalf("actual40ms phase %s elapsed=%s error=%v", method, time.Since(start), err)
			}
			if !reflect.DeepEqual(before, receiptTenantSnapshot(t, admin)) {
				t.Fatal("expired owning phase changed durable state")
			}
			if err := blocker.Commit(); err != nil {
				t.Fatal(err)
			}
			// Successful lock reuse independently proves cancellation released its
			// transaction and Session advisory/row locks before returning.
			followup, err := admin.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := followup.ExecContext(ctx, `SELECT id FROM sessions WHERE workspace_id='default' AND id='sesn_handoff' FOR UPDATE NOWAIT`); err != nil {
				_ = followup.Rollback()
				t.Fatal(err)
			}
			if err := followup.Commit(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestBridgeLifecycleConfigFitsProcessApplicationAllocation(t *testing.T) {
	for _, tc := range []struct {
		drain, join string
		valid       bool
	}{
		{"2000", "3000", true}, {"45000", "5000", true}, {"45001", "5000", false}, {"120000", "5000", false}, {"9223372036854", "9223372036854", false},
	} {
		env := map[string]string{"TETRAL_DRAIN_TIMEOUT_MS": tc.drain, "TETRAL_CANCEL_JOIN_TIMEOUT_MS": tc.join, "TETRAL_BRIDGE_ADMISSION_TIMEOUT_MS": "100", "TETRAL_BRIDGE_RELEASE_RUNTIME_BINDING_TIMEOUT_MS": "200"}
		_, err := BridgeLifecyclePolicyFromEnv(func(k string) string { return env[k] })
		if (err == nil) != tc.valid {
			t.Fatalf("drain=%s join=%s error=%v", tc.drain, tc.join, err)
		}
	}
}
