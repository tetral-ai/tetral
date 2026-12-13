package quota_test

import (
	"reflect"
	"testing"

	"github.com/tetral-ai/tetral/internal/quota"
)

func TestTheLimitsOfAWorkspaceAreReadWithTheirDefaultsAndALimitThatCannotHoldIsRefused(t *testing.T) {
	t.Parallel()
	from := func(values map[string]string) func(string) string {
		return func(name string) string { return values[name] }
	}
	limits, err := quota.LimitsFromEnv(from(nil))
	if want := (quota.Limits{"sessions": 100_000, "agents": 10_000, "vaults": 100_000, "API keys": 1_000, "instances": 1_000}); err != nil || !reflect.DeepEqual(limits, want) {
		t.Fatalf("with nothing set the limits are %v, %v; want %v", limits, err, want)
	}
	limits, err = quota.LimitsFromEnv(from(map[string]string{"TETRAL_WORKSPACE_MAX_SESSIONS": "7", "TETRAL_WORKSPACE_MAX_API_KEYS": "10000000"}))
	if want := (quota.Limits{"sessions": 7, "agents": 10_000, "vaults": 100_000, "API keys": 10_000_000, "instances": 1_000}); err != nil || !reflect.DeepEqual(limits, want) {
		t.Fatalf("with two limits set the limits are %v, %v; want %v", limits, err, want)
	}
	for _, kind := range quota.Kinds {
		for _, value := range []string{"0", "-1", "many", "1.5", "10000001"} {
			if limits, err := quota.LimitsFromEnv(from(map[string]string{kind.Setting: value})); err == nil {
				t.Errorf("%s=%s was read as %v; want it refused", kind.Setting, value, limits)
			}
		}
	}
	if got, want := (&quota.ExceededError{Kind: "sessions", Limit: 7}).Error(), "the workspace holds its limit of 7 sessions; archive or delete one to make room"; got != want {
		t.Fatalf("a workspace at its limit is told %q; want %q", got, want)
	}
}
