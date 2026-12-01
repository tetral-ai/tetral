package jobrunner

import (
	"errors"
	"math"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/queue"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/workload"
)

type configTestEnv map[string]string

func (e configTestEnv) Getenv(key string) string {
	return e[key]
}

func TestJobRunnerConfigRejectsNilEnvironment(t *testing.T) {
	cfg, err := JobRunnerConfigFromEnv(nil)
	var configErr *workload.ConfigError
	if !errors.As(err, &configErr) || configErr.Message != "environment is required" {
		t.Fatalf("nil environment error = %v; want typed configuration error requiring environment", err)
	}
	if cfg != (JobRunnerConfig{}) {
		t.Fatalf("nil environment configuration = %#v; want zero configuration", cfg)
	}
}

func validJobRunnerConfigEnv() configTestEnv {
	return configTestEnv{ //nolint:gosec
		EnvQueueGRPCAddress: "queue:9090",
		EnvDatabaseURL:      "postgres://bridge@example.invalid/tetral",
	}
}

func TestJobRunnerConfigRequiresDeliveryDependencies(t *testing.T) {
	for _, missing := range []string{
		EnvQueueGRPCAddress,
		EnvDatabaseURL,
	} {
		t.Run(missing, func(t *testing.T) {
			env := validJobRunnerConfigEnv()
			delete(env, missing)
			if _, err := JobRunnerConfigFromEnv(env); err == nil || !strings.Contains(err.Error(), missing+" is required") {
				t.Fatalf("JobRunnerConfigFromEnv missing %s error = %v; want required validation", missing, err)
			}
		})
	}
	if _, err := JobRunnerConfigFromEnv(validJobRunnerConfigEnv()); err != nil {
		t.Fatalf("JobRunnerConfigFromEnv: %v", err)
	}
}

func TestJobRunnerConfigRequiresTwoDatabaseConnections(t *testing.T) {
	for _, test := range []struct {
		name    string
		maxOpen string
		wantErr bool
	}{
		{name: "unchanged default"},
		{name: "minimum", maxOpen: "2"},
		{name: "listener would consume only connection", maxOpen: "1", wantErr: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			env := validJobRunnerConfigEnv()
			if test.maxOpen != "" {
				env[dbconnect.EnvDBMaxOpenConns] = test.maxOpen
			}
			_, err := JobRunnerConfigFromEnv(env)
			if test.wantErr {
				if err == nil || !strings.Contains(err.Error(), dbconnect.EnvDBMaxOpenConns+" must be at least 2") {
					t.Fatalf("JobRunnerConfigFromEnv max open %q error = %v; want minimum validation", test.maxOpen, err)
				}
				return
			}
			if err != nil {
				t.Fatalf("JobRunnerConfigFromEnv max open %q: %v", test.maxOpen, err)
			}
		})
	}
}

func TestJobRunnerConfigDerivesAndValidatesHeartbeatInterval(t *testing.T) {
	env := validJobRunnerConfigEnv()
	env[EnvJobRunnerLeaseDurationMS] = "30000"
	cfg, err := JobRunnerConfigFromEnv(env)
	if err != nil {
		t.Fatalf("JobRunnerConfigFromEnv: %v", err)
	}
	if cfg.HeartbeatInterval != 10*time.Second {
		t.Fatalf("HeartbeatInterval = %s; want lease/3", cfg.HeartbeatInterval)
	}

	env[EnvJobRunnerHeartbeatIntervalMS] = "30000"
	if _, err := JobRunnerConfigFromEnv(env); err == nil || !strings.Contains(err.Error(), "must be less than") {
		t.Fatalf("JobRunnerConfigFromEnv heartbeat >= lease error = %v; want validation", err)
	}
}

func TestJobRunnerConfigRejectsMillisecondDurationOverflow(t *testing.T) {
	maxSafeMillis := int64(math.MaxInt64) / int64(time.Millisecond)
	for _, key := range []string{EnvJobRunnerLeaseDurationMS, EnvJobRunnerHeartbeatIntervalMS} {
		env := validJobRunnerConfigEnv()
		env[key] = strconv.FormatInt(maxSafeMillis+1, 10)
		if _, err := JobRunnerConfigFromEnv(env); err == nil || !strings.Contains(err.Error(), key+" is too large") {
			t.Fatalf("JobRunnerConfigFromEnv %s overflow error = %v; want bounded millisecond validation", key, err)
		}
	}
}

func TestJobRunnerConfigRejectsLeaseBatchAboveTransportCapacity(t *testing.T) {
	env := validJobRunnerConfigEnv()
	env[EnvJobRunnerMaxJobs] = strconv.Itoa(queue.MaxJobRunnerLeaseJobs())
	if cfg, err := JobRunnerConfigFromEnv(env); err != nil || cfg.MaxJobs != queue.MaxJobRunnerLeaseJobs() {
		t.Fatalf("JobRunnerConfigFromEnv maximum batch = %+v/%v; want accepted", cfg.MaxJobs, err)
	}
	env[EnvJobRunnerMaxJobs] = strconv.Itoa(queue.MaxJobRunnerLeaseJobs() + 1)
	if _, err := JobRunnerConfigFromEnv(env); err == nil || !strings.Contains(err.Error(), EnvJobRunnerMaxJobs) {
		t.Fatalf("JobRunnerConfigFromEnv oversized batch error = %v; want knob-owned startup validation", err)
	}
}

func TestJobRunnerConfigBoundsLeaseDurationToDirectLeaseRange(t *testing.T) {
	cfg, err := JobRunnerConfigFromEnv(validJobRunnerConfigEnv())
	if err != nil || cfg.LeaseDuration != 30*time.Second {
		t.Fatalf("default lease duration = %s/%v; want 30000 ms", cfg.LeaseDuration, err)
	}
	for _, accepted := range []string{"5000", "300000"} {
		env := validJobRunnerConfigEnv()
		env[EnvJobRunnerLeaseDurationMS] = accepted
		if _, err := JobRunnerConfigFromEnv(env); err != nil {
			t.Fatalf("lease duration %s ms rejected: %v", accepted, err)
		}
	}
	for _, rejected := range []string{"4999", "300001"} {
		env := validJobRunnerConfigEnv()
		env[EnvJobRunnerLeaseDurationMS] = rejected
		if _, err := JobRunnerConfigFromEnv(env); err == nil || !strings.Contains(err.Error(), EnvJobRunnerLeaseDurationMS+" must be between 5000 and 300000") {
			t.Fatalf("lease duration %s ms error = %v; want startup rejection", rejected, err)
		}
	}
}

func TestJobRunnerConfigRejectsLeaseOwnerAboveTransportBound(t *testing.T) {
	env := validJobRunnerConfigEnv()
	env[EnvJobRunnerLeaseOwner] = strings.Repeat("l", queue.MaxQueueLeaseOwnerBytes+1)
	if _, err := JobRunnerConfigFromEnv(env); err == nil || !strings.Contains(err.Error(), EnvJobRunnerLeaseOwner) {
		t.Fatalf("JobRunnerConfigFromEnv oversized lease owner error = %v; want knob-owned startup validation", err)
	}
}

func TestLifecycleConfigFitsTheApplicationAllocation(t *testing.T) {
	for _, tc := range []struct {
		drain, join string
		valid       bool
	}{
		{"2000", "3000", true}, {"30000", "5000", true}, {"30001", "5000", false}, {"120000", "5000", false}, {"9223372036854", "9223372036854", false},
	} {
		env := validJobRunnerConfigEnv()
		env["TETRAL_DRAIN_TIMEOUT_MS"], env["TETRAL_CANCEL_JOIN_TIMEOUT_MS"] = tc.drain, tc.join
		cfg, err := JobRunnerConfigFromEnv(env)
		if (err == nil) != tc.valid {
			t.Fatalf("drain=%s join=%s error=%v", tc.drain, tc.join, err)
		}
		if tc.valid && cfg.DrainTimeout+cfg.CancelJoinTimeout > 35000*time.Millisecond {
			t.Fatal("invalid application allocation")
		}
	}
}

func TestJobRunnerConfigPinsRuntimeCommandTimeoutKeys(t *testing.T) {
	for key, method := range runtimeCommandTimeoutKeys {
		t.Run(key, func(t *testing.T) {
			env := validJobRunnerConfigEnv()
			env[key] = "1234"
			cfg, err := JobRunnerConfigFromEnv(env)
			if err != nil {
				t.Fatal(err)
			}
			for _, other := range runtimeCommandTimeoutKeys {
				got, err := cfg.CommandPolicy.timeout(other)
				want := 30 * time.Second
				if other == method {
					want = 1234 * time.Millisecond
				}
				if err != nil || got != want {
					t.Fatalf("%s set %s timeout=%s/%v want %s", key, other, got, err, want)
				}
			}
			for _, invalid := range []string{"0", "-1", "abc"} {
				env[key] = invalid
				if _, err := JobRunnerConfigFromEnv(env); err == nil || !strings.Contains(err.Error(), key) {
					t.Fatalf("%s=%q error=%v; want rejection naming the key", key, invalid, err)
				}
			}
		})
	}
}

func TestJobRunnerConfigReadsTheRescheduleBudgetsThatBridgeReads(t *testing.T) {
	for _, test := range []struct {
		key, value string
		want       int64
		refused    bool
	}{
		{key: runtimecontrol.EnvProviderRescheduleBudget, value: "0", want: 0},
		{key: runtimecontrol.EnvProviderRescheduleBudget, value: "10", want: 10},
		{key: runtimecontrol.EnvProviderRescheduleBudget, value: "11", refused: true},
		{key: runtimecontrol.EnvProviderRescheduleBudget, value: "-1", refused: true},
		{key: runtimecontrol.EnvCompactionRescheduleBudget, value: "10", want: 10},
		{key: runtimecontrol.EnvCompactionRescheduleBudget, value: "20", refused: true},
	} {
		t.Run(test.key+"="+test.value, func(t *testing.T) {
			env := validJobRunnerConfigEnv()
			env[test.key] = test.value
			cfg, err := JobRunnerConfigFromEnv(env)
			if test.refused {
				if err == nil || !strings.Contains(err.Error(), test.key+" must be an integer between 0 and 10") {
					t.Fatalf("JobRunnerConfigFromEnv with %s=%s = %v; want the bound refused", test.key, test.value, err)
				}
				return
			}
			got := cfg.ProviderRescheduleBudget
			if test.key == runtimecontrol.EnvCompactionRescheduleBudget {
				got = cfg.CompactionRescheduleBudget
			}
			if err != nil || got != test.want {
				t.Fatalf("JobRunnerConfigFromEnv with %s=%s = %d, %v; want %d", test.key, test.value, got, err, test.want)
			}
		})
	}
}
