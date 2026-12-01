package runtimeapistore

import (
	"context"
	"strconv"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/tetral-ai/tetral/internal/workload"
)

type LifecyclePolicy struct {
	DrainTimeout, CancelJoinTimeout, AdmissionTimeout, ReleaseTimeout time.Duration
}

func DefaultLifecyclePolicy() LifecyclePolicy {
	return LifecyclePolicy{40 * time.Second, 5 * time.Second, 3 * time.Second, 5 * time.Second}
}
func LifecyclePolicyFromEnv(getenv func(string) string) (LifecyclePolicy, error) {
	p := DefaultLifecyclePolicy()
	fields := map[string]*time.Duration{
		"TETRAL_DRAIN_TIMEOUT_MS": &p.DrainTimeout, "TETRAL_CANCEL_JOIN_TIMEOUT_MS": &p.CancelJoinTimeout,
		"TETRAL_AGENT_CONTROLLER_ADMISSION_TIMEOUT_MS": &p.AdmissionTimeout, "TETRAL_AGENT_CONTROLLER_RELEASE_RUNTIME_BINDING_TIMEOUT_MS": &p.ReleaseTimeout,
	}
	for key, value := range fields {
		raw := strings.TrimSpace(getenv(key))
		if raw == "" {
			continue
		}
		ms, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || ms <= 0 || ms > int64((1<<63-1)/time.Millisecond) {
			return LifecyclePolicy{}, workload.NewConfigError(key + " must be a positive millisecond duration")
		}
		*value = time.Duration(ms) * time.Millisecond
	}
	if err := p.Validate(); err != nil {
		return LifecyclePolicy{}, err
	}
	return p, nil
}

func (p LifecyclePolicy) Validate() error {
	for _, phase := range []time.Duration{p.DrainTimeout, p.CancelJoinTimeout, p.AdmissionTimeout, p.ReleaseTimeout} {
		if phase <= 0 {
			return workload.NewConfigError("lifecycle phases must be positive durations")
		}
	}
	if p.AdmissionTimeout >= p.DrainTimeout || p.ReleaseTimeout >= p.DrainTimeout {
		return workload.NewConfigError("admission and release attempts must fit within drain timeout")
	}
	if p.DrainTimeout > 50*time.Second || p.CancelJoinTimeout > 50*time.Second-p.DrainTimeout {
		return workload.NewConfigError("drain and cancellation join exceed the 50-second application shutdown allocation")
	}
	return nil
}

func (s *PostgreSQLStore) lifecyclePolicy() (LifecyclePolicy, error) {
	if err := s.LifecyclePolicy.Validate(); err != nil {
		return LifecyclePolicy{}, status.Error(codes.FailedPrecondition, "lifecycle policy is unavailable")
	}
	return s.LifecyclePolicy, nil
}
func runtimeAPIContextError(ctx context.Context, err error) error {
	if err != nil && ctx.Err() != nil {
		return status.FromContextError(ctx.Err()).Err()
	}
	return err
}
