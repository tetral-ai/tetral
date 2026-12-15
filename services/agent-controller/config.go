package agentcontroller

import (
	"time"

	"github.com/tetral-ai/tetral/internal/incharge"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
)

const (
	EnvHTTPAddress          = "TETRAL_AGENT_CONTROLLER_HTTP_ADDR"
	EnvGRPCAddress          = "TETRAL_AGENT_CONTROLLER_GRPC_ADDR"
	EnvSessionIdleCleanupMS = "TETRAL_AGENT_CONTROLLER_SESSION_IDLE_CLEANUP_MS"
)

type Shared struct {
	ProcessPolicy              runtimecontrol.ProcessPolicy
	ProviderRescheduleBudget   int64
	CompactionRescheduleBudget int64
	SessionIdleCleanup         time.Duration
}

func SharedFromEnv(getenv func(string) string) (Shared, error) {
	var shared Shared
	var err error
	if shared.ProviderRescheduleBudget, shared.CompactionRescheduleBudget, err = runtimecontrol.RescheduleBudgetsFromEnv(getenv); err != nil {
		return Shared{}, err
	}
	if shared.SessionIdleCleanup, err = runtimecontrol.SessionIdleCleanupFromEnv(getenv, EnvSessionIdleCleanupMS); err != nil {
		return Shared{}, err
	}
	if shared.ProcessPolicy, err = runtimecontrol.ProcessPolicyFromEnv(getenv); err != nil {
		return Shared{}, err
	}
	return shared, nil
}

func (s Shared) Authority(controller incharge.Controller) runtimecontrol.Authority {
	return runtimecontrol.Authority{
		Freshness:   controller.Limit(s.ProcessPolicy.Freshness),
		Budgets:     runtimecontrol.RescheduleBudgets{ProviderReschedule: s.ProviderRescheduleBudget, CompactionReschedule: s.CompactionRescheduleBudget},
		SessionIdle: s.SessionIdleCleanup,
	}
}
