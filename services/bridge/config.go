package agentruntimebridge

import (
	"context"
	"strconv"
	"strings"
	"time"

	"google.golang.org/grpc"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/workload"
)

const ServiceNameBridgeAPI = "bridge"

const EnvBridgeAPIHTTPAddress = "TETRAL_BRIDGE_API_HTTP_ADDR"

const EnvBridgeAPIGRPCAddress = "TETRAL_BRIDGE_API_GRPC_ADDR"

const EnvRuntimeBindingTokenHMACKey = "TETRAL_RUNTIME_BINDING_TOKEN_HMAC_KEY" //nolint:gosec

const EnvDatabaseURL = "TETRAL_DATABASE_URL"

const EnvAttachmentLifetimeSeconds = "TETRAL_BRIDGE_ATTACHMENT_LIFETIME_SECONDS"

const DefaultAttachmentLifetime = time.Hour

const EnvSessionIdleCleanupMS = "TETRAL_BRIDGE_SESSION_IDLE_CLEANUP_MS"

type Env interface {
	Getenv(string) string
}

type BridgeAPIConfig struct {
	ProcessPolicy              runtimecontrol.ProcessPolicy
	LifecyclePolicy            BridgeLifecyclePolicy
	ProviderRescheduleBudget   int64
	CompactionRescheduleBudget int64
	AttachmentLifetime         time.Duration
	SessionIdleCleanup         time.Duration
}

func BridgeAPIConfigFromEnv(env Env) (BridgeAPIConfig, error) {
	if env == nil {
		return BridgeAPIConfig{}, workload.NewConfigError("environment is required")
	}
	cfg := BridgeAPIConfig{
		ProviderRescheduleBudget:   runtimecontrol.DefaultProviderRescheduleBudget,
		CompactionRescheduleBudget: runtimecontrol.DefaultCompactionRescheduleBudget,
		AttachmentLifetime:         DefaultAttachmentLifetime,
	}
	poolConfig, poolErr := dbconnect.PoolConfigFromEnv(env.Getenv)
	if poolErr != nil {
		return BridgeAPIConfig{}, workload.NewConfigError("database pool config invalid: " + poolErr.Error())
	}
	if poolConfig.MaxOpenConns < 2 {
		return BridgeAPIConfig{}, workload.NewConfigError(dbconnect.EnvDBMaxOpenConns + " must be at least 2 for the bridge API (one connection is reserved for result notifications)")
	}
	var err error
	if cfg.ProviderRescheduleBudget, cfg.CompactionRescheduleBudget, err = runtimecontrol.RescheduleBudgetsFromEnv(env.Getenv); err != nil {
		return BridgeAPIConfig{}, err
	}
	if cfg.SessionIdleCleanup, err = runtimecontrol.SessionIdleCleanupFromEnv(env.Getenv, EnvSessionIdleCleanupMS); err != nil {
		return BridgeAPIConfig{}, err
	}
	if raw := strings.TrimSpace(env.Getenv(EnvAttachmentLifetimeSeconds)); raw != "" {
		seconds, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || seconds <= 0 {
			return BridgeAPIConfig{}, workload.NewConfigError(EnvAttachmentLifetimeSeconds + " must be a positive integer")
		}
		cfg.AttachmentLifetime = time.Duration(seconds) * time.Second
	}
	if cfg.ProcessPolicy, err = runtimecontrol.ProcessPolicyFromEnv(env.Getenv); err != nil {
		return BridgeAPIConfig{}, err
	}
	if cfg.LifecyclePolicy, err = BridgeLifecyclePolicyFromEnv(env.Getenv); err != nil {
		return BridgeAPIConfig{}, err
	}
	return cfg, nil
}

func RuntimeBindingTokenHMACKeyFromEnv(env Env) ([]byte, error) {
	if env == nil {
		return nil, workload.NewConfigError("environment is required")
	}
	key := strings.TrimSpace(env.Getenv(EnvRuntimeBindingTokenHMACKey))
	if len(key) < 32 {
		return nil, workload.NewConfigError(EnvRuntimeBindingTokenHMACKey + " is required")
	}
	return []byte(key), nil
}

func (c BridgeAPIConfig) Authority() runtimecontrol.Authority {
	return runtimecontrol.Authority{
		Freshness:   c.ProcessPolicy.Freshness,
		Budgets:     runtimecontrol.RescheduleBudgets{ProviderReschedule: c.ProviderRescheduleBudget, CompactionReschedule: c.CompactionRescheduleBudget},
		SessionIdle: c.SessionIdleCleanup,
	}
}

func AuthorityServerOptions(authority runtimecontrol.Authority) []grpc.ServerOption {
	return []grpc.ServerOption{
		grpc.ChainUnaryInterceptor(func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
			return handler(runtimecontrol.ContextWithAuthority(ctx, authority), req)
		}),
		grpc.ChainStreamInterceptor(func(srv any, stream grpc.ServerStream, _ *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
			return handler(srv, authorityStream{ServerStream: stream, ctx: runtimecontrol.ContextWithAuthority(stream.Context(), authority)})
		}),
	}
}

type authorityStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (s authorityStream) Context() context.Context { return s.ctx }
