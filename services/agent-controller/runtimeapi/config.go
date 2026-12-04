package runtimeapi

import (
	"context"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/tetral-ai/tetral/internal/runtimeapistore"

	"google.golang.org/grpc"

	"github.com/tetral-ai/tetral/internal/blob"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/workload"
	agentcontroller "github.com/tetral-ai/tetral/services/agent-controller"
)

const EnvRuntimeBindingTokenHMACKey = "TETRAL_RUNTIME_BINDING_TOKEN_HMAC_KEY" //nolint:gosec

const EnvDatabaseURL = "TETRAL_DATABASE_URL"

const EnvAttachmentLifetimeSeconds = "TETRAL_AGENT_CONTROLLER_ATTACHMENT_LIFETIME_SECONDS"

const EnvMaxOpenSubagents = "TETRAL_AGENT_CONTROLLER_MAX_OPEN_SUBAGENTS"

type Env interface {
	Getenv(string) string
}

type Config struct {
	agentcontroller.Shared
	LifecyclePolicy    runtimeapistore.LifecyclePolicy
	AttachmentLifetime time.Duration
	MaxOpenSubagents   int
}

func ConfigFromEnv(env Env, shared agentcontroller.Shared) (Config, error) {
	if env == nil {
		return Config{}, workload.NewConfigError("environment is required")
	}
	cfg := Config{Shared: shared, AttachmentLifetime: runtimeapistore.DefaultAttachmentLifetime, MaxOpenSubagents: runtimeapistore.DefaultMaxOpenSubagents}
	poolConfig, poolErr := dbconnect.PoolConfigFromEnv(env.Getenv)
	if poolErr != nil {
		return Config{}, workload.NewConfigError("database pool config invalid: " + poolErr.Error())
	}
	if poolConfig.MaxOpenConns < 2 {
		return Config{}, workload.NewConfigError(dbconnect.EnvDBMaxOpenConns + " must be at least 2 for Agent Controller (one connection is reserved for notifications)")
	}
	if raw := strings.TrimSpace(env.Getenv(EnvAttachmentLifetimeSeconds)); raw != "" {
		seconds, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || seconds <= 0 {
			return Config{}, workload.NewConfigError(EnvAttachmentLifetimeSeconds + " must be a positive integer")
		}
		cfg.AttachmentLifetime = time.Duration(seconds) * time.Second
	}
	if raw := strings.TrimSpace(env.Getenv(EnvMaxOpenSubagents)); raw != "" {
		limit, err := strconv.ParseInt(raw, 10, 32)
		if err != nil || limit <= 0 {
			return Config{}, workload.NewConfigError(EnvMaxOpenSubagents + " must be a positive integer")
		}
		cfg.MaxOpenSubagents = int(limit)
	}
	var err error
	if cfg.LifecyclePolicy, err = runtimeapistore.LifecyclePolicyFromEnv(env.Getenv); err != nil {
		return Config{}, err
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

type ServingStoreDependencies struct {
	Database        *dbconnect.Client
	Logger          *slog.Logger
	Config          Config
	BindingTokenKey []byte
	Blobs           blob.BlobStore
}

func NewServingStore(dependencies ServingStoreDependencies) *runtimeapistore.PostgreSQLStore {
	store := runtimeapistore.NewPostgreSQLStore(dependencies.Database)
	store.Logger = dependencies.Logger
	store.RuntimeBindingTokenHMACKey = dependencies.BindingTokenKey
	store.ProcessPolicy = dependencies.Config.ProcessPolicy
	store.LifecyclePolicy = dependencies.Config.LifecyclePolicy
	store.ProviderRescheduleBudget = dependencies.Config.ProviderRescheduleBudget
	store.CompactionRescheduleBudget = dependencies.Config.CompactionRescheduleBudget
	store.SessionIdleCleanup = dependencies.Config.SessionIdleCleanup
	store.AttachmentBlobStore = dependencies.Blobs
	store.AttachmentLifetime = dependencies.Config.AttachmentLifetime
	store.MaxOpenSubagents = dependencies.Config.MaxOpenSubagents
	return store
}

var _ Store = (*runtimeapistore.PostgreSQLStore)(nil)
