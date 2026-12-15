package tetralauth

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"net/http"

	"github.com/tetral-ai/tetral/internal/auth"
	"github.com/tetral-ai/tetral/internal/httpapi"
	"github.com/tetral-ai/tetral/internal/workload"
)

type Application struct {
	Admission      auth.Admitter
	Handler        http.Handler
	PruningMetrics workload.MetricsCollector
	UsageMetrics   workload.MetricsCollector
	verifier       *auth.AssertionVerifier
	pruner         *auth.TokenPruner
	usage          *auth.APIKeyUsageRecorder
}

func (a *Application) Close() {
	if a == nil {
		return
	}
	a.usage.Close()
	a.pruner.Close()
	a.verifier.Close()
}

type Dependencies struct {
	RawDatabase    *sql.DB
	Logger         *slog.Logger
	RequestMetrics httpapi.RequestMetricsRecorder
}

func Build(ctx context.Context, cfg Config, deps Dependencies) (*Application, error) {
	if deps.RawDatabase == nil {
		return nil, errors.New("raw database is required")
	}
	cursors, err := auth.NewCursorSigner(cfg.PageTokenKey)
	if err != nil {
		return nil, workload.NewConfigError(EnvPageTokenKey + " must be 32 bytes as 64 hexadecimal characters")
	}
	verifier, err := auth.NewConfiguredAssertionVerifier(ctx, auth.AssertionVerifierConfig{KeyCacheTTL: cfg.JWKSCacheTTL})
	if err != nil {
		return nil, err
	}
	usage := auth.NewAPIKeyUsageRecorder(deps.RawDatabase, deps.Logger)
	resolver := auth.NewAuthorityResolver(deps.RawDatabase, usage)
	admission := &auth.RequestAuthenticator{Resolver: resolver, OperatorKey: cfg.OperatorAPIKey}
	handler := NewRouter(RouterConfig{
		Store:             auth.NewAPIKeyStore(deps.RawDatabase),
		Workspaces:        auth.NewWorkspaceStore(deps.RawDatabase),
		Resolver:          resolver,
		Admission:         admission,
		AssertionVerifier: verifier,
		ExchangeLimits:    cfg.ExchangeLimits,
		ClientIP:          cfg.TrustedProxies,
		Cursors:           cursors,
		Logger:            deps.Logger,
		RequestMetrics:    deps.RequestMetrics,
	})
	usage.Start(ctx)
	pruner := auth.StartTokenPruner(ctx, resolver, deps.Logger)
	return &Application{
		Admission: admission, Handler: handler, PruningMetrics: pruner.Collector(), UsageMetrics: usage.Collector(),
		verifier: verifier, pruner: pruner, usage: usage,
	}, nil
}
