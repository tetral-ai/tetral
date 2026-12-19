package entry

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/tetral-ai/tetral/internal/blob"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/diskguard"
	"github.com/tetral-ai/tetral/internal/providerendpoint"
	"github.com/tetral-ai/tetral/internal/ratelimit"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/workload"
	tetralapi "github.com/tetral-ai/tetral/services/entry/api"
	tetralauth "github.com/tetral-ai/tetral/services/entry/auth"
	"github.com/tetral-ai/tetral/services/entry/computerhub"
	"github.com/tetral-ai/tetral/services/entry/eventstream"
)

const shutdownTimeout = 10 * time.Second

func Run(ctx context.Context, env Env, stderr io.Writer) error {
	diagnostics, diagnosticErr := workload.DiagnosticConfigFromEnv(env.Getenv)
	owner := workload.NewProcessLogger(stderr, ServiceName, env.Getenv(workload.EnvDeploymentEnvironment), env.Getenv(workload.EnvServiceVersion), diagnostics)
	defer owner.CloseWithBudget()
	logger := owner.Logger
	defer workload.InstallDefaultLogger(logger)()
	coldStart := workload.BeginServiceColdStart(ctx)
	fail := func(err error) error { return workload.LogStartupFailure(logger, ServiceName, err) }
	if diagnosticErr != nil {
		return fail(diagnosticErr)
	}
	cfg, err := ConfigFromEnv(env)
	if err != nil {
		return fail(err)
	}
	endpoints, err := providerendpoint.Open(env.Getenv(providerendpoint.Setting))
	if err != nil {
		return fail(err)
	}
	workload.ConfigureProcessShutdown(ctx, cfg.ComputerHub.StreamDrainWindow+computerhub.ShutdownTimeout+shutdownTimeout+5*time.Second, owner)
	coldStart.Advance(ctx)

	opened, err := dbconnect.OpenDSNFromEnv(ctx)
	if err != nil {
		return fail(workload.WithStartupFailureCause(workload.StartupFailureCauseDependencyReadiness, err))
	}
	defer workload.ProcessCleanup(ctx, func() { _ = opened.Client.Close() })
	if err := opened.Client.VerifySchema(ctx); err != nil {
		return fail(workload.WithStartupFailureCause(workload.StartupFailureCauseSchema, fmt.Errorf("schema verification: %w", err)))
	}
	if err := opened.Client.VerifyRuntimeRole(ctx); err != nil {
		return fail(workload.WithStartupFailureCause(workload.StartupFailureCauseDependencyReadiness, err))
	}
	blobConfig, err := blob.LoadConfig()
	if err == nil {
		err = blobConfig.AssertProductionReady()
	}
	if err != nil {
		return fail(workload.WithStartupFailureCause(workload.StartupFailureCauseConfiguration, err))
	}
	blobs, err := blob.Open(ctx, blobConfig)
	if err != nil {
		return fail(workload.WithStartupFailureCause(workload.StartupFailureCauseDependencyReadiness, fmt.Errorf("blob store: %w", err)))
	}
	defer workload.ProcessCleanup(ctx, func() { _ = blobs.Close() })
	coldStart.Advance(ctx)

	httpMetrics := workload.NewHTTPMetrics(ServiceName)
	serviceMetrics := workload.NewRegistry(ServiceName)
	authApp, err := tetralauth.Build(ctx, cfg.Auth, tetralauth.Dependencies{RawDatabase: opened.RawDatabaseForExcludedStores, Logger: logger, RequestMetrics: httpMetrics})
	if err != nil {
		return fail(err)
	}
	defer workload.ProcessCleanup(ctx, authApp.Close)
	apiRouter, err := tetralapi.BuildRouter(ctx, tetralapi.RouterConfig{
		RuntimeClient: opened.Client, VaultKey: cfg.API.VaultKey, DataDir: cfg.API.DataDir,
		Logger: logger, Env: env, BlobStore: blobs, Admission: authApp.Admission, HTTPMetrics: httpMetrics, Metrics: serviceMetrics, Endpoints: endpoints,
	})
	if err != nil {
		return fail(err)
	}
	if closer, ok := apiRouter.(io.Closer); ok {
		defer workload.ProcessCleanup(ctx, func() { _ = closer.Close() })
	}
	streamApp, err := eventstream.Build(ctx, cfg.EventStream, eventstream.Dependencies{Database: opened.Client, Blobs: blobs, Admission: authApp.Admission, Logger: logger, RequestMetrics: httpMetrics})
	if err != nil {
		return fail(err)
	}
	defer workload.ProcessCleanup(ctx, streamApp.Close)
	hubApp, err := computerhub.Build(cfg.ComputerHub, computerhub.Dependencies{Database: opened.Client, Blobs: blobs, Admission: authApp.Admission, Logger: logger, RequestMetrics: httpMetrics})
	if err != nil {
		return fail(err)
	}
	coldStart.Advance(ctx)

	readiness := workload.NewReadiness()
	collectors := []workload.HealthRouterOption{
		workload.WithMetricsCollector("diagnostics", workload.DiagnosticMetrics(logger)),
		workload.WithMetricsCollector("internal_errors", workload.InternalErrorMetrics()),
		workload.WithMetricsCollector("machine_call_results", runtimecontrol.MachineCallResultMetrics()),
		workload.WithMetricsCollector("http", httpMetrics.Collector()),
		workload.WithMetricsCollector("service", serviceMetrics.Collector()),
		workload.WithMetricsCollector("database", workload.DBStatsMetrics("runtime", opened.Client)),
		workload.WithMetricsCollector("auth_token_pruning", authApp.PruningMetrics),
		workload.WithMetricsCollector("auth_api_key_usage", authApp.UsageMetrics),
		workload.WithMetricsCollector("previews", streamApp.PreviewMetrics),
	}
	for name, collector := range hubApp.Collectors {
		collectors = append(collectors, workload.WithMetricsCollector(name, collector))
	}
	everyMinute := math.MaxInt
	disk := diskguard.New(cfg.Disk, nil, logger)
	disk.Check(ctx)
	public := NewHandler(Parts{Auth: authApp.Handler, API: apiRouter, EventStream: streamApp.Handler, ComputerHub: hubApp.Handler, Disk: disk, Quotas: cfg.Quotas,
		Streams: ratelimit.New(ratelimit.Budget{PerMinute: everyMinute, Concurrent: cfg.MaxStreams}, ratelimit.Budget{PerMinute: everyMinute, Concurrent: cfg.MaxWorkspaceStreams})})
	publicListener, err := workload.ListenTCP(net.Listen, cfg.HTTPAddress)
	if err != nil {
		return fail(workload.WithStartupFailureCause(workload.StartupFailureCauseListener, err))
	}
	metricsListener, err := workload.ListenTCP(net.Listen, cfg.MetricsAddress)
	if err != nil {
		_ = publicListener.Close()
		return fail(workload.WithStartupFailureCause(workload.StartupFailureCauseListener, err))
	}
	defer reloadsOnHangUp(ctx, logger, endpoints)()
	readiness.MarkReady()
	return serve(ctx, cfg, logger, readiness, hubApp, disk, httpMetrics.Operations,
		listening{publicListener, cfg.HTTPAddress, EnvHTTPAddress, public, cfg.MaxConnections},
		listening{metricsListener, cfg.MetricsAddress, EnvMetricsAddress, metricsRouter(readiness, disk, endpoints, collectors...), 0})
}

func metricsRouter(readiness *workload.Readiness, disk *diskguard.Guard, endpoints *providerendpoint.Live, collectors ...workload.HealthRouterOption) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("/endpoints", endpoints)
	mux.Handle("/", workload.HealthRouter(readiness, append(collectors, workload.WithMetricsCollector("disk", disk.Metrics))...))
	return mux
}

// reloadsOnHangUp takes the provider endpoints file again at each SIGHUP, which
// tetral-server reload-endpoints sends once this process answers /endpoints.
func reloadsOnHangUp(ctx context.Context, logger *slog.Logger, endpoints *providerendpoint.Live) func() {
	hangUps := make(chan os.Signal, 1)
	signal.Notify(hangUps, syscall.SIGHUP)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case <-ctx.Done():
				return
			case <-hangUps:
				status, err := endpoints.Reload()
				if err != nil {
					workload.WriteFailure(ctx, logger, "provider_endpoints.reload_refused", "config_error", workload.CauseOf(err), "operation", "provider_endpoints.reload", "endpoints.sha256", status.SHA256)
				} else {
					logger.Info("provider_endpoints.reloaded", "operation", "provider_endpoints.reload", "endpoints.sha256", status.SHA256)
				}
			}
		}
	}()
	return func() {
		signal.Stop(hangUps)
		<-done
	}
}

type listening struct {
	listener net.Listener
	address  string
	key      string
	handler  http.Handler
	limit    int
}

func serve(ctx context.Context, cfg Config, logger *slog.Logger, readiness *workload.Readiness, hub *computerhub.Application, disk *diskguard.Guard, metrics *workload.OperationMetrics, listeners ...listening) error {
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	diskDone := make(chan struct{})
	go func() {
		defer close(diskDone)
		disk.Run(runCtx)
	}()
	defer func() { <-diskDone }()
	hubDone := make(chan struct{})
	go func() {
		defer close(hubDone)
		hub.Run(runCtx, readiness.BeginShutdown)
	}()
	defer func() { <-hubDone }()
	results := make(chan error, len(listeners))
	for _, l := range listeners {
		go func() {
			results <- workload.Run(runCtx, workload.Config{
				ServiceName:           ServiceName,
				DeploymentEnvironment: cfg.DeploymentEnvironment,
				ServiceVersion:        cfg.ServiceVersion,
				ListenAddress:         l.address,
				ListenConfigKey:       l.key,
				Listener:              l.listener,
				Handler:               l.handler,
				Readiness:             readiness,
				IdleTimeout:           cfg.IdleTimeout,
				MaxConnections:        l.limit,
				ShutdownTimeout:       hub.ShutdownTimeout,
				Logger:                logger,
				Metrics:               metrics,
			})
		}()
	}
	var firstErr error
	for range listeners {
		if err := <-results; err != nil && firstErr == nil {
			firstErr = err
		}
		cancel()
	}
	return firstErr
}
