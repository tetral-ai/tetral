package main

import (
	"context"
	"net"
	"os"
	"os/signal"
	"sync"
	"syscall"

	"github.com/tetral-ai/tetral/internal/blob"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/internalgrpc"
	internalgrpcauth "github.com/tetral-ai/tetral/internal/internalgrpc/auth"
	"github.com/tetral-ai/tetral/internal/queue"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/workload"
	jobrunner "github.com/tetral-ai/tetral/services/job-runner"
	queuev1 "github.com/tetral-ai/tetral/services/queue/gen/tetral/queue/v1"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

var runWorkload = workload.Run
var listenTCP = net.Listen
var openDatabase = func(ctx context.Context, _ string, dsn string) (dbconnect.OpenResult, error) {
	return dbconnect.OpenDSN(ctx, dsn, os.Getenv("TETRAL_DATABASE_TLS_CA_PATH"), os.Getenv("TETRAL_DATABASE_TLS_SERVER_NAME"))
}
var verifySchema = func(ctx context.Context, client *dbconnect.Client) error { return client.VerifySchema(ctx) }
var openBlobStore = blob.Open
var newRunner = jobrunner.NewRunner

type osEnv struct{}

func (osEnv) Getenv(key string) string { return os.Getenv(key) }

func main() {
	if err := workload.RunProcess(func(ctx context.Context) error { return run(ctx, osEnv{}) }); err != nil {
		os.Exit(1)
	}
}

func run(ctx context.Context, env jobrunner.Env) error {
	ctx, stopSignals := signal.NotifyContext(ctx, syscall.SIGINT, syscall.SIGTERM)
	defer stopSignals()
	diagnosticConfig, err := workload.DiagnosticConfigFromEnv(env.Getenv)
	owner := workload.NewProcessLogger(os.Stderr, jobrunner.ServiceNameJobRunner, env.Getenv("TETRAL_DEPLOYMENT_ENVIRONMENT"), env.Getenv("TETRAL_SERVICE_VERSION"), diagnosticConfig)
	defer owner.CloseWithBudget()
	logger := owner.Logger
	defer workload.InstallDefaultLogger(logger)()
	coldStart := workload.BeginServiceColdStart(ctx)
	if err != nil {
		return workload.LogStartupFailure(logger, jobrunner.ServiceNameJobRunner, workload.WithStartupFailureCause(workload.StartupFailureCauseConfiguration, err))
	}
	cfg, err := jobrunner.JobRunnerConfigFromEnv(env)
	if err != nil {
		return workload.LogStartupFailure(logger, jobrunner.ServiceNameJobRunner, workload.WithStartupFailureCause(workload.StartupFailureCauseConfiguration, err))
	}
	workload.ConfigureProcessShutdown(ctx, cfg.DrainTimeout+cfg.CancelJoinTimeout, owner)
	coldStart.Advance(ctx)
	database, err := openDatabase(ctx, jobrunner.EnvDatabaseURL, cfg.DatabaseURL)
	if err != nil {
		return workload.LogStartupFailure(logger, jobrunner.ServiceNameJobRunner, workload.WithStartupFailureCause(workload.StartupFailureCauseDependencyReadiness, err))
	}
	defer workload.ProcessCleanup(ctx, func() { _ = database.Client.Close() })
	if err := verifySchema(ctx, database.Client); err != nil {
		return workload.LogStartupFailure(logger, jobrunner.ServiceNameJobRunner, workload.WithStartupFailureCause(workload.StartupFailureCauseSchema, err))
	}
	if err := database.Client.VerifyRuntimeRole(ctx); err != nil {
		return workload.LogStartupFailure(logger, jobrunner.ServiceNameJobRunner, workload.WithStartupFailureCause(workload.StartupFailureCauseDependencyReadiness, err))
	}
	credentials, err := internalgrpcauth.CredentialsFromEnv(env)
	if err != nil {
		return workload.LogStartupFailure(logger, jobrunner.ServiceNameJobRunner, workload.WithStartupFailureCause(workload.StartupFailureCauseConfiguration, err))
	}
	ctx = runtimecontrol.ContextWithAuthority(ctx, cfg.Authority())
	commandClient := jobrunner.NewRuntimeCommandClient(credentials)
	commandClient.Policy = cfg.CommandPolicy
	defer func() {
		workload.BeginProcessShutdown(ctx)
		if closeErr := commandClient.Close(); closeErr != nil {
			workload.WriteFailure(ctx, logger, "shutdown.resource_close_failed", "runtime_command_channels_close_failed", workload.CauseOf(closeErr), "operation", "close_runtime_command_channels")
		}
	}()
	listener, err := listenTCP("tcp", cfg.HTTPAddress)
	if err != nil {
		return workload.LogStartupFailure(logger, jobrunner.ServiceNameJobRunner, workload.WithStartupFailureCause(workload.StartupFailureCauseListener, err))
	}
	defer workload.ProcessCleanup(ctx, func() { _ = listener.Close() })
	dialOptions := append([]grpc.DialOption{}, internalgrpc.QueueRPCDialOptions()...)
	dialOptions = append(dialOptions, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithPerRPCCredentials(credentials))
	queueConn, err := grpc.NewClient(cfg.QueueGRPCAddress, dialOptions...)
	if err != nil {
		return workload.LogStartupFailure(logger, jobrunner.ServiceNameJobRunner, workload.WithStartupFailureCause(workload.StartupFailureCauseDependencyReadiness, err))
	}
	defer workload.ProcessCleanup(ctx, func() { _ = queueConn.Close() })
	blobConfig, err := blob.LoadConfig()
	if err != nil {
		return workload.LogStartupFailure(logger, jobrunner.ServiceNameJobRunner, workload.WithStartupFailureCause(workload.StartupFailureCauseConfiguration, err))
	}
	if err := blobConfig.AssertProductionReady(); err != nil {
		return workload.LogStartupFailure(logger, jobrunner.ServiceNameJobRunner, workload.WithStartupFailureCause(workload.StartupFailureCauseConfiguration, err))
	}
	blobStore, err := openBlobStore(ctx, blobConfig)
	if err != nil {
		return workload.LogStartupFailure(logger, jobrunner.ServiceNameJobRunner, workload.WithStartupFailureCause(workload.StartupFailureCauseDependencyReadiness, err))
	}
	defer func() {
		workload.BeginProcessShutdown(ctx)
		if closeErr := blobStore.Close(); closeErr != nil {
			workload.WriteFailure(ctx, logger, "shutdown.resource_close_failed", "blob_store_close_failed", workload.CauseOf(closeErr), "operation", "close_blob_store")
		}
	}()
	coldStart.Advance(ctx)
	readiness := workload.NewReadiness()
	readiness.MarkReady()
	runner, _ := newRunner(jobrunner.RunnerDependencies{
		Database:    database.Client,
		Logger:      logger,
		Config:      cfg,
		Attachments: blobStore,
		Queue:       jobrunner.QueueClientFromGRPC(queuev1.NewQueueServiceClient(queueConn)),
		Sender:      commandClient,
	})
	acquisitionCtx, closeAcquisition := context.WithCancel(ctx)
	defer closeAcquisition()
	var loopWorkers sync.WaitGroup
	defer func() {
		workload.BeginProcessShutdown(ctx)
		closeAcquisition()
		loopWorkers.Wait()
	}()
	queueWake := queue.NewWakeSignal()
	loopWorkers.Add(1)
	go func() {
		defer loopWorkers.Done()
		_ = queue.RunNotificationListener(acquisitionCtx, queue.PostgreSQLNotificationListener{Client: database.Client}, queue.ConsumerClassJobRunner, queueWake, logger)
	}()
	loopWorkers.Add(1)
	go func() {
		defer loopWorkers.Done()
		_ = jobrunner.RunJobRunnerLoop(acquisitionCtx, runner, logger, queueWake)
	}()
	httpMetrics := workload.NewHTTPMetrics("job-runner")
	return runWorkload(ctx, workload.Config{
		ServiceName:           jobrunner.ServiceNameJobRunner,
		DeploymentEnvironment: cfg.DeploymentEnvironment,
		ServiceVersion:        cfg.ServiceVersion,
		ListenAddress:         cfg.HTTPAddress,
		ListenConfigKey:       jobrunner.EnvJobRunnerHTTPAddress,
		Listener:              listener,
		Metrics:               httpMetrics.Operations,
		Handler: workload.HealthRouter(readiness,
			workload.WithMetricsCollector("http", httpMetrics.Collector()),
			workload.WithMetricsCollector("diagnostics", workload.DiagnosticMetrics(logger)),
			workload.WithMetricsCollector("database", workload.DBStatsMetrics("runtime", database.Client)),
		),
		Readiness: readiness,
		Logger:    logger,
	})
}
