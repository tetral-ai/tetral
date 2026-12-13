package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"google.golang.org/grpc"

	"github.com/tetral-ai/tetral/internal/blob"
	"github.com/tetral-ai/tetral/internal/buildinfo"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/dbnotify"
	"github.com/tetral-ai/tetral/internal/incharge"
	"github.com/tetral-ai/tetral/internal/internalgrpc"
	internalgrpcauth "github.com/tetral-ai/tetral/internal/internalgrpc/auth"
	"github.com/tetral-ai/tetral/internal/runtimeapistore"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/sessionrpc"
	"github.com/tetral-ai/tetral/internal/workload"
	agentcontroller "github.com/tetral-ai/tetral/services/agent-controller"
	"github.com/tetral-ai/tetral/services/agent-controller/delivery"
	"github.com/tetral-ai/tetral/services/agent-controller/runtimeapi"
	"github.com/tetral-ai/tetral/services/agent-controller/runtimes"
	"github.com/tetral-ai/tetral/services/agent-controller/upkeep"
)

var runWorkload = workload.Run
var runInternalGRPC = internalgrpc.Run
var openDatabase = func(ctx context.Context, dsn string) (dbconnect.OpenResult, error) {
	return dbconnect.OpenDSN(ctx, dsn, os.Getenv("TETRAL_DATABASE_TLS_CA_PATH"), os.Getenv("TETRAL_DATABASE_TLS_SERVER_NAME"))
}
var newBlobStore = blob.Open
var verifySchema = func(ctx context.Context, client *dbconnect.Client) error { return client.VerifySchema(ctx) }
var listenTCP = net.Listen

type osEnv struct{}

func (osEnv) Getenv(key string) string { return os.Getenv(key) }

func main() {
	if buildinfo.Answers(os.Args[1:], os.Stdout) {
		return
	}
	if err := workload.RunProcess(func(ctx context.Context) error { return run(ctx, osEnv{}) }); err != nil {
		os.Exit(1)
	}
}

type settings struct {
	shared     agentcontroller.Shared
	runtimeAPI runtimeapi.Config
	delivery   delivery.Config
	upkeep     upkeep.Config
	tokenKey   []byte
	blobs      *blob.Config
	role       internalgrpcauth.RoleCredentials
}

func readSettings(env runtimeapi.Env) (settings, error) {
	var read settings
	var err error
	if read.shared, err = agentcontroller.SharedFromEnv(env.Getenv); err != nil {
		return settings{}, err
	}
	if read.runtimeAPI, err = runtimeapi.ConfigFromEnv(env, read.shared); err != nil {
		return settings{}, err
	}
	if read.delivery, err = delivery.ConfigFromEnv(env.Getenv, read.shared); err != nil {
		return settings{}, err
	}
	if read.upkeep, err = upkeep.ConfigFromEnv(env); err != nil {
		return settings{}, err
	}
	if read.tokenKey, err = runtimeapi.RuntimeBindingTokenHMACKeyFromEnv(env); err != nil {
		return settings{}, err
	}
	if read.role, err = internalgrpcauth.CredentialsFromEnv(env); err != nil {
		return settings{}, err
	}
	if read.blobs, err = blob.LoadConfig(); err != nil {
		return settings{}, err
	}
	if err := read.blobs.AssertProductionReady(); err != nil {
		return settings{}, err
	}
	return read, nil
}

func run(ctx context.Context, env runtimeapi.Env) error {
	ctx, stopSignals := signal.NotifyContext(ctx, syscall.SIGINT, syscall.SIGTERM)
	defer stopSignals()
	ctx, stop := context.WithCancelCause(ctx)
	defer stop(nil)
	resourceCtx, cancelResources := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelResources()
	name := agentcontroller.ServiceName
	diagnosticConfig, diagnosticErr := workload.DiagnosticConfigFromEnv(env.Getenv)
	owner := workload.NewProcessLogger(os.Stderr, name, env.Getenv("TETRAL_DEPLOYMENT_ENVIRONMENT"), env.Getenv("TETRAL_SERVICE_VERSION"), diagnosticConfig)
	defer owner.CloseWithBudget()
	logger := owner.Logger
	defer workload.InstallDefaultLogger(logger)()
	coldStart := workload.BeginServiceColdStart(ctx)
	startupFailure := func(cause workload.StartupFailureCause, err error) error {
		return workload.LogStartupFailure(logger, name, workload.WithStartupFailureCause(cause, err))
	}
	if diagnosticErr != nil {
		return startupFailure(workload.StartupFailureCauseConfiguration, diagnosticErr)
	}
	read, err := readSettings(env)
	if err != nil {
		return startupFailure(workload.StartupFailureCauseConfiguration, err)
	}
	lifecycle := read.runtimeAPI.LifecyclePolicy
	workload.ConfigureProcessShutdown(ctx, lifecycle.DrainTimeout+lifecycle.CancelJoinTimeout, owner)
	coldStart.Advance(ctx)

	database, err := openDatabase(resourceCtx, env.Getenv(runtimeapi.EnvDatabaseURL))
	if err != nil {
		return startupFailure(workload.StartupFailureCauseDependencyReadiness, err)
	}
	defer workload.ProcessCleanup(ctx, func() { _ = database.Client.Close() })
	if err := verifySchema(ctx, database.Client); err != nil {
		return startupFailure(workload.StartupFailureCauseSchema, err)
	}
	if err := database.Client.VerifyRuntimeRole(ctx); err != nil {
		return startupFailure(workload.StartupFailureCauseDependencyReadiness, err)
	}
	blobStore, err := newBlobStore(resourceCtx, read.blobs)
	if err != nil {
		return startupFailure(workload.StartupFailureCauseDependencyReadiness, fmt.Errorf("blob store: %w", err))
	}
	defer func() {
		workload.BeginProcessShutdown(ctx)
		if closeErr := blobStore.Close(); closeErr != nil {
			workload.WriteFailure(ctx, logger, "shutdown.resource_close_failed", "blob_store_close_failed", workload.CauseOf(closeErr), "operation", "close_blob_store")
		}
	}()
	inCharge, err := incharge.Register(ctx, database.Client)
	if err != nil {
		return startupFailure(workload.StartupFailureCauseDependencyReadiness, err)
	}
	authority := read.shared.Authority(inCharge)
	checked := inCharge.Database(database.Client)
	ctx = runtimecontrol.ContextWithAuthority(ctx, authority)
	resourceCtx = runtimecontrol.ContextWithAuthority(resourceCtx, authority)

	runtimeClient := runtimes.NewCommandClient(read.role)
	runtimeClient.Policy = read.delivery.CommandPolicy
	defer func() {
		workload.BeginProcessShutdown(ctx)
		if closeErr := runtimeClient.Close(); closeErr != nil {
			workload.WriteFailure(ctx, logger, "shutdown.resource_close_failed", "runtime_command_channels_close_failed", workload.CauseOf(closeErr), "operation", "close_runtime_command_channels")
		}
	}()
	store := runtimeapi.NewServingStore(runtimeapi.ServingStoreDependencies{
		Database:        database.Client,
		Logger:          logger,
		Config:          read.runtimeAPI,
		BindingTokenKey: read.tokenKey,
		Blobs:           blobStore,
	})
	controller, _ := delivery.NewController(delivery.ControllerDependencies{
		Database:    checked,
		Observed:    database.Client,
		Logger:      logger,
		Config:      read.delivery,
		Attachments: blobStore,
		Sender:      runtimeClient,
	})
	metrics := upkeep.NewMetrics()
	resident := upkeep.NewResident(upkeep.Dependencies{
		Database:    checked,
		Blobs:       blobStore,
		Runtime:     runtimeClient,
		Config:      read.upkeep,
		SessionIdle: read.shared.SessionIdleCleanup,
		Metrics:     metrics,
		Logger:      logger,
	})
	coldStart.Advance(ctx)

	loopsCtx, stopLoops := context.WithCancel(resourceCtx)
	var loops sync.WaitGroup
	defer func() {
		workload.BeginProcessShutdown(ctx)
		stopLoops()
		loops.Wait()
	}()
	go func() {
		<-ctx.Done()
		stopLoops()
	}()
	replaced := func(err error) {
		if !errors.Is(err, incharge.ErrReplaced) {
			return
		}
		logger.Warn("agent_controller.replaced",
			slog.String("operation", "agent_controller.incarnation"),
			slog.String("event.kind", "agent_controller.replaced"),
			slog.String("component", name),
		)
		stop(err)
	}
	wake := dbnotify.NewWakeSignal()
	loops.Add(4)
	go func() {
		defer loops.Done()
		_ = dbnotify.RunDeliveryListener(loopsCtx, dbnotify.PostgreSQLNotificationListener{Client: database.Client}, wake, logger)
	}()
	go func() {
		defer loops.Done()
		replaced(controller.Run(loopsCtx, wake))
	}()
	go func() {
		defer loops.Done()
		resident.OnFailure = replaced
		resident.Run(loopsCtx)
	}()
	go func() {
		defer loops.Done()
		if err := store.RunExecutionResultListener(loopsCtx); err != nil && loopsCtx.Err() == nil {
			workload.WriteFailure(ctx, logger, "runtimeapi.execution_result_listener.stopped", "operation_failed", workload.CauseOf(err),
				"operation", "runtimeapi.listen_tool_execution_result",
				"terminal", true,
			)
		}
	}()
	stopAttachmentGC := runtimeapistore.StartTransientAttachmentGC(resourceCtx, store, logger, time.Minute, 100)
	defer workload.ProcessCleanup(ctx, stopAttachmentGC)
	stopImageStoreGC := runtimeapistore.StartAttachmentGC(resourceCtx, store, logger, time.Minute, 100, inCharge.Limit(read.runtimeAPI.AttachmentLifetime))
	defer workload.ProcessCleanup(ctx, stopImageStoreGC)

	err = internalgrpc.RunGRPCWorkload(ctx, env, internalgrpc.GRPCWorkloadParams{
		ServiceName:       name,
		ShutdownTimeout:   lifecycle.DrainTimeout,
		CancelJoinTimeout: lifecycle.CancelJoinTimeout,
		Logger:            logger,
		HTTPListenEnvKey:  agentcontroller.EnvHTTPAddress,
		HTTPListenDefault: ":8080",
		GRPCListenEnvKey:  agentcontroller.EnvGRPCAddress,
		GRPCListenDefault: ":9090",
		Register:          func(server *grpc.Server) { runtimeapi.Register(server, store) },
		MethodAuthorizer:  runtimeapi.MethodAuthorizer,
		ServerOptions: append([]grpc.ServerOption{
			grpc.MaxRecvMsgSize(sessionrpc.MaxAgentControllerGRPCMessageBytes),
			grpc.MaxSendMsgSize(sessionrpc.MaxAgentControllerGRPCMessageBytes),
		}, runtimeapi.AuthorityServerOptions(authority)...),
		DBStatsProvider: database.Client,
		MetricsCollectors: map[string]workload.MetricsCollector{"upkeep": metrics.Collector(), "delivery": controller.Metrics.Collector(),
			"machine_call_results": runtimecontrol.MachineCallResultMetrics()},
		RunWorkload:     runWorkload,
		RunInternalGRPC: runInternalGRPC,
		Listen:          listenTCP,
	})
	if cause := context.Cause(ctx); errors.Is(cause, incharge.ErrReplaced) {
		return cause
	}
	return err
}
