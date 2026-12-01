package computerhub

import (
	"context"
	"log/slog"
	"net/http"
	"time"

	"github.com/tetral-ai/tetral/internal/auth"
	"github.com/tetral-ai/tetral/internal/blob"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/drive"
	"github.com/tetral-ai/tetral/internal/httpapi"
	"github.com/tetral-ai/tetral/internal/workload"
)

type Dependencies struct {
	Database       *dbconnect.Client
	Blobs          blob.BlobStore
	Admission      auth.Admitter
	Logger         *slog.Logger
	RequestMetrics httpapi.RequestMetricsRecorder
}

type Application struct {
	Handler         http.Handler
	Collectors      map[string]workload.MetricsCollector
	ShutdownTimeout time.Duration
	events          *InstanceEvents
	requests        *RequestEvents
	streams         *Streams
	drainWindow     time.Duration
}

func Build(cfg Config, deps Dependencies) (*Application, error) {
	if deps.Database == nil {
		return nil, workload.NewConfigError("runtime database client is required")
	}
	logger := deps.Logger
	events := NewInstanceEvents(deps.Database, cfg.RecommendedCLIVersion, logger)
	requests := NewRequestEvents(deps.Database, logger)
	hub := newHubMetrics()
	instances := InstanceRoutes{Database: deps.Database, MaxCredentialLifetime: cfg.MaxCredentialLifetime, PageTokenKey: cfg.PageTokenKey, RecommendedCLIVersion: cfg.RecommendedCLIVersion,
		ServerURL: cfg.ServerURL, Events: events, Requests: requests, Metrics: hub}
	streams := NewStreams(deps.Database, cfg.Replica, cfg.StreamMaxAge, nil, logger, hub)
	drives, err := drive.NewService(deps.Database, deps.Blobs, "")
	if err != nil {
		return nil, workload.NewConfigError("drive service setup failed")
	}
	uploads, err := drive.NewUploadBudget(deps.Database, cfg.DriveUploadBudgetBytesPerMinute, hub.registry)
	if err != nil {
		return nil, workload.NewConfigError("drive upload budget setup failed")
	}
	clients := ClientRoutes{Database: deps.Database, MinCLIVersion: cfg.MinCLIVersion, Streams: streams, Blobs: deps.Blobs,
		Drives: drives, Uploads: uploads}
	return &Application{
		Handler: NewRouter(deps.Admission, WithLogger(logger), WithRequestMetrics(deps.RequestMetrics), WithInstanceRoutes(instances), WithClientRoutes(clients)),
		Collectors: map[string]workload.MetricsCollector{
			"computer_hub":         hub.registry.Collector(),
			"instruction_pressure": instructionPressure(deps.Database),
			"request_pressure":     requestPressure(deps.Database),
		},
		ShutdownTimeout: cfg.StreamDrainWindow + ShutdownTimeout,
		events:          events, requests: requests, streams: streams, drainWindow: cfg.StreamDrainWindow,
	}, nil
}

func (a *Application) Run(ctx context.Context, beginShutdown func()) {
	streamsCtx, stopStreams := context.WithCancel(context.WithoutCancel(ctx))
	defer stopStreams()
	eventsDone, requestsDone, streamsDone := make(chan struct{}), make(chan struct{}), make(chan struct{})
	go func() { _ = a.events.Run(ctx); close(eventsDone) }()
	go func() { _ = a.requests.Run(ctx); close(requestsDone) }()
	go func() { _ = a.streams.Run(streamsCtx); close(streamsDone) }()
	<-ctx.Done()
	beginShutdown()
	a.streams.Drain(streamsCtx, a.drainWindow)
	stopStreams()
	<-eventsDone
	<-requestsDone
	<-streamsDone
}
