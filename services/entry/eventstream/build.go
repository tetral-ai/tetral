package eventstream

import (
	"context"
	"log/slog"
	"net/http"

	"github.com/tetral-ai/tetral/internal/auth"
	"github.com/tetral-ai/tetral/internal/blob"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	internaleventstream "github.com/tetral-ai/tetral/internal/eventstream"
	"github.com/tetral-ai/tetral/internal/httpapi"
	"github.com/tetral-ai/tetral/internal/workload"
)

type Config struct {
	Stream      StreamConfig
	NATS        NATSConfig
	Attachments AttachmentConfig
}

func ConfigFromEnv(getenv func(string) string) (Config, error) {
	stream, err := StreamConfigFromEnv(getenv)
	if err != nil {
		return Config{}, workload.NewConfigError(err.Error())
	}
	nats, err := NATSConfigFromEnv(getenv)
	if err != nil {
		return Config{}, err
	}
	attachments, err := AttachmentConfigFromEnv(getenv)
	if err != nil {
		return Config{}, workload.NewConfigError(err.Error())
	}
	return Config{Stream: stream, NATS: nats, Attachments: attachments}, nil
}

type Dependencies struct {
	Database       *dbconnect.Client
	Blobs          blob.BlobStore
	Admission      auth.Admitter
	Logger         *slog.Logger
	RequestMetrics httpapi.RequestMetricsRecorder
}

type Application struct {
	Handler        http.Handler
	PreviewMetrics workload.MetricsCollector
	closers        []func()
}

func (a *Application) Close() {
	for i := len(a.closers) - 1; i >= 0; i-- {
		a.closers[i]()
	}
}

func Build(ctx context.Context, cfg Config, deps Dependencies) (*Application, error) {
	app := &Application{}
	reader := internaleventstream.NewPostgreSQLReader(deps.Database, internaleventstream.WithAttachments(deps.Blobs, cfg.Attachments.Lifetime))
	idleChecks := NewIdleCoalescer(reader, cfg.Stream.PollInterval, deps.Logger)
	app.closers = append(app.closers, idleChecks.Close)
	previewMetrics := NewPreviewMetrics()
	var previewHub *PreviewHub
	if cfg.NATS.Enabled() {
		transport, err := NewNATSPreviewTransport(ctx, cfg.NATS, cfg.Stream, previewMetrics, deps.Logger)
		if err != nil {
			app.Close()
			return nil, err
		}
		app.closers = append(app.closers, transport.Close)
		previewHub, err = NewPreviewHub(transport, cfg.Stream, previewMetrics)
		if err != nil {
			app.Close()
			return nil, err
		}
		app.closers = append(app.closers, previewHub.Close)
	}
	app.Handler = NewRouter(reader, deps.Admission, WithLogger(deps.Logger), WithRequestMetrics(deps.RequestMetrics), WithStreamConfig(cfg.Stream),
		WithStreamShutdownContext(ctx), WithIdleCoalescer(idleChecks), WithPreviewHub(previewHub), WithPreviewMetrics(previewMetrics))
	app.PreviewMetrics = previewMetrics.Collector()
	return app, nil
}
