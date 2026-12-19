package tetralapi

import (
	"context"
	"encoding/hex"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/tetral-ai/tetral/internal/agent"
	"github.com/tetral-ai/tetral/internal/auth"
	"github.com/tetral-ai/tetral/internal/blob"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/drive"
	"github.com/tetral-ai/tetral/internal/encryption"
	"github.com/tetral-ai/tetral/internal/eventstream"
	"github.com/tetral-ai/tetral/internal/httpapi"
	"github.com/tetral-ai/tetral/internal/providerendpoint"
	"github.com/tetral-ai/tetral/internal/session"
	"github.com/tetral-ai/tetral/internal/sessionevent"
	"github.com/tetral-ai/tetral/internal/vault"
	"github.com/tetral-ai/tetral/internal/workload"
	"github.com/tetral-ai/tetral/services/entry/observability"
)

const (
	envSessionEventBodyByteCap               = "TETRAL_SESSION_EVENT_BODY_BYTE_CAP"
	envSessionEventMaxEventsPerRequest       = "TETRAL_SESSION_EVENT_MAX_EVENTS_PER_REQUEST"
	envDriveUploadBudgetBytesPerMinute       = "TETRAL_API_DRIVE_UPLOAD_BUDGET_BYTES_PER_MINUTE"
	envAttachmentLifetimeSeconds             = "TETRAL_API_ATTACHMENT_LIFETIME_SECONDS"
	defaultSessionEventBodyByteCap     int64 = httpapi.SessionEventBodyByteCap
	defaultAttachmentLifetimeSeconds         = 3600
)

type RouterConfig struct {
	RuntimeClient *dbconnect.Client
	VaultKey      string
	DataDir       string
	Logger        *slog.Logger
	Env           Env
	BlobStore     blob.BlobStore
	Admission     auth.Admitter
	HTTPMetrics   *workload.HTTPMetrics
	Metrics       *workload.Registry
	Endpoints     *providerendpoint.Live
}

type osEnv struct{}

func (osEnv) Getenv(key string) string { return os.Getenv(key) }

func BuildRouter(ctx context.Context, cfg RouterConfig) (http.Handler, error) {
	if err := validatePublicAPIConfig(cfg.VaultKey); err != nil {
		return nil, err
	}
	if cfg.RuntimeClient == nil {
		return nil, fmt.Errorf("runtime client is required")
	}
	if cfg.DataDir == "" {
		cfg.DataDir = "/var/tetral"
	}
	if err := EnsureDataDir(cfg.DataDir); err != nil {
		return nil, err
	}
	if cfg.Env == nil {
		cfg.Env = osEnv{}
	}

	if cfg.Admission == nil {
		return nil, fmt.Errorf("admission is required")
	}
	if cfg.BlobStore == nil {
		return nil, fmt.Errorf("blob store is required")
	}

	runtimeControlConfig, err := loadRuntimeControlConfigFromEnv(cfg.Env)
	if err != nil {
		return nil, fmt.Errorf("runtime control configuration: %w", err)
	}
	uploadBudgetBytesPerMinute, err := loadDriveUploadBudgetFromEnv(cfg.Env)
	if err != nil {
		return nil, err
	}
	endpoints := cfg.Endpoints
	if endpoints == nil {
		if endpoints, err = providerendpoint.Open(cfg.Env.Getenv(providerendpoint.Setting)); err != nil {
			return nil, err
		}
	}
	if cfg.Metrics == nil {
		cfg.Metrics = workload.NewRegistry(observability.ServiceName)
	}
	encryptor, err := encryption.NewAES256GCMEncryptor(cfg.VaultKey)
	if err != nil {
		return nil, err
	}
	eventPageTokenSecret, err := hex.DecodeString(cfg.VaultKey)
	if err != nil {
		return nil, fmt.Errorf("event page token secret: %w", err)
	}
	blobStore := cfg.BlobStore

	agentStore := agent.NewPostgreSQLAgentStore(cfg.RuntimeClient)
	vaultStore := vault.NewPostgreSQLVaultStore(cfg.RuntimeClient)
	credentialStore := vault.NewPostgreSQLCredentialStore(cfg.RuntimeClient, encryptor)
	sessionStore := session.NewPostgreSQLSessionStore(
		cfg.RuntimeClient,
		session.WithPageTokenSecret(eventPageTokenSecret),
	)
	vaultService := vault.NewService(vaultStore, credentialStore, vault.WithEndpoints(endpoints))

	agentService := agent.NewService(
		agentStore,
		agent.WithPageTokenSecret(eventPageTokenSecret),
	)
	sessionService := session.NewService(agentService, vaultService, sessionStore, session.WithEndpoints(endpoints))

	sessionEventService := sessionevent.NewService(
		sessionevent.NewPostgreSQLStore(cfg.RuntimeClient, sessionevent.WithAttachmentBlobs(blobStore)),
		sessionevent.WithLimits(runtimeControlConfig.SessionEventLimits),
		sessionevent.WithModelOutOfTheLineup(sessionService.ModelOutOfTheLineup),
	)
	eventReader := eventstream.NewPostgreSQLReader(
		cfg.RuntimeClient,
		eventstream.WithPageTokenSecret(eventPageTokenSecret),
		eventstream.WithAttachments(blobStore, runtimeControlConfig.AttachmentLifetime),
		eventstream.WithRenderedBytes(int(runtimeControlConfig.SessionEventBodyByteCap)),
	)
	sessionEventHandler := httpapi.NewSessionEventHandler(
		sessionEventService,
		httpapi.WithSessionEventBodyByteCap(runtimeControlConfig.SessionEventBodyByteCap),
		httpapi.WithSessionEventLimits(runtimeControlConfig.SessionEventLimits),
		httpapi.WithSessionEventPayloadRenderer(eventReader.RenderPayload),
	)
	sessionEventListHandler := eventstream.NewListHandler(eventReader)

	routerOpts := []httpapi.RouterOption{
		httpapi.WithAdmission(cfg.Admission),
		httpapi.WithAgentHandler(httpapi.NewAgentHandler(agentService)),
		httpapi.WithVaultHandler(httpapi.NewVaultHandler(vaultService)),
		httpapi.WithSessionEventHandler(sessionEventHandler),
		httpapi.WithSessionEventListHandler(sessionEventListHandler),
	}
	if cfg.HTTPMetrics != nil {
		routerOpts = append(routerOpts, httpapi.WithRequestMetrics(cfg.HTTPMetrics))
	}
	if cfg.Logger != nil {
		routerOpts = append(routerOpts, httpapi.WithLogger(cfg.Logger))
	}
	router := &ownedRouter{}
	driveHandler, stopChanges, err := buildDriveHandler(ctx, cfg, blobStore, uploadBudgetBytesPerMinute, eventPageTokenSecret)
	if err != nil {
		return nil, fmt.Errorf("drives: %w", err)
	}
	router.stop = stopChanges
	routerOpts = append(routerOpts, httpapi.WithDriveHandler(driveHandler))
	router.Handler = httpapi.NewRouter(httpapi.NewSessionHandler(sessionService), routerOpts...)
	return router, nil
}

func buildDriveHandler(ctx context.Context, cfg RouterConfig, blobStore blob.BlobStore, uploadBudgetBytesPerMinute int64, pageTokenSecret []byte) (*httpapi.DriveHandler, func(), error) {
	drives, err := drive.NewService(cfg.RuntimeClient, blobStore, cfg.DataDir)
	if err != nil {
		return nil, nil, err
	}
	budget, err := drive.NewUploadBudget(cfg.RuntimeClient, uploadBudgetBytesPerMinute, cfg.Metrics)
	if err != nil {
		return nil, nil, err
	}
	changes := httpapi.NewDriveChanges(cfg.RuntimeClient, drives, cfg.Logger)
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = changes.Run(ctx)
	}()
	stop := func() {
		cancel()
		<-done
	}
	return httpapi.NewDriveHandler(drives, budget, changes, pageTokenSecret), stop, nil
}

type ownedRouter struct {
	http.Handler
	stop      func()
	closeOnce sync.Once
}

func (r *ownedRouter) Close() error {
	r.closeOnce.Do(r.stop)
	return nil
}

func validatePublicAPIConfig(vaultKey string) error {
	return ValidateVaultKey(vaultKey)
}

type runtimeControlConfig struct {
	SessionEventBodyByteCap int64
	MaxEventsPerRequest     int
	SessionEventLimits      sessionevent.Limits
	AttachmentLifetime      time.Duration
}

func loadRuntimeControlConfigFromEnv(env Env) (runtimeControlConfig, error) {
	config := defaultRuntimeControlConfig()
	var err error
	if config.SessionEventBodyByteCap, err = loadPositiveInt64(env, envSessionEventBodyByteCap, config.SessionEventBodyByteCap); err != nil {
		return runtimeControlConfig{}, err
	}
	if config.MaxEventsPerRequest, err = loadPositiveInt(env, envSessionEventMaxEventsPerRequest, config.MaxEventsPerRequest); err != nil {
		return runtimeControlConfig{}, err
	}
	lifetimeSeconds, err := loadPositiveInt(env, envAttachmentLifetimeSeconds, defaultAttachmentLifetimeSeconds)
	if err != nil {
		return runtimeControlConfig{}, err
	}
	config.AttachmentLifetime = time.Duration(lifetimeSeconds) * time.Second
	config.SessionEventLimits = sessionevent.Limits{
		MaxEventsPerRequest: config.MaxEventsPerRequest,
	}
	return config, nil
}

func loadDriveUploadBudgetFromEnv(env Env) (int64, error) {
	raw := env.Getenv(envDriveUploadBudgetBytesPerMinute)
	if raw == "" {
		return drive.DefaultUploadBudgetBytesPerMinute, nil
	}
	value, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || value < drive.MinUploadCount {
		return 0, workload.NewConfigError(fmt.Sprintf("%s must be an integer of at least %d", envDriveUploadBudgetBytesPerMinute, drive.MinUploadCount))
	}
	return value, nil
}

func defaultRuntimeControlConfig() runtimeControlConfig {
	limits := sessionevent.DefaultLimits()
	return runtimeControlConfig{
		SessionEventBodyByteCap: defaultSessionEventBodyByteCap,
		MaxEventsPerRequest:     limits.MaxEventsPerRequest,
		SessionEventLimits:      limits,
		AttachmentLifetime:      defaultAttachmentLifetimeSeconds * time.Second,
	}
}

func loadPositiveInt(env Env, key string, defaultValue int) (int, error) {
	raw := env.Getenv(key)
	if raw == "" {
		return defaultValue, nil
	}
	value, err := strconv.Atoi(raw)
	if err != nil || value <= 0 {
		return 0, workload.NewConfigError(fmt.Sprintf("%s must be a positive integer", key))
	}
	return value, nil
}

func loadPositiveInt64(env Env, key string, defaultValue int64) (int64, error) {
	raw := env.Getenv(key)
	if raw == "" {
		return defaultValue, nil
	}
	value, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || value <= 0 {
		return 0, workload.NewConfigError(fmt.Sprintf("%s must be a positive integer", key))
	}
	return value, nil
}

func EnsureDataDir(path string) error {
	if err := os.MkdirAll(path, 0700); err != nil { //nolint:gosec
		return fmt.Errorf("create data dir: %w", workload.WithoutPaths(err))
	}
	info, err := os.Stat(path) //nolint:gosec
	if err != nil {
		return fmt.Errorf("stat data dir: %w", workload.WithoutPaths(err))
	}
	if info.Mode().Perm()&0077 != 0 {
		return workload.NewConfigError(fmt.Sprintf("ENGINE_DATA_DIR directory has mode %04o; must not be group/other accessible", info.Mode().Perm()))
	}
	return nil
}

func ValidateVaultKey(key string) error {
	if key == "" {
		return workload.NewConfigError("ENGINE_VAULT_KEY environment variable is required")
	}
	if len(key) != 64 {
		return workload.NewConfigError(fmt.Sprintf("ENGINE_VAULT_KEY must be 64 hex characters (32 bytes), got %d characters", len(key)))
	}
	if _, err := hex.DecodeString(key); err != nil {
		return workload.NewConfigError("ENGINE_VAULT_KEY must be 64 hexadecimal characters (32 bytes); it contains non-hexadecimal characters")
	}
	return nil
}
