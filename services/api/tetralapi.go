package tetralapi

import (
	"context"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"go/parser"
	"go/token"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/tetral-ai/tetral/internal/agent"
	"github.com/tetral-ai/tetral/internal/auth"
	"github.com/tetral-ai/tetral/internal/blob"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/drive"
	"github.com/tetral-ai/tetral/internal/encryption"
	"github.com/tetral-ai/tetral/internal/environment"
	"github.com/tetral-ai/tetral/internal/eventstream"
	"github.com/tetral-ai/tetral/internal/httpapi"
	"github.com/tetral-ai/tetral/internal/session"
	"github.com/tetral-ai/tetral/internal/sessionevent"
	"github.com/tetral-ai/tetral/internal/vault"
	"github.com/tetral-ai/tetral/internal/workload"
)

const (
	envSessionEventBodyByteCap                    = "TETRAL_SESSION_EVENT_BODY_BYTE_CAP"
	envSessionEventMaxEventsPerRequest            = "TETRAL_SESSION_EVENT_MAX_EVENTS_PER_REQUEST"
	envTetralAuthInternalPrincipalPublicKey       = "TETRAL_AUTH_INTERNAL_PRINCIPAL_PUBLIC_KEY_B64"
	envDriveUploadBudgetBytesPerMinute            = "TETRAL_API_DRIVE_UPLOAD_BUDGET_BYTES_PER_MINUTE"
	envAttachmentLifetimeSeconds                  = "TETRAL_API_ATTACHMENT_LIFETIME_SECONDS"
	defaultSessionEventBodyByteCap          int64 = httpapi.SessionEventBodyByteCap
	defaultAttachmentLifetimeSeconds              = 3600
)

type RouterConfig struct {
	RuntimeClient     *dbconnect.Client
	RawDatabase       *sql.DB
	VaultKey          string
	DataDir           string
	Logger            *slog.Logger
	Env               Env
	BlobStore         blob.BlobStore
	PrincipalVerifier *auth.InternalPrincipalVerifier
	HTTPMetrics       *workload.HTTPMetrics
	Metrics           *workload.Registry
}

type ProductionConfig struct {
	VaultKey    string
	DataDir     string
	Logger      *slog.Logger
	Env         Env
	Open        StartupOpenFunc
	HTTPMetrics *workload.HTTPMetrics
	Metrics     *workload.Registry
}

type Application struct {
	Handler http.Handler
	Client  *dbconnect.Client
}

func (a *Application) Close() error {
	if a == nil {
		return nil
	}
	var handlerErr, databaseErr error
	if closer, ok := a.Handler.(io.Closer); ok {
		handlerErr = closer.Close()
	}
	if a.Client != nil {
		databaseErr = a.Client.Close()
	}
	return errors.Join(handlerErr, databaseErr)
}

type StartupDatabase struct {
	OpenResult    dbconnect.OpenResult
	RuntimeClient StartupRuntimeClient
}

type StartupRuntimeClient interface {
	VerifySchema(context.Context) error
	VerifyRuntimeRole(context.Context) error
	Close() error
}

type StartupOpenFunc func(context.Context) (StartupDatabase, error)

func OpenStartupDatabaseFromEnv(ctx context.Context) (StartupDatabase, error) {
	openResult, err := dbconnect.OpenProtectedDSNFromEnv(ctx)
	if err != nil {
		return StartupDatabase{}, err
	}
	return StartupDatabase{OpenResult: openResult, RuntimeClient: openResult.Client}, nil
}

func BuildProductionApplication(ctx context.Context, cfg ProductionConfig) (*Application, error) {
	if err := validatePublicAPIConfig(cfg.VaultKey); err != nil {
		return nil, err
	}
	open := cfg.Open
	if open == nil {
		open = OpenStartupDatabaseFromEnv
	}
	database, err := PrepareStartupDatabase(ctx, open)
	if err != nil {
		return nil, err
	}
	router, err := BuildRouter(ctx, RouterConfig{
		RuntimeClient: database.OpenResult.Client,
		RawDatabase:   database.OpenResult.RawDatabaseForExcludedStores,
		VaultKey:      cfg.VaultKey,
		DataDir:       cfg.DataDir,
		Logger:        cfg.Logger,
		Env:           cfg.Env,
		HTTPMetrics:   cfg.HTTPMetrics,
		Metrics:       cfg.Metrics,
	})
	if err != nil {
		_ = database.OpenResult.Client.Close()
		return nil, err
	}
	return &Application{Handler: router, Client: database.OpenResult.Client}, nil
}

func PrepareStartupDatabase(ctx context.Context, open StartupOpenFunc) (StartupDatabase, error) {
	database, err := open(ctx)
	if err != nil {
		return StartupDatabase{}, workload.WithStartupFailureCause(workload.StartupFailureCauseDependencyReadiness, err)
	}
	if database.RuntimeClient == nil {
		return StartupDatabase{}, fmt.Errorf("runtime database client is required")
	}
	if err := database.RuntimeClient.VerifySchema(ctx); err != nil {
		_ = database.RuntimeClient.Close()
		return StartupDatabase{}, workload.WithStartupFailureCause(workload.StartupFailureCauseSchema, fmt.Errorf("schema verification: %w", err))
	}
	if err := database.RuntimeClient.VerifyRuntimeRole(ctx); err != nil {
		_ = database.RuntimeClient.Close()
		return StartupDatabase{}, workload.WithStartupFailureCause(workload.StartupFailureCauseDependencyReadiness, err)
	}
	return database, nil
}

type osEnv struct{}

func (osEnv) Getenv(key string) string { return os.Getenv(key) }

func BuildRouter(ctx context.Context, cfg RouterConfig) (handler http.Handler, resultErr error) {
	if err := validatePublicAPIConfig(cfg.VaultKey); err != nil {
		return nil, err
	}
	if cfg.RuntimeClient == nil {
		return nil, fmt.Errorf("runtime client is required")
	}
	if cfg.RawDatabase == nil {
		return nil, fmt.Errorf("raw database is required")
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

	principalVerifier := cfg.PrincipalVerifier
	if principalVerifier == nil {
		var err error
		principalVerifier, err = loadInternalPrincipalVerifierFromEnv(cfg.Env)
		if err != nil {
			return nil, fmt.Errorf("internal principal verifier configuration: %w", err)
		}
	}

	runtimeControlConfig, err := loadRuntimeControlConfigFromEnv(cfg.Env)
	if err != nil {
		return nil, fmt.Errorf("runtime control configuration: %w", err)
	}
	uploadBudgetBytesPerMinute, err := loadDriveUploadBudgetFromEnv(cfg.Env)
	if err != nil {
		return nil, err
	}
	if cfg.Metrics == nil {
		cfg.Metrics = workload.NewRegistry("api")
	}
	encryptor, err := encryption.NewAES256GCMEncryptor(cfg.VaultKey)
	if err != nil {
		return nil, err
	}
	eventPageTokenSecret, err := hex.DecodeString(cfg.VaultKey)
	if err != nil {
		return nil, fmt.Errorf("event page token secret: %w", err)
	}
	blobStore, err := buildOptionalBlobStore(ctx, cfg.BlobStore)
	if err != nil {
		return nil, err
	}
	var ownedBlob io.Closer
	if cfg.BlobStore == nil {
		ownedBlob, _ = blobStore.(io.Closer)
	}
	defer func() {
		if resultErr != nil && ownedBlob != nil {
			_ = ownedBlob.Close()
		}
	}()

	agentStore := agent.NewPostgreSQLAgentStore(cfg.RuntimeClient)
	environmentStore := environment.NewPostgreSQLEnvironmentStore(cfg.RuntimeClient)
	vaultStore := vault.NewPostgreSQLVaultStore(cfg.RuntimeClient)
	credentialStore := vault.NewPostgreSQLCredentialStore(cfg.RuntimeClient, encryptor)
	sessionStore := session.NewPostgreSQLSessionStore(
		cfg.RuntimeClient,
		session.WithPageTokenSecret(eventPageTokenSecret),
	)
	environmentService := environment.NewService(environmentStore)
	vaultService := vault.NewService(vaultStore, credentialStore)

	sessionEventService := sessionevent.NewService(
		sessionevent.NewPostgreSQLStore(cfg.RuntimeClient, sessionevent.WithAttachmentBlobs(blobStore)),
		sessionevent.WithLimits(runtimeControlConfig.SessionEventLimits),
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

	agentService := agent.NewService(
		agentStore,
		agent.WithPageTokenSecret(eventPageTokenSecret),
	)
	sessionService := session.NewService(
		agentService,
		vaultService,
		sessionStore,
		encryptor,
	)

	routerOpts := []httpapi.RouterOption{
		httpapi.WithInternalPrincipalVerifier(principalVerifier),
		httpapi.WithAgentHandler(httpapi.NewAgentHandler(agentService)),
		httpapi.WithEnvironmentHandler(httpapi.NewEnvironmentHandler(environmentService)),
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
	router := &ownedRouter{resources: ownedBlob}
	if blobStore != nil {
		driveHandler, stopChanges, err := buildDriveHandler(ctx, cfg, blobStore, uploadBudgetBytesPerMinute, eventPageTokenSecret)
		if err != nil {
			return nil, fmt.Errorf("drives: %w", err)
		}
		router.stop = stopChanges
		routerOpts = append(routerOpts, httpapi.WithDriveHandler(driveHandler))
	}
	router.Handler = httpapi.NewRouter(httpapi.NewSessionHandler(sessionService), "", routerOpts...)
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
	resources io.Closer
	closeOnce sync.Once
	closeErr  error
}

func (r *ownedRouter) Close() error {
	r.closeOnce.Do(func() {
		if r.stop != nil {
			r.stop()
		}
		if r.resources != nil {
			r.closeErr = r.resources.Close()
		}
	})
	return r.closeErr
}

func asStartupConfigError(err error) error {
	if err == nil {
		return nil
	}
	if _, ok := workload.AsConfigError(err); ok {
		return err
	}
	return workload.NewConfigError(err.Error())
}

func validatePublicAPIConfig(vaultKey string) error {
	return ValidateVaultKey(vaultKey)
}

func loadInternalPrincipalVerifierFromEnv(env Env) (*auth.InternalPrincipalVerifier, error) {
	raw := env.Getenv(envTetralAuthInternalPrincipalPublicKey)
	if raw == "" {
		return nil, workload.NewConfigError(envTetralAuthInternalPrincipalPublicKey + " is required")
	}
	verifier, err := auth.NewInternalPrincipalVerifierFromBase64(raw)
	if err != nil {
		return nil, asStartupConfigError(err)
	}
	return verifier, nil
}

func buildOptionalBlobStore(ctx context.Context, suppliedBlobStore blob.BlobStore) (blob.BlobStore, error) {
	if suppliedBlobStore != nil {
		return suppliedBlobStore, nil
	}
	if !blob.ConfigPresent() {
		return nil, nil
	}
	cfg, err := blob.LoadConfig()
	if err != nil {
		return nil, asStartupConfigError(err)
	}
	if err := cfg.AssertProductionReady(); err != nil {
		return nil, asStartupConfigError(err)
	}
	blobStore, err := blob.NewProtectedS3BlobStore(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("blob store: %w", err)
	}
	return blobStore, nil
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

func loadRequiredPositiveInt(env Env, key string) (int, error) { //nolint:unused // Scanned by startup error inventory tests.
	raw := env.Getenv(key)
	if raw == "" {
		return 0, workload.NewConfigError(key + " is required")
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
	if err := os.MkdirAll(path, 0700); err != nil { //nolint:gosec // path is service config, validated by deployment ownership.
		return fmt.Errorf("create data dir: %w", workload.WithoutPaths(err))
	}
	info, err := os.Stat(path) //nolint:gosec // path is service config, validated by deployment ownership.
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

func AssertNoOldWorkerImports(dir string) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(token.NewFileSet(), filepath.Join(dir, name), nil, parser.ImportsOnly)
		if err != nil {
			return err
		}
		for _, imported := range file.Imports {
			value := strings.Trim(imported.Path.Value, `"`)
			for _, forbidden := range []string{
				"github.com/tetral-ai/tetral/internal/" + "worker",
				"github.com/tetral-ai/tetral/internal/" + "workerlaunch",
			} {
				if strings.HasPrefix(value, forbidden) {
					return fmt.Errorf("%s imports removed worker package %s", name, value)
				}
			}
		}
	}
	return nil
}
