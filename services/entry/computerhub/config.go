package computerhub

import (
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"golang.org/x/mod/semver"

	"github.com/tetral-ai/tetral/internal/drive"
	"github.com/tetral-ai/tetral/internal/workload"
	"github.com/tetral-ai/tetral/services/entry/observability"
)

const ServiceName = observability.ServiceName

const (
	EnvMaxCredentialLifetime = "TETRAL_COMPUTER_HUB_MAX_CREDENTIAL_LIFETIME" //nolint:gosec
	EnvPageTokenKey          = "TETRAL_ENTRY_PAGE_TOKEN_KEY"                 //nolint:gosec
	EnvMinCLIVersion         = "TETRAL_COMPUTER_HUB_MIN_CLI_VERSION"
	EnvRecommendedCLIVersion = "TETRAL_COMPUTER_HUB_RECOMMENDED_CLI_VERSION"
	EnvReplica               = "TETRAL_COMPUTER_HUB_REPLICA"
	EnvStreamMaxAge          = "TETRAL_COMPUTER_HUB_STREAM_MAX_AGE"
	EnvStreamDrainWindow     = "TETRAL_COMPUTER_HUB_STREAM_DRAIN_WINDOW"
	EnvDriveUploadBudget     = "TETRAL_COMPUTER_HUB_DRIVE_UPLOAD_BUDGET_BYTES_PER_MINUTE"
	EnvServerURL             = "TETRAL_COMPUTER_HUB_SERVER_URL"

	DefaultMaxCredentialLifetime = 720 * time.Hour
	DefaultCLIVersion            = "0.0.0"
	DefaultStreamMaxAge          = 30 * time.Minute
	DefaultStreamDrainWindow     = 10 * time.Second

	MaxStreamDrainWindow = 15 * time.Second

	maxReplicaLength = 253

	ShutdownTimeout = 10 * time.Second
)

type Env interface {
	Getenv(string) string
}

type Config struct {
	MaxCredentialLifetime time.Duration

	PageTokenKey []byte

	MinCLIVersion         string
	RecommendedCLIVersion string

	Replica string

	StreamMaxAge time.Duration

	StreamDrainWindow time.Duration

	DriveUploadBudgetBytesPerMinute int64

	ServerURL string
}

func ConfigFromEnv(env Env) (Config, error) {
	if env == nil {
		return Config{}, workload.NewConfigError("environment is required")
	}
	cfg := Config{}
	var err error
	cfg.MaxCredentialLifetime = DefaultMaxCredentialLifetime
	if raw := strings.TrimSpace(env.Getenv(EnvMaxCredentialLifetime)); raw != "" {
		cfg.MaxCredentialLifetime, err = time.ParseDuration(raw)
		if err != nil || cfg.MaxCredentialLifetime <= 0 {
			return Config{}, workload.NewConfigError(EnvMaxCredentialLifetime + " must be a positive duration")
		}
	}
	cfg.PageTokenKey, err = hex.DecodeString(strings.TrimSpace(env.Getenv(EnvPageTokenKey)))
	if err != nil || len(cfg.PageTokenKey) != 32 {
		return Config{}, workload.NewConfigError(EnvPageTokenKey + " must be 32 bytes as 64 hexadecimal characters")
	}
	cfg.MinCLIVersion = valueOrDefault(env.Getenv(EnvMinCLIVersion), DefaultCLIVersion)
	cfg.RecommendedCLIVersion = valueOrDefault(env.Getenv(EnvRecommendedCLIVersion), DefaultCLIVersion)
	for key, version := range map[string]string{EnvMinCLIVersion: cfg.MinCLIVersion, EnvRecommendedCLIVersion: cfg.RecommendedCLIVersion} {
		if !semanticVersion(version) {
			return Config{}, workload.NewConfigError(key + " must be a semantic version such as 1.4.0")
		}
	}
	if semver.Compare("v"+cfg.RecommendedCLIVersion, "v"+cfg.MinCLIVersion) < 0 {
		return Config{}, workload.NewConfigError(EnvRecommendedCLIVersion + " must not be lower than " + EnvMinCLIVersion)
	}
	cfg.Replica = strings.TrimSpace(env.Getenv(EnvReplica))
	if cfg.Replica == "" {
		host, err := os.Hostname()
		if err != nil {
			return Config{}, workload.NewConfigError(EnvReplica + " is unset and the host's name cannot be read")
		}
		cfg.Replica = host
	}
	if cfg.Replica == "" || len(cfg.Replica) > maxReplicaLength {
		return Config{}, workload.NewConfigError(EnvReplica + " must name this replica in 1 to 253 characters")
	}
	if cfg.StreamMaxAge, err = durationOrDefault(env.Getenv(EnvStreamMaxAge), DefaultStreamMaxAge); err != nil {
		return Config{}, workload.NewConfigError(EnvStreamMaxAge + " must be a positive duration")
	}
	cfg.StreamDrainWindow, err = durationOrDefault(env.Getenv(EnvStreamDrainWindow), DefaultStreamDrainWindow)
	if err != nil || cfg.StreamDrainWindow > MaxStreamDrainWindow {
		return Config{}, workload.NewConfigError(EnvStreamDrainWindow + " must be a positive duration of at most 15s")
	}
	cfg.ServerURL = strings.TrimSpace(env.Getenv(EnvServerURL))
	if parsed, err := url.Parse(cfg.ServerURL); err != nil || (parsed.Scheme != "https" && parsed.Scheme != "http") || parsed.Host == "" {
		return Config{}, workload.NewConfigError(EnvServerURL + " must be the absolute http or https Engine base URL")
	}
	cfg.DriveUploadBudgetBytesPerMinute = drive.DefaultUploadBudgetBytesPerMinute
	if raw := strings.TrimSpace(env.Getenv(EnvDriveUploadBudget)); raw != "" {
		cfg.DriveUploadBudgetBytesPerMinute, err = strconv.ParseInt(raw, 10, 64)
		if err != nil || cfg.DriveUploadBudgetBytesPerMinute < drive.MinUploadCount {
			return Config{}, workload.NewConfigError(fmt.Sprintf("%s must be an integer of at least %d", EnvDriveUploadBudget, drive.MinUploadCount))
		}
	}
	return cfg, nil
}

func durationOrDefault(raw string, fallback time.Duration) (time.Duration, error) {
	if raw = strings.TrimSpace(raw); raw == "" {
		return fallback, nil
	}
	value, err := time.ParseDuration(raw)
	if err == nil && value <= 0 {
		err = errors.New("not positive")
	}
	return value, err
}

func semanticVersion(version string) bool {
	core, _, _ := strings.Cut(version, "+")
	core, _, _ = strings.Cut(core, "-")
	return strings.Count(core, ".") == 2 && semver.IsValid("v"+version)
}

func valueOrDefault(value, fallback string) string {
	if value = strings.TrimSpace(value); value == "" {
		return fallback
	}
	return value
}
