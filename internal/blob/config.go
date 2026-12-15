package blob

import (
	"errors"
	"math"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	EnvDeleteTimeoutMS   = "TETRAL_BLOB_DELETE_TIMEOUT_MS"
	DefaultDeleteTimeout = 30 * time.Second
	EnvStallTimeoutMS    = "TETRAL_BLOB_STALL_TIMEOUT_MS"
	DefaultStallTimeout  = 30 * time.Second
	EnvEndpoint          = "TETRAL_BLOB_ENDPOINT"
	EnvRegion            = "TETRAL_BLOB_REGION"
	EnvBucket            = "TETRAL_BLOB_BUCKET"
	EnvAccessKey         = "TETRAL_BLOB_ACCESS_KEY"
	EnvSecretKey         = "TETRAL_BLOB_SECRET_KEY" //nolint:gosec
	EnvAllowInsecure     = "TETRAL_BLOB_ALLOW_INSECURE"
	EnvLocalTestMode     = "TETRAL_BLOB_LOCAL_TEST_MODE"
	EnvTLSCAPath         = "TETRAL_BLOB_TLS_CA_PATH"
	EnvTLSServerName     = "TETRAL_BLOB_TLS_SERVER_NAME"
	maxEndpointLength    = 4096
)

type Config struct {
	Directory     string
	DeleteTimeout time.Duration
	StallTimeout  time.Duration
	Endpoint      string
	Region        string
	Bucket        string
	AccessKey     string
	SecretKey     string
	SessionToken  string
	AllowInsecure bool
	LocalTestMode bool
	TLSCAPath     string
	TLSServerName string
}

func LoadConfig() (*Config, error) {
	deleteTimeout, err := ParseDeleteTimeoutMS(os.Getenv(EnvDeleteTimeoutMS))
	if err != nil {
		return nil, err
	}
	stallTimeout, err := parseTimeoutMS(EnvStallTimeoutMS, os.Getenv(EnvStallTimeoutMS), DefaultStallTimeout)
	if err != nil {
		return nil, err
	}
	cfg := &Config{
		Directory:     os.Getenv(EnvDirectory),
		DeleteTimeout: deleteTimeout,
		StallTimeout:  stallTimeout,
		Endpoint:      os.Getenv(EnvEndpoint),
		Region:        os.Getenv(EnvRegion),
		Bucket:        os.Getenv(EnvBucket),
		AccessKey:     os.Getenv(EnvAccessKey),
		SecretKey:     os.Getenv(EnvSecretKey),
		AllowInsecure: os.Getenv(EnvAllowInsecure) == "true",
		LocalTestMode: os.Getenv(EnvLocalTestMode) == "true",
		TLSCAPath:     os.Getenv(EnvTLSCAPath),
		TLSServerName: os.Getenv(EnvTLSServerName),
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return cfg, nil
}

func (c *Config) Validate() error {
	if c == nil {
		return &ConfigError{Message: "blob: configuration is nil"}
	}
	if c.DeleteTimeout < 0 {
		return &ConfigError{Message: "blob: " + EnvDeleteTimeoutMS + " must be a positive integer"}
	}
	if c.StallTimeout < 0 {
		return &ConfigError{Message: "blob: " + EnvStallTimeoutMS + " must be a positive integer"}
	}
	if c.Directory != "" {
		if c.Endpoint != "" || c.Bucket != "" || c.AccessKey != "" || c.SecretKey != "" {
			return &ConfigError{Message: "blob: " + EnvDirectory + " excludes the S3 settings"}
		}
		return nil
	}
	if strings.TrimSpace(c.Region) == "" {
		return &ConfigError{Message: "blob: " + EnvRegion + " is required"}
	}
	if strings.TrimSpace(c.Bucket) == "" {
		return &ConfigError{Message: "blob: " + EnvBucket + " is required"}
	}
	if strings.TrimSpace(c.AccessKey) == "" {
		return &ConfigError{Message: "blob: " + EnvAccessKey + " is required"}
	}
	if strings.TrimSpace(c.SecretKey) == "" {
		return &ConfigError{Message: "blob: " + EnvSecretKey + " is required"}
	}
	if c.Endpoint != "" {
		if err := validateEndpointURL(c.Endpoint, c.AllowInsecure, c.LocalTestMode); err != nil {
			return err
		}
	}
	return nil
}

func validateEndpointURL(raw string, allowInsecure, localTestMode bool) error {
	if utf8.RuneCountInString(raw) > maxEndpointLength {
		return &ConfigError{Message: "blob: " + EnvEndpoint + " is too long"}
	}
	parsed, err := url.Parse(raw)
	if err != nil {
		return &ConfigError{Message: "blob: " + EnvEndpoint + " is not a valid URL"}
	}
	if parsed.Scheme == "" {
		return &ConfigError{Message: "blob: " + EnvEndpoint + " must include a scheme (https://)"}
	}
	if parsed.User != nil {
		return &ConfigError{Message: "blob: " + EnvEndpoint + " must not include embedded credentials"}
	}
	if parsed.RawQuery != "" || parsed.ForceQuery {
		return &ConfigError{Message: "blob: " + EnvEndpoint + " must not include a query string"}
	}
	if parsed.Fragment != "" || parsed.RawFragment != "" {
		return &ConfigError{Message: "blob: " + EnvEndpoint + " must not include a fragment"}
	}
	if parsed.Host == "" {
		return &ConfigError{Message: "blob: " + EnvEndpoint + " must include a host"}
	}
	switch parsed.Scheme {
	case "https":
		return nil
	case "http":
		if !allowInsecure {
			return &ConfigError{Message: "blob: " + EnvEndpoint + " must use https; set " + EnvAllowInsecure + "=true and " + EnvLocalTestMode + "=true to opt in to http for local/test"}
		}
		if !localTestMode {
			return &ConfigError{Message: "blob: " + EnvAllowInsecure + " requires " + EnvLocalTestMode + "=true; production must use https"}
		}
		return nil
	default:
		return &ConfigError{Message: "blob: " + EnvEndpoint + " scheme is not supported; use https"}
	}
}

func (c *Config) AssertProductionReady() error {
	if c == nil {
		return errors.New("blob: configuration is nil")
	}
	if c.AllowInsecure && !c.LocalTestMode {
		return &ConfigError{Message: "blob: " + EnvAllowInsecure + " requires " + EnvLocalTestMode + "=true; production must reject insecure transport"}
	}
	return nil
}

func ParseDeleteTimeoutMS(raw string) (time.Duration, error) {
	return parseTimeoutMS(EnvDeleteTimeoutMS, raw, DefaultDeleteTimeout)
}

func parseTimeoutMS(name, raw string, unset time.Duration) (time.Duration, error) {
	if raw == "" {
		return unset, nil
	}
	value, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || value <= 0 || value > math.MaxInt64/int64(time.Millisecond) {
		return 0, &ConfigError{Message: "blob: " + name + " must be a positive integer"}
	}
	return time.Duration(value) * time.Millisecond, nil
}

func (c *Config) stallTimeout() time.Duration {
	if c.StallTimeout == 0 {
		return DefaultStallTimeout
	}
	return c.StallTimeout
}

func (c *Config) deleteTimeout() time.Duration {
	if c.DeleteTimeout == 0 {
		return DefaultDeleteTimeout
	}
	return c.DeleteTimeout
}
