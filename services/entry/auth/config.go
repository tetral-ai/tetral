package tetralauth

import (
	"encoding/hex"
	"strconv"
	"strings"
	"time"

	"github.com/tetral-ai/tetral/internal/workload"
)

const (
	EnvJWKSCacheTTLSeconds       = "TETRAL_AUTH_JWKS_CACHE_TTL_SECONDS"
	EnvExchangeBodyBytes         = "TETRAL_AUTH_EXCHANGE_BODY_BYTES"
	EnvExchangeConcurrency       = "TETRAL_AUTH_EXCHANGE_CONCURRENCY"
	EnvExchangeRequestsPerMinute = "TETRAL_AUTH_EXCHANGE_REQUESTS_PER_MINUTE"
	EnvExchangeBodyReadTimeoutMS = "TETRAL_AUTH_EXCHANGE_BODY_READ_TIMEOUT_MS"
	EnvPageTokenKey              = "TETRAL_ENTRY_PAGE_TOKEN_KEY" //nolint:gosec
)

type Env interface {
	Getenv(string) string
}

type Config struct {
	JWKSCacheTTL   time.Duration
	ExchangeLimits ExchangeLimits
	PageTokenKey   []byte
}

func ConfigFromEnv(env Env) (Config, error) {
	if env == nil {
		return Config{}, workload.NewConfigError("environment reader is required")
	}
	pageTokenKey, err := hex.DecodeString(strings.TrimSpace(env.Getenv(EnvPageTokenKey)))
	if err != nil || len(pageTokenKey) != 32 {
		return Config{}, workload.NewConfigError(EnvPageTokenKey + " must be 32 bytes as 64 hexadecimal characters")
	}
	cacheTTL := 600
	limits := DefaultExchangeLimits()
	readMS := int(limits.BodyReadTimeout / time.Millisecond)
	for _, setting := range []struct {
		name             string
		target           *int
		minimum, maximum int
	}{
		{EnvJWKSCacheTTLSeconds, &cacheTTL, 1, 600},
		{EnvExchangeBodyBytes, &limits.BodyBytes, 1024, 65536},
		{EnvExchangeConcurrency, &limits.ConcurrentRequests, 1, 32},
		{EnvExchangeRequestsPerMinute, &limits.RequestsPerMinute, 1, 6000},
		{EnvExchangeBodyReadTimeoutMS, &readMS, 100, 5000},
	} {
		if raw := env.Getenv(setting.name); raw != "" {
			value, err := strconv.Atoi(raw)
			if err != nil || value < setting.minimum || value > setting.maximum {
				return Config{}, workload.NewConfigError(setting.name + " is outside its supported integer range")
			}
			*setting.target = value
		}
	}
	limits.BodyReadTimeout = time.Duration(readMS) * time.Millisecond

	return Config{JWKSCacheTTL: time.Duration(cacheTTL) * time.Second, ExchangeLimits: limits, PageTokenKey: pageTokenKey}, nil
}
