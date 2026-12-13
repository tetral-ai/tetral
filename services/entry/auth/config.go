package tetralauth

import (
	"encoding/hex"
	"strconv"
	"strings"
	"time"

	"github.com/tetral-ai/tetral/internal/clientip"
	"github.com/tetral-ai/tetral/internal/workload"
)

const (
	EnvJWKSCacheTTLSeconds       = "TETRAL_AUTH_JWKS_CACHE_TTL_SECONDS"
	EnvExchangeBodyBytes         = "TETRAL_AUTH_EXCHANGE_BODY_BYTES"
	EnvExchangeConcurrency       = "TETRAL_AUTH_EXCHANGE_CONCURRENCY"
	EnvExchangeRequestsPerMinute = "TETRAL_AUTH_EXCHANGE_REQUESTS_PER_MINUTE"
	EnvExchangeSourceConcurrency = "TETRAL_AUTH_EXCHANGE_SOURCE_CONCURRENCY"
	EnvExchangeSourcePerMinute   = "TETRAL_AUTH_EXCHANGE_SOURCE_REQUESTS_PER_MINUTE"
	EnvExchangeBodyReadTimeoutMS = "TETRAL_AUTH_EXCHANGE_BODY_READ_TIMEOUT_MS"
	EnvPageTokenKey              = "TETRAL_ENTRY_PAGE_TOKEN_KEY" //nolint:gosec
	EnvOperatorAPIKey            = "TETRAL_OPERATOR_API_KEY"     //nolint:gosec
	operatorAPIKeyMinBytes       = 32
)

type Env interface {
	Getenv(string) string
}

type Config struct {
	JWKSCacheTTL   time.Duration
	ExchangeLimits ExchangeLimits
	PageTokenKey   []byte
	OperatorAPIKey string
	TrustedProxies clientip.Rule
}

func ConfigFromEnv(env Env) (Config, error) {
	if env == nil {
		return Config{}, workload.NewConfigError("environment reader is required")
	}
	pageTokenKey, err := hex.DecodeString(strings.TrimSpace(env.Getenv(EnvPageTokenKey)))
	if err != nil || len(pageTokenKey) != 32 {
		return Config{}, workload.NewConfigError(EnvPageTokenKey + " must be 32 bytes as 64 hexadecimal characters")
	}
	operatorKey := env.Getenv(EnvOperatorAPIKey)
	if operatorKey != "" && (len(operatorKey) < operatorAPIKeyMinBytes || strings.TrimSpace(operatorKey) != operatorKey) {
		return Config{}, workload.NewConfigError(EnvOperatorAPIKey + " must hold at least 32 bytes and no leading or trailing white space")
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
		{EnvExchangeSourceConcurrency, &limits.SourceConcurrentRequests, 1, 32},
		{EnvExchangeSourcePerMinute, &limits.SourceRequestsPerMinute, 1, 6000},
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

	trusted, err := clientip.Parse(env.Getenv(clientip.Setting))
	if err != nil {
		return Config{}, workload.NewConfigError(err.Error())
	}
	return Config{JWKSCacheTTL: time.Duration(cacheTTL) * time.Second, ExchangeLimits: limits, PageTokenKey: pageTokenKey, OperatorAPIKey: operatorKey, TrustedProxies: trusted}, nil
}
