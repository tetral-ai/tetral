package tetralqueue

import (
	"strconv"
	"time"

	"github.com/tetral-ai/tetral/internal/workload"
)

// The retry/backoff policy knobs in this block -- EnvRetryBaseMS, EnvRetryCapMS,
// and EnvRetryMaxAttempts -- are each read by ConfigFromEnv as a positive integer,
// using the paired default* constant as the blank fallback; zero and negative values
// are startup errors, and EnvRetryCapMS is additionally rejected when it resolves
// below EnvRetryBaseMS. They populate the RetryBaseDelay/RetryMaxDelay/RetryMaxAttempts
// Config fields that cmd/tetral-queue feeds into queue.RetryPolicy: base and cap bound
// the capped-exponential-backoff floor and ceiling used per attempt, and max-attempts
// is the service-default attempt budget. A queue_jobs row stored with max_attempts = 0
// means "unset" and is resolved to this max-attempts default downstream at both the
// lease projection and the dead-letter comparison; a positive per-job value overrides
// it there instead.
// UPDATE-WITH: cmd/tetral-queue/main.go (RetryPolicy wiring);
// internal/queue/job_runner_lease.go (leaseJobRunnerCandidate max_attempts
// projection); internal/queue/postgresql_store.go (Retry dead-letter comparison,
// queueRetryDelay).
const (
	EnvHTTPAddress                     = "TETRAL_QUEUE_HTTP_ADDR"
	EnvGRPCAddress                     = "TETRAL_QUEUE_GRPC_ADDR"
	EnvLeaseReclaimIntervalSeconds     = "TETRAL_QUEUE_LEASE_RECLAIM_INTERVAL_SECONDS"
	EnvLeaseReclaimLimit               = "TETRAL_QUEUE_LEASE_RECLAIM_LIMIT"
	EnvRetryBaseMS                     = "TETRAL_QUEUE_RETRY_BASE_MS"
	EnvRetryCapMS                      = "TETRAL_QUEUE_RETRY_CAP_MS"
	EnvRetryMaxAttempts                = "TETRAL_QUEUE_RETRY_MAX_ATTEMPTS"
	EnvDrainTimeoutMS                  = "TETRAL_DRAIN_TIMEOUT_MS"
	defaultLeaseReclaimIntervalSeconds = 30
	defaultLeaseReclaimLimit           = 100
	defaultRetryBaseMS                 = 1000
	defaultRetryCapMS                  = 60000
	defaultRetryMaxAttempts            = 10
)

type Env interface {
	Getenv(string) string
}

type Config struct {
	HTTPAddress            string
	GRPCAddress            string
	DeploymentEnvironment  string
	ServiceVersion         string
	LeaseReclaimInterval   time.Duration
	LeaseReclaimBatchLimit int
	RetryBaseDelay         time.Duration
	RetryMaxDelay          time.Duration
	RetryMaxAttempts       int
	DrainTimeout           time.Duration
	CancelJoinTimeout      time.Duration
}

func ConfigFromEnv(env Env) (Config, error) {
	if env == nil {
		return Config{}, workload.NewConfigError("environment reader is required")
	}
	httpAddress := env.Getenv(EnvHTTPAddress)
	if httpAddress == "" {
		httpAddress = ":8080"
	}
	grpcAddress := env.Getenv(EnvGRPCAddress)
	if grpcAddress == "" {
		grpcAddress = ":9090"
	}
	resource := workload.ResourceConfigFromEnv(env.Getenv)
	reclaimInterval := time.Duration(defaultLeaseReclaimIntervalSeconds) * time.Second
	if raw := env.Getenv(EnvLeaseReclaimIntervalSeconds); raw != "" {
		seconds, err := strconv.Atoi(raw)
		if err != nil || seconds <= 0 {
			return Config{}, workload.NewConfigError(EnvLeaseReclaimIntervalSeconds + " must be a positive integer")
		}
		reclaimInterval = time.Duration(seconds) * time.Second
	}
	reclaimLimit := defaultLeaseReclaimLimit
	if raw := env.Getenv(EnvLeaseReclaimLimit); raw != "" {
		limit, err := strconv.Atoi(raw)
		if err != nil || limit <= 0 {
			return Config{}, workload.NewConfigError(EnvLeaseReclaimLimit + " must be a positive integer")
		}
		reclaimLimit = limit
	}
	retryBaseMS, err := nonNegativeOrDefault(env.Getenv(EnvRetryBaseMS), defaultRetryBaseMS, EnvRetryBaseMS)
	if err != nil {
		return Config{}, err
	}
	retryCapMS, err := nonNegativeOrDefault(env.Getenv(EnvRetryCapMS), defaultRetryCapMS, EnvRetryCapMS)
	if err != nil {
		return Config{}, err
	}
	retryMaxAttempts, err := nonNegativeOrDefault(env.Getenv(EnvRetryMaxAttempts), defaultRetryMaxAttempts, EnvRetryMaxAttempts)
	if err != nil {
		return Config{}, err
	}
	if retryBaseMS == 0 || retryCapMS == 0 || retryMaxAttempts == 0 {
		return Config{}, workload.NewConfigError("queue retry policy values must be positive")
	}
	if retryCapMS < retryBaseMS {
		return Config{}, workload.NewConfigError(EnvRetryCapMS + " must be greater than or equal to " + EnvRetryBaseMS)
	}
	drainMS, err := nonNegativeOrDefault(env.Getenv(EnvDrainTimeoutMS), 10000, EnvDrainTimeoutMS)
	if err != nil {
		return Config{}, err
	}
	if drainMS <= 0 || drainMS > 25000 {
		return Config{}, workload.NewConfigError(EnvDrainTimeoutMS + " must be between 1 and 25000 milliseconds, leaving cancellation join time inside the 25-second application allocation")
	}
	joinMS, err := nonNegativeOrDefault(env.Getenv("TETRAL_CANCEL_JOIN_TIMEOUT_MS"), 5000, "TETRAL_CANCEL_JOIN_TIMEOUT_MS")
	if err != nil {
		return Config{}, err
	}
	profile := env.Getenv("TETRAL_TRANSPORT_PROFILE")
	if profile != "" && profile != "standard-routed" && profile != "hardened" {
		return Config{}, workload.NewConfigError("TETRAL_TRANSPORT_PROFILE must be standard-routed or hardened")
	}
	// Both profiles keep five seconds of the 30-second Pod grace for signal delivery and proxy
	// shutdown, so the process deadline (drain plus join) always runs before the kubelet kills it.
	const applicationMS = 25000
	if joinMS <= 0 || joinMS > applicationMS-drainMS {
		return Config{}, workload.NewConfigError("queue drain and cancellation join must fit the 25-second application allocation inside the 30-second Pod grace")
	}
	return Config{
		HTTPAddress:            httpAddress,
		GRPCAddress:            grpcAddress,
		DeploymentEnvironment:  resource.DeploymentEnvironment,
		ServiceVersion:         resource.ServiceVersion,
		LeaseReclaimInterval:   reclaimInterval,
		LeaseReclaimBatchLimit: reclaimLimit,
		RetryBaseDelay:         time.Duration(retryBaseMS) * time.Millisecond,
		RetryMaxDelay:          time.Duration(retryCapMS) * time.Millisecond,
		RetryMaxAttempts:       retryMaxAttempts,
		DrainTimeout:           time.Duration(drainMS) * time.Millisecond,
		CancelJoinTimeout:      time.Duration(joinMS) * time.Millisecond,
	}, nil
}

func nonNegativeOrDefault(raw string, fallback int, field string) (int, error) {
	if raw == "" {
		return fallback, nil
	}
	value, err := strconv.Atoi(raw)
	if err != nil || value < 0 {
		return 0, workload.NewConfigError(field + " must be a non-negative integer")
	}
	return value, nil
}
