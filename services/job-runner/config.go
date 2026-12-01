package jobrunner

import (
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/queue"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/workload"
)

const ServiceNameJobRunner = "job-runner"

const defaultJobRunnerLeaseOwner = "bridge-job-runner"

const EnvJobRunnerHTTPAddress = "TETRAL_BRIDGE_JOB_RUNNER_HTTP_ADDR"

const EnvQueueGRPCAddress = "TETRAL_QUEUE_GRPC_ADDR"

const EnvJobRunnerLeaseOwner = "TETRAL_BRIDGE_JOB_RUNNER_LEASE_OWNER"

const EnvJobRunnerLeaseDurationMS = "TETRAL_BRIDGE_JOB_RUNNER_LEASE_DURATION_MS"

const EnvJobRunnerHeartbeatIntervalMS = "TETRAL_BRIDGE_JOB_RUNNER_HEARTBEAT_INTERVAL_MS"

const EnvJobRunnerMaxJobs = "TETRAL_BRIDGE_JOB_RUNNER_MAX_JOBS"

const EnvDatabaseURL = "TETRAL_DATABASE_URL"

const EnvSessionIdleCleanupMS = "TETRAL_BRIDGE_JOB_RUNNER_SESSION_IDLE_CLEANUP_MS"

const defaultJobRunnerLeaseDuration = 30 * time.Second

const defaultJobRunnerMaxJobs = 8

const defaultJobRunnerHTTPAddress = ":8081"

type Env interface {
	Getenv(string) string
}

type JobRunnerConfig struct {
	CommandPolicy              RuntimeCommandPolicy
	DrainTimeout               time.Duration
	CancelJoinTimeout          time.Duration
	ProcessPolicy              runtimecontrol.ProcessPolicy
	HTTPAddress                string
	QueueGRPCAddress           string
	LeaseOwner                 string
	LeaseDuration              time.Duration
	HeartbeatInterval          time.Duration
	MaxJobs                    int
	DeploymentEnvironment      string
	ServiceVersion             string
	DatabaseURL                string
	ProviderRescheduleBudget   int64
	CompactionRescheduleBudget int64
	SessionIdleCleanup         time.Duration
}

func (c JobRunnerConfig) Authority() runtimecontrol.Authority {
	return runtimecontrol.Authority{
		Freshness:   c.ProcessPolicy.Freshness,
		Budgets:     runtimecontrol.RescheduleBudgets{ProviderReschedule: c.ProviderRescheduleBudget, CompactionReschedule: c.CompactionRescheduleBudget},
		SessionIdle: c.SessionIdleCleanup,
	}
}

func JobRunnerConfigFromEnv(env Env) (JobRunnerConfig, error) {
	if env == nil {
		return JobRunnerConfig{}, workload.NewConfigError("environment is required")
	}
	resource := workload.ResourceConfigFromEnv(env.Getenv)
	cfg := JobRunnerConfig{
		DrainTimeout:               30 * time.Second,
		CancelJoinTimeout:          5 * time.Second,
		HTTPAddress:                valueOrDefault(env.Getenv(EnvJobRunnerHTTPAddress), defaultJobRunnerHTTPAddress),
		QueueGRPCAddress:           strings.TrimSpace(env.Getenv(EnvQueueGRPCAddress)),
		LeaseOwner:                 valueOrDefault(env.Getenv(EnvJobRunnerLeaseOwner), defaultJobRunnerLeaseOwner),
		LeaseDuration:              defaultJobRunnerLeaseDuration,
		MaxJobs:                    defaultJobRunnerMaxJobs,
		DeploymentEnvironment:      resource.DeploymentEnvironment,
		ServiceVersion:             resource.ServiceVersion,
		DatabaseURL:                strings.TrimSpace(env.Getenv(EnvDatabaseURL)),
		ProviderRescheduleBudget:   runtimecontrol.DefaultProviderRescheduleBudget,
		CompactionRescheduleBudget: runtimecontrol.DefaultCompactionRescheduleBudget,
	}
	if cfg.QueueGRPCAddress == "" {
		return JobRunnerConfig{}, workload.NewConfigError(EnvQueueGRPCAddress + " is required")
	}
	if cfg.DatabaseURL == "" {
		return JobRunnerConfig{}, workload.NewConfigError(EnvDatabaseURL + " is required")
	}
	poolConfig, poolErr := dbconnect.PoolConfigFromEnv(env.Getenv)
	if poolErr != nil {
		return JobRunnerConfig{}, workload.NewConfigError("database pool config invalid: " + poolErr.Error())
	}
	if poolConfig.MaxOpenConns < 2 {
		return JobRunnerConfig{}, workload.NewConfigError(dbconnect.EnvDBMaxOpenConns + " must be at least 2 for the job runner")
	}
	var err error
	if cfg.ProviderRescheduleBudget, cfg.CompactionRescheduleBudget, err = runtimecontrol.RescheduleBudgetsFromEnv(env.Getenv); err != nil {
		return JobRunnerConfig{}, err
	}
	if cfg.SessionIdleCleanup, err = runtimecontrol.SessionIdleCleanupFromEnv(env.Getenv, EnvSessionIdleCleanupMS); err != nil {
		return JobRunnerConfig{}, err
	}
	if raw := env.Getenv(EnvJobRunnerLeaseDurationMS); raw != "" {
		cfg.LeaseDuration, err = parsePositiveMilliseconds(raw, EnvJobRunnerLeaseDurationMS)
		if err != nil {
			return JobRunnerConfig{}, err
		}
	}
	if queue.ValidateJobRunnerLeaseDuration(cfg.LeaseDuration) != nil {
		return JobRunnerConfig{}, workload.NewConfigError(fmt.Sprintf("%s must be between %d and %d", EnvJobRunnerLeaseDurationMS,
			queue.MinJobRunnerLeaseDuration.Milliseconds(), queue.MaxJobRunnerLeaseDuration.Milliseconds()))
	}
	if raw := env.Getenv(EnvJobRunnerHeartbeatIntervalMS); raw != "" {
		cfg.HeartbeatInterval, err = parsePositiveMilliseconds(raw, EnvJobRunnerHeartbeatIntervalMS)
		if err != nil {
			return JobRunnerConfig{}, err
		}
	} else {
		cfg.HeartbeatInterval = cfg.LeaseDuration / 3
	}
	if cfg.HeartbeatInterval >= cfg.LeaseDuration {
		return JobRunnerConfig{}, workload.NewConfigError(EnvJobRunnerHeartbeatIntervalMS + " must be less than " + EnvJobRunnerLeaseDurationMS)
	}
	if raw := env.Getenv(EnvJobRunnerMaxJobs); raw != "" {
		cfg.MaxJobs, err = parsePositiveInt(raw, EnvJobRunnerMaxJobs)
		if err != nil {
			return JobRunnerConfig{}, err
		}
	}
	if err := queue.ValidateJobRunnerLeaseBatchSize(cfg.MaxJobs); err != nil {
		return JobRunnerConfig{}, workload.NewConfigError(EnvJobRunnerMaxJobs + " " + err.Error())
	}
	if err := queue.ValidateLeaseOwner(cfg.LeaseOwner); err != nil {
		return JobRunnerConfig{}, workload.NewConfigError(EnvJobRunnerLeaseOwner + " " + err.Error())
	}
	for _, setting := range []struct {
		name   string
		target *time.Duration
	}{{"TETRAL_DRAIN_TIMEOUT_MS", &cfg.DrainTimeout}, {"TETRAL_CANCEL_JOIN_TIMEOUT_MS", &cfg.CancelJoinTimeout}} {
		if raw := env.Getenv(setting.name); raw != "" {
			*setting.target, err = parsePositiveMilliseconds(raw, setting.name)
			if err != nil {
				return JobRunnerConfig{}, err
			}
		}
	}
	if cfg.CommandPolicy, err = RuntimeCommandPolicyFromEnv(env.Getenv); err != nil {
		return JobRunnerConfig{}, err
	}
	if cfg.ProcessPolicy, err = runtimecontrol.ProcessPolicyFromEnv(env.Getenv); err != nil {
		return JobRunnerConfig{}, err
	}
	if cfg.DrainTimeout > 35*time.Second || cfg.CancelJoinTimeout > 35*time.Second-cfg.DrainTimeout {
		return JobRunnerConfig{}, workload.NewConfigError("drain and cancellation join exceed the 35-second application shutdown allocation")
	}
	return cfg, nil
}

func parsePositiveMilliseconds(raw string, envName string) (time.Duration, error) {
	value, err := parsePositiveInt(raw, envName)
	if err != nil {
		return 0, err
	}
	if int64(value) > int64(math.MaxInt64)/int64(time.Millisecond) {
		return 0, workload.NewConfigError(envName + " is too large")
	}
	return time.Duration(value) * time.Millisecond, nil
}

func parsePositiveInt(raw string, envName string) (int, error) {
	value, err := strconv.Atoi(strings.TrimSpace(raw))
	if err != nil || value <= 0 {
		return 0, workload.NewConfigError(fmt.Sprintf("%s must be a positive integer", envName))
	}
	return value, nil
}

func valueOrDefault(value string, fallback string) string {
	if value == "" {
		return fallback
	}
	return value
}
