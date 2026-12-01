package workload

import (
	"context"
	"errors"
	"log/slog"
)

const (
	startupCodeConfig = "config_error"
	startupCodeOther  = "startup_error"
)

type StartupFailureCause string

const (
	StartupFailureCauseConfiguration       StartupFailureCause = "configuration"
	StartupFailureCauseSchema              StartupFailureCause = "schema"
	StartupFailureCauseListener            StartupFailureCause = "listener"
	StartupFailureCauseDependencyReadiness StartupFailureCause = "dependency_readiness"
	StartupFailureCauseUnknown             StartupFailureCause = "unknown"
)

type startupFailureCauseError struct {
	cause StartupFailureCause
	err   error
}

func (e *startupFailureCauseError) Error() string { return e.err.Error() }
func (e *startupFailureCauseError) Unwrap() error { return e.err }

func WithStartupFailureCause(cause StartupFailureCause, err error) error {
	if err == nil {
		return nil
	}
	return &startupFailureCauseError{cause: cause, err: err}
}

type ConfigError struct {
	Message string
}

func NewConfigError(message string) *ConfigError {
	return &ConfigError{Message: message}
}

func (e *ConfigError) Error() string {
	return e.Message
}

func AsConfigError(err error) (*ConfigError, bool) {
	var configErr *ConfigError
	if errors.As(err, &configErr) {
		return configErr, true
	}
	return nil, false
}

func StartupFailureCode(err error) string {
	if _, ok := AsConfigError(err); ok {
		return startupCodeConfig
	}
	return startupCodeOther
}

func WriteStartupFailure(logger *slog.Logger, event string, err error, base ...any) {
	code := StartupFailureCode(err)
	fields := append([]any{
		slog.String("operation", "workload.startup"),
		slog.String("event.kind", "startup_failed"),
	}, base...)
	fields = append(fields, slog.String("startup.cause", string(startupFailureCause(err))))
	if configErr, ok := AsConfigError(err); ok {
		fields = append(fields, slog.String("startup.config_problem", configErr.Message))
	}
	WriteFailure(context.Background(), logger, event, code, CauseOf(err), fields...)
}

func startupFailureCause(err error) StartupFailureCause {
	if _, ok := AsConfigError(err); ok {
		return StartupFailureCauseConfiguration
	}
	cause := StartupFailureCauseUnknown
	for err != nil {
		var caused *startupFailureCauseError
		if !errors.As(err, &caused) {
			break
		}
		cause, err = caused.cause, caused.err
	}
	return cause
}

func LogStartupFailure(logger *slog.Logger, component string, err error, base ...any) error {
	if logger == nil {
		return err
	}
	attrs := []any{
		slog.String("component", component),
		slog.String("readiness.state", "not ready"),
		slog.String("listener.state", "not started"),
	}
	attrs = append(attrs, base...)
	WriteStartupFailure(logger, "startup.failed", err, attrs...)
	failProcessColdStart(StartupFailureCode(err))
	return err
}
