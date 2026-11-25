package integration

import (
	"context"
	"time"

	tetralsandbox "github.com/tetral-ai/tetral/services/sandbox"
)

type backgroundNotificationMedia struct{}

func (backgroundNotificationMedia) MaterializeResult(_ context.Context, _ tetralsandbox.SandboxExecutionRef, _, _, result string, _ time.Time) (string, error) {
	return result, nil
}

func (backgroundNotificationMedia) RecoverResult(context.Context, tetralsandbox.SandboxExecutionRef) (tetralsandbox.SandboxMediaRecovery, error) {
	return tetralsandbox.SandboxMediaRecovery{}, nil
}
