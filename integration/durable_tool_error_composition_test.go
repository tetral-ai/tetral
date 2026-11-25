package integration

import (
	"context"

	sandboxdriver "github.com/tetral-ai/tetral/internal/sandbox/driver"
	tetralsandbox "github.com/tetral-ai/tetral/services/sandbox"
)

type hotReceiptSandboxProvider struct {
	*bridgeMemoryProjectionProvider
	resultJSON string
}

func (*hotReceiptSandboxProvider) PrepareTool(context.Context, tetralsandbox.ToolExecutionRequest) tetralsandbox.ProviderOutcome[tetralsandbox.ToolPreparationResult] {
	return tetralsandbox.ProviderOutcome[tetralsandbox.ToolPreparationResult]{Value: tetralsandbox.ToolPreparationResult{}}
}

func (p *hotReceiptSandboxProvider) ExecuteTool(context.Context, tetralsandbox.ToolExecutionRequest) tetralsandbox.ProviderOutcome[sandboxdriver.ToolExecution] {
	return tetralsandbox.ProviderOutcome[sandboxdriver.ToolExecution]{Value: sandboxdriver.ToolExecution{ResultJSON: p.resultJSON}}
}
