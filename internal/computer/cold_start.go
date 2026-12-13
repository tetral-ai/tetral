package computer

import (
	"context"
	"time"

	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/workload"
)

func RecordPreparationStarted(ctx context.Context, binding Binding) {
	ctx = workload.WithFields(ctx, "session.id", binding.SessionID, "computer.id", binding.ComputerID,
		"instance.id", binding.InstanceID, "connection.id", binding.ConnectionID, "binding.id", binding.BindingID)
	workload.RecordStoredPhase(ctx, "session_computer", workload.StoredPhase{Name: "prepare", Start: binding.CreatedAt})
}

func RecordRequestPhase(ctx context.Context, request Request, phase string, end time.Time) {
	workload.RecordStoredPhase(requestContext(ctx, request), "session_computer", requestPhase(request, phase, end))
}

func RecordRequestEnded(ctx context.Context, ended Ended) {
	request := ended.Request
	phases := []workload.StoredPhase{requestPhase(request, "request", ended.At)}
	if request.FirstClaimedAt != nil {
		phases = []workload.StoredPhase{requestPhase(request, "request", *request.FirstClaimedAt), requestPhase(request, "instance", ended.At)}
	}
	outcome := runtimecontrol.CodeMachineNotProvided
	if request.Kind == RequestWake {
		outcome = runtimecontrol.CodeMachineNotStarted
	}
	ctx = requestContext(ctx, request)
	workload.RecordStoredPhase(ctx, "session_computer", phases[len(phases)-1])
	workload.RecordStoredColdStart(ctx, "session_computer", ended.StartKind, outcome, phases, "request", "instance")
}

func requestContext(ctx context.Context, request Request) context.Context {
	ctx = workload.WithFields(ctx, "session.id", request.SessionID, "computer.id", request.ComputerID)
	if request.InstanceID != nil {
		ctx = workload.WithFields(ctx, "instance.id", *request.InstanceID)
	}
	return ctx
}

func requestPhase(request Request, phase string, end time.Time) workload.StoredPhase {
	start := request.CreatedAt
	if phase == "instance" && request.FirstClaimedAt != nil {
		start = *request.FirstClaimedAt
	}
	return workload.StoredPhase{Name: phase, Start: start, End: end}
}
