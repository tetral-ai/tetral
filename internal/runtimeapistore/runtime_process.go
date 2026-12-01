package runtimeapistore

import (
	"context"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/tetral-ai/tetral/internal/internalgrpc/auth"
	"github.com/tetral-ai/tetral/internal/roletoken"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

func authenticatedRuntimeProcess(ctx context.Context, processID string) (runtimecontrol.ProcessIdentity, error) {
	identity, ok := auth.IdentityFromContext(ctx)
	if !ok || identity.Role != roletoken.RoleRuntime || identity.RuntimeID == "" {
		return runtimecontrol.ProcessIdentity{}, status.Error(codes.PermissionDenied, "runtime process requires a Runtime caller")
	}
	process := runtimecontrol.ProcessIdentity{RuntimeID: identity.RuntimeID, ID: processID}
	return process, runtimecontrol.ValidateProcessIdentity(process)
}

func (s *PostgreSQLStore) RegisterRuntimeProcess(ctx context.Context, request *agentcontrollerv1.RegisterRuntimeProcessRequest) (*agentcontrollerv1.RegisterRuntimeProcessResponse, error) {
	if err := s.ProcessPolicy.Validate(); err != nil {
		return nil, status.Error(codes.FailedPrecondition, "runtime process policy is unavailable")
	}
	ctx, cancelAttempt := context.WithTimeout(ctx, s.ProcessPolicy.RegistrationTimeout)
	defer cancelAttempt()
	identity, err := authenticatedRuntimeProcess(ctx, request.GetRuntimeProcessId())
	if err != nil {
		return nil, err
	}
	process, err := runtimecontrol.RegisterProcess(ctx, s.Client, identity, runtimecontrol.Registration{Address: request.GetAddress(), Capacity: int(request.GetCapacity())})
	if err != nil {
		return nil, runtimeAPIContextError(ctx, err)
	}
	return &agentcontrollerv1.RegisterRuntimeProcessResponse{RuntimeProcessId: process.ID, RegistrationOrder: process.RegistrationOrder, RegistrationReceipt: process.RegistrationReceipt}, nil
}

func (s *PostgreSQLStore) ReportRuntimeProcess(ctx context.Context, request *agentcontrollerv1.ReportRuntimeProcessRequest) (*agentcontrollerv1.ReportRuntimeProcessResponse, error) {
	if err := s.ProcessPolicy.Validate(); err != nil {
		return nil, status.Error(codes.FailedPrecondition, "runtime process policy is unavailable")
	}
	ctx, cancelAttempt := context.WithTimeout(ctx, s.ProcessPolicy.ReportTimeout)
	defer cancelAttempt()
	identity, err := authenticatedRuntimeProcess(ctx, request.GetRuntimeProcessId())
	if err != nil {
		return nil, err
	}
	var phase string
	switch request.GetPhase() {
	case agentcontrollerv1.RuntimeProcessPhase_RUNTIME_PROCESS_PHASE_ACCEPTING:
		phase = runtimecontrol.ProcessAccepting
	case agentcontrollerv1.RuntimeProcessPhase_RUNTIME_PROCESS_PHASE_DRAINING:
		phase = runtimecontrol.ProcessDraining
	default:
		return nil, status.Error(codes.InvalidArgument, "runtime report phase is malformed")
	}
	process, _, err := runtimecontrol.ReportProcess(ctx, s.Client, identity, request.GetRegistrationReceipt(), phase, runtimecontrol.AuthorityFrom(ctx))
	if err != nil {
		return nil, runtimeAPIContextError(ctx, err)
	}
	return &agentcontrollerv1.ReportRuntimeProcessResponse{RuntimeProcessId: process.ID, Phase: request.GetPhase(), Current: process.Current}, nil
}
