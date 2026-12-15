package runtimeapistore

import (
	"context"
	"database/sql"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/tetral-ai/tetral/internal/dbconnect"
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

func (s *PostgreSQLStore) CheckRuntimeBindings(ctx context.Context, request *agentcontrollerv1.CheckRuntimeBindingsRequest) (*agentcontrollerv1.CheckRuntimeBindingsResponse, error) {
	if err := s.ProcessPolicy.Validate(); err != nil {
		return nil, status.Error(codes.FailedPrecondition, "runtime process policy is unavailable")
	}
	identity, err := authenticatedRuntimeProcess(ctx, request.GetRuntimeProcessId())
	if err != nil {
		return nil, err
	}
	if request.GetRegistrationReceipt() == "" {
		return nil, status.Error(codes.InvalidArgument, "runtime binding check is malformed")
	}
	var workspaces []string
	asked := map[string][]int{}
	for index, binding := range request.GetBindings() {
		if binding.GetWorkspaceId() == "" || binding.GetSessionId() == "" || binding.GetBindingId() == "" || binding.GetBindingGeneration() <= 0 {
			return nil, status.Error(codes.InvalidArgument, "runtime binding check is malformed")
		}
		if _, listed := asked[binding.GetWorkspaceId()]; !listed {
			workspaces = append(workspaces, binding.GetWorkspaceId())
		}
		asked[binding.GetWorkspaceId()] = append(asked[binding.GetWorkspaceId()], index)
	}
	if s.Client == nil {
		return nil, status.Error(codes.Unavailable, "runtime registry is unavailable")
	}
	err = s.Client.WithTx(ctx, "runtimeapi.check_runtime_bindings.process", &sql.TxOptions{ReadOnly: true}, func(tx *dbconnect.Tx) error {
		return runtimecontrol.ReadProcessInTimeTx(ctx, tx, identity, request.GetRegistrationReceipt(), s.ProcessPolicy.Freshness)
	})
	if err != nil {
		return nil, runtimeAPIContextError(ctx, err)
	}
	standings := make([]*agentcontrollerv1.RuntimeBindingStanding, len(request.GetBindings()))
	for _, workspaceID := range workspaces {
		addresses := make([]runtimecontrol.BindingAddress, len(asked[workspaceID]))
		for position, index := range asked[workspaceID] {
			binding := request.GetBindings()[index]
			addresses[position] = runtimecontrol.BindingAddress{SessionID: binding.GetSessionId(), BindingID: binding.GetBindingId(), BindingGeneration: binding.GetBindingGeneration()}
		}
		var held []bool
		err := s.Client.WithWorkspaceReadOnlyTx(ctx, workspaceID, "runtimeapi.check_runtime_bindings", func(tx *dbconnect.Tx) (err error) {
			held, err = runtimecontrol.ReadBindingsHeldByProcessTx(ctx, tx, workspaceID, addresses, identity)
			return err
		})
		if err != nil {
			return nil, runtimeAPIContextError(ctx, err)
		}
		for position, index := range asked[workspaceID] {
			presence := agentcontrollerv1.RuntimeBindingPresence_RUNTIME_BINDING_PRESENCE_ABSENT
			if held[position] {
				presence = agentcontrollerv1.RuntimeBindingPresence_RUNTIME_BINDING_PRESENCE_PRESENT
			}
			standings[index] = &agentcontrollerv1.RuntimeBindingStanding{Binding: request.GetBindings()[index], Presence: presence}
		}
	}
	return &agentcontrollerv1.CheckRuntimeBindingsResponse{Bindings: standings}, nil
}
