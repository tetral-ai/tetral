package runtimeapistore

import (
	"context"
	"log/slog"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/workload"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

func (s *PostgreSQLStore) ReleaseRuntimeBinding(ctx context.Context, request *agentcontrollerv1.ReleaseRuntimeBindingRequest) (*agentcontrollerv1.ReleaseRuntimeBindingResponse, error) {
	identity, err := authenticatedRuntimeProcess(ctx, request.GetRuntimeProcessId())
	if err != nil {
		return nil, err
	}
	if s == nil || s.Client == nil {
		return nil, status.Error(codes.Unavailable, "runtime release store is unavailable")
	}
	lifecycle, policyErr := s.lifecyclePolicy()
	if policyErr != nil {
		return nil, policyErr
	}
	timeout := lifecycle.ReleaseTimeout
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	var response *agentcontrollerv1.ReleaseRuntimeBindingResponse
	var handedBack int
	err = s.Client.WithWorkspaceTx(ctx, request.GetWorkspaceId(), "runtimeapi.release_runtime_binding", func(tx *dbconnect.Tx) error {
		var err error
		response, handedBack, err = runtimecontrol.ReleaseBindingTx(ctx, tx, identity, request, runtimecontrol.AuthorityFrom(ctx), s.now())
		return err
	})
	if err != nil {
		err = runtimeAPIContextError(ctx, err)
		if s.Logger != nil && status.Code(err) != codes.Canceled {
			workload.WriteFailure(ctx, s.Logger, "runtime.binding.release_rejected", "operation_failed", workload.CauseOf(err), slog.String("operation", "release_runtime_binding"), slog.String("workspace.id", request.GetWorkspaceId()), slog.String("session.id", request.GetSessionId()), slog.String("binding.id", request.GetBindingId()), slog.Int64("binding.generation", request.GetBindingGeneration()), slog.String("runtime.process.id", identity.ID), slog.String("operation.id", request.GetOperationId()), slog.String("grpc.code", status.Code(err).String()))
		}
		return nil, runtimeAPIContextError(ctx, err)
	}
	if s.Logger != nil {
		s.Logger.Info("runtime.binding.released", slog.String("operation", "release_runtime_binding"), slog.String("workspace.id", request.GetWorkspaceId()), slog.String("session.id", request.GetSessionId()), slog.String("binding.id", request.GetBindingId()), slog.Int64("binding.generation", request.GetBindingGeneration()), slog.String("runtime.process.id", identity.ID), slog.String("operation.id", request.GetOperationId()), slog.String("handoff.id", response.GetHandoffId()), slog.Int("target.count", len(response.GetThreads())), slog.Int("input.count", handedBack))
	}
	return response, nil
}
