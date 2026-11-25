package agentruntimebridge

import (
	"context"
	"net"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/tetral-ai/tetral/internal/internalgrpc"
	internalgrpcauth "github.com/tetral-ai/tetral/internal/internalgrpc/auth"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
)

func startSandboxProductionBoundaryBridgeClient(t *testing.T, server bridgev1.AgentRuntimeBridgeServiceServer, runtimePodUID string) (bridgev1.AgentRuntimeBridgeServiceClient, string) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen for Sandbox production Bridge: %v", err)
	}
	grpcServer, err := internalgrpc.NewServer(internalgrpc.Config{
		ServiceName:      "bridge-api-composition",
		Listener:         listener,
		Authenticator:    sandboxCompositionAuthenticator{runtimePodUID: runtimePodUID},
		MethodAuthorizer: BridgeAPIMethodAuthorizer,
		Register: func(serverInstance *grpc.Server) {
			bridgev1.RegisterAgentRuntimeBridgeServiceServer(serverInstance, server)
		},
	})
	if err != nil {
		t.Fatalf("construct authenticated Sandbox production Bridge: %v", err)
	}
	go func() { _ = grpcServer.Serve(listener) }()
	t.Cleanup(func() {
		grpcServer.Stop()
		_ = listener.Close()
	})
	connection, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dial Sandbox production Bridge: %v", err)
	}
	t.Cleanup(func() { _ = connection.Close() })
	return bridgev1.NewAgentRuntimeBridgeServiceClient(connection), listener.Addr().String()
}

type sandboxCompositionAuthenticator struct {
	runtimePodUID string
}

func (a sandboxCompositionAuthenticator) Authenticate(_ context.Context, token string) (internalgrpcauth.Identity, error) {
	identity := internalgrpcauth.Identity{
		ServiceAccount:   internalgrpcauth.ServiceAccount{Namespace: "tetral-agent-runtime", Name: "agent-runtime"},
		KubernetesPodUID: a.runtimePodUID,
	}
	switch token {
	case "sandbox-production-runtime-token":
		return identity, nil
	case "sandbox-production-wrong-pod-token":
		identity.KubernetesPodUID = "pod_sandbox_production_wrong"
		return identity, nil
	default:
		return internalgrpcauth.Identity{}, status.Error(codes.Unauthenticated, "composition token rejected")
	}
}
