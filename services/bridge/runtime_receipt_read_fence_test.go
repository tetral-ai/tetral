package agentruntimebridge

import (
	"context"
	"net"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/tetral-ai/tetral/internal/internalgrpc/auth"
	"github.com/tetral-ai/tetral/internal/roletoken"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
)

func receiptJoinedRPC(t *testing.T, store *PostgreSQLBridgeAPIStore, runtimeID string) (bridgev1.AgentRuntimeBridgeServiceClient, <-chan struct{}) {
	t.Helper()
	identity := auth.Identity{Role: roletoken.RoleRuntime, RuntimeID: runtimeID}
	returned := make(chan struct{}, 2)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer(grpc.UnaryInterceptor(func(ctx context.Context, request any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		defer func() { returned <- struct{}{} }()
		if err := BridgeAPIMethodAuthorizer(identity, info.FullMethod); err != nil {
			return nil, err
		}
		return handler(auth.ContextWithIdentity(ctx, identity), request)
	}))
	RegisterBridgeAPI(server, store)
	served := make(chan error, 1)
	go func() { served <- server.Serve(listener) }()
	conn, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = conn.Close()

		joined := make(chan struct{})
		go func() { server.GracefulStop(); close(joined) }()
		select {
		case <-joined:
		case <-time.After(5 * time.Second):
			server.Stop()
			<-joined
			t.Error("receipt RPC exceeded graceful join")
		}
		_ = listener.Close()
		<-served
	})
	return bridgev1.NewAgentRuntimeBridgeServiceClient(conn), returned
}
