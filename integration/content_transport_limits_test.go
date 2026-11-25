package integration

import (
	"context"
	"net"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/tetral-ai/tetral/internal/internalgrpc/auth"
	"github.com/tetral-ai/tetral/internal/sessionrpc"
	bridge "github.com/tetral-ai/tetral/services/bridge"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
)

// serveContentBridge uses the production Bridge transport ceilings. Only the
// external TokenReview result is supplied; method authorization, caller identity
// and the real store remain in the request path. The after hook may lose an
// already committed response without synthesizing a business result.
func serveContentBridge(t *testing.T, store bridge.BridgeAPIStore, identities map[string]string, after func(context.Context, string, any) error) replicaBridge {
	t.Helper()
	verified := make(map[string]auth.Identity, len(identities))
	for token, pod := range identities {
		verified[token] = auth.Identity{ServiceAccount: auth.ServiceAccount{Namespace: "tetral-agent-runtime", Name: "agent-runtime"}, KubernetesPodUID: pod}
	}
	return serveContentBridgeIdentities(t, store, verified, after)
}

func serveContentBridgeIdentities(t *testing.T, store bridge.BridgeAPIStore, identities map[string]auth.Identity, after func(context.Context, string, any) error) replicaBridge {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer(
		grpc.MaxRecvMsgSize(sessionrpc.MaxBridgeAPIGRPCMessageBytes),
		grpc.MaxSendMsgSize(sessionrpc.MaxBridgeAPIGRPCMessageBytes),
		grpc.UnaryInterceptor(func(ctx context.Context, request any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
			md, _ := metadata.FromIncomingContext(ctx)
			values := md.Get("authorization")
			if len(values) != 1 {
				return nil, status.Error(codes.Unauthenticated, "verified fixture identity required")
			}
			parts := strings.Split(values[0], " ")
			if len(parts) != 2 || !strings.EqualFold(parts[0], "bearer") || parts[1] == "" {
				return nil, status.Error(codes.Unauthenticated, "verified fixture identity required")
			}
			identity, ok := identities[parts[1]]
			if !ok {
				return nil, status.Error(codes.Unauthenticated, "unknown fixture identity")
			}
			if err := bridge.BridgeAPIMethodAuthorizer(identity, info.FullMethod); err != nil {
				return nil, err
			}
			response, err := handler(auth.ContextWithIdentity(ctx, identity), request)
			if err == nil && after != nil {
				err = after(ctx, info.FullMethod, response)
			}
			return response, err
		}),
	)
	bridge.RegisterBridgeAPI(server, store)
	joined := make(chan struct{})
	go func() { defer close(joined); _ = server.Serve(listener) }()
	conn, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(sessionrpc.MaxBridgeAPIGRPCMessageBytes), grpc.MaxCallSendMsgSize(sessionrpc.MaxBridgeAPIGRPCMessageBytes)))
	if err != nil {
		server.Stop()
		_ = listener.Close()
		<-joined
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = conn.Close()
		server.Stop()
		_ = listener.Close()
		select {
		case <-joined:
		case <-time.After(5 * time.Second):
			t.Error("content Bridge server did not join")
		}
	})
	return replicaBridge{Address: listener.Addr().String(), Client: bridgev1.NewAgentRuntimeBridgeServiceClient(conn)}
}
