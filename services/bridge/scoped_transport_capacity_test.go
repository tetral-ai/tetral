package agentruntimebridge

import (
	"context"
	"net"
	"strings"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"github.com/tetral-ai/tetral/internal/sessionrpc"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
)

type largeContextTransportServer struct {
	bridgev1.UnimplementedAgentRuntimeBridgeServiceServer
}

func (largeContextTransportServer) LoadContext(context.Context, *bridgev1.LoadContextRequest) (*bridgev1.LoadContextResponse, error) {
	return &bridgev1.LoadContextResponse{
		RuntimeConfigJson: strings.Repeat("c", 33*1024*1024),
	}, nil
}

func (largeContextTransportServer) WriteEvent(context.Context, *bridgev1.WriteEventRequest) (*bridgev1.WriteEventResponse, error) {
	return &bridgev1.WriteEventResponse{Outcome: &bridgev1.WriteEventResponse_Committed{Committed: &bridgev1.WriteEventCommitted{}}}, nil
}

func TestRuntimeDurableContextChannelCarriesMessagesAboveNarrowerFuses(t *testing.T) {
	listener := bufconn.Listen(sessionrpc.MaxBridgeAPIGRPCMessageBytes * 2)
	server := grpc.NewServer(
		grpc.MaxRecvMsgSize(sessionrpc.MaxBridgeAPIGRPCMessageBytes),
		grpc.MaxSendMsgSize(sessionrpc.MaxBridgeAPIGRPCMessageBytes),
	)
	bridgev1.RegisterAgentRuntimeBridgeServiceServer(server, largeContextTransportServer{})
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)

	connection, err := grpc.NewClient(
		"passthrough:///completion-context-capacity",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }),
		grpc.WithDefaultCallOptions(
			grpc.MaxCallRecvMsgSize(sessionrpc.MaxBridgeAPIGRPCMessageBytes),
			grpc.MaxCallSendMsgSize(sessionrpc.MaxBridgeAPIGRPCMessageBytes),
		),
	)
	if err != nil {
		t.Fatalf("dial completion context transport: %v", err)
	}
	t.Cleanup(func() { _ = connection.Close() })

	response, err := bridgev1.NewAgentRuntimeBridgeServiceClient(connection).LoadContext(
		context.Background(),
		&bridgev1.LoadContextRequest{},
	)
	if err != nil {
		t.Fatalf("LoadContext above command fuse: %v", err)
	}
	if len(response.GetRuntimeConfigJson()) != 33*1024*1024 {
		t.Fatalf("LoadContext bytes = %d; want 33 MiB", len(response.GetRuntimeConfigJson()))
	}
	if _, err := bridgev1.NewAgentRuntimeBridgeServiceClient(connection).WriteEvent(
		context.Background(),
		&bridgev1.WriteEventRequest{PayloadJson: strings.Repeat("e", 5*1024*1024)},
	); err != nil {
		t.Fatalf("WriteEvent above command fuse: %v", err)
	}
}

func TestRuntimeDurableContextChannelFailsWhenEitherEndpointUsesNarrowFuse(t *testing.T) {
	tests := []struct {
		name       string
		serverRecv int
		serverSend int
		clientRecv int
		clientSend int
		invoke     func(context.Context, bridgev1.AgentRuntimeBridgeServiceClient) error
	}{
		{
			name:       "client receive",
			serverRecv: sessionrpc.MaxBridgeAPIGRPCMessageBytes,
			serverSend: sessionrpc.MaxBridgeAPIGRPCMessageBytes,
			clientRecv: 32 * 1024 * 1024,
			clientSend: sessionrpc.MaxBridgeAPIGRPCMessageBytes,
			invoke: func(ctx context.Context, client bridgev1.AgentRuntimeBridgeServiceClient) error {
				_, err := client.LoadContext(ctx, &bridgev1.LoadContextRequest{})
				return err
			},
		},
		{
			name:       "server receive",
			serverRecv: 4 * 1024 * 1024,
			serverSend: sessionrpc.MaxBridgeAPIGRPCMessageBytes,
			clientRecv: sessionrpc.MaxBridgeAPIGRPCMessageBytes,
			clientSend: sessionrpc.MaxBridgeAPIGRPCMessageBytes,
			invoke: func(ctx context.Context, client bridgev1.AgentRuntimeBridgeServiceClient) error {
				_, err := client.WriteEvent(ctx, &bridgev1.WriteEventRequest{PayloadJson: strings.Repeat("e", 5*1024*1024)})
				return err
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			listener := bufconn.Listen(sessionrpc.MaxBridgeAPIGRPCMessageBytes * 2)
			server := grpc.NewServer(grpc.MaxRecvMsgSize(test.serverRecv), grpc.MaxSendMsgSize(test.serverSend))
			bridgev1.RegisterAgentRuntimeBridgeServiceServer(server, largeContextTransportServer{})
			go func() { _ = server.Serve(listener) }()
			t.Cleanup(server.Stop)

			connection, err := grpc.NewClient(
				"passthrough:///completion-context-capacity-mutation",
				grpc.WithTransportCredentials(insecure.NewCredentials()),
				grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }),
				grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(test.clientRecv), grpc.MaxCallSendMsgSize(test.clientSend)),
			)
			if err != nil {
				t.Fatalf("dial narrowed durable context transport: %v", err)
			}
			t.Cleanup(func() { _ = connection.Close() })

			if err := test.invoke(context.Background(), bridgev1.NewAgentRuntimeBridgeServiceClient(connection)); status.Code(err) != codes.ResourceExhausted {
				t.Fatalf("narrowed endpoint error = %v; want ResourceExhausted", err)
			}
		})
	}
}
