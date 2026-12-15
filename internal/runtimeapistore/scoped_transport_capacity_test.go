package runtimeapistore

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
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

type largeContextTransportServer struct {
	agentcontrollerv1.UnimplementedAgentControllerServiceServer
}

func (largeContextTransportServer) LoadContext(context.Context, *agentcontrollerv1.LoadContextRequest) (*agentcontrollerv1.LoadContextResponse, error) {
	return &agentcontrollerv1.LoadContextResponse{
		RuntimeConfigJson: strings.Repeat("c", 33*1024*1024),
	}, nil
}

func (largeContextTransportServer) WriteEvent(context.Context, *agentcontrollerv1.WriteEventRequest) (*agentcontrollerv1.WriteEventResponse, error) {
	return &agentcontrollerv1.WriteEventResponse{Outcome: &agentcontrollerv1.WriteEventResponse_Committed{Committed: &agentcontrollerv1.WriteEventCommitted{}}}, nil
}

func TestRuntimeDurableContextChannelCarriesMessagesAboveNarrowerFuses(t *testing.T) {
	t.Parallel()
	listener := bufconn.Listen(sessionrpc.MaxAgentControllerGRPCMessageBytes * 2)
	server := grpc.NewServer(
		grpc.MaxRecvMsgSize(sessionrpc.MaxAgentControllerGRPCMessageBytes),
		grpc.MaxSendMsgSize(sessionrpc.MaxAgentControllerGRPCMessageBytes),
	)
	agentcontrollerv1.RegisterAgentControllerServiceServer(server, largeContextTransportServer{})
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)

	connection, err := grpc.NewClient(
		"passthrough:///completion-context-capacity",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }),
		grpc.WithDefaultCallOptions(
			grpc.MaxCallRecvMsgSize(sessionrpc.MaxAgentControllerGRPCMessageBytes),
			grpc.MaxCallSendMsgSize(sessionrpc.MaxAgentControllerGRPCMessageBytes),
		),
	)
	if err != nil {
		t.Fatalf("dial completion context transport: %v", err)
	}
	t.Cleanup(func() { _ = connection.Close() })

	response, err := agentcontrollerv1.NewAgentControllerServiceClient(connection).LoadContext(
		context.Background(),
		&agentcontrollerv1.LoadContextRequest{},
	)
	if err != nil {
		t.Fatalf("LoadContext above command fuse: %v", err)
	}
	if len(response.GetRuntimeConfigJson()) != 33*1024*1024 {
		t.Fatalf("LoadContext bytes = %d; want 33 MiB", len(response.GetRuntimeConfigJson()))
	}
	if _, err := agentcontrollerv1.NewAgentControllerServiceClient(connection).WriteEvent(
		context.Background(),
		&agentcontrollerv1.WriteEventRequest{PayloadJson: strings.Repeat("e", 5*1024*1024)},
	); err != nil {
		t.Fatalf("WriteEvent above command fuse: %v", err)
	}
}

func TestRuntimeDurableContextChannelFailsWhenEitherEndpointUsesNarrowFuse(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name       string
		serverRecv int
		serverSend int
		clientRecv int
		clientSend int
		invoke     func(context.Context, agentcontrollerv1.AgentControllerServiceClient) error
	}{
		{
			name:       "client receive",
			serverRecv: sessionrpc.MaxAgentControllerGRPCMessageBytes,
			serverSend: sessionrpc.MaxAgentControllerGRPCMessageBytes,
			clientRecv: 32 * 1024 * 1024,
			clientSend: sessionrpc.MaxAgentControllerGRPCMessageBytes,
			invoke: func(ctx context.Context, client agentcontrollerv1.AgentControllerServiceClient) error {
				_, err := client.LoadContext(ctx, &agentcontrollerv1.LoadContextRequest{})
				return err
			},
		},
		{
			name:       "server receive",
			serverRecv: 4 * 1024 * 1024,
			serverSend: sessionrpc.MaxAgentControllerGRPCMessageBytes,
			clientRecv: sessionrpc.MaxAgentControllerGRPCMessageBytes,
			clientSend: sessionrpc.MaxAgentControllerGRPCMessageBytes,
			invoke: func(ctx context.Context, client agentcontrollerv1.AgentControllerServiceClient) error {
				_, err := client.WriteEvent(ctx, &agentcontrollerv1.WriteEventRequest{PayloadJson: strings.Repeat("e", 5*1024*1024)})
				return err
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			listener := bufconn.Listen(sessionrpc.MaxAgentControllerGRPCMessageBytes * 2)
			server := grpc.NewServer(grpc.MaxRecvMsgSize(test.serverRecv), grpc.MaxSendMsgSize(test.serverSend))
			agentcontrollerv1.RegisterAgentControllerServiceServer(server, largeContextTransportServer{})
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

			if err := test.invoke(context.Background(), agentcontrollerv1.NewAgentControllerServiceClient(connection)); status.Code(err) != codes.ResourceExhausted {
				t.Fatalf("narrowed endpoint error = %v; want ResourceExhausted", err)
			}
		})
	}
}
