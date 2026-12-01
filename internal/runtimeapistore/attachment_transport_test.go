package runtimeapistore

import (
	"context"
	"net"
	"strings"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"

	"github.com/tetral-ai/tetral/internal/internalgrpc"
	"github.com/tetral-ai/tetral/internal/sessionrpc"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

type attachmentTransportServer struct {
	agentcontrollerv1.UnimplementedAgentControllerServiceServer
	data []byte
}

func (s *attachmentTransportServer) ResolveTransientAttachment(context.Context, *agentcontrollerv1.ResolveTransientAttachmentRequest) (*agentcontrollerv1.ResolveTransientAttachmentResponse, error) {
	return &agentcontrollerv1.ResolveTransientAttachmentResponse{
		Outcome: &agentcontrollerv1.ResolveTransientAttachmentResponse_Resolved{
			Resolved: &agentcontrollerv1.ResolvedTransientAttachment{
				AttachmentRef: "att_transport",
				Mime:          "image/png",
				Filename:      "transport.png",
				Data:          append([]byte(nil), s.data...),
			},
		},
	}, nil
}

func (s *attachmentTransportServer) CommitMcpToolResult(_ context.Context, request *agentcontrollerv1.CommitMcpToolResultRequest) (*agentcontrollerv1.CommitMcpToolResultResponse, error) {
	s.data = append([]byte(nil), request.GetInlineMedia()[0].GetData()...)
	return &agentcontrollerv1.CommitMcpToolResultResponse{Outcome: &agentcontrollerv1.CommitMcpToolResultResponse_Committed{Committed: &agentcontrollerv1.McpToolCommitCommitted{}}}, nil
}

func TestRuntimeAPIAttachmentResolveTransportCarriesContractSizedPayloads(t *testing.T) {
	t.Parallel()

	listener := bufconn.Listen(sessionrpc.MaxAttachmentGRPCMessageBytes * 2)
	serverOptions := append(internalgrpc.SessionRPCServerOptions(),
		grpc.MaxRecvMsgSize(sessionrpc.MaxAttachmentGRPCMessageBytes),
		grpc.MaxSendMsgSize(sessionrpc.MaxAttachmentGRPCMessageBytes),
	)
	server := grpc.NewServer(serverOptions...)
	service := &attachmentTransportServer{}
	agentcontrollerv1.RegisterAgentControllerServiceServer(server, service)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)

	connection, err := grpc.NewClient("passthrough:///agent-controller-attachment-test",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }),
		grpc.WithDefaultCallOptions(
			grpc.MaxCallRecvMsgSize(sessionrpc.MaxAttachmentGRPCMessageBytes),
			grpc.MaxCallSendMsgSize(sessionrpc.MaxAttachmentGRPCMessageBytes),
		),
	)
	if err != nil {
		t.Fatalf("dial runtimeAPI attachment test server: %v", err)
	}
	t.Cleanup(func() { _ = connection.Close() })
	client := agentcontrollerv1.NewAgentControllerServiceClient(connection)

	for _, size := range []int{sessionrpc.MaxInboundGRPCMessageBytes + 1, 10 * 1024 * 1024} {
		payload := make([]byte, size)
		payload[0] = 1
		payload[len(payload)-1] = 2
		service.data = payload
		resolved, err := client.ResolveTransientAttachment(context.Background(), &agentcontrollerv1.ResolveTransientAttachmentRequest{AttachmentRef: "att_transport"})
		if err != nil {
			t.Fatalf("resolve attachment with %d bytes: %v", size, err)
		}
		if len(resolved.GetResolved().GetData()) != size || resolved.GetResolved().GetData()[0] != 1 || resolved.GetResolved().GetData()[size-1] != 2 {
			t.Fatalf("resolved attachment mismatch for %d bytes", size)
		}
	}
}

func TestRuntimeAPIMCPCommitTransportCarriesMaximumBoundedEnvelope(t *testing.T) {
	t.Parallel()

	listener := bufconn.Listen(sessionrpc.MaxAttachmentGRPCMessageBytes * 2)
	server := grpc.NewServer(
		grpc.MaxRecvMsgSize(sessionrpc.MaxAttachmentGRPCMessageBytes),
		grpc.MaxSendMsgSize(sessionrpc.MaxAttachmentGRPCMessageBytes),
	)
	service := &attachmentTransportServer{}
	agentcontrollerv1.RegisterAgentControllerServiceServer(server, service)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)

	connection, err := grpc.NewClient("passthrough:///agent-controller-mcp-commit-test",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }),
		grpc.WithDefaultCallOptions(
			grpc.MaxCallRecvMsgSize(sessionrpc.MaxAttachmentGRPCMessageBytes),
			grpc.MaxCallSendMsgSize(sessionrpc.MaxAttachmentGRPCMessageBytes),
		),
	)
	if err != nil {
		t.Fatalf("dial runtimeAPI MCP commit test server: %v", err)
	}
	t.Cleanup(func() { _ = connection.Close() })
	client := agentcontrollerv1.NewAgentControllerServiceClient(connection)
	payload := make([]byte, 10*1024*1024)
	payload[0] = 1
	payload[len(payload)-1] = 2
	maxJSON := `{"value":"` + strings.Repeat("x", 64*1024-12) + `"}`
	request := &agentcontrollerv1.CommitMcpToolResultRequest{
		Scope: &agentcontrollerv1.RuntimeScope{
			WorkspaceId:     strings.Repeat("w", 128),
			SessionId:       strings.Repeat("s", 128),
			SessionThreadId: strings.Repeat("t", 128),
			Binding: &agentcontrollerv1.RuntimeBindingRef{
				BindingId:         strings.Repeat("b", 128),
				BindingGeneration: 1,
				TargetRuntimeId:   strings.Repeat("p", 128),
			},
		},
		ToolUseEventId: strings.Repeat("u", 128),
		ClaimId:        strings.Repeat("c", 128),
		ResultJson:     maxJSON,
		InlineMedia: []*agentcontrollerv1.McpInlineMedia{{
			Data:              payload,
			Mime:              "application/pdf",
			SuggestedFilename: strings.Repeat("f", 1024),
		}},
	}
	response, err := client.CommitMcpToolResult(context.Background(), request)
	if err != nil {
		t.Fatalf("commit maximum MCP envelope: %v", err)
	}
	if response.GetCommitted() == nil || len(service.data) != len(payload) || service.data[0] != 1 || service.data[len(service.data)-1] != 2 {
		t.Fatal("maximum MCP envelope did not round-trip byte-identically")
	}
}
