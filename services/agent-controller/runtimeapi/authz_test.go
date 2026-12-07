package runtimeapi

import (
	"context"
	"net"
	"testing"

	"github.com/tetral-ai/tetral/internal/internalgrpc/auth"
	"github.com/tetral-ai/tetral/internal/roletoken"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

type childInterruptTransportStore struct {
	Store
	admitted bool
	awaited  bool
}

func (s *childInterruptTransportStore) AdmitChildInterrupt(context.Context, *agentcontrollerv1.AdmitChildInterruptRequest) (*agentcontrollerv1.AdmitChildInterruptResponse, error) {
	s.admitted = true
	return &agentcontrollerv1.AdmitChildInterruptResponse{Outcome: &agentcontrollerv1.AdmitChildInterruptResponse_Committed{Committed: &agentcontrollerv1.AdmitChildInterruptCommitted{ControlOperationId: "source"}}}, nil
}

func (s *childInterruptTransportStore) AwaitChildInterrupt(context.Context, *agentcontrollerv1.AwaitChildInterruptRequest) (*agentcontrollerv1.AwaitChildInterruptResponse, error) {
	s.awaited = true
	return &agentcontrollerv1.AwaitChildInterruptResponse{Outcome: &agentcontrollerv1.AwaitChildInterruptResponse_Completed{Completed: &agentcontrollerv1.AwaitChildInterruptCompleted{}}}, nil
}

func TestRuntimeAPIMethodAuthorizerGivesTheGatewayItsCallsOnly(t *testing.T) {
	t.Parallel()
	provider := []string{
		agentcontrollerv1.AgentControllerService_ResolveTransientAttachment_FullMethodName,
		agentcontrollerv1.AgentControllerService_ResolveAttachment_FullMethodName,
	}
	mcp := []string{
		agentcontrollerv1.AgentControllerService_ClaimMcpToolResult_FullMethodName,
		agentcontrollerv1.AgentControllerService_CommitMcpToolResult_FullMethodName,
		agentcontrollerv1.AgentControllerService_RelinquishMcpToolResult_FullMethodName,
	}
	for _, role := range []roletoken.Role{roletoken.RoleGateway, roletoken.RoleAgentController, roletoken.RoleEntry, ""} {
		for _, method := range append(append(append([]string{}, provider...), mcp...), agentcontrollerv1.AgentControllerService_WriteEvent_FullMethodName, "/unknown") {
			want := role == roletoken.RoleGateway && (containsAuthMethod(provider, method) || containsAuthMethod(mcp, method))
			err := MethodAuthorizer(auth.Identity{Role: role}, method)
			if want {
				if err != nil {
					t.Fatalf("%s %s: %v", role, method, err)
				}
			} else if status.Code(err) != codes.PermissionDenied {
				t.Fatalf("%s %s status=%v; want permission denied", role, method, err)
			}
		}
	}
}

func TestRuntimeAPIMethodAuthorizerPreservesRuntimePrivileges(t *testing.T) {
	t.Parallel()
	caller := auth.Identity{Role: roletoken.RoleRuntime}
	for _, method := range []string{
		agentcontrollerv1.AgentControllerService_SettleToolResult_FullMethodName,
		agentcontrollerv1.AgentControllerService_RefreshRuntimeBindingToken_FullMethodName,
		agentcontrollerv1.AgentControllerService_AdmitChildInterrupt_FullMethodName,
		agentcontrollerv1.AgentControllerService_AwaitChildInterrupt_FullMethodName,
		agentcontrollerv1.AgentControllerService_AdmitToolCall_FullMethodName,
		agentcontrollerv1.AgentControllerService_AdmitToolControl_FullMethodName,
		agentcontrollerv1.AgentControllerService_CancelToolCall_FullMethodName,
		agentcontrollerv1.AgentControllerService_AwaitToolCall_FullMethodName,
		agentcontrollerv1.AgentControllerService_SettleMachineCallResult_FullMethodName,
		agentcontrollerv1.AgentControllerService_CloseOutApprovalReviewerCall_FullMethodName,
	} {
		if err := MethodAuthorizer(caller, method); err != nil {
			t.Fatalf("Runtime %s: %v", method, err)
		}
	}
	for _, method := range []string{agentcontrollerv1.AgentControllerService_ClaimMcpToolResult_FullMethodName, agentcontrollerv1.AgentControllerService_ResolveAttachment_FullMethodName, agentcontrollerv1.AgentControllerService_ResolveTransientAttachment_FullMethodName, "/unknown"} {
		if err := MethodAuthorizer(caller, method); status.Code(err) != codes.PermissionDenied {
			t.Fatalf("Runtime %s: %v; want denied", method, err)
		}
	}
}

func containsAuthMethod(methods []string, method string) bool {
	for _, m := range methods {
		if m == method {
			return true
		}
	}
	return false
}

func TestRuntimeChildInterruptRPCsCrossAuthorizedGRPCSurface(t *testing.T) {
	t.Parallel()
	listener := bufconn.Listen(1024 * 1024)
	identity := auth.Identity{Role: roletoken.RoleRuntime}
	server := grpc.NewServer(grpc.UnaryInterceptor(func(ctx context.Context, request any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if err := MethodAuthorizer(identity, info.FullMethod); err != nil {
			return nil, err
		}
		return handler(ctx, request)
	}))
	store := &childInterruptTransportStore{}
	Register(server, store)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	connection, err := grpc.NewClient("passthrough:///child-interrupt", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }))
	if err != nil {
		t.Fatalf("dial child interrupt transport: %v", err)
	}
	t.Cleanup(func() { _ = connection.Close() })
	client := agentcontrollerv1.NewAgentControllerServiceClient(connection)
	if _, err := client.AdmitChildInterrupt(context.Background(), &agentcontrollerv1.AdmitChildInterruptRequest{}); err != nil {
		t.Fatalf("AdmitChildInterrupt transport: %v", err)
	}
	if _, err := client.AwaitChildInterrupt(context.Background(), &agentcontrollerv1.AwaitChildInterruptRequest{}); err != nil {
		t.Fatalf("AwaitChildInterrupt transport: %v", err)
	}
	if !store.admitted || !store.awaited {
		t.Fatalf("forwarded calls = admitted %t awaited %t; want both", store.admitted, store.awaited)
	}
}
