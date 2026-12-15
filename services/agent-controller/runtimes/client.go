package runtimes

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"

	"github.com/tetral-ai/tetral/internal/id"
	internalgrpc "github.com/tetral-ai/tetral/internal/internalgrpc"
	internalgrpcauth "github.com/tetral-ai/tetral/internal/internalgrpc/auth"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/sessionrpc"
	agentruntimev1 "github.com/tetral-ai/tetral/services/agent-runtime/gen/tetral/agent_runtime/v1"
)

type CommandClient struct {
	Credentials internalgrpcauth.RoleCredentials
	Policy      CommandPolicy
	DialOptions []grpc.DialOption
	mutex       sync.Mutex
	channels    map[string]*grpc.ClientConn
	closed      bool
}

func NewCommandClient(credentials internalgrpcauth.RoleCredentials, dialOptions ...grpc.DialOption) *CommandClient {
	return &CommandClient{Credentials: credentials, DialOptions: append([]grpc.DialOption(nil), dialOptions...)}
}

func (c *CommandClient) Close() error {
	if c == nil {
		return nil
	}
	c.mutex.Lock()
	defer c.mutex.Unlock()
	if c.closed {
		return nil
	}
	c.closed = true
	var failures []error
	for _, connection := range c.channels {
		failures = append(failures, connection.Close())
	}
	c.channels = nil
	return errors.Join(failures...)
}

func (c *CommandClient) channel(target runtimecontrol.RuntimeTarget) (*grpc.ClientConn, error) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	if c.closed {
		return nil, errors.New("runtime command client is closed")
	}
	address := "passthrough:///" + target.Address
	if connection := c.channels[address]; connection != nil {
		return connection, nil
	}
	options := append([]grpc.DialOption{}, internalgrpc.RuntimeCommandRPCDialOptions()...)
	options = append(options, grpc.WithDisableRetry())
	if len(c.DialOptions) == 0 {
		options = append(options, grpc.WithTransportCredentials(insecure.NewCredentials()))
	} else {
		options = append(options, c.DialOptions...)
	}
	options = append(options, grpc.WithPerRPCCredentials(c.Credentials))
	connection, err := grpc.NewClient(address, options...)
	if err != nil {
		return nil, err
	}
	if c.channels == nil {
		c.channels = make(map[string]*grpc.ClientConn)
	}
	c.channels[address] = connection
	return connection, nil
}

func runtimeCall[Request proto.Message, Response any](ctx context.Context, c *CommandClient, target runtimecontrol.RuntimeTarget, request Request, invoke func(agentruntimev1.AgentRuntimeServiceClient, context.Context, Request) (Response, error)) (Response, error) {
	var zero Response
	if c == nil {
		return zero, errors.New("runtime command client is required")
	}
	if proto.Size(request) > runtimeCommandMessageLimit(request) {
		return zero, &PayloadTooLargeError{}
	}
	if target.Address == "" {
		return zero, errors.New("runtime target is required")
	}
	method := strings.TrimSuffix(string(request.ProtoReflect().Descriptor().Name()), "Request")
	timeout, err := c.Policy.timeout(method)
	if err != nil {
		return zero, err
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	conn, err := c.channel(target)
	if err != nil {
		return zero, err
	}
	client := agentruntimev1.NewAgentRuntimeServiceClient(conn)
	return invoke(client, ctx, request)
}

func (c *CommandClient) AcceptInput(ctx context.Context, target runtimecontrol.RuntimeTarget, request *agentruntimev1.AcceptInputRequest) (*agentruntimev1.AcceptInputResponse, error) {
	return runtimeCall(ctx, c, target, request, func(client agentruntimev1.AgentRuntimeServiceClient, ctx context.Context, request *agentruntimev1.AcceptInputRequest) (*agentruntimev1.AcceptInputResponse, error) {
		return client.AcceptInput(ctx, request)
	})
}
func (c *CommandClient) RecoverThread(ctx context.Context, target runtimecontrol.RuntimeTarget, request *agentruntimev1.RecoverThreadRequest) (*agentruntimev1.RecoverThreadResponse, error) {
	return runtimeCall(ctx, c, target, request, func(client agentruntimev1.AgentRuntimeServiceClient, ctx context.Context, request *agentruntimev1.RecoverThreadRequest) (*agentruntimev1.RecoverThreadResponse, error) {
		return client.RecoverThread(ctx, request)
	})
}
func (c *CommandClient) AcceptAgentMail(ctx context.Context, target runtimecontrol.RuntimeTarget, request *agentruntimev1.AcceptAgentMailRequest) (*agentruntimev1.AcceptAgentMailResponse, error) {
	return runtimeCall(ctx, c, target, request, func(client agentruntimev1.AgentRuntimeServiceClient, ctx context.Context, request *agentruntimev1.AcceptAgentMailRequest) (*agentruntimev1.AcceptAgentMailResponse, error) {
		return client.AcceptAgentMail(ctx, request)
	})
}
func (c *CommandClient) AcceptNonStartingInput(ctx context.Context, target runtimecontrol.RuntimeTarget, request *agentruntimev1.AcceptNonStartingInputRequest) (*agentruntimev1.AcceptNonStartingInputResponse, error) {
	return runtimeCall(ctx, c, target, request, func(client agentruntimev1.AgentRuntimeServiceClient, ctx context.Context, request *agentruntimev1.AcceptNonStartingInputRequest) (*agentruntimev1.AcceptNonStartingInputResponse, error) {
		return client.AcceptNonStartingInput(ctx, request)
	})
}

func (c *CommandClient) AcceptTaskNotification(ctx context.Context, target runtimecontrol.RuntimeTarget, request *agentruntimev1.AcceptTaskNotificationRequest) (*agentruntimev1.AcceptTaskNotificationResponse, error) {
	return runtimeCall(ctx, c, target, request, func(client agentruntimev1.AgentRuntimeServiceClient, ctx context.Context, request *agentruntimev1.AcceptTaskNotificationRequest) (*agentruntimev1.AcceptTaskNotificationResponse, error) {
		return client.AcceptTaskNotification(ctx, request)
	})
}
func (c *CommandClient) Interrupt(ctx context.Context, target runtimecontrol.RuntimeTarget, request *agentruntimev1.InterruptRequest) (*agentruntimev1.InterruptResponse, error) {
	return runtimeCall(ctx, c, target, request, func(client agentruntimev1.AgentRuntimeServiceClient, ctx context.Context, request *agentruntimev1.InterruptRequest) (*agentruntimev1.InterruptResponse, error) {
		return client.Interrupt(ctx, request)
	})
}
func (c *CommandClient) ResolveToolConfirmation(ctx context.Context, target runtimecontrol.RuntimeTarget, request *agentruntimev1.ResolveToolConfirmationRequest) (*agentruntimev1.ResolveToolConfirmationResponse, error) {
	return runtimeCall(ctx, c, target, request, func(client agentruntimev1.AgentRuntimeServiceClient, ctx context.Context, request *agentruntimev1.ResolveToolConfirmationRequest) (*agentruntimev1.ResolveToolConfirmationResponse, error) {
		return client.ResolveToolConfirmation(ctx, request)
	})
}
func (c *CommandClient) ResolveCustomToolResult(ctx context.Context, target runtimecontrol.RuntimeTarget, request *agentruntimev1.ResolveCustomToolResultRequest) (*agentruntimev1.ResolveCustomToolResultResponse, error) {
	return runtimeCall(ctx, c, target, request, func(client agentruntimev1.AgentRuntimeServiceClient, ctx context.Context, request *agentruntimev1.ResolveCustomToolResultRequest) (*agentruntimev1.ResolveCustomToolResultResponse, error) {
		return client.ResolveCustomToolResult(ctx, request)
	})
}
func (c *CommandClient) ApplyRuntimeConfig(ctx context.Context, target runtimecontrol.RuntimeTarget, request *agentruntimev1.ApplyRuntimeConfigRequest) (*agentruntimev1.ApplyRuntimeConfigResponse, error) {
	return runtimeCall(ctx, c, target, request, func(client agentruntimev1.AgentRuntimeServiceClient, ctx context.Context, request *agentruntimev1.ApplyRuntimeConfigRequest) (*agentruntimev1.ApplyRuntimeConfigResponse, error) {
		return client.ApplyRuntimeConfig(ctx, request, grpc.MaxCallSendMsgSize(sessionrpc.MaxAgentControllerGRPCMessageBytes))
	})
}

func runtimeCommandMessageLimit(request proto.Message) int {
	if _, config := request.(*agentruntimev1.ApplyRuntimeConfigRequest); config {
		return sessionrpc.MaxAgentControllerGRPCMessageBytes
	}
	return sessionrpc.MaxRuntimeCommandGRPCMessageBytes
}
func (c *CommandClient) CleanupSession(ctx context.Context, target runtimecontrol.RuntimeTarget, request *agentruntimev1.CleanupSessionRequest) (*agentruntimev1.CleanupSessionResponse, error) {
	return runtimeCall(ctx, c, target, request, func(client agentruntimev1.AgentRuntimeServiceClient, ctx context.Context, request *agentruntimev1.CleanupSessionRequest) (*agentruntimev1.CleanupSessionResponse, error) {
		return client.CleanupSession(ctx, request)
	})
}

type PayloadTooLargeError struct{}

func (*PayloadTooLargeError) Error() string {
	return "runtime command exceeds the transport fuse"
}

func (c *CommandClient) TellReleased(ctx context.Context, workspaceID, sessionID string, binding runtimecontrol.Binding) error {
	response, err := c.CleanupSession(ctx, runtimecontrol.RuntimeTargetOf(binding), &agentruntimev1.CleanupSessionRequest{
		WorkspaceId: workspaceID, SessionId: sessionID, BindingId: binding.BindingID,
		BindingGeneration: binding.BindingGeneration, TargetRuntimeId: binding.RuntimeID, RuntimeProcessId: binding.RuntimeProcessID,
		CleanupOperationId: id.New("cleanup_"), Reason: agentruntimev1.CleanupSessionReason_CLEANUP_SESSION_REASON_EXPIRED,
	})
	if err != nil {
		return err
	}
	if rejected := response.GetRejected(); rejected != nil {
		return fmt.Errorf("the Runtime kept the released Session: %s", rejected.GetReason())
	}
	return nil
}
