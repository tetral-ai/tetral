package auth

import (
	"context"
	"errors"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"

	"github.com/tetral-ai/tetral/internal/workload"
)

type RoleCredentials struct {
	token string
}

func NewRoleCredentials(token string) RoleCredentials {
	return RoleCredentials{token: token}
}

func (c RoleCredentials) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	if c.token == "" {
		return nil, errors.New("role token unavailable")
	}
	return map[string]string{"authorization": "bearer " + c.token}, nil
}

func (RoleCredentials) RequireTransportSecurity() bool {
	return false
}

func TraceparentUnaryClientInterceptor() grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		return invoker(withOutgoingTraceparent(ctx), method, req, reply, cc, opts...)
	}
}

func TraceparentStreamClientInterceptor() grpc.StreamClientInterceptor {
	return func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
		return streamer(withOutgoingTraceparent(ctx), desc, cc, method, opts...)
	}
}

func withOutgoingTraceparent(ctx context.Context) context.Context {
	if traceparent := workload.ContextTraceparent(ctx); traceparent != "" {
		return metadata.AppendToOutgoingContext(ctx, "traceparent", traceparent)
	}
	return ctx
}
