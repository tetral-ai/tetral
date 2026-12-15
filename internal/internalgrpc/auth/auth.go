package auth

import (
	"context"
	"strings"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/tetral-ai/tetral/internal/roletoken"
)

const RuntimeIDMetadataKey = "tetral-runtime-id"

type Identity struct {
	Role      roletoken.Role
	RuntimeID string
}

type contextKey struct{}

func IdentityFromContext(ctx context.Context) (Identity, bool) {
	identity, ok := ctx.Value(contextKey{}).(Identity)
	return identity, ok
}

func ContextWithIdentity(ctx context.Context, identity Identity) context.Context {
	return context.WithValue(ctx, contextKey{}, identity)
}

type RoleAuthenticator struct {
	verifier roletoken.Verifier
}

func NewRoleAuthenticator(verifier roletoken.Verifier) *RoleAuthenticator {
	return &RoleAuthenticator{verifier: verifier}
}

func (a *RoleAuthenticator) Authenticate(ctx context.Context, token string) (Identity, error) {
	if a == nil || token == "" {
		return Identity{}, unauthenticated()
	}
	role, err := a.verifier.Verify(token)
	if err != nil {
		return Identity{}, unauthenticated()
	}
	identity := Identity{Role: role}
	values := metadata.ValueFromIncomingContext(ctx, RuntimeIDMetadataKey)
	if role == roletoken.RoleRuntime {
		if len(values) != 1 || !validRuntimeID(values[0]) {
			return Identity{}, unauthenticated()
		}
		identity.RuntimeID = values[0]
	} else if len(values) != 0 {
		return Identity{}, unauthenticated()
	}
	return identity, nil
}

func validRuntimeID(value string) bool {
	return value != "" && len(value) <= 128 && strings.TrimSpace(value) == value && !strings.ContainsAny(value, "\x00\r\n\t ")
}

func TokenFromIncomingContext(ctx context.Context) (string, error) {
	values := metadata.ValueFromIncomingContext(ctx, "authorization")
	if len(values) != 1 {
		return "", unauthenticated()
	}
	value := strings.TrimSpace(values[0])
	prefix, token, ok := strings.Cut(value, " ")
	if !ok || !strings.EqualFold(prefix, "bearer") || strings.TrimSpace(token) == "" || strings.Contains(strings.TrimSpace(token), " ") {
		return "", unauthenticated()
	}
	return strings.TrimSpace(token), nil
}

func unauthenticated() error {
	return status.Error(codes.Unauthenticated, "unauthenticated")
}

func PermissionDenied() error {
	return status.Error(codes.PermissionDenied, "permission denied")
}

func (a *RoleAuthenticator) require(ctx context.Context, allowed roletoken.Role) error {
	token, err := TokenFromIncomingContext(ctx)
	if err != nil {
		return err
	}
	identity, err := a.Authenticate(ctx, token)
	if err != nil {
		return err
	}
	if identity.Role != allowed {
		return PermissionDenied()
	}
	return nil
}

func (a *RoleAuthenticator) RequireRole(allowed roletoken.Role) []grpc.ServerOption {
	return []grpc.ServerOption{
		grpc.ChainUnaryInterceptor(func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
			if err := a.require(ctx, allowed); err != nil {
				return nil, err
			}
			return next(ctx, req)
		}),
		grpc.ChainStreamInterceptor(func(service any, stream grpc.ServerStream, _ *grpc.StreamServerInfo, next grpc.StreamHandler) error {
			if err := a.require(stream.Context(), allowed); err != nil {
				return err
			}
			return next(service, stream)
		}),
	}
}
