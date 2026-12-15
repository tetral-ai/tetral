package auth

import (
	"context"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/tetral-ai/tetral/internal/roletoken"
)

func TestTokenFromIncomingContextRequiresExactlyOneBearerToken(t *testing.T) {
	for _, test := range []struct {
		name string
		ctx  context.Context
	}{
		{name: "missing", ctx: context.Background()},
		{name: "duplicated", ctx: metadata.NewIncomingContext(context.Background(), metadata.Pairs("authorization", "Bearer one", "authorization", "Bearer two"))},
		{name: "non bearer", ctx: metadata.NewIncomingContext(context.Background(), metadata.Pairs("authorization", "Basic token"))},
		{name: "empty", ctx: metadata.NewIncomingContext(context.Background(), metadata.Pairs("authorization", "Bearer "))},
		{name: "malformed", ctx: metadata.NewIncomingContext(context.Background(), metadata.Pairs("authorization", "Bearer one two"))},
	} {
		t.Run(test.name, func(t *testing.T) {
			_, err := TokenFromIncomingContext(test.ctx)
			if status.Code(err) != codes.Unauthenticated {
				t.Fatalf("TokenFromIncomingContext error = %v; want Unauthenticated", err)
			}
		})
	}
}

func TestRoleAuthenticatorAcceptsOnlyTheKeysTokensAndTheRuntimesStatedIdentity(t *testing.T) {
	public, private, err := roletoken.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	_, otherPrivate, err := roletoken.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	verifier, err := roletoken.NewVerifier(public)
	if err != nil {
		t.Fatal(err)
	}
	authenticator := NewRoleAuthenticator(verifier)
	sign := func(key []byte, role roletoken.Role) string {
		token, err := roletoken.Sign(key, role)
		if err != nil {
			t.Fatal(err)
		}
		return token
	}
	runtimeToken := sign(private, roletoken.RoleRuntime)
	runtimeAPIToken := sign(private, roletoken.RoleAgentController)
	stating := func(id string) context.Context {
		return metadata.NewIncomingContext(context.Background(), metadata.Pairs(RuntimeIDMetadataKey, id))
	}
	for _, test := range []struct {
		name  string
		ctx   context.Context
		token string
		want  Identity
		ok    bool
	}{
		{"a role token of the key", context.Background(), runtimeAPIToken, Identity{Role: roletoken.RoleAgentController}, true},
		{"a Runtime states which one it is", stating("runtime-a"), runtimeToken, Identity{Role: roletoken.RoleRuntime, RuntimeID: "runtime-a"}, true},
		{"a Runtime that states nothing", context.Background(), runtimeToken, Identity{}, false},
		{"another role cannot state a Runtime", stating("runtime-a"), runtimeAPIToken, Identity{}, false},
		{"a token of another key", context.Background(), sign(otherPrivate, roletoken.RoleAgentController), Identity{}, false},
		{"no token", context.Background(), "", Identity{}, false},
		{"a token with its role altered", context.Background(), runtimeAPIToken[:len("tetral-role.")] + "cnVudGltZQ" + runtimeAPIToken[len("tetral-role.YWdlbnQtY29udHJvbGxlcg"):], Identity{}, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			identity, err := authenticator.Authenticate(test.ctx, test.token)
			if test.ok != (err == nil) || identity != test.want {
				t.Fatalf("Authenticate = %+v, %v; want %+v accepted=%v", identity, err, test.want, test.ok)
			}
			if err != nil && status.Code(err) != codes.Unauthenticated {
				t.Fatalf("refusal is %v; want Unauthenticated", err)
			}
		})
	}
}
