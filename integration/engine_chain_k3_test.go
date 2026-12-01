package integration

import (
	"context"
	"net"
	"net/http"
	"slices"
	"strconv"
	"testing"
	"time"

	authv3 "github.com/envoyproxy/go-control-plane/envoy/service/auth/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	internalgrpcauth "github.com/tetral-ai/tetral/internal/internalgrpc/auth"
	"github.com/tetral-ai/tetral/internal/launcher"
	"github.com/tetral-ai/tetral/internal/roletoken"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
)

func TestEngineChainK3ARoleTokenAndAUserCredentialAreNeverTakenForEachOther(t *testing.T) {
	c := newEngineChain(t)
	c.init()
	key := c.createWorkspace("first")
	c.start()
	secrets, err := launcher.Home{Dir: c.home}.ReadSecrets()
	if err != nil {
		t.Fatal(err)
	}
	signed := func(role roletoken.Role) string {
		t.Helper()
		token, err := roletoken.Sign(secrets.RolePrivateKey, role)
		if err != nil {
			t.Fatal(err)
		}
		return token
	}
	entry, runtime := signed(roletoken.RoleEntry), signed(roletoken.RoleRuntime)

	t.Run("a role token at the public entry", func(t *testing.T) {
		got := []int{
			c.call(http.MethodGet, "/v1/agents", http.Header{"Authorization": {"Bearer " + entry}}, nil).status,
			c.call(http.MethodGet, "/v1/agents", http.Header{"X-Api-Key": {entry}}, nil).status,
			c.call(http.MethodGet, "/v1/agents", http.Header{"Authorization": {"Bearer " + runtime}}, nil).status,
			c.call(http.MethodGet, "/v1/agents", apiKey(key), nil).status,
		}
		if !slices.Equal(got, []int{http.StatusUnauthorized, http.StatusUnauthorized, http.StatusUnauthorized, http.StatusOK}) {
			t.Fatalf("Entry's token as a bearer and as a key, a Runtime's token as a bearer, the workspace key = %v; want [401 401 401 200]", got)
		}
	})

	dial := func(offset int) *grpc.ClientConn {
		t.Helper()
		conn, err := grpc.NewClient(net.JoinHostPort("127.0.0.1", strconv.Itoa(c.portBase+offset)), grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = conn.Close() })
		return conn
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	t.Run("a user's key at Auth's check and at Bridge", func(t *testing.T) {
		check := authv3.NewAuthorizationClient(dial(2))
		request := &authv3.CheckRequest{Attributes: &authv3.AttributeContext{Request: &authv3.AttributeContext_Request{Http: &authv3.AttributeContext_HttpRequest{Method: http.MethodGet, Path: "/v1/agents?beta=true"}}}}
		as := func(bearer string, extra ...string) context.Context {
			return metadata.AppendToOutgoingContext(ctx, append([]string{"authorization", "bearer " + bearer}, extra...)...)
		}
		_, byKey := check.Check(as(key), request)
		_, byEntry := check.Check(as(entry), request)
		bridge := bridgev1.NewAgentRuntimeBridgeServiceClient(dial(10))
		register := &bridgev1.RegisterRuntimeProcessRequest{RuntimeProcessId: "process_crossing", Address: "127.0.0.1:1", Capacity: 1}
		_, bridgeByKey := bridge.RegisterRuntimeProcess(as(key, internalgrpcauth.RuntimeIDMetadataKey, "runtime-crossing"), register)
		_, bridgeByRuntime := bridge.RegisterRuntimeProcess(as(runtime, internalgrpcauth.RuntimeIDMetadataKey, "runtime-crossing"), register)
		got := []codes.Code{status.Code(byKey), status.Code(byEntry), status.Code(bridgeByKey), status.Code(bridgeByRuntime)}
		if !slices.Equal(got, []codes.Code{codes.Unauthenticated, codes.OK, codes.Unauthenticated, codes.OK}) {
			t.Fatalf("Auth's check with the key, with Entry's token; Bridge with the key, with a Runtime's token = %v; want [Unauthenticated OK Unauthenticated OK]", got)
		}
	})
}
