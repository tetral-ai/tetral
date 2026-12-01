package integration

import (
	"context"
	"net"
	"net/http"
	"slices"
	"strconv"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	internalgrpcauth "github.com/tetral-ai/tetral/internal/internalgrpc/auth"
	"github.com/tetral-ai/tetral/internal/launcher"
	"github.com/tetral-ai/tetral/internal/roletoken"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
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

	t.Run("a user's key at RuntimeAPI", func(t *testing.T) {
		as := func(bearer string, extra ...string) context.Context {
			return metadata.AppendToOutgoingContext(ctx, append([]string{"authorization", "bearer " + bearer}, extra...)...)
		}
		runtimeAPI := agentcontrollerv1.NewAgentControllerServiceClient(dial(10))
		register := &agentcontrollerv1.RegisterRuntimeProcessRequest{RuntimeProcessId: "process_crossing", Address: "127.0.0.1:1", Capacity: 1}
		_, runtimeAPIByKey := runtimeAPI.RegisterRuntimeProcess(as(key, internalgrpcauth.RuntimeIDMetadataKey, "runtime-crossing"), register)
		_, runtimeAPIByRuntime := runtimeAPI.RegisterRuntimeProcess(as(runtime, internalgrpcauth.RuntimeIDMetadataKey, "runtime-crossing"), register)
		got := []codes.Code{status.Code(runtimeAPIByKey), status.Code(runtimeAPIByRuntime)}
		if !slices.Equal(got, []codes.Code{codes.Unauthenticated, codes.OK}) {
			t.Fatalf("RuntimeAPI with the key, with a Runtime's token = %v; want [Unauthenticated OK]", got)
		}
	})
}
