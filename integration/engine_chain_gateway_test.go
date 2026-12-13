package integration

import (
	"context"
	"io"
	"maps"
	"net"
	"net/http"
	"slices"
	"strconv"
	"strings"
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
	providergatewayv1 "github.com/tetral-ai/tetral/services/gateway/gen/tetral/provider_gateway/v1"
)

func TestEngineChainOneGatewayProcessServesItsTwoPartsAndStopsClean(t *testing.T) {
	besideOtherTests(t)
	c := newEngineChain(t)
	c.init()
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
	dial := func(offset int) *grpc.ClientConn {
		t.Helper()
		conn, err := grpc.NewClient(net.JoinHostPort("127.0.0.1", strconv.Itoa(c.portBase+offset)), grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = conn.Close() })
		return conn
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	as := func(role roletoken.Role) context.Context {
		return metadata.AppendToOutgoingContext(ctx, "authorization", "bearer "+signed(role), internalgrpcauth.RuntimeIDMetadataKey, "runtime-1")
	}
	model := func(conn *grpc.ClientConn, callCtx context.Context) codes.Code {
		stream, err := providergatewayv1.NewProviderGatewayServiceClient(conn).StreamProviderRequest(callCtx, &providergatewayv1.ProviderRequest{})
		if err == nil {
			_, err = stream.Recv()
		}
		return status.Code(err)
	}
	tool := func(conn *grpc.ClientConn, callCtx context.Context) codes.Code {
		_, err := providergatewayv1.NewMcpConnectorServiceClient(conn).RunMcpTool(callCtx, &providergatewayv1.RunMcpToolRequest{})
		return status.Code(err)
	}
	providerGateway, mcpConnector := dial(12), dial(14)

	got := []codes.Code{
		model(providerGateway, ctx), model(providerGateway, as(roletoken.RoleEntry)), model(providerGateway, as(roletoken.RoleRuntime)),
		tool(mcpConnector, ctx), tool(mcpConnector, as(roletoken.RoleEntry)), tool(mcpConnector, as(roletoken.RoleRuntime)),
		tool(providerGateway, as(roletoken.RoleRuntime)), model(mcpConnector, as(roletoken.RoleRuntime)),
	}
	want := []codes.Code{
		codes.Unauthenticated, codes.PermissionDenied, codes.InvalidArgument,
		codes.Unauthenticated, codes.PermissionDenied, codes.InvalidArgument,
		codes.Unimplemented, codes.Unimplemented,
	}
	if !slices.Equal(got, want) {
		t.Fatalf("each part with no token, Entry's token and a Runtime's token, then each part asked for the other's call = %v; want %v", got, want)
	}

	response, err := http.Get("http://" + net.JoinHostPort("127.0.0.1", strconv.Itoa(c.portBase+13)) + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	text, err := io.ReadAll(response.Body)
	_ = response.Body.Close()
	if err != nil || response.StatusCode != http.StatusOK {
		t.Fatalf("metrics: status %d, %v", response.StatusCode, err)
	}
	families := map[string]int{}
	pool := map[string]string{}
	for _, line := range strings.Split(string(text), "\n") {
		if name, found := strings.CutPrefix(line, "# TYPE "); found {
			families[strings.Fields(name)[0]]++
		}
		if sample := strings.Fields(line); len(sample) == 2 && strings.HasPrefix(sample[0], "db_pool_") {
			pool[sample[0]] = sample[1]
		}
	}
	if want := map[string]string{"db_pool_generations": "1", "db_pool_operations_in_progress": pool["db_pool_operations_in_progress"], "db_pool_max_open_connections": pool["db_pool_max_open_connections"]}; len(pool) != 3 || !maps.Equal(pool, want) || pool["db_pool_max_open_connections"] == "0" {
		t.Errorf("the database pool gauges are %v; want one pool held, its open operations counted and its connections bounded", pool)
	}
	for name, count := range families {
		if count != 1 {
			t.Errorf("metric family %s is declared %d times in one text", name, count)
		}
	}
	for _, name := range []string{"providergateway_ready", "mcpconnector_sessions_active", "tetral_long_operation_duration_seconds"} {
		if families[name] != 1 {
			t.Errorf("metric family %s is missing from the one text", name)
		}
	}

	gateway := c.pid("gateway")
	stopping := time.Now()
	c.stop()
	if took := time.Since(stopping); took > 10*time.Second {
		t.Fatalf("stop took %s while this test still held its two channels to the gateway", took)
	}
	if processAlive(gateway) {
		t.Fatalf("gateway process %d is alive after stop", gateway)
	}
	events := map[string]int{}
	var drained []string
	for _, record := range c.logRecords("gateway") {
		if record["service.name"] != "gateway" {
			t.Fatalf("a record of the gateway names the service %v: %v", record["service.name"], record)
		}
		event, _ := record["event"].(string)
		events[event]++
		if event == "workload.shutdown.phase_completed" {
			part, _ := record["component"].(string)
			operation, _ := record["operation"].(string)
			outcome, _ := record["outcome"].(string)
			drained = append(drained, part+" "+operation+" "+outcome)
		}
	}
	slices.Sort(drained)
	if !slices.Equal(drained, []string{"mcp-connector shutdown_drain ok", "provider-gateway shutdown_drain ok"}) {
		t.Fatalf("the parts' shutdown records = %v; want one finished drain of each part", drained)
	}
	if events["workload.started"] != 1 || events["workload.cleanup_failed"] != 0 || events["workload.shutdown_deadline_exceeded"] != 0 || events["workload.command_failed"] != 0 {
		t.Fatalf("gateway's lifecycle records = %v; want one start and no failure", events)
	}
}
