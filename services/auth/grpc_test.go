package tetralauth

import (
	"context"
	"crypto/ed25519"
	"database/sql"
	"errors"
	"testing"
	"time"

	internalgrpcauth "github.com/tetral-ai/tetral/internal/internalgrpc/auth"

	authv3 "github.com/envoyproxy/go-control-plane/envoy/service/auth/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/tetral-ai/tetral/internal/auth"
	"github.com/tetral-ai/tetral/internal/auth/authtest"
	"github.com/tetral-ai/tetral/internal/roletoken"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	"github.com/tetral-ai/tetral/internal/workload"
)

func TestAuthGRPCConfig(t *testing.T) {
	public, _, err := roletoken.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	base := exchangeTestEnv{roletoken.EnvPublicKey: roletoken.EncodePublicKey(public), EnvInternalPrincipalPrivateKeyB64: mustGenerateTestPrivateKey(t)}
	cfg, err := ConfigFromEnv(base)
	if err != nil || cfg.GRPCAddress != ":9095" || cfg.CheckCallers == nil {
		t.Fatalf("Auth default listener = %+v, %v", cfg, err)
	}
	for name, setting := range map[string]exchangeTestEnv{
		"HTTP collision": {EnvGRPCAddress: ":8080"}, "metrics collision": {EnvGRPCAddress: ":8081"}, "no role public key": {roletoken.EnvPublicKey: ""},
	} {
		t.Run(name, func(t *testing.T) {
			values := exchangeTestEnv{}
			for k, v := range base {
				values[k] = v
			}
			for k, v := range setting {
				values[k] = v
			}
			if _, err := ConfigFromEnv(values); err == nil {
				t.Fatal("unsafe listener configuration accepted")
			}
		})
	}
}

func testCheckCallers(t *testing.T) (*internalgrpcauth.RoleAuthenticator, grpc.DialOption) {
	t.Helper()
	public, private, err := roletoken.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	verifier, err := roletoken.NewVerifier(public)
	if err != nil {
		t.Fatal(err)
	}
	token, err := roletoken.Sign(private, roletoken.RoleEntry)
	if err != nil {
		t.Fatal(err)
	}
	credentials, err := internalgrpcauth.CredentialsFromEnv(exchangeTestEnv{roletoken.EnvToken: token})
	if err != nil {
		t.Fatal(err)
	}
	return internalgrpcauth.NewRoleAuthenticator(verifier), grpc.WithPerRPCCredentials(credentials)
}

func externalTestCheckListener(ctx context.Context, t *testing.T, admin *sql.DB, workloadDB *sql.DB, runtime *sql.DB, usage *auth.APIKeyUsageRecorder, adapter *ExternalAuthorization, signer *auth.InternalPrincipalSigner) {
	nativeDB := storagetest.OpenRuntimeRoleDBWithTracer(t, workloadDB, nil)
	nativeAdapter, err := NewExternalAuthorization(ExternalAuthorizationConfig{Authenticator: &auth.RequestAuthenticator{Resolver: auth.NewAuthorityResolver(nativeDB, usage)}, Signer: signer, PrincipalTTL: adapter.cfg.PrincipalTTL, Logger: adapter.cfg.Logger})
	if err != nil {
		t.Fatal(err)
	}
	control := auth.NewAuthorityResolver(runtime, usage)
	public, private, err := roletoken.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	verifier, err := roletoken.NewVerifier(public)
	if err != nil {
		t.Fatal(err)
	}
	_, foreign, err := roletoken.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	signed := func(key ed25519.PrivateKey, role roletoken.Role) grpc.DialOption {
		t.Helper()
		token, err := roletoken.Sign(key, role)
		if err != nil {
			t.Fatal(err)
		}
		credentials, err := internalgrpcauth.CredentialsFromEnv(exchangeTestEnv{roletoken.EnvToken: token})
		if err != nil {
			t.Fatal(err)
		}
		return grpc.WithPerRPCCredentials(credentials)
	}
	cfg := Config{GRPCAddress: "127.0.0.1:0", CheckCallers: internalgrpcauth.NewRoleAuthenticator(verifier)}
	metrics := workload.NewOperationMetrics("auth")
	server, err := OpenExternalAuthorizationServer(ctx, cfg, nativeAdapter, adapter.cfg.Logger, metrics)
	if err != nil {
		t.Fatal(err)
	}
	runCtx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	runJoined := false
	readiness := workload.NewReadiness()
	readiness.MarkReady()
	go func() { done <- server.Run(runCtx, readiness) }()
	t.Cleanup(func() {
		stop()
		if !runJoined {
			if err := <-done; err != nil {
				t.Errorf("Check listener did not join: %v", err)
			}
		}
		if readiness.Ready() {
			t.Error("Check listener drain retained readiness")
		}
		_ = server.Close()
	})
	dial := func(options ...grpc.DialOption) authv3.AuthorizationClient {
		t.Helper()
		conn, err := grpc.NewClient(server.listener.Addr().String(), append([]grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}, options...)...)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = conn.Close() })
		return authv3.NewAuthorizationClient(conn)
	}
	clientA := dial(signed(private, roletoken.RoleEntry))
	key, err := authtest.SeedIndependentKey(ctx, runtime, "ws_auth_test", "native-held")
	if err != nil {
		t.Fatal(err)
	}
	request := externalTestRequest("GET", "/v1/sessions", key.APIKey, nil)
	assertAllow := func(client authv3.AuthorizationClient) {
		t.Helper()
		response, err := client.Check(ctx, request)
		if err != nil || externalTestStatus(response) != 200 {
			t.Fatalf("Check failed: %v status=%d", err, externalTestStatus(response))
		}
		if _, _, err := signer.Verify(externalTestPrincipal(response), "GET", "/v1/sessions"); err != nil {
			t.Fatal(err)
		}
	}
	assertAllow(clientA)
	var negativeKeys []string
	for name, options := range map[string][]grpc.DialOption{
		"wrong role": {signed(private, roletoken.RoleAPI)}, "foreign key": {signed(foreign, roletoken.RoleEntry)}, "no token": nil,
	} {
		t.Run(name, func(t *testing.T) {
			negativeKey, err := authtest.SeedIndependentKey(ctx, runtime, "ws_auth_test", "negative "+name)
			if err != nil {
				t.Fatal(err)
			}
			negativeKeys = append(negativeKeys, negativeKey.ID)
			callCtx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
			defer cancel()
			response, err := dial(options...).Check(callCtx, externalTestRequest("GET", "/v1/sessions", negativeKey.APIKey, nil))
			if status.Code(err) != codes.Unauthenticated && status.Code(err) != codes.PermissionDenied || externalTestPrincipal(response) != "" {
				t.Fatalf("a caller without the entry role reached Check: %v", err)
			}
		})
	}
	flushAPIKeyUsage(ctx, t, admin, runtime, control)
	for _, id := range negativeKeys {
		var touched sql.NullTime
		if err := admin.QueryRowContext(ctx, `SELECT last_used_at FROM api_keys WHERE id=$1`, id).Scan(&touched); err != nil || touched.Valid {
			t.Fatal("a refused caller reached credential admission")
		}
	}
	held, err := admin.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := held.Rollback(); err != nil && !errors.Is(err, sql.ErrTxDone) {
			t.Error("native Check lock transaction rollback failed")
		}
	}()
	var holder int
	if err := held.QueryRowContext(ctx, `SELECT pg_backend_pid()`).Scan(&holder); err != nil {
		t.Fatal(err)
	}
	if _, err := held.ExecContext(ctx, `UPDATE api_keys SET name=name WHERE id=$1`, key.ID); err != nil {
		t.Fatal(err)
	}
	result := make(chan *authv3.CheckResponse, 1)
	failed := make(chan error, 1)
	go func() {
		response, err := clientA.Check(ctx, request)
		if err != nil {
			failed <- err
		} else {
			result <- response
		}
	}()
	externalAwaitBlock(ctx, t, admin, holder)
	if err := held.Commit(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-failed:
		t.Fatalf("a held Check failed: %v", err)
	case response := <-result:
		if externalTestStatus(response) != 200 {
			t.Fatal("held Check lost admission")
		}
	case <-ctx.Done():
		t.Fatal("held Check did not join")
	}

	drainKey, err := authtest.SeedIndependentKey(ctx, runtime, "ws_auth_test", "native drain")
	if err != nil {
		t.Fatal(err)
	}
	drainTx, err := admin.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := drainTx.Rollback(); err != nil && !errors.Is(err, sql.ErrTxDone) {
			t.Error("native Check lock transaction rollback failed")
		}
	}()
	var drainHolder int
	if err := drainTx.QueryRowContext(ctx, `SELECT pg_backend_pid()`).Scan(&drainHolder); err != nil {
		t.Fatal(err)
	}
	if _, err := drainTx.ExecContext(ctx, `UPDATE api_keys SET name=name WHERE id=$1`, drainKey.ID); err != nil {
		t.Fatal(err)
	}
	drainResult := make(chan *authv3.CheckResponse, 1)
	drainFailure := make(chan error, 1)
	go func() {
		response, err := clientA.Check(ctx, externalTestRequest("GET", "/v1/sessions", drainKey.APIKey, nil))
		if err != nil {
			drainFailure <- err
		} else {
			drainResult <- response
		}
	}()
	externalAwaitBlock(ctx, t, admin, drainHolder)
	stop()
	withdrawal, withdrawCancel := context.WithTimeout(ctx, 2*time.Second)
	defer withdrawCancel()
	for readiness.Ready() {
		select {
		case <-withdrawal.Done():
			t.Fatal("Check shutdown did not withdraw readiness")
		case <-time.After(5 * time.Millisecond):
		}
	}
	select {
	case err := <-done:
		runJoined = true
		t.Fatalf("listener joined before held Check completed: %v", err)
	default:
	}
	if err := drainTx.Commit(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-drainFailure:
		t.Fatalf("shutdown cancelled an admitted Check inside grace: %v", err)
	case response := <-drainResult:
		if externalTestStatus(response) != 200 {
			t.Fatal("admitted Check did not complete during grace")
		}
		if p, _, err := signer.Verify(externalTestPrincipal(response), "GET", "/v1/sessions"); err != nil || p.APIKeyID != drainKey.ID {
			t.Fatal("drained Check principal lost credential binding")
		}
	case <-ctx.Done():
		t.Fatal("admitted Check did not join during shutdown")
	}
	select {
	case err := <-done:
		runJoined = true
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("Check listener did not join after admitted work")
	}
	if authOperationSample(t, metrics, "tetral_long_operation_duration_seconds_count", "shutdown_grpc_drain", "ok") != 1 || authOperationSample(t, metrics, "tetral_operation_duration_seconds_count", externalAuthorizationCheckMethod, "ok") == 0 {
		t.Fatal("real native Check and held-owner drain durations were not exposed")
	}
	if err := server.Close(); err != nil {
		t.Fatal(err)
	}
	if err := nativeDB.Close(); err != nil {
		t.Fatal(err)
	}
	if nativeDB.Stats().InUse != 0 {
		t.Fatal("Check shutdown left an admitted pool user")
	}
}
