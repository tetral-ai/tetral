package integration

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/integration/transporttest"
	"github.com/tetral-ai/tetral/internal/auth"
	"github.com/tetral-ai/tetral/internal/blob"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	internalevents "github.com/tetral-ai/tetral/internal/eventstream"
	"github.com/tetral-ai/tetral/internal/gitticket"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	"github.com/tetral-ai/tetral/internal/testinfra"
	"github.com/tetral-ai/tetral/internal/vault"
	"github.com/tetral-ai/tetral/internal/workload"
	"github.com/tetral-ai/tetral/internal/workspace"
	api "github.com/tetral-ai/tetral/services/api"
	authservice "github.com/tetral-ai/tetral/services/auth"
	gitproxy "github.com/tetral-ai/tetral/services/git-proxy"
)

// The existing public-streaming fixture owns legal Bridge transactions and the
// developer client. This composition replaces only its edge and transport,
// retaining real role-separated services and durable stores behind Envoy.
type translatedPublicEdge struct {
	ctx                                  context.Context
	lifecycle                            *edgeTLSLifecycle
	client                               *http.Client
	transport                            *http.Transport
	baseURL, key                         string
	fixture                              *envoyGatewayTranslation
	gitAuthorization                     atomic.Pointer[string]
	apiRequests, eventRequests, gitCalls atomic.Int64
	authExchanges                        atomic.Int64
	// Production diagnostic sinks of the Check adapter and API router.
	checkRecords, apiRecords syncBuffer
}

// callContext bounds one edge-fixture call that has no limit of its own.
func (edge *translatedPublicEdge) callContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(edge.ctx, fixtureCallTimeout)
	t.Cleanup(cancel)
	return ctx
}

func (edge *translatedPublicEdge) factory(profile string) func(*testing.T, *storagetest.WorkloadDB, blob.BlobStore, func(*internalevents.PostgreSQLReader, *auth.InternalPrincipalVerifier, string) http.Handler) (string, string, string) {
	return func(t *testing.T, pools *storagetest.WorkloadDB, objects blob.BlobStore, eventFactory func(*internalevents.PostgreSQLReader, *auth.InternalPrincipalVerifier, string) http.Handler) (string, string, string) {
		t.Helper()
		// testing.T.Context is canceled before registered cleanup runs. Keep
		// this fixture owner alive until its later-registered developers, listeners
		// and credentials have explicitly joined, then cancel last.
		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)
		edge.ctx = ctx
		ports, releasePorts := reserveEnvoyGatewayFixturePorts(t)
		// api.localhost is an explicit concrete API hostname. The developer
		// uses normal DNS and full CA/hostname verification without URL rewriting.
		fixture := translateProductionEnvoyGatewayHosts(t, profile, ports, "api.localhost", "git.localhost")
		fixture.ReleasePorts = releasePorts
		edge.fixture = fixture
		if edge.lifecycle != nil {
			edge.lifecycle.bind(ctx, fixture, profile)
		}
		private := transporttest.Must(auth.GenerateEd25519PrivateKeyBase64())
		signer := transporttest.Must(auth.NewInternalPrincipalSignerFromBase64(private))
		verifier := transporttest.Must(auth.NewInternalPrincipalVerifierFromBase64(signer.PublicKeyBase64()))
		bootstrapKey := strings.Repeat("e", auth.MinBootstrapKeyBytes)
		authDB := pools.OpenWorkload(t, "auth", nil)
		issuerVerifier := auth.NewAssertionVerifier(ctx)
		t.Cleanup(issuerVerifier.Close)
		authHandler := transporttest.Must(authservice.BuildRouter(edge.callContext(t), authservice.RouterBuildConfig{RawDatabase: authDB, AssertionVerifier: issuerVerifier, Config: authservice.Config{BootstrapAPIKey: bootstrapKey, BootstrapWorkspaceID: workspace.DefaultID, InternalPrincipalPrivateKeyB64: private, InternalPrincipalTTL: time.Minute}}))
		checkDiagnostics := workload.DefaultDiagnosticConfig()
		checkDiagnostics.Level = slog.LevelDebug
		checkLog := workload.NewProcessLogger(&edge.checkRecords, "auth", "test", "edge", checkDiagnostics)
		t.Cleanup(checkLog.CloseWithBudget)
		// The Check adapter samples API-key usage like the Auth application.
		usage := auth.NewAPIKeyUsageRecorder(authDB, checkLog.Logger)
		usage.Start(ctx)
		t.Cleanup(usage.Close)
		adapter := transporttest.Must(authservice.NewExternalAuthorization(authservice.ExternalAuthorizationConfig{Authenticator: &auth.RequestAuthenticator{Resolver: auth.NewAuthorityResolver(authDB, workspace.DefaultID, usage)}, Signer: signer, PrincipalTTL: time.Minute, Logger: checkLog.Logger}))
		edge.startCheck(ctx, t, fixture, profile, adapter)
		edge.startHTTP(ctx, t, fixture, profile, "auth", "127.0.0.2:8080", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == "POST" && r.URL.Path == "/v1/oauth/token" {
				edge.authExchanges.Add(1)
			}
			authHandler.ServeHTTP(w, r)
		}))
		apiDB := pools.OpenWorkload(t, "api", nil)
		data := t.TempDir()
		if err := os.Chmod(data, 0700); err != nil {
			t.Fatal(err)
		}
		if objects == nil {
			stores, _ := replicaMinIOStoresWithConfig(t)
			objects = stores()
		}
		apiLog := workload.NewProcessLogger(&edge.apiRecords, "api", "test", "edge", workload.DefaultDiagnosticConfig())
		t.Cleanup(apiLog.CloseWithBudget)
		apiHandler := transporttest.Must(api.BuildRouter(ctx, api.RouterConfig{RuntimeClient: dbconnect.NewClientForTesting(apiDB), RawDatabase: apiDB, VaultKey: publicEdgeVaultKey, DataDir: data, Logger: apiLog.Logger, Env: publicEdgeEnv{}, BlobStore: objects, PrincipalVerifier: verifier}))
		if owner, ok := apiHandler.(io.Closer); ok {
			t.Cleanup(func() {
				if err := owner.Close(); err != nil {
					t.Error("actual edge API owner failed to close")
				}
			})
		}
		guard := func(handler http.Handler, count *atomic.Int64) http.Handler {
			return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("Authorization") != "" || r.Header.Get("X-Api-Key") != "" || len(r.Header.Values("X-Tetral-Internal-Principal")) != 1 {
					http.Error(w, "edge credential mutation failure", 500)
					return
				}
				count.Add(1)
				handler.ServeHTTP(w, r)
			})
		}
		edge.startHTTP(ctx, t, fixture, profile, "api", "127.0.0.3:8080", guard(apiHandler, &edge.apiRequests))
		reader := internalevents.NewPostgreSQLReader(dbconnect.NewClientForTesting(pools.OpenWorkload(t, "event_stream", nil)), internalevents.WithPageTokenSecret([]byte(publicEdgeVaultKey)))
		edge.startHTTP(ctx, t, fixture, profile, "event-stream", "127.0.0.4:8080", guard(eventFactory(reader, verifier, signer.PublicKeyBase64()), &edge.eventRequests))
		gitDB := dbconnect.NewClientForTesting(pools.OpenWorkload(t, "git_proxy", nil))
		publicGit := transporttest.Must(url.Parse(fmt.Sprintf("https://git.localhost:%d", ports.HTTPS)))
		gitHandler := gitproxy.NewHTTPHandler(gitproxy.TicketValidator{ComputerStore: gitticket.NewPostgreSQLComputerTicketStore(gitDB)}, gitproxy.NewRepositoryPolicyAuthorizer(gitproxy.NewPostgreSQLRepositoryTokenResolver(gitDB, transporttest.Must(vault.NewEncryptor(publicEdgeVaultKey)))), gitproxy.HandlerOptions{PublicBaseURL: publicGit, Transport: edgeGitTransport{calls: &edge.gitCalls, expectedAuthorization: &edge.gitAuthorization}})
		edge.startHTTP(ctx, t, fixture, profile, "git-proxy", "127.0.0.5:8080", gitHandler)
		startEnvoyGatewayProxy(ctx, t, fixture)
		edgeAwaitReady(ctx, t, fixture)
		roots := x509.NewCertPool()
		roots.AppendCertsFromPEM(fixture.Authority.PEM)
		edge.transport = &http.Transport{ForceAttemptHTTP2: true, TLSClientConfig: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS13}, DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, network, fmt.Sprintf("127.0.0.1:%d", ports.HTTPS))
		}}
		edge.client = publicClient(t, &http.Client{Transport: edge.transport, Timeout: 60 * time.Second})
		t.Cleanup(edge.transport.CloseIdleConnections)
		edge.baseURL = fmt.Sprintf("https://api.localhost:%d", ports.HTTPS)
		request := transporttest.Must(http.NewRequestWithContext(ctx, "POST", edge.baseURL+"/v1/api_keys", bytes.NewBufferString(`{"name":"actual Envoy developer"}`)))
		request.Header.Set("Content-Type", "application/json")
		request.Header.Set("X-Api-Key", bootstrapKey)
		response, err := edge.client.Do(request)
		if err != nil {
			t.Fatal("actual Auth key creation through translated edge failed")
		}
		defer func() { _ = response.Body.Close() }()
		var created auth.CreateAPIKeyResult
		if response.StatusCode != 200 || json.NewDecoder(response.Body).Decode(&created) != nil || created.APIKey == "" || created.KeyKind != auth.KindStandard {
			t.Fatal("actual Auth key creation omitted a standard scoped key")
		}
		edge.key = created.APIKey
		caPath := filepath.Join(fixture.Directory, "public-ca.crt")
		if err := os.WriteFile(caPath, fixture.Authority.PEM, 0600); err != nil {
			t.Fatal(err)
		}
		return edge.baseURL, edge.key, caPath
	}
}

type edgeGitTransport struct {
	calls                 *atomic.Int64
	expectedAuthorization *atomic.Pointer[string]
}

func (transport edgeGitTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	if request.URL.Scheme != "https" || request.URL.Host != "github.com" || request.Header.Get("X-Tetral-Git-Ticket") != "" || request.Header.Get("X-Api-Key") != "" {
		return nil, fmt.Errorf("invalid controlled external Git transport boundary")
	}
	expected := ""
	if value := transport.expectedAuthorization.Load(); value != nil {
		expected = *value
	}
	if request.Header.Get("Authorization") != expected {
		return nil, fmt.Errorf("Git external credential injection boundary differs")
	}
	transport.calls.Add(1)
	if request.Body != nil {
		if _, err := io.Copy(io.Discard, request.Body); err != nil {
			return nil, err
		}
	}
	return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": []string{"application/x-git-upload-pack-result"}}, Body: io.NopCloser(strings.NewReader("0008NAK\n")), Request: request}, nil
}

func TestPostgreSQLEnvoyGatewayPublicParity(t *testing.T) {
	isolatedTLSPostgreSQLRoot(t, "envoy_gateway_business_assertion=", envoyGatewayCompositionBudget, func(t *testing.T) {
		for _, profile := range []string{"standard-routed", "hardened"} {
			t.Run(profile, func(t *testing.T) {
				edge := &translatedPublicEdge{}
				f := newPublicProjectionFixture(t, publicProjectionOptions{publicEdge: edge.factory(profile)})
				f.open(t, "preview", []string{"agent.message"}, "")
				f.open(t, "formal", nil, "")
				f.open(t, "thread", nil, f.thread(t))
				publicWait(t, "actual edge immediate SSE heartbeat", func() bool { return f.snapshot(t, "preview").Heartbeats > 0 })
				request := f.start(t, "", "")
				message := f.text(t, request, "before EOF through actual Envoy", false)
				f.publish(t, f.frame(request, "request_open", "", "", 0, ""), f.frame(request, "event_start", message, "agent.message", 0, ""), f.frame(request, "event_delta", message, "agent.message", 1, "before EOF "))
				preview := f.waitEvent(t, "preview", "event_delta", 1)
				if preview.Ended || publicPreviewText(preview, message) != "before EOF " {
					t.Fatal("translated edge aggregated the preview until stream EOF")
				}
				historicalEnd := f.end(t, request)
				var originalMessage, originalEnd map[string]any
				for _, viewer := range []string{"preview", "formal", "thread"} {
					ended := f.waitEvent(t, viewer, "span.model_request_end", 1)
					f.assertFormal(t, ended, []string{"before EOF through actual Envoy"})
					if viewer == "formal" {
						for _, event := range ended.Events {
							switch publicEventID(event) {
							case message:
								originalMessage = event
							case historicalEnd:
								originalEnd = event
							}
						}
					}
				}
				if originalMessage == nil || originalEnd == nil {
					t.Fatal("original stream omitted the committed message or exact End")
				}
				if edge.eventRequests.Load() != 3 || edge.apiRequests.Load() == 0 {
					t.Fatal("the developer's streams and CRUD did not reach their owning handlers")
				}
				// A fresh stream starts at the current high-water. Recover durable
				// history through the list API without replaying it into SSE.
				closed := f.client.closeViewer(t, "preview")
				if !closed.Ended {
					t.Fatal("stream cancellation failed to join")
				}
				f.open(t, "reconnected", []string{"agent.message"}, "")
				foundMessage, foundEnd, complete := false, false, false
				page := ""
				for range 128 {
					history := f.list(t, "", "asc", page)
					for _, event := range history.Data {
						switch publicEventID(event) {
						case message:
							foundMessage = reflect.DeepEqual(event, originalMessage)
						case historicalEnd:
							foundEnd = reflect.DeepEqual(event, originalEnd)
						}
					}
					if history.Next == nil {
						complete = true
						break
					}
					if *history.Next == "" || *history.Next == page {
						t.Fatal("durable-history cursor did not advance")
					}
					page = *history.Next
				}
				if !complete || !foundMessage || !foundEnd {
					t.Fatal("the developer's list did not recover the exact original message and End content")
				}
				edge.assertChildVisibility(t, f, message, historicalEnd)
				edge.assertCachedKeycloak(t, f)
				t.Logf("envoy_gateway_business_assertion=actual_services profile=%s passed=true", profile)
			})
		}
	})
}

func (edge *translatedPublicEdge) assertChildVisibility(t *testing.T, f *publicProjectionFixture, historicalMessage, historicalEnd string) {
	t.Helper()
	setup := f.start(t, "", "")
	child := f.child(t, setup)
	f.end(t, setup)
	f.open(t, "child", nil, child)
	request := f.start(t, child, "")
	message := f.text(t, request, "child formal text through Envoy", false)
	// Deliberate ineligible preview input crosses the real broker; formal
	// child admission remains a positive control through the Thread URL.
	f.publish(t, f.frame(request, "request_open", "", "", 0, ""), f.frame(request, "event_start", message, "agent.message", 0, ""), f.frame(request, "event_delta", message, "agent.message", 1, "forbidden child preview"))
	f.end(t, request)
	childResult := f.waitEvent(t, "child", "span.model_request_end", 1)
	f.assertFormal(t, childResult, []string{"child formal text through Envoy"})
	assertPublicPreviewShapes(t, childResult, nil, nil)
	// A subsequent legal primary End fences the ordinary Session viewer.
	fence := f.start(t, "", "")
	fenceEnd := f.end(t, fence)
	session := f.waitEvent(t, "reconnected", "span.model_request_end", 2)
	fenceSeen := false
	for _, event := range session.Events {
		identity := publicEventID(event)
		if identity == fenceEnd && publicEventType(event) == "span.model_request_end" {
			fenceSeen = true
		}
		if identity == message || identity == historicalMessage || identity == historicalEnd || publicEventType(event) == "event_start" || publicEventType(event) == "event_delta" {
			t.Fatal("Session stream replayed old formal/preview data or leaked child generated text")
		}
	}
	if !fenceSeen {
		t.Fatal("reconnected stream omitted the exact new primary fence End")
	}
	ids := publicProjectionAllPages(t, f, "", "asc", false)
	if publicProjectionContains(ids, message) {
		t.Fatal("Session list leaked child generated text")
	}
	if edge.eventRequests.Load() != 5 {
		t.Fatal("reconnect or actual child Thread stream failed to reach owning service")
	}
}

func (edge *translatedPublicEdge) assertCachedKeycloak(t *testing.T, f *publicProjectionFixture) {
	t.Helper()
	fixture, err := testinfra.LoadKeycloakFixture()
	if err != nil {
		t.Fatal(err)
	}
	realm, err := fixture.ProvisionRealm(edge.ctx)
	if err != nil {
		t.Fatal("real Keycloak realm provisioning failed")
	}
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), 10*time.Second)
		defer stop()
		if realm.Close(cleanup) != nil {
			t.Error("real Keycloak realm cleanup failed")
		}
	})
	ca := transporttest.Must(os.ReadFile(realm.CAPath))
	issuer := transporttest.Must(url.Parse(realm.Issuer))
	rule := auth.FederationRule{ID: "fdrl_envoy", OrganizationID: "org_envoy", Issuer: realm.Issuer, Audience: realm.Audience, JWKSURL: realm.JWKSURL, AllowedOrigins: []string{issuer.Scheme + "://" + issuer.Host}, AllowedCIDRs: realm.AllowedCIDRs, TrustedCAPEM: string(ca), Algorithm: "RS256", Enabled: true}
	for _, actor := range []struct {
		name, subject, kind, selector string
		assertion                     func(context.Context) (string, error)
	}{
		{"human", realm.HumanSubject, auth.IdentityHuman, "", realm.HumanAssertion},
		{"service", realm.ServiceSubject, auth.IdentityService, realm.ServiceAccountID, realm.ServiceAssertion},
	} {
		identity := "identity_envoy_" + actor.name
		document := auth.PolicyDocument{FederationRules: []auth.FederationRule{rule}, Identities: []auth.IdentityBinding{{ID: identity, OrganizationID: rule.OrganizationID, Issuer: rule.Issuer, Subject: actor.subject, Kind: actor.kind, ServiceAccountID: actor.selector, Enabled: true}}, WorkspaceGrants: []auth.WorkspaceGrant{{ID: "grant_envoy_" + actor.name, IdentityID: identity, WorkspaceID: workspace.DefaultID, Role: auth.WorkspaceFullAccess, Enabled: true}}}
		if _, err := auth.NewPolicyStore(f.db).Apply(edge.callContext(t), document); err != nil {
			t.Fatal("actual issuer policy import failed")
		}
		assertion := transporttest.Must(actor.assertion(edge.ctx))
		path := filepath.Join(t.TempDir(), "identity.jwt")
		if os.WriteFile(path, []byte(assertion), 0600) != nil {
			t.Fatal("write private issuer assertion")
		}
		before := edge.authExchanges.Load()
		developer := newOIDCDeveloper(t, edge.baseURL, path, map[string]string{"federation_rule_id": rule.ID, "organization_id": rule.OrganizationID,
			"workspace_id": "default", "service_account_id": actor.selector}, filepath.Join(edge.fixture.Directory, "public-ca.crt"))
		developer.exchange(t)
		if edge.authExchanges.Load() != before+1 {
			t.Fatal("the edge did not pass exactly one exchange to Auth")
		}
	}
}
