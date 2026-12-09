package integration

import (
	"bufio"
	"bytes"
	"context"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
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
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

type testIssuer struct {
	server *httptest.Server
	key    *rsa.PrivateKey
}

func newTestIssuer(t *testing.T) *testIssuer {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	issuer := &testIssuer{key: key}
	issuer.server = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"keys": []any{map[string]any{
			"kty": "RSA", "kid": "test-key", "use": "sig", "alg": "RS256",
			"n": base64.RawURLEncoding.EncodeToString(key.N.Bytes()),
			"e": base64.RawURLEncoding.EncodeToString(big.NewInt(int64(key.E)).Bytes()),
		}}})
	}))
	t.Cleanup(issuer.server.Close)
	return issuer
}

func (i *testIssuer) url() string { return i.server.URL }

func (i *testIssuer) caPEM() string {
	return string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: i.server.Certificate().Raw}))
}

func (i *testIssuer) assertion(t *testing.T, subject, audience string) string {
	t.Helper()
	encode := func(value any) string {
		data, err := json.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		return base64.RawURLEncoding.EncodeToString(data)
	}
	signed := encode(map[string]any{"alg": "RS256", "kid": "test-key", "typ": "JWT"}) + "." +
		encode(map[string]any{"iss": i.url(), "sub": subject, "aud": audience, "exp": time.Now().Add(5 * time.Minute).Unix(), "iat": time.Now().Unix()})
	digest := sha256.Sum256([]byte(signed))
	signature, err := rsa.SignPKCS1v15(rand.Reader, i.key, crypto.SHA256, digest[:])
	if err != nil {
		t.Fatal(err)
	}
	return signed + "." + base64.RawURLEncoding.EncodeToString(signature)
}

func (c *engineChain) importPolicy(document any) {
	c.t.Helper()
	data, err := json.Marshal(document)
	if err != nil {
		c.t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, filepath.Join(c.bin, "tetral-auth-policy")) //nolint:gosec
	cmd.Env = []string{"TETRAL_DATABASE_URL=" + c.databaseURL}
	cmd.Stdin = bytes.NewReader(data)
	output, err := cmd.CombinedOutput()
	c.outputs = append(c.outputs, string(output))
	if err != nil {
		c.t.Fatalf("tetral-auth-policy: %v: %s", err, output)
	}
}

func (c *engineChain) workspaceID(name string) string {
	c.t.Helper()
	var id string
	if err := c.admin.QueryRow(`SELECT id FROM workspaces WHERE name=$1`, name).Scan(&id); err != nil {
		c.t.Fatal(err)
	}
	return id
}

func (c *engineChain) logHolds(name, text string) bool {
	c.t.Helper()
	data, err := os.ReadFile(filepath.Join(c.home, "logs", name+".log"))
	if err != nil {
		c.t.Fatal(err)
	}
	return strings.Contains(string(data), text)
}

func rawRequest(t *testing.T, address, request string) string {
	t.Helper()
	conn, err := net.DialTimeout("tcp", address, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
	if _, err := conn.Write([]byte(request)); err != nil {
		t.Fatal(err)
	}
	reply, _ := bufio.NewReader(conn).ReadString('\n')
	return strings.TrimSpace(reply)
}

func TestEngineChainEachCredentialOnItsOwnPathsThroughTheEntry(t *testing.T) {
	besideOtherTests(t)
	c := newEngineChain(t)
	c.init()
	first := c.createWorkspace("first")
	second := c.createWorkspace("second")
	c.start()
	firstAgent := c.createAgent(first, "first-agent")
	c.createAgent(second, "second-agent")

	statusOf := func(method, path string, header http.Header) int { return c.call(method, path, header, nil).status }
	t.Run("keys", func(t *testing.T) {
		got := []int{
			statusOf(http.MethodGet, "/v1/agents", nil),
			statusOf(http.MethodGet, "/v1/agents", apiKey("tk_not_a_key")),
			statusOf(http.MethodGet, "/v1/agents", apiKey(first)),
			statusOf(http.MethodGet, "/v1/agents", http.Header{"Authorization": {"Bearer " + first}}),
		}
		if !slices.Equal(got, []int{401, 401, 200, 401}) {
			t.Fatalf("no key, wrong key, API key, API key as bearer = %v; want 401 401 200 401", got)
		}
	})

	t.Run("a client's internal principal header", func(t *testing.T) {
		forged := apiKey(first)
		forged.Set("X-Tetral-Internal-Principal", "forged."+c.workspaceID("second"))
		if listed := c.call(http.MethodGet, "/v1/agents", forged, nil); listed.status != 200 || !strings.Contains(string(listed.body), firstAgent) || strings.Contains(string(listed.body), "second-agent") {
			t.Fatalf("a key beside a client-sent principal: %d %s; want the key's own workspace", listed.status, listed.body)
		}
		alone := http.Header{"X-Tetral-Internal-Principal": {"forged"}}
		if status := statusOf(http.MethodGet, "/v1/agents", alone); status != 401 {
			t.Fatalf("a client-sent principal alone = %d; want 401", status)
		}
		if c.logHolds("entry", first) {
			t.Fatal("the entry's log holds the raw API key")
		}
	})

	t.Run("request id", func(t *testing.T) {
		sent := apiKey(first)
		sent.Set("X-Request-Id", "req_client_chosen")
		answer := c.call(http.MethodGet, "/v1/agents", sent, nil)
		requestID := answer.header.Get("Request-Id")
		if requestID == "" || requestID == "req_client_chosen" {
			t.Fatalf("the answer carries request ID %q; want the entry's own", requestID)
		}
		c.eventually("the entry's record of the request", 10*time.Second, func() (bool, string) {
			return c.logHolds("entry", requestID), requestID
		})
		refused := c.call(http.MethodGet, "/v1/agents", http.Header{"X-Api-Key": {"tk_not_a_key"}, "X-Request-Id": {"req_client_chosen"}}, nil)
		if id := refused.header.Get("Request-Id"); id == "" || id == "req_client_chosen" {
			t.Fatalf("a refusal carries request ID %q; want the entry's own", id)
		}
	})

	t.Run("machine connection key", func(t *testing.T) {
		idempotent := apiKey(first)
		idempotent.Set("Idempotency-Key", "machine-one")
		created := c.call(http.MethodPost, "/v1/instances", idempotent, map[string]any{"name": "machine-one", "credential": map[string]any{}})
		if created.status != http.StatusCreated {
			t.Fatalf("create instance: %d %s", created.status, created.body)
		}
		credential, _ := created.json(t)["credential"].(map[string]any)
		connection, _ := credential["connection_key"].(string)
		instanceID, _ := credential["instance_id"].(string)
		credentialID, _ := credential["id"].(string)
		events := "/v1/client/events?protocol_version=1&instance_id=" + instanceID + "&credential_id=" + credentialID
		if connection == "" {
			t.Fatalf("the instance answer holds no connection key: %s", created.body)
		}
		machine := http.Header{"Authorization": {"Bearer " + connection}}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		request, _ := http.NewRequestWithContext(ctx, http.MethodGet, c.entry+events, nil)
		request.Header = machine.Clone()
		response, err := http.DefaultClient.Do(request)
		clientStatus := 0
		if err == nil {
			clientStatus = response.StatusCode
			_ = response.Body.Close()
		}
		got := []int{clientStatus, statusOf(http.MethodGet, "/v1/agents", machine), statusOf(http.MethodGet, events, apiKey(first))}
		if !slices.Equal(got, []int{200, 401, 401}) {
			t.Fatalf("connection key on /v1/client, on /v1/agents, API key on /v1/client = %v", got)
		}
	})

	t.Run("token exchange", func(t *testing.T) {
		issuer := newTestIssuer(t)
		const audience = "engine-test"
		rule := map[string]any{"id": "rule-test", "organization_id": "org-test", "issuer": issuer.url(), "audience": audience,
			"jwks_url": issuer.url() + "/jwks", "allowed_cidrs": []string{"127.0.0.1/32"}, "trusted_ca_pem": issuer.caPEM(), "algorithm": "RS256", "enabled": true}
		identity := map[string]any{"id": "identity-test", "organization_id": "org-test", "issuer": issuer.url(), "subject": "user-1", "kind": "human", "enabled": true}
		grant := func(id, workspace string) map[string]any {
			return map[string]any{"id": id, "identity_id": "identity-test", "workspace_id": c.workspaceID(workspace), "role": "workspace_full_access", "enabled": true}
		}
		c.importPolicy(map[string]any{"federation_rules": []any{rule}, "identities": []any{identity}, "workspace_grants": []any{grant("grant-first", "first")}})
		exchange := func() publicAnswer {
			return c.call(http.MethodPost, "/v1/oauth/token", nil, map[string]any{"grant_type": "urn:ietf:params:oauth:grant-type:jwt-bearer",
				"assertion": issuer.assertion(t, "user-1", audience), "federation_rule_id": "rule-test", "organization_id": "org-test"})
		}
		exchanged := exchange()
		if exchanged.status != 200 {
			t.Fatalf("exchange with one grant and no API key: %d %s", exchanged.status, exchanged.body)
		}
		token, _ := exchanged.json(t)["access_token"].(string)
		bearer := http.Header{"Authorization": {"Bearer " + token}}
		if listed := c.call(http.MethodGet, "/v1/agents", bearer, nil); listed.status != 200 || !strings.Contains(string(listed.body), firstAgent) {
			t.Fatalf("the exchanged bearer on /v1/agents: %d %s", listed.status, listed.body)
		}
		if status := statusOf(http.MethodGet, "/v1/client/events?protocol_version=1&instance_id=inst_x&credential_id=cred_x", bearer); status != 401 {
			t.Fatalf("the exchanged bearer on /v1/client = %d; want 401", status)
		}
		c.importPolicy(map[string]any{"workspace_grants": []any{grant("grant-second", "second")}})
		if refused := exchange(); refused.status == 200 {
			t.Fatalf("exchange with two grants and no selection was accepted: %s", refused.body)
		}
	})

	t.Run("live event stream", func(t *testing.T) {
		session := c.createSession(first, firstAgent)
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		request, _ := http.NewRequestWithContext(ctx, http.MethodGet, c.entry+"/v1/sessions/"+session+"/events/stream?beta=true", nil)
		request.Header = apiKey(first)
		response, err := (&http.Client{Transport: c.developer.Transport(http.DefaultTransport)}).Do(request)
		if err != nil || response.StatusCode != 200 {
			t.Fatalf("open the stream: %v", err)
		}
		defer func() { _ = response.Body.Close() }()
		c.sendMessage(first, session, "streamed")
		reader := bufio.NewReader(response.Body)
		for {
			line, err := reader.ReadString('\n')
			if err != nil {
				t.Fatalf("the stream ended before an event: %v", err)
			}
			if strings.HasPrefix(line, "data:") && strings.Contains(line, "user.message") {
				break
			}
		}
	})

	t.Run("a malformed target", func(t *testing.T) {
		malformed := rawRequest(t, net.JoinHostPort("127.0.0.1", strconv.Itoa(c.portBase)), "GET \x01bad HTTP/1.1\r\nHost: x\r\n\r\n")
		if !strings.HasPrefix(malformed, "HTTP/1.1 400") {
			t.Fatalf("a malformed request target answered %q", malformed)
		}
	})
}

func TestEngineChainARoleTokenAndAUserCredentialAreNeverTakenForEachOther(t *testing.T) {
	besideOtherTests(t)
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
