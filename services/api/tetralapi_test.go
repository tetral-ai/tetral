package tetralapi_test

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"database/sql"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/integration/enginetest"
	"github.com/tetral-ai/tetral/internal/auth"
	"github.com/tetral-ai/tetral/internal/blob"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	"github.com/tetral-ai/tetral/internal/workload"
	"github.com/tetral-ai/tetral/internal/workload/workloadtest"
	"github.com/tetral-ai/tetral/internal/workspace"
	tetralapi "github.com/tetral-ai/tetral/services/api"
)

const tetralAPITestAPIKeyID = "ak_tetralapi_test" //nolint:gosec // Test API key id, not a secret.
const tetralAPITestVaultKey = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

var tetralAPITestPrivateKey = ed25519.NewKeyFromSeed(bytes.Repeat([]byte{7}, ed25519.SeedSize))

func TestTetralAPIProductionRouterInstallsMatureHandlersWithoutBlobStore(t *testing.T) {
	env := newTetralAPITestEnv(t)

	assertTetralAPIStatus(t, env.unchecked, http.MethodPost, "/v1/api_keys", `{"name":"secondary key"}`, tetralAPITestAPIKeyID, http.StatusNotFound, "")
	assertTetralAPIStatus(t, env.router, http.MethodGet, "/v1/agents", "", tetralAPITestAPIKeyID, http.StatusOK, "")
	assertTetralAPIStatus(t, env.router, http.MethodGet, "/v1/environments", "", tetralAPITestAPIKeyID, http.StatusOK, "")
	assertTetralAPIStatus(t, env.router, http.MethodGet, "/v1/vaults", "", tetralAPITestAPIKeyID, http.StatusOK, "")
	assertTetralAPIStatus(t, env.router, http.MethodGet, "/v1/sessions?beta=true", "", tetralAPITestAPIKeyID, http.StatusOK, "")
}

func TestTetralAPIProductionRouterExercisesRepresentativeMatureFamilies(t *testing.T) {
	blobStore := blob.NewFakeBlobStore()
	env := newTetralAPITestEnv(t, withTetralAPIBlobStore(blobStore))

	agentID := createTetralAPIResource(t, env.router, "/v1/agents", `{"name":"router-agent","model":"anthropic/claude-opus-4-8","system":"v1","tools":[{"type":"tetral_agent_toolset","family":"claude"}]}`)
	assertTetralAPIStatus(t, env.router, http.MethodGet, "/v1/agents/"+agentID+"/versions", "", tetralAPITestAPIKeyID, http.StatusOK, "")
	environmentID := createTetralAPIResource(t, env.router, "/v1/environments", `{"name":"router-env","config":{"networking":{"type":"unrestricted"}}}`)
	vaultID := createTetralAPIResource(t, env.router, "/v1/vaults", `{"display_name":"router vault"}`)
	credentialSecret := "credential-secret-do-not-leak" //nolint:gosec // G101: synthetic credential sentinel for production-router redaction proof.
	credentialID := createTetralAPIResource(t, env.router, "/v1/vaults/"+vaultID+"/credentials", `{"display_name":"router credential","auth":{"type":"static_bearer","mcp_server_url":"https://mcp.example.com","token":"`+credentialSecret+`"}}`)
	credentialRecord := requestTetralAPI(env.router, http.MethodGet, "/v1/vaults/"+vaultID+"/credentials/"+credentialID, "", tetralAPITestAPIKeyID)
	if credentialRecord.Code != http.StatusOK {
		t.Fatalf("GET credential status = %d body=%s", credentialRecord.Code, credentialRecord.Body.String())
	}
	if strings.Contains(credentialRecord.Body.String(), credentialSecret) {
		t.Fatalf("credential response leaked secret: %s", credentialRecord.Body.String())
	}
	assertCredentialEncryptedAtRest(t, env.admin, credentialID, credentialSecret)

	repositoryToken := "repository-token-do-not-leak" //nolint:gosec // G101: synthetic token for the at-rest check.
	sessionID := createTetralAPIResource(t, env.router, "/v1/sessions?beta=true", `{"agent":"`+agentID+`","environment_id":"`+environmentID+`","vault_ids":[],"resources":[{"type":"github_repository","url":"https://github.com/tetral-ai/tetral","authorization_token":"`+repositoryToken+`","checkout":{"type":"branch","name":"main"}}]}`)
	var storedToken []byte
	if err := env.admin.QueryRowContext(t.Context(), `SELECT authorization_token_encrypted FROM session_github_repository_resources WHERE session_id = $1`, sessionID).Scan(&storedToken); err != nil {
		t.Fatalf("load the session's repository resource: %v", err)
	}
	if len(storedToken) == 0 || bytes.Contains(storedToken, []byte(repositoryToken)) {
		t.Fatalf("the session's repository token is stored as %q; want it encrypted", storedToken)
	}
	assertTetralAPIStatus(t, env.router, http.MethodPost, "/v1/sessions/"+sessionID+"/events", `{"events":[{"type":"user.message","content":[{"type":"text","text":"hello"}]}]}`, tetralAPITestAPIKeyID, http.StatusOK, "")
	eventList := requestTetralAPI(env.router, http.MethodGet, "/v1/sessions/"+sessionID+"/events?limit=10&order=asc", "", tetralAPITestAPIKeyID)
	if eventList.Code != http.StatusOK {
		t.Fatalf("GET session events status = %d body=%s", eventList.Code, eventList.Body.String())
	}
	if !strings.Contains(eventList.Body.String(), `"type":"user.message"`) {
		t.Fatalf("GET session events body missing admitted user event: %s", eventList.Body.String())
	}
	assertTetralAPIStatus(t, env.router, http.MethodDelete, "/v1/sessions/"+sessionID+"?beta=true", "", tetralAPITestAPIKeyID, http.StatusOK, "")
	if deletes := blobStore.Deletes(); len(deletes) != 0 {
		t.Fatalf("API delete blob deletes = %v; want no synchronous object-store cleanup", deletes)
	}
}

// Replicas of the API answer one list between them: a page token one replica
// issued is accepted by another built from the same configuration, for each
// list whose service is given the page-token secret.
func TestTetralAPIAPageTokenOfOneReplicaIsAcceptedByAnother(t *testing.T) {
	var config tetralapi.RouterConfig
	env := newTetralAPITestEnv(t, withTetralAPIBlobStore(blob.NewFakeBlobStore()), func(built *tetralapi.RouterConfig) { config = *built })
	other, err := tetralapi.BuildRouter(t.Context(), config)
	if err != nil {
		t.Fatalf("build the second replica: %v", err)
	}
	t.Cleanup(func() { _ = other.(io.Closer).Close() })
	agentID := ""
	for _, name := range []string{"first", "second"} {
		agentID = createTetralAPIResource(t, env.router, "/v1/agents", `{"name":"`+name+`","model":"anthropic/claude-opus-4-8","tools":[{"type":"tetral_agent_toolset","family":"claude"}]}`)
	}
	environmentID := createTetralAPIResource(t, env.router, "/v1/environments", `{"name":"replica-env","config":{"networking":{"type":"unrestricted"}}}`)
	for range 2 {
		createTetralAPIResource(t, env.router, "/v1/sessions?beta=true", `{"agent":"`+agentID+`","environment_id":"`+environmentID+`","vault_ids":[]}`)
	}
	page := func(router http.Handler, list, query string) (ids []string, next string) {
		t.Helper()
		response := requestTetralAPI(router, http.MethodGet, list+"?limit=1"+query, "", tetralAPITestAPIKeyID)
		var body struct {
			Data []struct {
				ID string `json:"id"`
			} `json:"data"`
			NextPage string `json:"next_page"`
		}
		if err := json.Unmarshal(response.Body.Bytes(), &body); response.Code != http.StatusOK || err != nil {
			t.Fatalf("GET %s?limit=1%s = %d %s", list, query, response.Code, response.Body.String())
		}
		for _, item := range body.Data {
			ids = append(ids, item.ID)
		}
		return ids, body.NextPage
	}
	for _, list := range []string{"/v1/agents", "/v1/sessions"} {
		first, token := page(env.router, list, "")
		if token == "" {
			t.Fatalf("%s: the first page %v has no next page", list, first)
		}
		second, _ := page(enginetest.NewDeveloper(t).Handler(other), list, "&page="+url.QueryEscape(token))
		if len(first) != 1 || len(second) != 1 || first[0] == second[0] {
			t.Errorf("%s: pages across replicas = %v then %v; want two items, one each", list, first, second)
		}
	}
}

// A request the handler answers with a 5xx is recorded with the handler's
// error as its cause. Layer 2: the production router on PostgreSQL, whose
// event insert is made to fail. The request's prompt holds a marker: with
// every record written at DEBUG, http.request.failed carries the store's
// error and no record holds the marker.
func TestTetralAPIAFailedRequestRecordsItsCauseAndNoneOfItsContent(t *testing.T) {
	const marker = "MARKER_PROMPT"
	var logs bytes.Buffer
	env := newTetralAPITestEnv(t, func(config *tetralapi.RouterConfig) {
		config.Logger = workloadtest.Logger(t, &logs, "api", "observability.json")
	})
	agentID := createTetralAPIResource(t, env.router, "/v1/agents", `{"name":"canary-agent","model":"anthropic/claude-opus-4-8","system":"v1","tools":[{"type":"tetral_agent_toolset","family":"claude"}]}`)
	environmentID := createTetralAPIResource(t, env.router, "/v1/environments", `{"name":"canary-env","config":{"networking":{"type":"unrestricted"}}}`)
	sessionID := createTetralAPIResource(t, env.router, "/v1/sessions?beta=true", `{"agent":"`+agentID+`","environment_id":"`+environmentID+`","vault_ids":[]}`)
	if _, err := env.admin.Exec(`CREATE FUNCTION public.fail_event_fixture() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN RAISE EXCEPTION 'fixture event store failure' USING ERRCODE = 'P0001'; END $$;
		CREATE TRIGGER fail_event_fixture BEFORE INSERT ON session_events FOR EACH ROW EXECUTE FUNCTION public.fail_event_fixture()`); err != nil {
		t.Fatal(err)
	}
	logs.Reset()
	response := requestTetralAPI(env.router, http.MethodPost, "/v1/sessions/"+sessionID+"/events",
		`{"events":[{"type":"user.message","content":[{"type":"text","text":"`+marker+`"}]}]}`, tetralAPITestAPIKeyID)
	if response.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d body=%s; want 500 from the failed insert", response.Code, response.Body.String())
	}
	failures := workloadtest.Find(workloadtest.Records(t, logs.Bytes()), "http.request.failed")
	if len(failures) != 1 {
		t.Fatalf("http.request.failed records = %v; want one", failures)
	}
	cause, _ := failures[0]["error.message"].(string)
	if failures[0]["error.code"] != "server_error" || !strings.Contains(cause, "ERROR: fixture event store failure (SQLSTATE P0001)") {
		t.Fatalf("http.request.failed = %v; want the store's error as the cause", failures[0])
	}
	if strings.Contains(logs.String(), marker) {
		t.Fatalf("a record holds the request's prompt: %s", logs.String())
	}
}

// An open drive change stream ends when the process context ends, as it
// does when shutdown begins, so the HTTP drain does not wait for it.
func TestTetralAPIDriveChangeStreamEndsWithTheProcessContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	env := newTetralAPITestEnvWithContext(ctx, t, withTetralAPIBlobStore(blob.NewFakeBlobStore()))
	created := requestTetralAPI(env.router, http.MethodPost, "/v1/drives", `{}`, tetralAPITestAPIKeyID)
	var drive struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(created.Body.Bytes(), &drive); created.Code != http.StatusCreated || err != nil || drive.ID == "" {
		t.Fatalf("POST /v1/drives = %d %s", created.Code, created.Body.String())
	}
	server := httptest.NewServer(env.router)
	defer server.Close()
	request, err := http.NewRequestWithContext(t.Context(), http.MethodGet, server.URL+"/v1/drives/"+drive.ID+"/changes/stream", nil)
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("X-Tetral-Internal-Principal", tetralAPITestPrincipalToken(http.MethodGet, request.URL.Path, tetralAPITestAPIKeyID))
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("GET changes/stream = %d", response.StatusCode)
	}
	cancel()
	ended := make(chan struct{})
	go func() {
		defer close(ended)
		_, _ = io.Copy(io.Discard, response.Body)
	}()
	select {
	case <-ended:
	case <-time.After(5 * time.Second):
		t.Fatal("the change stream was still open 5 s after the process context ended")
	}
}

func TestTetralAPIProductionRouterDoesNotOwnAPIKeyRoutes(t *testing.T) {
	env := newTetralAPITestEnv(t)

	assertTetralAPIStatus(t, enginetest.InvalidRequests(env.router), http.MethodGet, "/v1/agents?api_key=tetral_sk_query_sentinel", "", "", http.StatusUnauthorized, "authentication_error")
	assertTetralAPIStatus(t, env.unchecked, http.MethodPost, "/v1/api_keys", `{"name":"generated key"}`, tetralAPITestAPIKeyID, http.StatusNotFound, "")
}

func TestTetralAPIProductionRouterValidatesOwnedVaultConfig(t *testing.T) {
	for _, tt := range []struct {
		name     string
		vaultKey string
	}{
		{name: "missing vault key", vaultKey: ""},
		{name: "weak vault key", vaultKey: "short"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			_, err := tetralapi.BuildRouter(context.Background(), tetralapi.RouterConfig{
				VaultKey: tt.vaultKey,
				DataDir:  secureTetralAPIDataDir(t),
			})
			if err == nil {
				t.Fatal("BuildRouter returned nil error for invalid public API bootstrap config")
			}
			if _, ok := workload.AsConfigError(err); !ok {
				t.Fatalf("BuildRouter %s returned %T; want a workload.ConfigError", tt.name, err)
			}
		})
	}
}

type tetralAPITestEnv struct {
	// router holds each request and answer to Engine's OpenAPI file.
	// unchecked is the same router for a request to a route this service
	// does not own, whose answer the public edge never passes on.
	router    http.Handler
	unchecked http.Handler
	admin     *sql.DB
}

type tetralAPITestOption func(*tetralapi.RouterConfig)

func withTetralAPIBlobStore(store blob.BlobStore) tetralAPITestOption {
	return func(config *tetralapi.RouterConfig) {
		config.BlobStore = store
	}
}

func newTetralAPITestEnv(t *testing.T, options ...tetralAPITestOption) tetralAPITestEnv {
	t.Helper()
	return newTetralAPITestEnvWithContext(context.Background(), t, options...)
}

// newTetralAPITestEnvWithContext builds the router with ctx in the place of
// the process context.
func newTetralAPITestEnvWithContext(ctx context.Context, t *testing.T, options ...tetralAPITestOption) tetralAPITestEnv {
	t.Helper()
	if os.Getenv(storagetest.EnvTestDatabaseURL) == "" {
		t.Skip(storagetest.EnvTestDatabaseURL + " is not set")
	}
	runtimeDB, adminDB := storagetest.NewPostgreSQLDBWithAdmin(t)
	seedTetralAPIPrincipalAPIKey(t, adminDB)
	runtimeClient := dbconnect.NewClientForTesting(runtimeDB)
	config := tetralapi.RouterConfig{
		RuntimeClient:     runtimeClient,
		RawDatabase:       adminDB,
		VaultKey:          tetralAPITestVaultKey,
		DataDir:           secureTetralAPIDataDir(t),
		Env:               tetralAPITestEnvMap{},
		PrincipalVerifier: tetralAPITestPrincipalVerifier(t),
	}
	for _, option := range options {
		option(&config)
	}
	router, err := tetralapi.BuildRouter(ctx, config)
	if err != nil {
		t.Fatalf("BuildRouter: %v", err)
	}
	t.Cleanup(func() { _ = router.(io.Closer).Close() })
	return tetralAPITestEnv{router: enginetest.NewDeveloper(t).Handler(router), unchecked: router, admin: adminDB}
}

type tetralAPITestEnvMap map[string]string

func (m tetralAPITestEnvMap) Getenv(key string) string { return m[key] }

func secureTetralAPIDataDir(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.Chmod(dir, 0o700); err != nil { //nolint:gosec // directory must be owner-only, not 0600
		t.Fatalf("chmod secure data dir: %v", err)
	}
	return dir
}

func seedTetralAPIPrincipalAPIKey(t *testing.T, db *sql.DB) {
	t.Helper()
	_, err := db.ExecContext(context.Background(),
		`INSERT INTO api_keys (id, workspace_id, name, key_prefix, key_digest, key_kind, authority_kind, created_at)
		 VALUES ($1, $2, 'api signed principal test key', 'tetral_test', decode(repeat('0', 64), 'hex'), 'standard', 'independent_key', '2026-01-01T00:00:00Z')
		 ON CONFLICT (id) DO NOTHING`,
		tetralAPITestAPIKeyID, string(workspace.DefaultID),
	)
	if err != nil {
		t.Fatalf("seed api principal api key metadata: %v", err)
	}
}

func createTetralAPIResource(t *testing.T, router http.Handler, path string, body string) string {
	t.Helper()
	recorder := requestTetralAPI(router, http.MethodPost, path, body, tetralAPITestAPIKeyID)
	if recorder.Code != http.StatusOK {
		t.Fatalf("POST %s status = %d body=%s", path, recorder.Code, recorder.Body.String())
	}
	var response struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &response); err != nil {
		t.Fatalf("decode POST %s response: %v body=%s", path, err, recorder.Body.String())
	}
	if response.ID == "" {
		t.Fatalf("POST %s response missing id: %s", path, recorder.Body.String())
	}
	return response.ID
}

func assertTetralAPIStatus(t *testing.T, router http.Handler, method string, path string, body string, apiKey string, wantStatus int, wantErrorType string) {
	t.Helper()
	recorder := requestTetralAPI(router, method, path, body, apiKey)
	if recorder.Code != wantStatus {
		t.Fatalf("%s %s status = %d; want %d body=%s", method, path, recorder.Code, wantStatus, recorder.Body.String())
	}
	if wantErrorType == "" {
		return
	}
	if !strings.Contains(recorder.Body.String(), wantErrorType) {
		t.Fatalf("%s %s body missing %q: %s", method, path, wantErrorType, recorder.Body.String())
	}
}

func requestTetralAPI(router http.Handler, method string, path string, body string, apiKeyID string) *httptest.ResponseRecorder {
	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(method, path, strings.NewReader(body))
	addTetralAPIBetaQueryMarker(request)
	if body != "" {
		request.Header.Set("Content-Type", "application/json")
	}
	if method == http.MethodPost && strings.HasPrefix(path, "/v1/sessions/") && strings.HasSuffix(path, "/events") {
		request.Header.Set("Idempotency-Key", "idem_tetralapi_test_"+strings.Trim(path, "/"))
	}
	if apiKeyID != "" {
		request.Header.Set("X-Tetral-Internal-Principal", tetralAPITestPrincipalToken(method, request.URL.Path, apiKeyID))
	}
	router.ServeHTTP(recorder, request)
	return recorder
}

func addTetralAPIBetaQueryMarker(request *http.Request) {
	path := request.URL.Path
	mapped := path == "/v1/agents" || strings.HasPrefix(path, "/v1/agents/") ||
		path == "/v1/environments" || strings.HasPrefix(path, "/v1/environments/") ||
		path == "/v1/sessions" || strings.HasPrefix(path, "/v1/sessions/") ||
		path == "/v1/vaults" || strings.HasPrefix(path, "/v1/vaults/")
	if !mapped {
		return
	}
	if _, ok := request.URL.Query()["beta"]; ok {
		return
	}
	if request.URL.RawQuery == "" {
		request.URL.RawQuery = "beta=true"
		return
	}
	request.URL.RawQuery += "&beta=true"
}

func tetralAPITestPrincipalVerifier(t *testing.T) *auth.InternalPrincipalVerifier {
	t.Helper()
	publicKey, ok := tetralAPITestPrivateKey.Public().(ed25519.PublicKey)
	if !ok {
		t.Fatal("test internal-principal public key derivation failed")
	}
	verifier, err := auth.NewInternalPrincipalVerifier(publicKey)
	if err != nil {
		t.Fatalf("test internal-principal verifier: %v", err)
	}
	return verifier
}

func tetralAPITestPrincipalToken(method string, path string, apiKeyID string) string {
	signer, err := auth.NewInternalPrincipalSigner(tetralAPITestPrivateKey)
	if err != nil {
		panic(err)
	}
	token, err := signer.Mint(auth.IndependentKeyPrincipal(workspace.Workspace{ID: workspace.DefaultID, Type: "workspace"}, apiKeyID), method, path, "req_tetralapi_test", time.Minute)
	if err != nil {
		panic(err)
	}
	return token
}

func assertCredentialEncryptedAtRest(t *testing.T, db *sql.DB, credentialID string, forbiddenSecret string) {
	t.Helper()
	var encryptedAuth []byte
	var publicAuth string
	err := db.QueryRowContext(context.Background(),
		`SELECT encrypted_auth, auth_public_json FROM credentials WHERE id = $1 AND workspace_id = $2`,
		credentialID, string("default"),
	).Scan(&encryptedAuth, &publicAuth)
	if err != nil {
		t.Fatalf("load credential storage: %v", err)
	}
	if len(encryptedAuth) == 0 {
		t.Fatal("credential encrypted_auth is empty")
	}
	if bytes.Contains(encryptedAuth, []byte(forbiddenSecret)) || strings.Contains(publicAuth, forbiddenSecret) {
		t.Fatalf("credential storage leaked secret encrypted=%q public=%s", string(encryptedAuth), publicAuth)
	}
}
