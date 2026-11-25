// Layer 3: a developer signs in through a real Keycloak, the Auth command and
// the API services.
package integration

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/auth"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	"github.com/tetral-ai/tetral/internal/testinfra"
	"github.com/tetral-ai/tetral/internal/workspace"
	tetralapi "github.com/tetral-ai/tetral/services/api"
)

// One native root composes a real HTTPS IdP, the actual Auth command,
// production role-separated API services, and a developer who signs in
// through the federation rule. Ordered edge observations and durable SQL
// effects show which token each request carried and what it wrote.
func TestOIDCKeycloakDeveloper(t *testing.T) {
	oidcIsolatedIdentityCases(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
		t.Cleanup(cancel)
		fixture, err := testinfra.LoadKeycloakFixture()
		if err != nil {
			t.Fatal(err)
		}
		realm, err := fixture.ProvisionRealm(ctx)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			cleanup, stop := context.WithTimeout(context.Background(), 10*time.Second)
			defer stop()
			if err := realm.Close(cleanup); err != nil {
				t.Errorf("real Keycloak realm cleanup: %v", err)
			}
		})
		_, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
		pools := storagetest.OpenWorkloadDB(t, admin, "auth")
		if _, err := workspace.NewSeeder(admin).Seed(ctx, workspace.DefaultID, "OIDC default workspace"); err != nil {
			t.Fatal(err)
		}
		ca, err := os.ReadFile(realm.CAPath)
		if err != nil {
			t.Fatal(err)
		}
		issuer, err := url.Parse(realm.Issuer)
		if err != nil {
			t.Fatal(err)
		}
		rule := auth.FederationRule{ID: "fdrl_oidc", OrganizationID: "org_oidc", Issuer: realm.Issuer, Audience: realm.Audience, JWKSURL: realm.JWKSURL, AllowedOrigins: []string{issuer.Scheme + "://" + issuer.Host}, AllowedCIDRs: realm.AllowedCIDRs, TrustedCAPEM: string(ca), Algorithm: "RS256", Enabled: true}
		actors := []struct {
			name, subject, kind, selector string
			assertion                     func(context.Context) (string, error)
		}{
			{"human", realm.HumanSubject, auth.IdentityHuman, "", realm.HumanAssertion},
			{"service", realm.ServiceSubject, auth.IdentityService, realm.ServiceAccountID, realm.ServiceAssertion},
		}
		document := auth.PolicyDocument{FederationRules: []auth.FederationRule{rule}}
		for _, actor := range actors {
			document.Identities = append(document.Identities, auth.IdentityBinding{ID: "identity_oidc_" + actor.name, OrganizationID: rule.OrganizationID, Issuer: realm.Issuer, Subject: actor.subject, Kind: actor.kind, ServiceAccountID: actor.selector, Enabled: true})
			document.WorkspaceGrants = append(document.WorkspaceGrants, auth.WorkspaceGrant{ID: "grant_oidc_" + actor.name, IdentityID: "identity_oidc_" + actor.name, WorkspaceID: workspace.DefaultID, Role: auth.WorkspaceFullAccess, Enabled: true})
		}
		policy := auth.NewPolicyStore(admin)
		if _, err := policy.Apply(ctx, document); err != nil {
			t.Fatal(err)
		}
		privateKey, err := auth.GenerateEd25519PrivateKeyBase64()
		if err != nil {
			t.Fatal(err)
		}
		signer, err := auth.NewInternalPrincipalSignerFromBase64(privateKey)
		if err != nil {
			t.Fatal(err)
		}
		verifier, err := auth.NewInternalPrincipalVerifierFromBase64(signer.PublicKeyBase64())
		if err != nil {
			t.Fatal(err)
		}
		authProcess := startOIDCAuthProcess(ctx, t, pools.DB, privateKey)
		apiPool := pools.OpenWorkload(t, "api", nil)
		dataDirectory := t.TempDir()
		if err := os.Chmod(dataDirectory, 0700); err != nil {
			t.Fatal(err)
		}
		api, err := tetralapi.BuildRouter(ctx, tetralapi.RouterConfig{RuntimeClient: dbconnect.NewClientForTesting(apiPool), RawDatabase: apiPool, VaultKey: publicEdgeVaultKey, DataDir: dataDirectory, Env: publicEdgeEnv{}, PrincipalVerifier: verifier})
		if err != nil {
			t.Fatal(err)
		}
		if owner, ok := api.(io.Closer); ok {
			t.Cleanup(func() {
				if err := owner.Close(); err != nil {
					t.Error("OIDC API resource cleanup failed")
				}
			})
		}
		apiServer := httptest.NewServer(api)
		t.Cleanup(apiServer.Close)
		edge := newOIDCEdge(t, authProcess.URL, apiServer.URL, authProcess.GRPCAddress)
		server := httptest.NewServer(edge)
		t.Cleanup(server.Close)

		for index, actor := range actors {
			t.Run(actor.name, func(t *testing.T) {
				assertion, err := actor.assertion(ctx)
				if err != nil {
					t.Fatal(err)
				}
				assertionPath := filepath.Join(t.TempDir(), "identity.jwt")
				if err := os.WriteFile(assertionPath, []byte(assertion), 0600); err != nil {
					t.Fatal(err)
				}
				mark := edge.mark()
				t.Cleanup(func() {
					if t.Failed() {
						t.Logf("OIDC sanitized boundary journal=%s", edge.safeJournal(mark))
					}
				})
				identityID := document.Identities[index].ID
				developer := newOIDCDeveloper(t, server.URL, assertionPath, map[string]string{"federation_rule_id": rule.ID, "organization_id": rule.OrganizationID,
					"workspace_id": "default", "service_account_id": actor.selector})
				developer.exchange(t)
				session := developer.session(t, "oidc-"+actor.name)
				var storedWorkspace string
				if err := admin.QueryRowContext(ctx, `SELECT workspace_id FROM sessions WHERE id=$1`, session).Scan(&storedWorkspace); err != nil {
					t.Fatal(err)
				}
				if storedWorkspace != string(workspace.DefaultID) {
					t.Fatal("the Session escaped its selected Engine workspace")
				}
				oidcAssertCachedRequests(t, edge, mark)
				oidcAssertTokenPersistence(ctx, t, admin, edge, mark.exchanges, assertion, identityID)
				t.Logf("oidc_assertion=%s_session_one_exchange passed=true", actor.name)
			})
		}
	})
}

func oidcAssertCachedRequests(t *testing.T, edge *oidcEdge, mark oidcEdgeMark) {
	t.Helper()
	edge.mu.Lock()
	defer edge.mu.Unlock()
	exchanges := edge.exchanges[mark.exchanges:]
	if len(exchanges) != 1 || exchanges[0].status != http.StatusOK || exchanges[0].tokenType != "Bearer" || exchanges[0].expires <= 120 || !exchanges[0].noStore || !exchanges[0].noCache || exchanges[0].token == "" {
		t.Fatal("the developer's one exchange did not answer a Bearer token of a cacheable lifetime with protected response headers")
	}
	for _, attempt := range edge.attempts[mark.attempts:] {
		if attempt.status != http.StatusOK || attempt.bearer != "Bearer "+exchanges[0].token {
			t.Fatal("a request with the exchanged bearer was not admitted")
		}
	}
}

// Correlate the actual exchanged token with its database row through a private
// bind. Failure text contains neither token, assertion, digest nor row JSON.
func oidcAssertTokenPersistence(ctx context.Context, t *testing.T, admin *sql.DB, edge *oidcEdge, index int, assertion, identityID string) {
	t.Helper()
	edge.mu.Lock()
	if index < 0 || index >= len(edge.exchanges) {
		edge.mu.Unlock()
		t.Fatal("actual exchange record is absent")
	}
	token := edge.exchanges[index].token
	edge.mu.Unlock()
	digest := sha256.Sum256([]byte(token))
	var stored []byte
	var rowJSON, storedIdentity, storedWorkspace string
	if err := admin.QueryRowContext(ctx, `SELECT token_digest,to_jsonb(t)::text,identity_id,workspace_id FROM auth_access_tokens t WHERE token_digest=$1`, digest[:]).Scan(&stored, &rowJSON, &storedIdentity, &storedWorkspace); err != nil {
		t.Fatal("actual exchanged opaque token has no persisted digest row")
	}
	if len(stored) != sha256.Size || !bytes.Equal(stored, digest[:]) || storedIdentity != identityID || storedWorkspace != string(workspace.DefaultID) {
		t.Fatal("exchanged token persistence has invalid digest or authority identity")
	}
	if token == "" || assertion == "" || strings.Contains(rowJSON, token) || strings.Contains(rowJSON, assertion) {
		t.Fatal("exchange persisted raw credential material")
	}
}
