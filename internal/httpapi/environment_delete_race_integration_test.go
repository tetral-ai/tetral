package httpapi_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/tetral-ai/tetral/internal/agent"
	"github.com/tetral-ai/tetral/internal/auth"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/environment"
	"github.com/tetral-ai/tetral/internal/httpapi"
	"github.com/tetral-ai/tetral/internal/id"
	"github.com/tetral-ai/tetral/internal/session"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	"github.com/tetral-ai/tetral/internal/vault"
	"github.com/tetral-ai/tetral/internal/workspace"
)

type statementHold struct {
	after   string
	match   string
	reached chan struct{}
	release chan struct{}
	seen    bool
	held    bool
}

type holdingTracer struct {
	mu    sync.Mutex
	holds []*statementHold
}

func (h *holdingTracer) set(holds ...*statementHold) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.holds = holds
}

func (h *holdingTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	h.mu.Lock()
	var hold *statementHold
	for _, candidate := range h.holds {
		if candidate.held {
			continue
		}
		if (candidate.after == "" || candidate.seen) && strings.HasPrefix(data.SQL, candidate.match) {
			candidate.held = true
			hold = candidate
			break
		}
		if candidate.after != "" && strings.HasPrefix(data.SQL, candidate.after) {
			candidate.seen = true
		}
	}
	h.mu.Unlock()
	if hold != nil {
		close(hold.reached)
		<-hold.release
	}
	return ctx
}

func (*holdingTracer) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func newStatementHold(after, match string) *statementHold {
	return &statementHold{after: after, match: match, reached: make(chan struct{}), release: make(chan struct{})}
}

type raceAnswer struct {
	Status  int
	Type    string
	Message string
}

func answerOf(recorder *httptest.ResponseRecorder) raceAnswer {
	var body struct {
		Error struct {
			Type    string `json:"type"`
			Message string `json:"message"`
		} `json:"error"`
	}
	_ = json.Unmarshal(recorder.Body.Bytes(), &body)
	return raceAnswer{Status: recorder.Code, Type: body.Error.Type, Message: body.Error.Message}
}

func TestEnvironmentDeletionAndComputerAdditionOverlapWithoutOrphanedComputers(t *testing.T) {
	if os.Getenv(storagetest.EnvTestDatabaseURL) == "" {
		t.Skip(storagetest.EnvTestDatabaseURL + " is not set")
	}
	runtimeDB, adminDB := storagetest.NewPostgreSQLDBWithAdmin(t)
	ctx := context.Background()
	if _, err := adminDB.ExecContext(ctx, `INSERT INTO workspaces (id, type, name, created_at) VALUES ($1, 'workspace', $1, '2026-01-01T00:00:00Z')
		ON CONFLICT DO NOTHING`, string(workspace.DefaultID)); err != nil {
		t.Fatalf("seed workspace: %v", err)
	}
	runtimeClient := dbconnect.NewClientForTesting(runtimeDB)
	creationTrace, deletionTrace := &holdingTracer{}, &holdingTracer{}
	creationClient := dbconnect.NewClientForTesting(storagetest.OpenRuntimeRoleDBWithTracer(t, runtimeDB, creationTrace))
	deletionClient := dbconnect.NewClientForTesting(storagetest.OpenRuntimeRoleDBWithTracer(t, runtimeDB, deletionTrace))
	agentService := agent.NewService(agent.NewPostgreSQLAgentStore(runtimeClient))
	setupEnvironments := environment.NewService(environment.NewPostgreSQLEnvironmentStore(runtimeClient))
	vaultService := vault.NewService(
		vault.NewPostgreSQLVaultStore(runtimeClient),
		vault.NewPostgreSQLCredentialStore(runtimeClient, sessionRealDependenciesVaultEncryptor{}),
	)
	sessionService := session.NewService(
		agentService,
		vaultService,
		session.NewPostgreSQLSessionStore(creationClient, session.WithPageTokenSecret([]byte("environment-delete-race-secret"))),
		sessionRealDependenciesVaultEncryptor{},
		session.WithClock(func() time.Time { return time.Date(2026, 5, 11, 12, 0, 0, 0, time.UTC) }),
	)
	authenticator := auth.AuthenticatorFunc(func(context.Context, string) (auth.Principal, error) {
		return auth.IndependentKeyPrincipal(workspace.Workspace{ID: workspace.DefaultID}, "ak_environment_delete_race"), nil //nolint:gosec // G101: synthetic test API key id
	})
	router := newRouter(t, httpapi.NewSessionHandler(sessionService), httpapi.WithAuthenticator(authenticator),
		httpapi.WithEnvironmentHandler(httpapi.NewEnvironmentHandler(environment.NewService(environment.NewPostgreSQLEnvironmentStore(deletionClient)))))
	send := func(method, path, body string) *httptest.ResponseRecorder {
		recorder := httptest.NewRecorder()
		sent := httptest.NewRequest(method, path, strings.NewReader(body))
		sent.Header.Set("Idempotency-Key", id.New("request_"))
		if body != "" {
			sent.Header.Set("Content-Type", "application/json")
		}
		setAuthHeader(sent)
		router.ServeHTTP(recorder, sent)
		return recorder
	}
	inBackground := func(method, path, body string) <-chan *httptest.ResponseRecorder {
		answered := make(chan *httptest.ResponseRecorder, 1)
		go func() { answered <- send(method, path, body) }()
		return answered
	}
	environmentRows := func(environmentID string) int {
		var count int
		if err := adminDB.QueryRowContext(ctx, `SELECT count(*) FROM environments WHERE workspace_id = $1 AND id = $2`, string(workspace.DefaultID), environmentID).Scan(&count); err != nil {
			t.Fatalf("count environment %s: %v", environmentID, err)
		}
		return count
	}
	computerRows := func(environmentID string) int {
		var count int
		if err := adminDB.QueryRowContext(ctx, `SELECT count(*) FROM computers WHERE workspace_id = $1 AND environment_id = $2`, string(workspace.DefaultID), environmentID).Scan(&count); err != nil {
			t.Fatalf("count computers of environment %s: %v", environmentID, err)
		}
		return count
	}
	orphans := func() int {
		var count int
		if err := adminDB.QueryRowContext(ctx, `SELECT count(*) FROM computers c WHERE c.environment_id IS NOT NULL
			AND NOT EXISTS (SELECT 1 FROM environments e WHERE e.workspace_id = c.workspace_id AND e.id = c.environment_id)`).Scan(&count); err != nil {
			t.Fatalf("count orphaned computers: %v", err)
		}
		return count
	}
	awaitLockWait := func(t *testing.T, answered <-chan *httptest.ResponseRecorder) *httptest.ResponseRecorder {
		t.Helper()
		deadline := time.Now().Add(20 * time.Second)
		for {
			select {
			case recorder := <-answered:
				return recorder
			default:
			}
			var waiting int
			if err := adminDB.QueryRowContext(ctx, `SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock'`).Scan(&waiting); err != nil {
				t.Fatalf("read lock waits: %v", err)
			}
			if waiting > 0 {
				return nil
			}
			if time.Now().After(deadline) {
				t.Fatal("the second request neither answered nor waited for a lock within 20 seconds")
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	await := func(t *testing.T, what string, signal <-chan struct{}) {
		t.Helper()
		select {
		case <-signal:
		case <-time.After(20 * time.Second):
			t.Fatalf("%s within 20 seconds", what)
		}
	}
	receive := func(t *testing.T, what string, answered <-chan *httptest.ResponseRecorder) *httptest.ResponseRecorder {
		t.Helper()
		select {
		case recorder := <-answered:
			return recorder
		case <-time.After(20 * time.Second):
			t.Fatalf("%s did not answer within 20 seconds", what)
			return nil
		}
	}

	agentID := createSessionRealDependenciesAgent(t, agentService, workspace.DefaultID, "Environment Race Agent")
	home := createSessionRealDependenciesEnvironment(t, setupEnvironments, workspace.DefaultID, "Home Environment")
	created := send(http.MethodPost, "/v1/sessions?beta=true", `{"agent":"`+agentID+`","environment_id":"`+home+`","vault_ids":[]}`)
	assertHTTPStatus(t, created, http.StatusOK)
	var homeSession sessionIntegrationSessionResponse
	decodeSessionIntegrationJSON(t, created, &homeSession)

	refusedDeletion := answerOf(send(http.MethodDelete, "/v1/environments/"+home, ""))
	if refusedDeletion.Status != http.StatusBadRequest {
		t.Fatalf("deletion of an Environment a committed computer names = %+v; want 400", refusedDeletion)
	}
	routes := []struct {
		name    string
		path    string
		body    func(environmentID string) string
		success int
	}{
		{"SessionCreation", "/v1/sessions?beta=true", func(environmentID string) string {
			return `{"agent":"` + agentID + `","environment_id":"` + environmentID + `","vault_ids":[]}`
		}, http.StatusOK},
		{"ComputerAddition", "/v1/sessions/" + homeSession.ID + "/computers", func(environmentID string) string {
			return `{"environment_id":"` + environmentID + `"}`
		}, http.StatusCreated},
	}
	const (
		insertComputer    = "INSERT INTO computers "
		deleteEnvironment = "DELETE FROM environments"
		commit            = "commit"
	)
	for _, route := range routes {
		unknown := answerOf(send(http.MethodPost, route.path, route.body("env_never_created")))
		if unknown.Status != http.StatusNotFound {
			t.Fatalf("%s naming an unknown Environment = %+v; want 404", route.name, unknown)
		}
		for _, row := range []struct {
			name         string
			creationWins bool
			run          func(t *testing.T, target string) (creation, deletion *httptest.ResponseRecorder)
		}{
			{"CreationCommitsFirst", true, func(t *testing.T, target string) (*httptest.ResponseRecorder, *httptest.ResponseRecorder) {
				hold := newStatementHold("", deleteEnvironment)
				deletionTrace.set(hold)
				deleted := inBackground(http.MethodDelete, "/v1/environments/"+target, "")
				await(t, "the deletion did not reach its DELETE", hold.reached)
				creation := send(http.MethodPost, route.path, route.body(target))
				close(hold.release)
				return creation, receive(t, "the deletion", deleted)
			}},
			{"DeletionCommitsFirst", false, func(t *testing.T, target string) (*httptest.ResponseRecorder, *httptest.ResponseRecorder) {
				hold := newStatementHold("", insertComputer)
				creationTrace.set(hold)
				added := inBackground(http.MethodPost, route.path, route.body(target))
				await(t, "the creation did not reach its computer insert", hold.reached)
				deletion := send(http.MethodDelete, "/v1/environments/"+target, "")
				close(hold.release)
				return receive(t, "the creation", added), deletion
			}},
			{"CreationHoldsTheEnvironmentWhileTheDeletionWaits", true, func(t *testing.T, target string) (*httptest.ResponseRecorder, *httptest.ResponseRecorder) {
				hold := newStatementHold(insertComputer, commit)
				creationTrace.set(hold)
				added := inBackground(http.MethodPost, route.path, route.body(target))
				await(t, "the creation did not reach its commit", hold.reached)
				deleted := inBackground(http.MethodDelete, "/v1/environments/"+target, "")
				if early := awaitLockWait(t, deleted); early != nil {
					close(hold.release)
					receive(t, "the creation", added)
					t.Fatalf("the deletion answered %+v while a creation that names the Environment was open", answerOf(early))
				}
				close(hold.release)
				return receive(t, "the creation", added), receive(t, "the deletion", deleted)
			}},
			{"DeletionHoldsTheEnvironmentWhileTheCreationWaits", false, func(t *testing.T, target string) (*httptest.ResponseRecorder, *httptest.ResponseRecorder) {
				hold := newStatementHold(deleteEnvironment, commit)
				deletionTrace.set(hold)
				deleted := inBackground(http.MethodDelete, "/v1/environments/"+target, "")
				await(t, "the deletion did not reach its commit", hold.reached)
				added := inBackground(http.MethodPost, route.path, route.body(target))
				if early := awaitLockWait(t, added); early != nil {
					close(hold.release)
					receive(t, "the deletion", deleted)
					t.Fatalf("the creation answered %+v while a deletion of its Environment was open", answerOf(early))
				}
				close(hold.release)
				return receive(t, "the creation", added), receive(t, "the deletion", deleted)
			}},
		} {
			t.Run(route.name+"/"+row.name, func(t *testing.T) {
				defer creationTrace.set()
				defer deletionTrace.set()
				target := createSessionRealDependenciesEnvironment(t, setupEnvironments, workspace.DefaultID, route.name+" "+row.name)
				creation, deletion := row.run(t, target)
				creationAnswer, deletionAnswer := answerOf(creation), answerOf(deletion)
				if row.creationWins {
					if creationAnswer.Status != route.success || deletionAnswer != refusedDeletion {
						t.Fatalf("creation = %+v, deletion = %+v; want %d and the refusal %+v", creationAnswer, deletionAnswer, route.success, refusedDeletion)
					}
					if environmentRows(target) != 1 || computerRows(target) != 1 {
						t.Fatalf("environment rows = %d, computer rows = %d; want 1 and 1", environmentRows(target), computerRows(target))
					}
				} else {
					if deletionAnswer.Status != http.StatusOK || creationAnswer != unknown {
						t.Fatalf("creation = %+v, deletion = %+v; want the unknown-Environment answer %+v and 200", creationAnswer, deletionAnswer, unknown)
					}
					if environmentRows(target) != 0 || computerRows(target) != 0 {
						t.Fatalf("environment rows = %d, computer rows = %d; want 0 and 0", environmentRows(target), computerRows(target))
					}
				}
				if count := orphans(); count != 0 {
					t.Fatalf("%d committed computers name a missing Environment", count)
				}
			})
		}
	}
}
