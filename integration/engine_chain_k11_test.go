package integration

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	_ "github.com/jackc/pgx/v5/stdlib"

	"github.com/tetral-ai/tetral/internal/auth"
)

type crossingWorkspaces struct {
	a, b string
	keyB string
}

func workspacesOf(ctx context.Context, q interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}, query string, args ...any) (string, error) {
	rows, err := q.QueryContext(ctx, query, args...)
	if err != nil {
		return "", err
	}
	defer func() { _ = rows.Close() }()
	var seen []string
	for rows.Next() {
		var workspace string
		if err := rows.Scan(&workspace); err != nil {
			return "", err
		}
		if !slices.Contains(seen, workspace) {
			seen = append(seen, workspace)
		}
	}
	slices.Sort(seen)
	return "[" + strings.Join(seen, " ") + "]", rows.Err()
}

func (w crossingWorkspaces) name(set string) string {
	return strings.NewReplacer(w.a, "A", w.b, "B").Replace(set)
}

func (w crossingWorkspaces) probe(t *testing.T, db *sql.DB) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	var out []string
	read := func(tx *sql.Tx, label, query string, args ...any) {
		t.Helper()
		set, err := workspacesOf(ctx, tx, query, args...)
		if err != nil {
			t.Fatalf("%s: %v", label, err)
		}
		out = append(out, label+"="+w.name(set))
	}
	ordinary := func(tx *sql.Tx, prefix string) {
		t.Helper()
		read(tx, prefix+"keys", `SELECT workspace_id FROM api_keys`)
		read(tx, prefix+"status", `SELECT workspace_id FROM session_runtime_status`)
	}
	begin := func() *sql.Tx {
		t.Helper()
		tx, err := conn.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tx.ExecContext(ctx, `SELECT set_config('tetral.workspace_id', $1, true)`, w.a); err != nil {
			t.Fatal(err)
		}
		return tx
	}
	tx := begin()
	read(tx, "lookup", `SELECT workspace_id FROM public.tetral_auth_lookup_key($1)`, auth.DigestAPIKey(w.keyB))
	read(tx, "due", `SELECT workspace_id FROM public.tetral_cleanup_due_sessions(clock_timestamp(), NULL, NULL, 100)`)
	ordinary(tx, "")
	if _, err := tx.ExecContext(ctx, `SAVEPOINT crossing`); err != nil {
		t.Fatal(err)
	}
	_, failed := tx.ExecContext(ctx, `SELECT * FROM public.tetral_cleanup_due_sessions(clock_timestamp() + interval '1 hour', NULL, NULL, 100)`)
	var pgErr *pgconn.PgError
	if !errors.As(failed, &pgErr) {
		t.Fatalf("the scan with a cutoff in the future = %v; want it to fail inside the function", failed)
	}
	out = append(out, "failed="+pgErr.Code)
	if _, err := tx.ExecContext(ctx, `ROLLBACK TO SAVEPOINT crossing`); err != nil {
		t.Fatal(err)
	}
	ordinary(tx, "after-savepoint-")
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	tx = begin()
	ordinary(tx, "reused-")
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	return strings.Join(out, " ")
}

func TestEngineChainK11ACrossingOperationLeavesOrdinaryReadsInTheirWorkspace(t *testing.T) {
	c := newEngineChain(t)
	c.init()
	c.start()
	keyA, keyB := c.createWorkspace("crossing-a"), c.createWorkspace("crossing-b")
	w := crossingWorkspaces{a: c.workspaceID("crossing-a"), b: c.workspaceID("crossing-b"), keyB: keyB}
	agentA, agentB := c.createAgent(keyA, "agent-a"), c.createAgent(keyB, "agent-b")
	sessions := map[string]string{w.a: c.createSession(keyA, agentA), w.b: c.createSession(keyB, agentB)}

	t.Run("a public lookup of B's object under A's key", func(t *testing.T) {
		got := []int{c.call(http.MethodGet, "/v1/agents/"+agentB, apiKey(keyA), nil).status, c.call(http.MethodGet, "/v1/agents/"+agentB, apiKey(keyB), nil).status,
			c.call(http.MethodGet, "/v1/sessions/"+sessions[w.b], apiKey(keyA), nil).status}
		if !slices.Equal(got, []int{http.StatusNotFound, http.StatusOK, http.StatusNotFound}) {
			t.Fatalf("B's agent under A's key, under B's key, B's session under A's key = %v; want [404 200 404]", got)
		}
	})

	t.Run("a machine lookup of B's instance under A's connection key", func(t *testing.T) {
		instance := func(key, name string) (connection, events string) {
			t.Helper()
			header := apiKey(key)
			header.Set("Idempotency-Key", name)
			created := c.call(http.MethodPost, "/v1/instances", header, map[string]any{"name": name, "credential": map[string]any{}})
			if created.status != http.StatusCreated {
				t.Fatalf("create instance %s: %d %s", name, created.status, created.body)
			}
			credential, _ := created.json(t)["credential"].(map[string]any)
			connection, _ = credential["connection_key"].(string)
			return connection, fmt.Sprintf("/v1/client/events?protocol_version=1&instance_id=%v&credential_id=%v", credential["instance_id"], credential["id"])
		}
		connectionA, _ := instance(keyA, "machine-a")
		_, eventsB := instance(keyB, "machine-b")
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		request, err := http.NewRequestWithContext(ctx, http.MethodGet, c.entry+eventsB, nil)
		if err != nil {
			t.Fatal(err)
		}
		request.Header.Set("Authorization", "Bearer "+connectionA)
		response, err := http.DefaultClient.Do(request)
		if err != nil {
			t.Fatal(err)
		}
		_ = response.Body.Close()
		if response.StatusCode == http.StatusOK {
			t.Fatalf("A's connection key opened B's instance events: %d", response.StatusCode)
		}
		t.Logf("A's connection key on B's instance events: %d", response.StatusCode)
	})

	c.stop()
	for workspace, session := range sessions {
		if _, err := c.admin.Exec(`INSERT INTO session_runtime_status (workspace_id, session_id, status, binding_id, binding_generation, cleanup_after, created_at, updated_at)
			VALUES ($1, $2, 'idle', 'bind_crossing', 1, clock_timestamp() - interval '1 hour', clock_timestamp(), clock_timestamp())
			ON CONFLICT (workspace_id, session_id) DO UPDATE SET status='idle', binding_id='bind_crossing', binding_generation=1,
			  cleanup_job_id=NULL, cleanup_after=clock_timestamp() - interval '1 hour'`, workspace, session); err != nil {
			t.Fatal(err)
		}
	}
	const asBuilt = "lookup=[B] due=[A B] keys=[A] status=[A] failed=22023 after-savepoint-keys=[A] after-savepoint-status=[A] reused-keys=[A] reused-status=[A]"
	const owner = `(current_user = (SELECT pg_get_userbyid(relowner) FROM pg_class WHERE oid = 'public.api_keys'::regclass))`
	const flag = `(current_setting('tetral.auth_lookup', true) = 'true')`
	for _, build := range []struct {
		name, ddl, undo string
	}{
		{name: "as built"},
		{name: "an owner-only policy now true for every caller",
			ddl:  `DROP POLICY auth_lookup ON api_keys; CREATE POLICY auth_lookup ON api_keys FOR ALL USING ` + owner + ` WITH CHECK ` + owner,
			undo: `DROP POLICY auth_lookup ON api_keys; CREATE POLICY auth_lookup ON api_keys FOR ALL USING ` + flag + ` WITH CHECK ` + flag},
		{name: "a purpose flag that outlives its function", ddl: `CREATE OR REPLACE FUNCTION public.tetral_auth_lookup_key(bytea)
			RETURNS SETOF public.api_keys LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog
			AS $$ BEGIN
			 PERFORM pg_catalog.set_config('tetral.auth_lookup','true',false);
			 RETURN QUERY SELECT k.* FROM public.api_keys k WHERE k.key_digest=$1 AND k.revoked_at IS NULL;
			END $$`},
	} {
		t.Run(build.name, func(t *testing.T) {
			if build.ddl != "" {
				if _, err := c.admin.Exec(build.ddl); err != nil {
					t.Fatal(err)
				}
			}
			if build.undo != "" {
				t.Cleanup(func() {
					if _, err := c.admin.Exec(build.undo); err != nil {
						t.Error(err)
					}
				})
			}
			db, err := sql.Open("pgx", c.databaseURL)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = db.Close() }()
			db.SetMaxOpenConns(1)
			got := w.probe(t, db)
			t.Logf("%s: %s", build.name, got)
			if build.ddl == "" && got != asBuilt {
				t.Fatalf("the probe = %s; want %s", got, asBuilt)
			}
			if build.ddl != "" && got == asBuilt {
				t.Fatalf("the probe told the wrong build apart from the built one in nothing: %s", got)
			}
		})
	}
}
