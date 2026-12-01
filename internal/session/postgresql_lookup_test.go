package session_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/tetral-ai/tetral/internal/session"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	"github.com/tetral-ai/tetral/internal/workspace"
)

type lookupStatementTracer struct {
	mu         sync.Mutex
	statements []string
}

func (r *lookupStatementTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	r.mu.Lock()
	r.statements = append(r.statements, data.SQL)
	r.mu.Unlock()
	return ctx
}

func (*lookupStatementTracer) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func (r *lookupStatementTracer) take() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	statements := r.statements
	r.statements = nil
	return statements
}

func TestPostgreSQLSessionLookupsResolveIdentityUnderAPIRole(t *testing.T) {
	_, admin := newControlPlaneSessionStoreTestDB(t)
	workload := storagetest.OpenRuntimeRoleDBWithTracer(t, admin, nil)
	fixtures := newControlPlaneSessionStore(t, storagetest.OpenRuntimeRoleDBWithTracer(t, workload, nil))
	tracer := &lookupStatementTracer{}
	store := newControlPlaneSessionStore(t, storagetest.OpenRuntimeRoleDBWithTracer(t, storagetest.OpenRuntimeRoleDBWithTracer(t, workload, nil), tracer))
	ctx := context.Background()
	ws := workspace.DefaultID
	foreign := workspace.ID("workspace_lookup_foreign")
	now := time.Date(2026, 10, 8, 9, 0, 0, 0, time.UTC)
	seedSessionStoreReferences(t, admin, ws, "agent_lookup", 1)
	seedSessionStoreReferences(t, admin, foreign, "agent_lookup_foreign", 1)

	lifecycleStates := []string{"admitted", "active", "archiving", "archived", "deleted"}
	for _, state := range lifecycleStates {
		createStoreSessionWithPrimaryThread(t, fixtures, "sesn_lookup_"+state, "thr_lookup_"+state, "agent_lookup", now)
		var archivedAt *time.Time
		if state == "archived" {
			archivedAt = &now
		}
		if _, err := admin.ExecContext(ctx, `UPDATE sessions SET lifecycle_state = $2, archived_at = $3 WHERE id = $1`,
			"sesn_lookup_"+state, state, nullableTestTime(archivedAt)); err != nil {
			t.Fatalf("set lifecycle %s: %v", state, err)
		}
	}
	const parent, otherParent = "sesn_lookup_active", "sesn_lookup_admitted"
	archivedAt := now.Add(time.Minute)
	seedSessionThread(t, admin, ws, parent, "thr_lookup_child", "thr_lookup_active", "subagent", "public", "idle", now, nil)
	seedSessionThread(t, admin, ws, parent, "thr_lookup_archived_child", "thr_lookup_active", "subagent", "public", "idle", now, &archivedAt)
	seedSessionThread(t, admin, ws, parent, "thr_lookup_internal", "thr_lookup_active", "subagent", "internal", "idle", now, nil)
	seedSessionThread(t, admin, ws, parent, "thr_lookup_reviewer", "thr_lookup_active", "approval_reviewer", "public", "idle", now, nil)

	createWorkspaceStoreSessionWithPrimaryThread(t, fixtures, foreign, "sesn_lookup_foreign", "thr_lookup_foreign", "agent_lookup_foreign", now)

	const (
		sessionMissing = "session not found"
		threadMissing  = "session thread not found"
	)
	type lookupCase struct {
		name    string
		lookup  func() (string, error)
		want    string
		missing string
	}
	lookupSession := func(ws workspace.ID, sessionID string) func() (string, error) {
		return func() (string, error) { return store.LookupSession(ctx, ws, sessionID) }
	}
	lookupThread := func(ws workspace.ID, sessionID, threadID string) func() (string, error) {
		return func() (string, error) { return store.LookupThread(ctx, ws, sessionID, threadID) }
	}
	var cases []lookupCase
	for _, state := range lifecycleStates {
		sessionID, threadID := "sesn_lookup_"+state, "thr_lookup_"+state
		if state == "deleted" {
			cases = append(cases,
				lookupCase{"deleted session", lookupSession(ws, sessionID), "", sessionMissing},
				lookupCase{"thread of deleted session", lookupThread(ws, sessionID, threadID), "", threadMissing})
			continue
		}
		cases = append(cases,
			lookupCase{state + " session", lookupSession(ws, sessionID), sessionID, ""},
			lookupCase{"thread of " + state + " session", lookupThread(ws, sessionID, threadID), threadID, ""})
	}
	cases = append(cases,
		lookupCase{"missing session", lookupSession(ws, "sesn_lookup_missing"), "", sessionMissing},
		lookupCase{"foreign session from its workspace", lookupSession(foreign, "sesn_lookup_foreign"), "sesn_lookup_foreign", ""},
		lookupCase{"foreign session from another workspace", lookupSession(ws, "sesn_lookup_foreign"), "", sessionMissing},

		lookupCase{"public child thread", lookupThread(ws, parent, "thr_lookup_child"), "thr_lookup_child", ""},
		lookupCase{"archived public thread", lookupThread(ws, parent, "thr_lookup_archived_child"), "thr_lookup_archived_child", ""},
		lookupCase{"internal thread", lookupThread(ws, parent, "thr_lookup_internal"), "", threadMissing},
		lookupCase{"public reviewer thread", lookupThread(ws, parent, "thr_lookup_reviewer"), "", threadMissing},
		lookupCase{"thread under wrong parent", lookupThread(ws, otherParent, "thr_lookup_child"), "", threadMissing},
		lookupCase{"missing thread", lookupThread(ws, parent, "thr_lookup_missing"), "", threadMissing},
		lookupCase{"foreign thread from its workspace", lookupThread(foreign, "sesn_lookup_foreign", "thr_lookup_foreign"), "thr_lookup_foreign", ""},
		lookupCase{"foreign thread from another workspace", lookupThread(ws, "sesn_lookup_foreign", "thr_lookup_foreign"), "", threadMissing},
	)
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			tracer.take()
			got, err := c.lookup()
			statements := tracer.take()
			if c.missing == "" {
				if err != nil || got != c.want {
					t.Fatalf("lookup = %q, %v; want %q", got, err, c.want)
				}
			} else {
				var notFound *session.NotFoundError
				if !errors.As(err, &notFound) || notFound.Message != c.missing || got != "" {
					t.Fatalf("lookup = %q, %T %v; want NotFoundError %q", got, err, err, c.missing)
				}
			}
			assertOneReadOnlyLookupSelect(t, statements)
		})
	}
}

func assertOneReadOnlyLookupSelect(t *testing.T, statements []string) {
	t.Helper()
	var begins, reads []string
	for _, statement := range statements {
		normalized := strings.ToLower(strings.TrimSpace(statement))
		switch {
		case strings.HasPrefix(normalized, "begin"):
			begins = append(begins, normalized)
		case normalized == "commit", normalized == "rollback":
		case strings.HasPrefix(normalized, "select set_config('tetral.workspace_id'"):
		default:
			reads = append(reads, normalized)
		}
	}
	if len(begins) != 1 || begins[0] != "begin read only" || len(reads) != 1 || !strings.HasPrefix(reads[0], "select") {
		t.Fatalf("lookup statements = %q; want one SELECT in one read-only transaction", statements)
	}
}
