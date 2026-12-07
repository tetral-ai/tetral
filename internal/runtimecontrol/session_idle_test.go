package runtimecontrol_test

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/sessionfixture"
)

func TestRefreshSessionStatusRefusesToMakeARunningSessionIdleWithoutTheIdleTime(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	const sessionID, threadID = "sesn_idle_time_refusal", "sthr_idle_time_refusal"
	sessionfixture.SeedRuntimeAPISession(t, admin, "default", sessionID, threadID)
	if _, err := admin.ExecContext(ctx, `UPDATE session_runtime_status SET status='running', running_since=clock_timestamp() WHERE workspace_id='default' AND session_id=$1`, sessionID); err != nil {
		t.Fatal(err)
	}
	client := dbconnect.NewClientForTesting(runtime)
	now := time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)
	refresh := func(sessionIdle time.Duration) error {
		return client.WithWorkspaceTx(ctx, "default", "test.refresh_session_status", func(tx *dbconnect.Tx) error {
			return runtimecontrol.RefreshSessionStatusTx(ctx, tx, "default", sessionID, sessionIdle, now)
		})
	}
	read := func() (string, sql.NullTime, int) {
		var status string
		var cleanupAfter sql.NullTime
		var idles int
		if err := admin.QueryRowContext(ctx, `SELECT status, cleanup_after,
			(SELECT count(*) FROM session_events WHERE workspace_id='default' AND session_id=$1 AND type='session.status_idle')
			FROM session_runtime_status WHERE workspace_id='default' AND session_id=$1`, sessionID).Scan(&status, &cleanupAfter, &idles); err != nil {
			t.Fatal(err)
		}
		return status, cleanupAfter, idles
	}
	if err := refresh(0); err == nil {
		t.Fatal("running-to-idle change without an idle time committed; want an error")
	}
	if status, cleanupAfter, idles := read(); status != "running" || cleanupAfter.Valid || idles != 0 {
		t.Fatalf("after the refused change: status %s, cleanup_after %v, %d idle events; want running, none, 0", status, cleanupAfter, idles)
	}
	if err := refresh(1500 * time.Millisecond); err != nil {
		t.Fatal(err)
	}
	if status, cleanupAfter, idles := read(); status != "idle" || !cleanupAfter.Valid || !cleanupAfter.Time.Equal(now.Add(1500*time.Millisecond)) || idles != 1 {
		t.Fatalf("after the change with 1500 ms: status %s, cleanup_after %v, %d idle events; want idle, %v, 1", status, cleanupAfter, idles, now.Add(1500*time.Millisecond))
	}
}
