package upkeepstore

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/incharge"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
)

const (
	idleReleaseQueryDeadline = time.Second
	idleReleaseDeadline      = 2 * time.Second
)

type DueSession struct {
	WorkspaceID  string
	SessionID    string
	CleanupAfter time.Time
}

func IdleReleaseCutoff(ctx context.Context, database incharge.Database) (time.Time, error) {
	queryCtx, cancel := context.WithTimeout(ctx, idleReleaseQueryDeadline)
	defer cancel()
	var cutoff time.Time
	if err := database.WithReadOnlyTx(queryCtx, "upkeep.idle_release_cutoff", func(tx *dbconnect.Tx) error {
		return tx.QueryRow(queryCtx, `SELECT clock_timestamp()`).Scan(&cutoff)
	}); err != nil {
		return time.Time{}, fmt.Errorf("read idle release cutoff: %w", err)
	}
	return cutoff, nil
}

func DiscoverDueSessions(ctx context.Context, database incharge.Database, cutoff time.Time, after *DueSession, limit int) ([]DueSession, error) {
	queryCtx, cancel := context.WithTimeout(ctx, idleReleaseQueryDeadline)
	defer cancel()
	var afterCleanupAt sql.NullTime
	var afterSessionID sql.NullString
	if after != nil {
		afterCleanupAt = sql.NullTime{Time: after.CleanupAfter, Valid: true}
		afterSessionID = sql.NullString{String: after.SessionID, Valid: true}
	}
	var page []DueSession
	err := database.WithReadOnlyTx(queryCtx, "upkeep.discover_due", func(tx *dbconnect.Tx) error {
		rows, err := tx.Query(queryCtx,
			`SELECT workspace_id, session_id, cleanup_after FROM public.tetral_cleanup_due_sessions($1, $2, $3, $4)`,
			cutoff, afterCleanupAt, afterSessionID, limit,
		)
		if err != nil {
			return err
		}
		defer func() { _ = rows.Close() }()
		for rows.Next() {
			var candidate DueSession
			if err := rows.Scan(&candidate.WorkspaceID, &candidate.SessionID, &candidate.CleanupAfter); err != nil {
				return err
			}
			page = append(page, candidate)
		}
		return rows.Err()
	})
	if err != nil {
		return nil, fmt.Errorf("discover Sessions due for idle release: %w", err)
	}
	return page, nil
}

func ReleaseIdleSession(ctx context.Context, database incharge.Database, candidate DueSession, sessionIdle time.Duration) (runtimecontrol.IdleRelease, error) {
	releaseCtx, cancel := context.WithTimeout(ctx, idleReleaseDeadline)
	defer cancel()
	var release runtimecontrol.IdleRelease
	err := database.WithWorkspaceTx(releaseCtx, candidate.WorkspaceID, "upkeep.release_idle_session", func(tx *dbconnect.Tx) error {
		var err error
		release, err = runtimecontrol.ReleaseIdleSessionTx(releaseCtx, tx, candidate.WorkspaceID, candidate.SessionID, sessionIdle)
		return err
	})
	if err != nil {
		return runtimecontrol.IdleRelease{}, err
	}
	return release, nil
}
