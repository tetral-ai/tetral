package integration

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

func settleNextSubagentOutputCaptureForTest(ctx context.Context, db *sql.DB, sessionID string, stop <-chan struct{}) (bool, error) {
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			return false, nil
		default:
		}
		var writeID string
		var generation int
		err := db.QueryRowContext(ctx, `SELECT finish_idle_write_id,capture_generation
			FROM sandbox_output_capture_operations
			WHERE workspace_id='default' AND session_id=$1 AND state IN ('pending','running')
			ORDER BY created_at DESC LIMIT 1`, sessionID).Scan(&writeID, &generation)
		if err == nil {
			return true, settleOutputCaptureGenerationForTest(db, sessionID, writeID, generation, "staged")
		}
		if !errors.Is(err, sql.ErrNoRows) {
			if errors.Is(err, context.Canceled) {
				return false, nil
			}
			return false, err
		}
		select {
		case <-stop:
			return false, nil
		case <-ctx.Done():
			return false, nil
		case <-ticker.C:
		}
	}
}
