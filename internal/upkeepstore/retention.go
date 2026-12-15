package upkeepstore

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/incharge"
)

const (
	RetentionPhaseIdempotency   = "idempotency"
	RetentionPhaseStreamChanges = "stream_changes"
)

const (
	retentionBatchLimit     = 256
	retentionBatchBudget    = 10
	retentionBatchDeadline  = 2 * time.Second
	retentionCutoffDeadline = time.Second
)

type Retention struct {
	Database incharge.Database
}

type RetentionResult struct {
	Phase           string
	Batches         int
	Deleted         int
	Examined        int
	BudgetExhausted bool
}

func NewRetention(database incharge.Database) *Retention {
	return &Retention{Database: database}
}

func (r *Retention) Cutoff(ctx context.Context) (time.Time, error) {
	if r == nil {
		return time.Time{}, &ValidationError{Message: "cleanup retention store is required"}
	}
	queryCtx, cancel := context.WithTimeout(ctx, retentionCutoffDeadline)
	defer cancel()
	var cutoff time.Time
	if err := r.Database.WithReadOnlyTx(queryCtx, "upkeep.retention_cutoff", func(tx *dbconnect.Tx) error {
		return tx.QueryRow(queryCtx, `SELECT clock_timestamp() - interval '24 hours'`).Scan(&cutoff)
	}); err != nil {
		return time.Time{}, fmt.Errorf("read cleanup retention cutoff: %w", err)
	}
	return cutoff, nil
}

func (r *Retention) PruneIdempotencyReceipts(ctx context.Context, cutoff time.Time) (RetentionResult, error) {
	var afterCreatedAt sql.NullTime
	var afterWorkspace, afterSession sql.NullString
	var afterDigest []byte
	return r.run(ctx, RetentionPhaseIdempotency, func(batchCtx context.Context, tx *dbconnect.Tx) (retentionBatch, error) {
		var batch retentionBatch
		var lastCreatedAt sql.NullTime
		var lastWorkspace, lastSession sql.NullString
		var lastDigest []byte
		if err := tx.QueryRow(batchCtx,
			`SELECT deleted_count, examined_count, last_created_at, last_workspace_id, last_session_id, last_idempotency_key_digest, more_remaining
			   FROM public.tetral_prune_event_idempotency($1, $2, $3, $4, $5, $6)`,
			cutoff, afterCreatedAt, afterWorkspace, afterSession, afterDigest, retentionBatchLimit,
		).Scan(&batch.deleted, &batch.examined, &lastCreatedAt, &lastWorkspace, &lastSession, &lastDigest, &batch.moreRemaining); err != nil {
			return retentionBatch{}, err
		}
		if batch.examined > 0 {
			afterCreatedAt, afterWorkspace, afterSession, afterDigest = lastCreatedAt, lastWorkspace, lastSession, lastDigest
		}
		return batch, nil
	})
}

func (r *Retention) PruneStreamChanges(ctx context.Context, cutoff time.Time) (RetentionResult, error) {
	var afterChangedAt sql.NullTime
	var afterWorkspace, afterSession sql.NullString
	var afterPosition sql.NullInt64
	return r.run(ctx, RetentionPhaseStreamChanges, func(batchCtx context.Context, tx *dbconnect.Tx) (retentionBatch, error) {
		var batch retentionBatch
		var lastChangedAt sql.NullTime
		var lastWorkspace, lastSession sql.NullString
		var lastPosition sql.NullInt64
		if err := tx.QueryRow(batchCtx,
			`SELECT deleted_count, examined_count, last_changed_at, last_workspace_id, last_session_id, last_stream_position, more_remaining
			   FROM public.tetral_prune_event_changes($1, $2, $3, $4, $5, $6)`,
			cutoff, afterChangedAt, afterWorkspace, afterSession, afterPosition, retentionBatchLimit,
		).Scan(&batch.deleted, &batch.examined, &lastChangedAt, &lastWorkspace, &lastSession, &lastPosition, &batch.moreRemaining); err != nil {
			return retentionBatch{}, err
		}
		if batch.examined > 0 {
			afterChangedAt, afterWorkspace, afterSession, afterPosition = lastChangedAt, lastWorkspace, lastSession, lastPosition
		}
		return batch, nil
	})
}

type retentionBatch struct {
	deleted, examined int
	moreRemaining     bool
}

func (r *Retention) run(ctx context.Context, phase string, prune func(context.Context, *dbconnect.Tx) (retentionBatch, error)) (RetentionResult, error) {
	result := RetentionResult{Phase: phase}
	if r == nil {
		return result, &ValidationError{Message: "cleanup retention store is required"}
	}
	for result.Batches < retentionBatchBudget {
		if err := ctx.Err(); err != nil {
			return result, err
		}
		batch, err := r.batch(ctx, phase, prune)
		if err != nil {
			return result, fmt.Errorf("cleanup %s retention batch: %w", phase, err)
		}
		result.Batches++
		result.Deleted += batch.deleted
		result.Examined += batch.examined
		if batch.examined < retentionBatchLimit || !batch.moreRemaining {
			return result, nil
		}
	}
	result.BudgetExhausted = true
	return result, nil
}

func (r *Retention) batch(ctx context.Context, phase string, prune func(context.Context, *dbconnect.Tx) (retentionBatch, error)) (retentionBatch, error) {
	batchCtx, cancel := context.WithTimeout(ctx, retentionBatchDeadline)
	defer cancel()
	var batch retentionBatch
	err := r.Database.WithTx(batchCtx, "upkeep.prune_"+phase, func(tx *dbconnect.Tx) error {
		var err error
		batch, err = prune(batchCtx, tx)
		return err
	})
	return batch, err
}
