package auth

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/tetral-ai/tetral/internal/storage"
	"github.com/tetral-ai/tetral/internal/workspace"
)

const (
	KindBootstrap = "bootstrap"
	KindStandard  = "standard"
)

const keyMetadataNameMaxRunes = 256

type APIKeyMetadata struct {
	ID          string `json:"id"`
	Type        string `json:"type"`
	WorkspaceID string `json:"workspace_id"`
	Name        string `json:"name"`
	KeyPrefix   string `json:"key_prefix"`
	KeyKind     string `json:"key_kind"`
	CreatedAt   string `json:"created_at"`

	LastUsedAt string `json:"last_used_at,omitempty"`
	RevokedAt  string `json:"revoked_at,omitempty"`
}

type CreateAPIKeyResult struct {
	APIKeyMetadata
	APIKey string `json:"api_key"`
}

type APIKeyStore struct {
	db *sql.DB
}

func NewAPIKeyStore(db *sql.DB) *APIKeyStore {
	return &APIKeyStore{db: db}
}

func (s *APIKeyStore) ListActiveForWorkspace(ctx context.Context, workspaceID workspace.ID, limit int, afterID, beforeID string) ([]APIKeyMetadata, bool, error) {
	if limit <= 0 {
		limit = 20
	}
	if limit > 100 {
		limit = 100
	}

	var (
		results []APIKeyMetadata
		hasMore bool
	)
	err := storage.WithWorkspaceTx(ctx, s.db, string(workspaceID), func(tx *sql.Tx) error {
		if afterID != "" {
			if err := validateCursorTx(ctx, tx, workspaceID, afterID); err != nil {
				return err
			}
		}
		if beforeID != "" {
			if err := validateCursorTx(ctx, tx, workspaceID, beforeID); err != nil {
				return err
			}
		}

		var query string
		var args []any
		switch {
		case afterID != "" && beforeID != "":
			query = `SELECT id, workspace_id, name, key_prefix, key_kind, created_at, last_used_at, revoked_at
			          FROM api_keys
			          WHERE workspace_id = $1 AND revoked_at IS NULL
			            AND storage_sequence > (SELECT storage_sequence FROM api_keys WHERE id = $2 AND workspace_id = $1)
			            AND storage_sequence < (SELECT storage_sequence FROM api_keys WHERE id = $3 AND workspace_id = $1)
			          ORDER BY storage_sequence ASC LIMIT $4`
			args = []any{string(workspaceID), afterID, beforeID, limit + 1}
		case afterID != "":
			query = `SELECT id, workspace_id, name, key_prefix, key_kind, created_at, last_used_at, revoked_at
			          FROM api_keys
			          WHERE workspace_id = $1 AND revoked_at IS NULL
			            AND storage_sequence > (SELECT storage_sequence FROM api_keys WHERE id = $2 AND workspace_id = $1)
			          ORDER BY storage_sequence ASC LIMIT $3`
			args = []any{string(workspaceID), afterID, limit + 1}
		case beforeID != "":
			query = `SELECT id, workspace_id, name, key_prefix, key_kind, created_at, last_used_at, revoked_at
			          FROM api_keys
			          WHERE workspace_id = $1 AND revoked_at IS NULL
			            AND storage_sequence < (SELECT storage_sequence FROM api_keys WHERE id = $2 AND workspace_id = $1)
			          ORDER BY storage_sequence ASC LIMIT $3`
			args = []any{string(workspaceID), beforeID, limit + 1}
		default:
			query = `SELECT id, workspace_id, name, key_prefix, key_kind, created_at, last_used_at, revoked_at
			          FROM api_keys
			          WHERE workspace_id = $1 AND revoked_at IS NULL
			          ORDER BY storage_sequence ASC LIMIT $2`
			args = []any{string(workspaceID), limit + 1}
		}

		rows, queryErr := tx.QueryContext(ctx, query, args...)
		if queryErr != nil {
			return queryErr
		}
		defer func() { _ = rows.Close() }()

		for rows.Next() {
			meta := APIKeyMetadata{Type: "api_key"}
			var lastUsed, revokedAt sql.NullString
			if err := rows.Scan(&meta.ID, &meta.WorkspaceID, &meta.Name, &meta.KeyPrefix, &meta.KeyKind, &meta.CreatedAt, &lastUsed, &revokedAt); err != nil {
				return err
			}
			if lastUsed.Valid {
				meta.LastUsedAt = lastUsed.String
			}
			if revokedAt.Valid {
				meta.RevokedAt = revokedAt.String
			}
			results = append(results, meta)
		}
		if err := rows.Err(); err != nil {
			return err
		}
		hasMore = len(results) > limit
		if hasMore {
			results = results[:limit]
		}
		if results == nil {
			results = []APIKeyMetadata{}
		}
		return nil
	})
	if err != nil {
		return nil, false, err
	}
	return results, hasMore, nil
}

func (s *APIKeyStore) RevokeForWorkspace(ctx context.Context, workspaceID workspace.ID, apiKeyID string) error {
	now := storage.Now().Format(time.RFC3339)
	return storage.WithWorkspaceTx(ctx, s.db, string(workspaceID), func(tx *sql.Tx) error {
		result, execErr := tx.ExecContext(ctx,
			`UPDATE api_keys SET revoked_at = $1
			 WHERE id = $2 AND workspace_id = $3 AND revoked_at IS NULL`,
			now, apiKeyID, string(workspaceID),
		)
		if execErr != nil {
			return mapPostgreSQLError(execErr)
		}
		affected, _ := result.RowsAffected()
		if affected == 0 {
			return &NotFoundError{Message: "api key not found"}
		}
		return nil
	})
}

func validateCursorTx(ctx context.Context, tx *sql.Tx, workspaceID workspace.ID, cursorID string) error {
	var exists int
	err := tx.QueryRowContext(ctx,
		`SELECT 1 FROM api_keys WHERE id = $1 AND workspace_id = $2`,
		cursorID, string(workspaceID),
	).Scan(&exists)
	if err == sql.ErrNoRows {
		return &ValidationError{Message: "invalid api key cursor"}
	}
	return err
}

func mapPostgreSQLError(err error) error {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "23505" {
		return &ValidationError{Message: "api key constraint violated"}
	}
	return err
}

func runeCount(s string) int {
	n := 0
	for range s {
		n++
	}
	return n
}

func (s *APIKeyStore) GetForWorkspace(ctx context.Context, ws workspace.ID, keyID string) (APIKeyMetadata, error) {
	meta := APIKeyMetadata{Type: "api_key"}
	err := storage.WithWorkspaceTx(ctx, s.db, string(ws), func(tx *sql.Tx) error {
		var last, revoked sql.NullString
		err := tx.QueryRowContext(ctx, `SELECT id,workspace_id,name,key_prefix,key_kind,created_at,last_used_at,revoked_at FROM api_keys WHERE id=$1 AND workspace_id=$2 AND revoked_at IS NULL`, keyID, string(ws)).Scan(&meta.ID, &meta.WorkspaceID, &meta.Name, &meta.KeyPrefix, &meta.KeyKind, &meta.CreatedAt, &last, &revoked)
		if err == sql.ErrNoRows {
			return &NotFoundError{Message: "api key not found"}
		}
		if last.Valid {
			meta.LastUsedAt = last.String
		}
		if revoked.Valid {
			meta.RevokedAt = revoked.String
		}
		return err
	})
	return meta, err
}
