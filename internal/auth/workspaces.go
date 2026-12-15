package auth

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/tetral-ai/tetral/internal/id"
	"github.com/tetral-ai/tetral/internal/workspace"
)

const workspaceNameMaxRunes = 256

type WorkspaceStore struct {
	db *sql.DB
}

func NewWorkspaceStore(db *sql.DB) *WorkspaceStore {
	return &WorkspaceStore{db: db}
}

func workspaceLabel(name string) (string, error) {
	trimmed := strings.TrimSpace(name)
	if trimmed == "" || runeCount(trimmed) > workspaceNameMaxRunes {
		return "", &ValidationError{Message: fmt.Sprintf("name must contain 1 to %d Unicode code points", workspaceNameMaxRunes)}
	}
	if strings.IndexByte(trimmed, 0) >= 0 {
		return "", &ValidationError{Message: "name must not contain U+0000"}
	}
	return trimmed, nil
}

func scanWorkspace(row interface{ Scan(...any) error }) (workspace.Workspace, error) {
	var ws workspace.Workspace
	var created time.Time
	if err := row.Scan(&ws.ID, &ws.Type, &ws.Name, &created); err != nil {
		return workspace.Workspace{}, err
	}
	ws.CreatedAt = created.UTC().Format(time.RFC3339)
	return ws, nil
}

func (s *WorkspaceStore) Create(ctx context.Context, name string) (workspace.Workspace, error) {
	label, err := workspaceLabel(name)
	if err != nil {
		return workspace.Workspace{}, err
	}
	return scanWorkspace(s.db.QueryRowContext(ctx, `INSERT INTO workspaces (id, type, name, created_at) VALUES ($1, 'workspace', $2, clock_timestamp()) RETURNING id,type,name,created_at`, id.New("wrkspc_"), label))
}

func (s *WorkspaceStore) Rename(ctx context.Context, wsID, name string) (workspace.Workspace, error) {
	label, err := workspaceLabel(name)
	if err != nil {
		return workspace.Workspace{}, err
	}
	ws, err := scanWorkspace(s.db.QueryRowContext(ctx, `UPDATE workspaces SET name=$2 WHERE id=$1 RETURNING id,type,name,created_at`, wsID, label))
	if errors.Is(err, sql.ErrNoRows) {
		return workspace.Workspace{}, &NotFoundError{Message: "workspace not found"}
	}
	return ws, err
}

func (s *WorkspaceStore) List(ctx context.Context, limit int, afterID string) ([]workspace.Workspace, bool, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT id,type,name,created_at FROM workspaces w
		WHERE $1 = '' OR (w.created_at, w.id) > (SELECT a.created_at, a.id FROM workspaces a WHERE a.id = $1)
		ORDER BY created_at, id LIMIT $2`, afterID, limit+1)
	if err != nil {
		return nil, false, err
	}
	defer func() { _ = rows.Close() }()
	listed := []workspace.Workspace{}
	for rows.Next() {
		ws, err := scanWorkspace(rows)
		if err != nil {
			return nil, false, err
		}
		listed = append(listed, ws)
	}
	if err := rows.Err(); err != nil {
		return nil, false, err
	}
	if len(listed) > limit {
		return listed[:limit], true, nil
	}
	return listed, false, nil
}
